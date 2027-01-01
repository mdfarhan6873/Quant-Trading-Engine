import asyncio
import logging
import time
from urllib.parse import quote
import feedparser
import httpx
from bs4 import BeautifulSoup
from core.redis_client import redis_db
from core.config import settings

logger = logging.getLogger(__name__)


class MacroDataNode:
    """
    Polls contextual macro data (DXY, Brent Crude, US 10Y Yield, USD/INR, GIFT Nifty),
    FII/DII institutional flows (NSE India API + NSDL), and Live News (ET RSS + NewsAPI).
    Runs synchronous network libraries in worker threads so the asyncio event loop never stalls.
    """

    def __init__(self):
        self.is_running = False
        self.polling_interval = 120  # Refresh every 2 minutes for real-time global macro accuracy
        self._last_fii_fetch_ts = 0.0
        self._cached_fii_dii: dict = {}
        self._upstox_gift_unsupported_until: float = 0.0
        self._yf_cooldown_until: dict[str, float] = {}
        self._yf_logged_fallback: set[str] = set()
        self._av_cache: dict[str, float] = {}
        self._av_cache_ts: float = 0.0
        self._av_cooldown_until: float = 0.0

        self.tickers = {
            "DXY": "DX-Y.NYB",
            "CRUDE": "BZ=F",     # Brent Crude Oil benchmark
            "BOND_10Y": "^TNX",  # US 10Y Treasury Yield
            "USDINR": "USDINR=X",
        }

        self.rss_url = "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"

    def _fetch_yahoo_v8_chart_sync(self, symbol: str) -> dict:
        """Direct Yahoo v8 chart JSON fallback when yfinance.history() chokes on empty quote bars (e.g. BZ=F)."""
        try:
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(symbol, safe='')}?range=5d&interval=1d"
            with httpx.Client(timeout=6.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
                resp = client.get(url)
            if resp.status_code != 200:
                return {}
            result = ((resp.json().get("chart") or {}).get("result") or [None])[0]
            if not isinstance(result, dict):
                return {}
            meta = result.get("meta") or {}
            raw_closes = ((((result.get("indicators") or {}).get("quote") or [{}])[0]).get("close")) or []
            closes = [float(c) for c in raw_closes if c is not None]
            last_close = closes[-1] if closes else (
                float(meta["regularMarketPrice"]) if meta.get("regularMarketPrice") is not None else None
            )
            if last_close is None:
                return {}
            if len(closes) >= 2:
                prev_close = closes[-2]
            elif meta.get("chartPreviousClose") is not None:
                prev_close = float(meta["chartPreviousClose"])
            elif meta.get("previousClose") is not None:
                prev_close = float(meta["previousClose"])
            else:
                prev_close = last_close
            return {
                "price": round(last_close, 2),
                "prev": round(prev_close, 2),
                "change": round(last_close - prev_close, 2),
            }
        except Exception as e:
            logger.debug(f"Yahoo v8 chart fallback failed for {symbol}: {e}")
            return {}

    def _fetch_oilprice_crude_sync(self) -> dict:
        """Zero-key OilPriceAPI demo Brent Crude fallback if Yahoo chart endpoints fail."""
        try:
            with httpx.Client(timeout=6.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
                resp = client.get("https://api.oilpriceapi.com/v1/demo/prices/latest")
            if resp.status_code != 200:
                return {}
            prices = ((resp.json().get("data") or {}).get("prices")) or []
            for item in prices:
                if str((item or {}).get("code") or "").upper() == "BRENT_CRUDE_USD" and item.get("price") is not None:
                    px = float(item["price"])
                    chg = float(item.get("change_24h") or 0.0)
                    return {
                        "price": round(px, 2),
                        "prev": round(px - chg, 2),
                        "change": round(chg, 2),
                    }
        except Exception as e:
            logger.debug(f"OilPriceAPI Brent fallback failed: {e}")
        return {}

    def _fetch_yahoo_sync(self) -> dict:
        import yfinance as yf

        # Suppress noisy yfinance logger trace on known broken tickers (e.g. BZ=F empty quote array)
        logging.getLogger("yfinance").setLevel(logging.CRITICAL)
        data = {}
        now_ts = time.time()
        for name, symbol in self.tickers.items():
            resolved = False
            if now_ts >= float(self._yf_cooldown_until.get(symbol, 0.0) or 0.0):
                try:
                    hist = yf.Ticker(symbol).history(period="5d")
                    if hist is not None and not hist.empty:
                        last_close = float(hist["Close"].iloc[-1])
                        prev_close = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else last_close
                        data[name] = round(last_close, 2)
                        data[f"{name}_prev"] = round(prev_close, 2)
                        data[f"{name}_change"] = round(last_close - prev_close, 2)
                        self._yf_logged_fallback.discard(symbol)
                        resolved = True
                    else:
                        self._yf_cooldown_until[symbol] = now_ts + 21600.0
                except Exception:
                    self._yf_cooldown_until[symbol] = now_ts + 21600.0

            if not resolved:
                v8 = self._fetch_yahoo_v8_chart_sync(symbol)
                if not v8 and name == "CRUDE":
                    v8 = self._fetch_oilprice_crude_sync()
                if v8 and v8.get("price") is not None:
                    data[name] = v8["price"]
                    data[f"{name}_prev"] = v8["prev"]
                    data[f"{name}_change"] = v8["change"]
                    if symbol not in self._yf_logged_fallback:
                        logger.info(
                            f"Macro {name} ({symbol}) resolved via direct fallback ({v8['price']}); pausing yfinance ticker retries for 6h."
                        )
                        self._yf_logged_fallback.add(symbol)
                else:
                    data[name] = None
                    if symbol not in self._yf_logged_fallback:
                        logger.warning(f"Macro {name} ({symbol}) unavailable across Yahoo/fallback sources; cooling retries.")
                        self._yf_logged_fallback.add(symbol)
        return data

    async def fetch_yahoo_data(self) -> dict:
        """Non-blocking wrapper around Yahoo Finance macro download."""
        return await asyncio.to_thread(self._fetch_yahoo_sync)

    async def fetch_alphavantage_fallback(self, missing_keys: set[str] | None = None) -> dict:
        """Rate-limit-safe AlphaVantage daily fallback (cached 4h, 6h quota backoff)."""
        if not settings.ALPHA_VANTAGE_API_KEY:
            return {}

        targets = set(missing_keys) if missing_keys is not None else {"BOND_10Y", "CRUDE"}
        targets &= {"BOND_10Y", "CRUDE"}
        if not targets:
            return {}

        now_ts = time.time()
        if self._av_cache and (now_ts - self._av_cache_ts) < 14400.0:
            cached_out = {k: self._av_cache[k] for k in targets if self._av_cache.get(k) is not None}
            if cached_out:
                return cached_out

        if now_ts < self._av_cooldown_until:
            return {k: self._av_cache[k] for k in targets if self._av_cache.get(k) is not None}

        data = {}
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                endpoint_map = {
                    "BOND_10Y": f"https://www.alphavantage.co/query?function=TREASURY_YIELD&interval=daily&apikey={settings.ALPHA_VANTAGE_API_KEY}",
                    "CRUDE": f"https://www.alphavantage.co/query?function=BRENT&interval=daily&apikey={settings.ALPHA_VANTAGE_API_KEY}",
                }
                for key_name in ("BOND_10Y", "CRUDE"):
                    if key_name not in targets:
                        continue
                    resp = await client.get(endpoint_map[key_name])
                    if resp.status_code == 429:
                        self._av_cooldown_until = now_ts + 21600.0
                        logger.warning("AlphaVantage rate limit reached (HTTP 429); backing off 6h to preserve daily quota.")
                        break
                    if resp.status_code == 200:
                        j = resp.json()
                        limit_note = j.get("Information") or j.get("Note") or j.get("Error Message")
                        if limit_note:
                            self._av_cooldown_until = now_ts + 21600.0
                            logger.warning(f"AlphaVantage quota/limit notice ({str(limit_note)[:120]}); backing off 6h.")
                            break
                        if j.get("data"):
                            val = round(float(j["data"][0]["value"]), 2)
                            data[key_name] = val
                            self._av_cache[key_name] = val
                if data:
                    self._av_cache_ts = now_ts
        except Exception as e:
            logger.error(f"AlphaVantage fallback failed: {e}")

        return data

    def _fetch_gift_nifty_sync(self) -> dict:
        """Fetches live GIFT Nifty from Moneycontrol Global Indices feed."""
        try:
            from curl_cffi import requests as creq
            url = "https://priceapi.moneycontrol.com/technicalCompanyData/globalMarket/getGlobalIndicesListingData?view=overview&deviceType=W"
            resp = creq.get(url, impersonate="chrome", timeout=6)
            if resp.status_code == 200:
                data_list = resp.json().get("dataList", [])
                for sec in data_list:
                    for row in sec.get("data", []):
                        if len(row) >= 5 and ("GIFT NIFTY" in str(row[1]).upper() or row[0] == "in;gsx"):
                            price = float(str(row[2]).replace(",", ""))
                            net_chg = float(str(row[3]).replace(",", ""))
                            pct_chg = float(str(row[4]).replace(",", ""))
                            prev_c = None
                            if len(row) > 8 and str(row[8]).strip():
                                try:
                                    prev_c = float(str(row[8]).replace(",", ""))
                                except Exception:
                                    prev_c = None
                            return {
                                "price": price,
                                "change": net_chg,
                                "pct_change": pct_chg,
                                "prev_close": prev_c,
                                "state": row[23] if len(row) > 23 else "",
                                "source": "moneycontrol_gift_nifty",
                            }
        except Exception as e:
            logger.debug(f"Moneycontrol GIFT Nifty probe failed: {e}")
        return {}

    async def fetch_upstox_gift_nifty(self):
        """Fetch real-time GIFT Nifty from Upstox Analytics API (when supported) or Moneycontrol fallback."""
        token = getattr(settings, "UPSTOX_DATA_TOKEN", "")
        if token and time.time() >= self._upstox_gift_unsupported_until:
            url = "https://api.upstox.com/v2/market-quote/quotes"
            headers = {
                "Accept": "application/json",
                "Authorization": f"Bearer {token}",
            }
            try:
                async with httpx.AsyncClient(timeout=4.0) as client:
                    for g_key in ("GLOBAL_INDEX|GIFT NIFTY", "GLOBAL_INDEX|SGX NIFTY"):
                        resp = await client.get(url, headers=headers, params={"instrument_key": g_key})
                        if resp.status_code != 200:
                            continue
                        data = resp.json().get("data", {})
                        item = data.get(g_key.replace("|", ":")) or (next(iter(data.values()), None) if isinstance(data, dict) else None)
                        if isinstance(item, dict) and item.get("last_price"):
                            lp_f = float(item["last_price"])
                            prev_c = float((item.get("ohlc") or {}).get("close") or 0.0)
                            net_chg = float(item.get("net_change") or (lp_f - prev_c if prev_c > 0 else 0.0))
                            pct_chg = round((net_chg / prev_c) * 100.0, 2) if prev_c > 0 else 0.0
                            if net_chg == 0.0:
                                mc = await asyncio.to_thread(self._fetch_gift_nifty_sync)
                                if mc.get("change"):
                                    net_chg = float(mc["change"])
                                    pct_chg = float(mc.get("pct_change") or 0.0)
                            return {"price": lp_f, "change": round(net_chg, 2), "pct_change": pct_chg, "source": "upstox"}
                    # Upstox /v2/market-quote/quotes does not populate GLOBAL_INDEX; cache miss 1h
                    self._upstox_gift_unsupported_until = time.time() + 3600.0
            except Exception:
                pass

        return await asyncio.to_thread(self._fetch_gift_nifty_sync)

    def _fetch_rss_sync(self) -> list:
        try:
            feed = feedparser.parse(self.rss_url)
            return [
                {
                    "title": entry.title,
                    "headline": entry.title,
                    "summary": entry.get("summary", ""),
                    "link": entry.get("link", ""),
                    "date": entry.get("published", ""),
                    "source": "ET Markets",
                }
                for entry in feed.entries[:10]
            ]
        except Exception as e:
            logger.error(f"RSS Feed failed: {e}")
            return []

    async def fetch_news(self) -> dict:
        """Fetch live news from Economic Times RSS and optional NewsAPI."""
        indian_markets = await asyncio.to_thread(self._fetch_rss_sync)
        global_breaking = []

        if settings.NEWS_API_KEY:
            try:
                async with httpx.AsyncClient(timeout=6.0) as client:
                    url = f"https://newsapi.org/v2/top-headlines?category=business&apiKey={settings.NEWS_API_KEY}"
                    resp = await client.get(url)
                    if resp.status_code == 200:
                        articles = resp.json().get("articles", [])
                        global_breaking = [
                            {
                                "title": a["title"],
                                "headline": a["title"],
                                "summary": a.get("description", ""),
                                "link": a.get("url", ""),
                                "date": a.get("publishedAt", ""),
                                "source": a.get("source", {}).get("name", "NewsAPI"),
                            }
                            for a in articles[:10]
                        ]
            except Exception as e:
                logger.error(f"NewsAPI failed: {e}")

        # Expose Indian market headlines in global feed only if NewsAPI key absent so UI always shows live headlines
        return {"indian_markets": indian_markets, "global_breaking": global_breaking}

    def _fetch_nse_fii_dii_sync(self) -> dict:
        """Fetches real FII/DII data from NSE fiidiiTradeReact using curl_cffi Chrome session."""
        fii_dii_data = {
            "fii_cash": None,
            "dii_cash": None,
            "fii_net_crores": None,
            "dii_net_crores": None,
            "fii_index_futures": None,
            "date": None,
        }
        try:
            from curl_cffi import requests as creq
            s = creq.Session(impersonate="chrome")
            s.get("https://www.nseindia.com/option-chain", timeout=8)
            resp = s.get(
                "https://www.nseindia.com/api/fiidiiTradeReact",
                headers={"Referer": "https://www.nseindia.com/"},
                timeout=8,
            )
            if resp.status_code == 200:
                for item in resp.json():
                    cat = str(item.get("category", "")).upper()
                    net_val = str(item.get("netValue", "0")).replace(",", "")
                    fii_dii_data["date"] = item.get("date")
                    try:
                        val = round(float(net_val), 2)
                    except Exception:
                        val = 0.0
                    if "DII" in cat:
                        fii_dii_data["dii_cash"] = val
                        fii_dii_data["dii_net_crores"] = val
                    elif "FII" in cat or "FPI" in cat:
                        fii_dii_data["fii_cash"] = val
                        fii_dii_data["fii_net_crores"] = val
        except Exception as e:
            logger.error(f"NSE FII/DII fetch error: {e}")

        # Optional NSDL FPI Derivatives Index Futures
        try:
            from curl_cffi import requests as creq
            resp_nsdl = creq.get("https://www.fpi.nsdl.co.in/web/Reports/Latest.aspx", impersonate="chrome", timeout=8)
            if resp_nsdl.status_code == 200:
                soup = BeautifulSoup(resp_nsdl.text, "html.parser")
                tables = soup.find_all("table")
                if len(tables) > 1:
                    for row in tables[1].find_all("tr"):
                        cols = [c.text.strip() for c in row.find_all(["th", "td"])]
                        if len(cols) >= 8 and "Index Futures" in cols:
                            try:
                                buy_amt = float(cols[3].replace(",", ""))
                                sell_amt = float(cols[5].replace(",", ""))
                                fii_dii_data["fii_index_futures"] = round(buy_amt - sell_amt, 2)
                            except Exception:
                                pass
        except Exception as e:
            logger.debug(f"NSDL FPI Derivatives fetch skipped: {e}")

        return fii_dii_data

    async def fetch_fii_dii_data(self) -> dict:
        return await asyncio.to_thread(self._fetch_nse_fii_dii_sync)

    async def poll_once(self):
        """Runs a single full refresh of Macros, GIFT Nifty, News, and FII/DII."""
        macro_data = await self.fetch_yahoo_data()
        missing_av = {k for k in ("BOND_10Y", "CRUDE") if macro_data.get(k) is None}
        if missing_av:
            av = await self.fetch_alphavantage_fallback(missing_keys=missing_av)
            for k, v in av.items():
                if not macro_data.get(k) and v is not None:
                    macro_data[k] = v

        gift = await self.fetch_upstox_gift_nifty()
        if gift and gift.get("price"):
            macro_data["GIFT_NIFTY"] = gift["price"]
            macro_data["GIFT_NIFTY_change"] = gift.get("change", 0.0)
            macro_data["GIFT_NIFTY_pct"] = gift.get("pct_change", 0.0)
            if gift.get("prev_close") is not None:
                macro_data["GIFT_NIFTY_prev"] = gift.get("prev_close")

        news_data = await self.fetch_news()
        # FII/DII institutional figures settle once EOD; throttle NSE/NSDL scraping to every 15 minutes
        if not self._cached_fii_dii or (time.time() - self._last_fii_fetch_ts) >= 900.0:
            fii_dii_data = await self.fetch_fii_dii_data()
            if fii_dii_data.get("fii_net_crores") is not None or not self._cached_fii_dii:
                self._cached_fii_dii = fii_dii_data
            self._last_fii_fetch_ts = time.time()
        else:
            fii_dii_data = self._cached_fii_dii

        full_macro_state = {
            "markets": macro_data,
            "news": news_data,
            "timestamp": time.time(),
            "source": "yahoo_moneycontrol_rss",
        }

        await redis_db.set_json("FII_DII_DATA", fii_dii_data)
        await redis_db.set_json("MACRO_STATE", full_macro_state)
        logger.info(
            f"Macro Updated: GIFT={macro_data.get('GIFT_NIFTY')}, DXY={macro_data.get('DXY')}, "
            f"Brent={macro_data.get('CRUDE')}, US10Y={macro_data.get('BOND_10Y')}, "
            f"FII={fii_dii_data.get('fii_net_crores')}"
        )

    async def run(self):
        """Polls on startup, every 2 minutes (08:30-15:45), and every 10 minutes off-hours."""
        from strategy_engine.state_builder import get_active_market_window_status

        self.is_running = True
        logger.info("Macro Data Node started (2-minute market / 10-minute off-hours polling).")

        while self.is_running:
            try:
                await self.poll_once()
            except Exception as e:
                logger.error(f"Macro Node Failure: {e}")

            is_active_win, secs_to_active = get_active_market_window_status()
            sleep_s = float(self.polling_interval) if is_active_win else min(600.0, max(10.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def stop(self):
        self.is_running = False
        logger.info("Macro Data Node stopped.")
