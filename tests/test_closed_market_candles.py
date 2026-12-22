"""Tests verifying closed-market/weekend ticks never inject flat synthetic candles."""

import datetime
import unittest

import pytz

from data_ingestion.live_market_poller import LiveMarketPoller
from data_ingestion.primary_node import PrimaryDataNode

IST = pytz.timezone("Asia/Kolkata")


class TestClosedMarketCandles(unittest.TestCase):
    def setUp(self) -> None:
        self.poller = LiveMarketPoller()

    def test_weekend_tick_does_not_create_flat_sunday_candle(self) -> None:
        fri_open = int(IST.localize(datetime.datetime(2026, 12, 18, 9, 15, 0)).timestamp())
        fri_close = int(IST.localize(datetime.datetime(2026, 12, 18, 15, 29, 0)).timestamp())
        fri_bars = [
            {"timestamp": fri_open, "time": "09:15", "open": 25700.0, "high": 25740.0, "low": 25690.0, "close": 25715.0, "volume": 1200},
            {"timestamp": fri_close, "time": "15:29", "open": 25725.0, "high": 25732.0, "low": 25720.0, "close": 25728.55, "volume": 2400},
        ]

        sun_ts = int(IST.localize(datetime.datetime(2026, 12, 20, 14, 33, 15)).timestamp())
        out = self.poller.merge_live_tick_into_1m_candles(
            fri_bars,
            {"ltp": 25728.55, "timestamp": sun_ts},
            today_iso="2026-12-20",
        )
        self.assertEqual(len(out), 2)
        self.assertEqual(out[-1]["timestamp"], fri_close)

    def test_filter_strips_polluted_weekend_bars_while_preserving_friday_session(self) -> None:
        fri_bar = {
            "timestamp": int(IST.localize(datetime.datetime(2026, 12, 18, 15, 29, 0)).timestamp()),
            "time": "15:29",
            "open": 25725.0,
            "high": 25732.0,
            "low": 25720.0,
            "close": 25728.55,
            "volume": 2400,
        }
        sun_bar = {
            "timestamp": int(IST.localize(datetime.datetime(2026, 12, 20, 15, 3, 0)).timestamp()),
            "time": "15:03",
            "open": 25728.55,
            "high": 25728.55,
            "low": 25728.55,
            "close": 25728.55,
            "volume": 0,
        }

        cleaned = self.poller.filter_trading_session_candles([fri_bar, sun_bar], intraday=True)
        self.assertEqual(len(cleaned), 1)
        self.assertEqual(cleaned[0]["timestamp"], fri_bar["timestamp"])

    def test_weekday_live_tick_still_merges_normally(self) -> None:
        tue_0915 = int(IST.localize(datetime.datetime(2026, 12, 15, 9, 15, 0)).timestamp())
        base = [{"timestamp": tue_0915, "time": "09:15", "open": 25950.0, "high": 25958.0, "low": 25945.0, "close": 25954.0, "volume": 0}]
        merged = self.poller.merge_live_tick_into_1m_candles(
            base,
            {"ltp": 25965.0, "timestamp": tue_0915 + 30},
            today_iso="2026-12-15",
        )
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0]["high"], 25965.0)
        self.assertEqual(merged[0]["close"], 25965.0)

    def test_stale_prior_minute_i1_never_mutates_closed_candle_with_new_minute_tick(self) -> None:
        t_0917 = int(IST.localize(datetime.datetime(2026, 12, 22, 9, 17, 0)).timestamp())
        t_0918 = t_0917 + 60
        closed_0917 = {"timestamp": t_0917, "time": "09:17", "open": 25573.0, "high": 25575.0, "low": 25533.0, "close": 25554.9, "volume": 26260}
        # Stale live_1m carrying 09:17 while tick timestamp & LTP are in 09:18 must advance cleanly to 09:18 without touching 09:17
        out = self.poller.merge_live_tick_into_1m_candles(
            [closed_0917],
            {
                "ltp": 25514.25,
                "timestamp": t_0918 + 40,
                "live_1m": {"timestamp": t_0917, "open": 25573.0, "high": 25575.0, "low": 25533.0, "close": 25554.9, "volume": 26260},
            },
            today_iso="2026-12-22",
        )
        self.assertEqual(len(out), 2)
        self.assertEqual(out[0]["low"], 25533.0)
        self.assertEqual(out[0]["close"], 25554.9)
        self.assertEqual(out[1]["timestamp"], t_0918)
        self.assertEqual(out[1]["open"], 25514.25)
        self.assertEqual(out[1]["close"], 25514.25)

    def test_extract_live_1m_ohlc_selects_latest_minute_and_rejects_stale_prior_bar(self) -> None:
        node = PrimaryDataNode()
        t_0917 = int(IST.localize(datetime.datetime(2026, 12, 22, 9, 17, 0)).timestamp())
        t_0918 = t_0917 + 60
        # Upstox V3 marketOHLC with prior completed 09:17 I1 first and active 09:18 I1 second -> must pick 09:18
        ohlc_dual = [
            {"interval": "1d", "open": 25562.0, "high": 25610.0, "low": 25513.85, "close": 25514.25, "ts": t_0917 * 1000},
            {"interval": "I1", "open": 25573.0, "high": 25575.0, "low": 25533.0, "close": 25554.9, "ts": t_0917 * 1000},
            {"interval": "I1", "open": 25554.9, "high": 25554.9, "low": 25513.85, "close": 25514.25, "ts": t_0918 * 1000},
        ]
        extracted = node._extract_live_1m_ohlc(ohlc_dual, 25514.25, t_0918 + 30)
        self.assertIsNotNone(extracted)
        self.assertEqual(extracted["timestamp"], t_0918)
        self.assertEqual(extracted["open"], 25554.9)

        # If Upstox only included prior-minute 09:17 I1 after 09:18 began, reject stale bar instead of overwriting 09:17
        ohlc_stale = [
            {"interval": "1d", "open": 25562.0, "high": 25610.0, "low": 25513.85, "close": 25514.25, "ts": t_0917 * 1000},
            {"interval": "I1", "open": 25573.0, "high": 25575.0, "low": 25533.0, "close": 25554.9, "ts": t_0917 * 1000},
        ]
        self.assertIsNone(node._extract_live_1m_ohlc(ohlc_stale, 25514.25, t_0918 + 5))


if __name__ == "__main__":
    unittest.main()
