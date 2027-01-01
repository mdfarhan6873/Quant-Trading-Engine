import datetime
import gc
import json
import os
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

import pytz

import data_ingestion.eod_summarizer as eod_mod
import strategy_engine.brain as brain_mod
import strategy_engine.episodic_memory as ep_mod
from data_ingestion.eod_summarizer import EODSummarizer
from strategy_engine.brain import StrategyBrain
from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG
from strategy_engine.llm_client import LLMClient
from strategy_engine.quant_alpha import evaluate_quant_alpha

IST = pytz.timezone("Asia/Kolkata")


def _sample_state(orb_state="BELOW_ORB_LOW", gamma_reg="SHORT_GAMMA_ACCELERATOR", setup="TREND_PULLBACK_TO_VALUE"):
    return {
        "market_date": "2026-12-30",
        "market_time": "12:15:00",
        "session_context": {
            "is_market_open": True,
            "new_entries_allowed": True,
            "market_session": "MIDDAY_CONSOLIDATION",
            "market_time": "12:15:00",
            "minutes_since_open": 180,
        },
        "expiry_context": {"dte_nifty": 5.2, "is_nifty_expiry_day": False},
        "prev_ohlc": {"NIFTY50": {"pdh": 25428.95, "pdl": 25141.80, "pivot": 25281.8}},
        "multi_day_memory": {"anchors": {"nifty_3d_high": 25526.0, "nifty_3d_low": 25141.80, "nifty_5d_vwap": 25310.1}},
        "orderflow": {"delta_nifty_cvd_1m": -12000, "delta_nifty_cvd_3m": -32000, "NIFTY_CVD": -250000, "NIFTY_PCR": 0.72, "AD_RATIO": 0.55},
        "options_data": {"NIFTY_GEX": -60e9 if "SHORT" in gamma_reg else 80e9, "NIFTY_MAXPAIN": 25300.0, "NIFTY_CE_OI_SHIFT_5M": 900_000, "NIFTY_PE_OI_SHIFT_5M": -400_000, "NIFTY_CE_OI_SHIFT_15M": 2_400_000, "NIFTY_PE_OI_SHIFT_15M": -1_100_000, "chain": {"NIFTY": {}}},
        "quant_intel": {"gamma_regime": gamma_reg, "oi_flow_bias": "BEARISH_CALL_WRITING", "oi_unwind_signal": "NONE"},
        "quant_signal": {"playbook": setup, "recommended_action": "ENTER_PUT"},
        "indices": {
            "NIFTY50": {
                "ltp": 25225.0,
                "spot_eq_vwap": 25380.0,
                "vwap": 25380.0,
                "high": 25496.3,
                "low": 25215.0,
                "short_term": {
                    "spot": 25225.0,
                    "momentum_5m_pts": -26.0,
                    "momentum_15m_pts": -38.0,
                    "ema9_5m": 25245.0,
                    "ema21_5m": 25275.0,
                    "ema9_dist_pts": -20.0,
                    "ema21_dist_pts": -50.0,
                    "dist_from_ema9_atr": -0.95,
                    "ema_cross_5m": "BEARISH",
                    "atr_5m_pts": 22.0,
                    "adx14_5m": 38.0,
                    "rsi14_5m": 29.0,
                    "market_structure": "LH_LL_DOWNTREND",
                    "orb_high": 25468.4,
                    "orb_low": 25284.8,
                    "or_width_pts": 183.6,
                    "orb_state": orb_state,
                    "day_high": 25496.3,
                    "day_low": 25215.0,
                    "drop_from_day_high_pts": 271.3,
                    "bounce_from_day_low_pts": 10.0,
                    "runway_to_vwap_pts": 155.0,
                    "pullback_curl_signal": "BEARISH_PULLBACK_CURL",
                    "late_put_chase": False,
                    "bars_5m_count": 30,
                },
            },
            "INDIAVIX": {"ltp": 13.4, "pct_change": 1.2},
        },
        "macro_embargo": {"embargo_active": False},
    }


class TestEpisodicBanditAndAutopsy(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.tmp_db = os.path.join(self.tmpdir.name, "test_records.db")
        self.patchers = [
            patch.object(ep_mod, "DB_PATH", self.tmp_db),
            patch.object(eod_mod, "DB_PATH", self.tmp_db),
        ]
        for p in self.patchers:
            p.start()

        conn = sqlite3.connect(self.tmp_db)
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trade_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT, symbol TEXT, action TEXT, qty INTEGER,
                price REAL, confidence INTEGER, reason TEXT, pnl REAL, mode TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date TEXT UNIQUE, regime TEXT, nifty_open REAL, nifty_high REAL,
                nifty_low REAL, nifty_close REAL, banknifty_close REAL,
                banknifty_high REAL, banknifty_low REAL, fii_net_crores REAL,
                dii_net_crores REAL, fii_index_futures_long_pct REAL,
                nifty_call_wall INTEGER, nifty_put_wall INTEGER,
                oi_insight TEXT, session_lesson TEXT
            )
            """
        )
        conn.commit()
        conn.close()

    def tearDown(self):
        for p in reversed(self.patchers):
            p.stop()
        gc.collect()
        self.tmpdir.cleanup()

    def test_cluster_bandit_sample_floors_and_bounded_quant_alpha_nudges(self):
        rag = QuantEpisodicMemoryRAG()
        st_bad = _sample_state(orb_state="INSIDE_ORB", gamma_reg="LONG_GAMMA_PIN", setup="FAILED_AUCTION_REVERSAL")
        st_good = _sample_state(orb_state="BELOW_ORB_LOW", gamma_reg="SHORT_GAMMA_ACCELERATOR", setup="TREND_PULLBACK_TO_VALUE")

        # Insert 4 bad trades (<5): must NOT appear in significant_clusters nor trigger Bandit adjustment
        for _ in range(4):
            rag.record_episode_outcome(
                st_bad, "ENTER_PUT", -1600.0, "SL Hit", symbol="OPT:NIFTY:25400PE", setup_tag="FAILED_AUCTION_REVERSAL"
            )
        stats_4 = rag.compute_cluster_bandit_stats()
        self.assertEqual(stats_4["significant_clusters"], [])
        adj_4, _ = rag.get_bandit_confidence_adjustment(st_bad, "FAILED_AUCTION_REVERSAL", "ENTER_PUT", stats_4["by_cluster"])
        self.assertEqual(adj_4, 0)

        # Add 2 more bad trades (total 6 -> visible in significant_clusters >=5, still 0 bandit nudge <8)
        for _ in range(2):
            rag.record_episode_outcome(
                st_bad, "ENTER_PUT", -1400.0, "SL Hit", symbol="OPT:NIFTY:25400PE", setup_tag="FAILED_AUCTION_REVERSAL"
            )
        stats_6 = rag.compute_cluster_bandit_stats()
        self.assertGreaterEqual(len(stats_6["significant_clusters"]), 1)
        adj_6, _ = rag.get_bandit_confidence_adjustment(st_bad, "FAILED_AUCTION_REVERSAL", "ENTER_PUT", stats_6["by_cluster"])
        self.assertEqual(adj_6, 0)

        # Add 3 more bad trades (total 9 >= 8, low PF & WR) -> capped -4 adjustment
        for _ in range(3):
            rag.record_episode_outcome(
                st_bad, "ENTER_PUT", -1500.0, "SL Hit", symbol="OPT:NIFTY:25400PE", setup_tag="FAILED_AUCTION_REVERSAL"
            )
        # Add 12 winning TREND_PULLBACK_TO_VALUE trades -> +3 bounded boost inside QuantAlpha
        for _ in range(12):
            rag.record_episode_outcome(
                st_good, "ENTER_PUT", +2200.0, "Profit Lock", symbol="OPT:NIFTY:25350PE", setup_tag="TREND_PULLBACK_TO_VALUE"
            )

        stats_full = rag.compute_cluster_bandit_stats()
        adj_bad, _ = rag.get_bandit_confidence_adjustment(st_bad, "FAILED_AUCTION_REVERSAL", "ENTER_PUT", stats_full["by_cluster"])
        self.assertEqual(adj_bad, -4)
        adj_good, tag_good = rag.get_bandit_confidence_adjustment(st_good, "TREND_PULLBACK_TO_VALUE", "ENTER_PUT", stats_full["by_cluster"])
        self.assertEqual(adj_good, +3)
        self.assertIn("BANDIT(", tag_good)

        # Verify evaluate_quant_alpha applies the bounded boost smoothly and only when _cluster_bandit_map is injected
        st_no_bandit = _sample_state()
        res_base = evaluate_quant_alpha(st_no_bandit, "NIFTY50")
        st_with_bandit = _sample_state()
        st_with_bandit["_cluster_bandit_map"] = stats_full["by_cluster"]
        res_boost = evaluate_quant_alpha(st_with_bandit, "NIFTY50")
        self.assertEqual(res_boost["recommended_action"], "ENTER_PUT")
        self.assertGreaterEqual(res_boost["signal_confidence"], res_base["signal_confidence"])
        self.assertLessEqual(res_boost["signal_confidence"], 97)
        self.assertTrue(any(ev.startswith("BANDIT(") for ev in res_boost["evidence"]))

    def test_good_entry_market_flip_quarantined_from_distilled_mistakes(self):
        rag = QuantEpisodicMemoryRAG()
        st = _sample_state()
        rag.record_episode_outcome(
            st,
            "ENTER_PUT",
            -1200.0,
            "Valid trend entry stopped on unexpected flip",
            symbol="OPT:NIFTY:25350PE",
            setup_tag="TREND_PULLBACK_TO_VALUE",
            mistake_category="GOOD_ENTRY_MARKET_FLIP",
            root_cause_tag="NORMAL_VARIANCE_FLIP",
            autopsy_done=1,
        )
        rag.record_episode_outcome(
            st,
            "ENTER_CALL",
            -1800.0,
            "Entered directly under intact PDH wall",
            symbol="OPT:NIFTY:25450CE",
            setup_tag="FAILED_AUCTION_REVERSAL",
            mistake_category="PROCESS_MISTAKE",
            root_cause_tag="RESISTANCE_HEADWIND",
            autopsy_done=1,
        )
        stats = rag.compute_cluster_bandit_stats()
        tags = {m["root_cause_tag"] for m in stats["distilled_mistakes"]}
        self.assertIn("RESISTANCE_HEADWIND", tags)
        self.assertNotIn("NORMAL_VARIANCE_FLIP", tags)
        self.assertEqual(stats["autopsy_summary"]["valid_flips"], 1)
        self.assertEqual(stats["autopsy_summary"]["process_mistakes"], 1)

        search_res = rag.search_similar_regimes(st, top_k=4)
        flip_matches = [r for r in search_res["regimes"] if "Process-Valid Flip" in str(r.get("quant_directive") or "")]
        if flip_matches:
            self.assertTrue(flip_matches[0]["advisory_only"])

    async def test_eod_autopsy_deterministic_and_llm_plus_missed_moves(self):
        rag = QuantEpisodicMemoryRAG()
        d_str = "2026-12-30"
        base_dt = IST.localize(datetime.datetime(2026, 12, 30, 9, 15, 0))
        bars = []
        for i in range(180):
            ts = int((base_dt + datetime.timedelta(minutes=i)).timestamp())
            # Normal chop until minute 40 (09:55), then -105pt trend move between 09:55 and 10:20 while flat
            if i < 40:
                px = 25450.0
            elif i <= 65:
                px = 25450.0 - (i - 40) * 4.2
            else:
                px = 25345.0 - (i - 65) * 0.3
            bars.append({"timestamp": ts, "open": px + 1.0, "high": px + 3.0, "low": px - 3.0, "close": px})

        # Insert 1 closed timing-leak losing trade at 11:20 -> 11:45 (with high MFE=22pt before loss)
        conn = sqlite3.connect(self.tmp_db)
        t_buy = (base_dt + datetime.timedelta(minutes=125)).isoformat()
        t_sell = (base_dt + datetime.timedelta(minutes=150)).isoformat()
        conn.execute(
            "INSERT INTO daily_sessions (date, regime, nifty_open, nifty_high, nifty_low, nifty_close) VALUES (?, ?, 25450, 25460, 25300, 25310)",
            (d_str, "LIQUIDATION_TREND_BEARISH"),
        )
        conn.execute(
            "INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode) VALUES (?, ?, 'BUY', 65, 160.0, 96, '[FAST-TRACK TREND_PULLBACK_TO_VALUE]', 0.0, 'PAPER')",
            (t_buy, "OPT:NIFTY:25400PE"),
        )
        conn.execute(
            "INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode) VALUES (?, ?, 'SELL', 65, 145.0, 100, 'Hard Protective SL Hit', -975.0, 'PAPER')",
            (t_sell, "OPT:NIFTY:25400PE"),
        )
        st_ep = _sample_state()
        conn.commit()
        conn.close()

        with patch.object(ep_mod.datetime, "datetime") as mock_dt:
            mock_dt.now.return_value = base_dt + datetime.timedelta(minutes=150)
            mock_dt.fromisoformat = datetime.datetime.fromisoformat
            rag.record_episode_outcome(
                st_ep, "ENTER_PUT", -1095.0, "Hard Protective SL Hit",
                symbol="OPT:NIFTY:25400PE", setup_tag="TREND_PULLBACK_TO_VALUE",
                hold_seconds=1500.0, entry_price=160.0, exit_price=145.0, mfe_pts=22.0, mae_pts=15.0,
            )

        dec_hist = {
            "DECISION:HISTORY:DEC_20261230_095500_AAA": {"reason": "[RESPECT-LLM VETO of SQUEEZE_WRITER_UNWIND] RANGE_TOO_WIDE"}
        }
        res_det = await EODSummarizer().run_post_market_autopsy(
            llm_client=None, target_date=d_str, today_bars=bars, decision_history=dec_hist
        )
        self.assertEqual(res_det["trades_audited"], 1)
        self.assertGreaterEqual(res_det["missed_opportunities"], 1)
        self.assertFalse(res_det["llm_enriched"])

        conn = sqlite3.connect(self.tmp_db)
        mcat, rtag, adone = conn.execute("SELECT mistake_category, root_cause_tag, autopsy_done FROM historical_episodes WHERE regime_id LIKE 'LIVE_TRADE_%'").fetchone()
        mo_rows = conn.execute("SELECT direction, move_pts, block_reason FROM missed_opportunities WHERE trade_date=?", (d_str,)).fetchall()
        conn.close()
        self.assertEqual(mcat, "EXIT_TIMING_LEAK")
        self.assertEqual(rtag, "PROFIT_LEFT_UNLOCKED")
        self.assertEqual(adone, 1)
        self.assertEqual(mo_rows[0][0], "PUT")
        self.assertEqual(mo_rows[0][2], "RESPECT_LLM_VETO")

        # Now run LLM-assisted autopsy via mocked LLMClient.generate_structured_json
        client = LLMClient()
        c_tmp = sqlite3.connect(self.tmp_db)
        ep_id = c_tmp.execute("SELECT id FROM historical_episodes WHERE regime_id LIKE 'LIVE_TRADE_%'").fetchone()[0]
        c_tmp.close()
        fake_cloud = {
            "trades": [{"episode_id": ep_id, "mistake_category": "EXIT_TIMING_LEAK", "root_cause_tag": "EARLY_BE_MISSING", "lesson_learned": "Lock partial gains after +22pt expansion."}],
            "daily_session_lesson": "Avoid vetoing squeeze unwinds below ORB; lock +20pt gains cleanly.",
        }
        with patch.object(client, "_fetch_raw_cloud_decisions", AsyncMock(return_value=[fake_cloud])), patch.object(client, "publish_status", AsyncMock()):
            res_llm = await EODSummarizer().run_post_market_autopsy(
                llm_client=client, target_date=d_str, today_bars=bars, decision_history=dec_hist
            )
        self.assertTrue(res_llm["llm_enriched"])
        self.assertIn("Avoid vetoing squeeze unwinds", res_llm["daily_session_lesson"])
        c_chk = sqlite3.connect(self.tmp_db)
        ds_les = c_chk.execute("SELECT session_lesson FROM daily_sessions WHERE date=?", (d_str,)).fetchone()[0]
        c_chk.close()
        self.assertIn("Avoid vetoing squeeze unwinds", ds_les)
        await client.shutdown()

    async def test_brain_retries_eod_llm_autopsy_when_initial_1542_falls_back(self):
        fake_store = {}

        class _FakeRawRedis:
            async def get(self, k):
                return fake_store.get(k)

            async def set(self, k, v, ex=None):
                fake_store[k] = v

            async def delete(self, k):
                fake_store.pop(k, None)

        class _FakeRedisDB:
            redis = _FakeRawRedis()

            async def get_json(self, k):
                raw = fake_store.get(k)
                return json.loads(raw) if isinstance(raw, str) else raw

            async def set_json(self, k, v, expire=None):
                fake_store[k] = json.dumps(v)

        brain = StrategyBrain.__new__(StrategyBrain)
        brain.llm_client = LLMClient()
        brain.llm_client.xkiro_key = "sk-xt-test"

        d_str = "2027-01-01"
        now_ist = IST.localize(datetime.datetime(2027, 1, 1, 15, 42, 5))
        s_ctx = {"is_weekend": False, "is_holiday": False}
        state = {"market_date": d_str}

        snap_mock = AsyncMock(
            return_value={
                "status": "SUCCESS",
                "date": d_str,
                "autopsy": {"trades_audited": 3, "missed_opportunities": 1, "llm_enriched": False},
            }
        )
        retry_mock = AsyncMock(
            side_effect=[
                {"trades_audited": 3, "missed_opportunities": 1, "llm_enriched": False},
                {"trades_audited": 3, "missed_opportunities": 1, "llm_enriched": True},
            ]
        )

        class _MockEOD:
            generate_and_save_eod_snapshot = snap_mock
            run_post_market_autopsy = retry_mock

        t_now = {"t": 1000.0}
        try:
            with (
                patch.object(brain_mod, "redis_db", _FakeRedisDB()),
                patch.object(eod_mod, "EODSummarizer", return_value=_MockEOD()),
                patch.object(brain_mod.time, "time", side_effect=lambda: t_now["t"]),
            ):
                # 1) Initial 15:42 pass falls back deterministically -> schedules retry key
                await brain._maybe_run_or_retry_eod_autopsy(now_ist, s_ctx, state, d_str)
                self.assertEqual(snap_mock.call_count, 1)
                self.assertEqual(fake_store.get(f"EOD_RAN:{d_str}"), "1")
                self.assertIn(f"EOD_AUTOPSY_LLM_RETRY:{d_str}", fake_store)

                # 2) Inside 180s cooldown -> does NOT hammer LLM retry yet
                t_now["t"] = 1090.0
                await brain._maybe_run_or_retry_eod_autopsy(now_ist, s_ctx, state, d_str)
                self.assertEqual(retry_mock.call_count, 0)

                # 3) After 180s cooldown -> retry #1 runs, fails cleanly (attempts -> 2)
                t_now["t"] = 1200.0
                await brain._maybe_run_or_retry_eod_autopsy(now_ist, s_ctx, state, d_str)
                self.assertEqual(retry_mock.call_count, 1)
                self.assertEqual(json.loads(fake_store[f"EOD_AUTOPSY_LLM_RETRY:{d_str}"])["attempts"], 2)

                # 4) After another 180s -> retry #2 succeeds (llm_enriched=True) -> clears retry key!
                t_now["t"] = 1400.0
                await brain._maybe_run_or_retry_eod_autopsy(now_ist, s_ctx, state, d_str)
                self.assertEqual(retry_mock.call_count, 2)
                self.assertNotIn(f"EOD_AUTOPSY_LLM_RETRY:{d_str}", fake_store)
        finally:
            await brain.llm_client.shutdown()

    def test_eod_missed_move_midleg_timeout_and_clean_pdh_breakout_classification(self):
        # 1) Mid-leg Fast-Track AWAITING_LLM_CONFIRMATION (8m after swing start, inside 25m leg) -> LLM_TIMEOUT_HELD
        d_str = "2027-01-01"
        base_dt = IST.localize(datetime.datetime(2027, 1, 1, 13, 0, 0))
        bars = []
        for i in range(60):
            ts = int((base_dt + datetime.timedelta(minutes=i)).timestamp())
            if i < 27:
                px = 25333.0
            elif i <= 52:
                px = 25333.0 - (i - 27) * 4.4
            else:
                px = 25223.0
            bars.append({"timestamp": ts, "open": px + 1.0, "high": px + 2.0, "low": px - 2.0, "close": px})

        t_1327 = int(IST.localize(datetime.datetime(2027, 1, 1, 13, 27, 0)).timestamp())
        t_1335 = int(IST.localize(datetime.datetime(2027, 1, 1, 13, 35, 22)).timestamp())
        snaps = [
            (t_1327, "13:27", "OBSERVE structure intact"),
            (t_1335, "13:35", "[FAST-TRACK HELD: Awaiting LLM confirmation — timeout/unavailable] ENTER_PUT OPT:NIFTY:25350PE"),
        ]
        missed = EODSummarizer._scan_missed_opportunities(bars, [], snaps, d_str, IST)
        self.assertGreaterEqual(len(missed), 1)
        self.assertEqual(missed[0]["direction"], "PUT")
        self.assertEqual(missed[0]["block_reason"], "LLM_TIMEOUT_HELD")

        # 2) Valid breakout mentioning "Spot broke PDH ... runway 177.8pt ... call-wall 25500" must NOT misclassify as RESISTANCE_HEADWIND
        cat, cause, _ = EODSummarizer._classify_trade_deterministic(
            trade_dir="CALL",
            net_pnl=-1252.95,
            hold_seconds=3200.0,
            mfe_pts=2.7,
            mae_pts=27.2,
            spot_fav_30m=21.0,
            spot_adv_30m=18.0,
            entry_reason="Spot broke PDH 25309.9 (3D_HIGH runway 177.8pt >24pt min); pre-call-wall 25500",
            exit_reason="Structural Theta Bleed Exit",
            setup_tag="TREND_PULLBACK_TO_VALUE",
        )
        self.assertEqual(cat, "GOOD_ENTRY_MARKET_FLIP")
        self.assertEqual(cause, "NORMAL_VARIANCE_FLIP")

    async def test_eod_loads_afternoon_decision_history_beyond_250_keys(self):
        d_str = "2027-01-01"
        store = {}
        start_dt = IST.localize(datetime.datetime(2027, 1, 1, 9, 15, 0))
        # Generate 280 morning snapshots so any [:250] slice would chop off afternoon 13:35!
        for idx in range(280):
            dt_i = start_dt + datetime.timedelta(seconds=idx * 45)
            key = f"DECISION:HISTORY:DEC_20270101_{dt_i.strftime('%H%M%S')}_{idx:04X}"
            store[key] = json.dumps({"action": "OBSERVE", "reason": "Morning observation"})
        # Exact Jan 1 sequence: 13:32:50 had opposite-side late_call_chase=true, 13:35:22 had space-separated Awaiting LLM confirmation
        store["DECISION:HISTORY:DEC_20270101_133250_4133"] = json.dumps({
            "action": "OBSERVE",
            "reason": "Spot 25316, BEARISH_ENGULFING, late_call_chase=true",
        })
        store["DECISION:HISTORY:DEC_20270101_133522_7219"] = json.dumps({
            "action": "OBSERVE",
            "reason": "[FAST-TRACK HELD: Awaiting LLM confirmation — timeout/unavailable] ENTER_PUT OPT:NIFTY:25350PE",
        })

        bars = []
        bar_dt = IST.localize(datetime.datetime(2027, 1, 1, 13, 0, 0))
        for i in range(60):
            ts = int((bar_dt + datetime.timedelta(minutes=i)).timestamp())
            px = 25333.0 if i < 27 else (25333.0 - (i - 27) * 4.4 if i <= 52 else 25223.0)
            bars.append({"timestamp": ts, "open": px + 1.0, "high": px + 2.0, "low": px - 2.0, "close": px})

        class _FakeR:
            async def keys(self, pattern):
                return [k for k in store if k.startswith("DECISION:HISTORY:DEC_20270101_")]

            async def mget(self, ks):
                return [store.get(k) for k in ks]

        class _FakeRDB:
            is_connected = True
            redis = _FakeR()

            async def get_json(self, k):
                return json.loads(store[k]) if k in store else None

            async def set_json(self, k, v, expire=None):
                store[k] = json.dumps(v)

        with patch.object(eod_mod, "redis_db", _FakeRDB()):
            res = await EODSummarizer().run_post_market_autopsy(
                llm_client=None, target_date=d_str, today_bars=bars, decision_history=None
            )
        self.assertEqual(res["missed_opportunities"], 1)
        conn = sqlite3.connect(self.tmp_db)
        row = conn.execute("SELECT block_reason FROM missed_opportunities WHERE trade_date=?", (d_str,)).fetchone()
        conn.close()
        self.assertIsNotNone(row)
        self.assertEqual(row[0], "LLM_TIMEOUT_HELD")

    async def test_llm_client_generate_structured_json_bypasses_contract1(self):
        client = LLMClient()
        raw_payload = {"trades": [{"episode_id": 9, "mistake_category": "GOOD_ENTRY_MARKET_FLIP"}], "daily_session_lesson": "Clean stop."}
        with patch.object(client, "_fetch_raw_cloud_decisions", AsyncMock(return_value=[raw_payload])), patch.object(client, "publish_status", AsyncMock()):
            out = await client.generate_structured_json("sys", "user", max_total_wait_s=20.0)
        self.assertEqual(out["daily_session_lesson"], "Clean stop.")
        self.assertEqual(out["trades"][0]["episode_id"], 9)
        await client.shutdown()

    def test_legacy_epoch_isolated_from_on_policy_bandit_nudges(self):
        rag = QuantEpisodicMemoryRAG()
        st = _sample_state()
        for _ in range(10):
            rag.record_episode_outcome(
                st,
                "ENTER_PUT",
                -1500.0,
                "Legacy pre-fix SL hit",
                symbol="OPT:NIFTY:25350PE",
                setup_tag="TREND_PULLBACK_TO_VALUE",
                policy_epoch="LEGACY",
            )
        stats = rag.compute_cluster_bandit_stats()
        adj, _ = rag.get_bandit_confidence_adjustment(st, "TREND_PULLBACK_TO_VALUE", "ENTER_PUT", stats["by_cluster"])
        self.assertEqual(adj, 0)
        self.assertGreaterEqual(len(stats["significant_clusters"]), 1)
        self.assertEqual(stats["significant_clusters"][0]["on_policy_n"], 0)


if __name__ == "__main__":
    unittest.main()
