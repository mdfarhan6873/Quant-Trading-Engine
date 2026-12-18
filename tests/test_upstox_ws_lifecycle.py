import datetime
import types
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import pytz

import data_ingestion.primary_node as primary_mod
from data_ingestion.primary_node import PrimaryDataNode, _ManagedMarketDataStreamerV3


class TestUpstoxWsLifecycle(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.node = PrimaryDataNode()
        self.node.is_running = True

    def test_classify_ws_error_buckets(self):
        self.assertEqual(
            self.node._classify_ws_error("Handshake status 403 Forbidden -+-+- {'transfer-encoding': 'chunked'}"),
            "FORBIDDEN_403",
        )
        self.assertEqual(self.node._classify_ws_error("HTTP 429 UDAPI10005 Too Many Requests"), "RATE_LIMIT_429")
        self.assertEqual(
            self.node._classify_ws_error("Handshake status 503 Service Unavailable - Server is under scheduled maintenance."),
            "MAINTENANCE_503",
        )
        self.assertEqual(self.node._classify_ws_error("502 Bad Gateway"), "MAINTENANCE_503")
        self.assertEqual(self.node._classify_ws_error("401 Unauthorized UDAPI100050"), "AUTH_401")
        self.assertEqual(self.node._classify_ws_error("UDAPI100058 segments inactive"), "SEGMENT_BLOCKED")
        self.assertEqual(self.node._classify_ws_error("Connection to remote host was lost."), "TRANSIENT_DROP")

    def test_compute_reconnect_delay_schedules(self):
        ist = pytz.timezone("Asia/Kolkata")
        midday = ist.localize(datetime.datetime(2026, 12, 17, 11, 30, 0))
        maint = ist.localize(datetime.datetime(2026, 12, 17, 5, 0, 5))

        # Active market (08:30-15:45 IST) 403 cooldown escalates gently: 120 -> 300 -> 600 -> 900 -> 1800
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 1, 1, True, 0.0, midday),
            120.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 2, 2, True, 0.0, midday),
            300.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 3, 3, True, 0.0, midday),
            600.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 4, 4, True, 0.0, midday),
            900.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 5, 5, True, 0.0, midday),
            1800.0,
        )
        # Off-hours (before 08:30 AM or after 15:45 IST / weekends / holidays): wait until next 08:30 AM IST
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("FORBIDDEN_403", 1, 1, False, 52200.0, midday),
            52200.0,
        )

        # Transient drops always enforce >= 5s grace window so Upstox closes dropped slot
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("TRANSIENT_DROP", 1, 0, True, 0.0, midday),
            5.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("TRANSIENT_DROP", 2, 0, True, 0.0, midday),
            10.0,
        )

        # 503 Maintenance off-hours waits until 08:30 AM (>= 330s); during active window waits >= 330s
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("MAINTENANCE_503", 1, 0, False, 12600.0, maint),
            12600.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("MAINTENANCE_503", 1, 0, True, 0.0, maint),
            330.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("AUTH_401", 1, 0, True, 0.0, midday),
            300.0,
        )
        self.assertEqual(
            PrimaryDataNode._compute_reconnect_delay_s("SEGMENT_BLOCKED", 1, 0, True, 0.0, midday),
            600.0,
        )

    def test_managed_streamer_disables_sdk_auto_reconnect(self):
        streamer = _ManagedMarketDataStreamerV3(
            api_client=self.node.api_client,
            instrumentKeys=["NSE_INDEX|Nifty 50"],
            mode="full",
            authorized_url="wss://wsfeeder-api.upstox.com/feeds?requestId=1&code=2",
        )
        self.assertFalse(streamer.enable_auto_reconnect)
        self.assertEqual(streamer.retry_count, 0)

    def test_single_connection_teardown_and_generation_isolation(self):
        created = []

        class FakeStreamer:
            def __init__(self, *args, **kwargs):
                self.enable_auto_reconnect = True
                self.listeners = {}
                self.closed = False
                self.connected = False
                created.append(self)

            def auto_reconnect(self, enabled, interval=1, retry_count=5):
                self.enable_auto_reconnect = enabled

            def on(self, ev, cb):
                self.listeners.setdefault(ev, []).append(cb)

            def connect(self):
                self.connected = True

            def force_close(self, join_timeout=1.0):
                self.closed = True
                self.enable_auto_reconnect = False
                self.listeners = {}

        with patch.object(primary_mod, "_ManagedMarketDataStreamerV3", FakeStreamer):
            self.node.start_streamer_thread(["NSE_INDEX|Nifty 50"], authorized_url="wss://example.com/1")
            first = created[0]
            gen1 = self.node._connection_gen

            # Start a second connection; the first must be force-closed and retired
            self.node.start_streamer_thread(["NSE_INDEX|Nifty 50"], authorized_url="wss://example.com/2")
            second = created[1]
            gen2 = self.node._connection_gen

        self.assertTrue(first.closed)
        self.assertFalse(first.enable_auto_reconnect)
        self.assertFalse(second.closed)
        self.assertFalse(second.enable_auto_reconnect)
        self.assertNotEqual(gen1, gen2)

        # Open gen2, then verify stale gen1 close/error callbacks are completely ignored
        with patch.object(self.node, "_schedule_status_sync"):
            self.node.on_open(gen_id=gen2)
            self.assertTrue(self.node.is_connected)
            self.node.on_error("Handshake status 403 Forbidden", gen_id=gen1)
            self.node.on_close(None, None, gen_id=gen1)
            self.assertTrue(self.node.is_connected)
            self.assertEqual(self.node.ws_error, "")

    async def test_authorize_ws_url_handles_success_401_and_403(self):
        class FakeResp:
            def __init__(self, status_code, payload=None, text=""):
                self.status_code = status_code
                self._payload = payload
                self.content = b"{}" if payload is not None else b""
                self.text = text

            def json(self):
                return self._payload

        fake_client = MagicMock()
        fake_client.__aenter__ = AsyncMock(return_value=fake_client)
        fake_client.__aexit__ = AsyncMock(return_value=False)

        fake_client.get = AsyncMock(
            return_value=FakeResp(
                200, {"status": "success", "data": {"authorized_redirect_uri": "wss://wsfeeder-api.upstox.com/ok?code=1"}}
            )
        )
        with patch.object(primary_mod.httpx, "AsyncClient", return_value=fake_client):
            kind, uri, err = await self.node._authorize_ws_url("tok")
        self.assertEqual((kind, uri, err), ("OK", "wss://wsfeeder-api.upstox.com/ok?code=1", ""))

        fake_client.get = AsyncMock(
            return_value=FakeResp(401, {"status": "error", "errors": [{"errorCode": "UDAPI100050", "message": "Invalid token"}]})
        )
        with patch.object(primary_mod.httpx, "AsyncClient", return_value=fake_client):
            kind, uri, err = await self.node._authorize_ws_url("tok")
        self.assertEqual(kind, "AUTH_401")
        self.assertEqual(uri, "")
        self.assertIn("UDAPI100050", err)

        fake_client.get = AsyncMock(return_value=FakeResp(403, None, text="Forbidden"))
        with patch.object(primary_mod.httpx, "AsyncClient", return_value=fake_client):
            kind, uri, err = await self.node._authorize_ws_url("tok")
        self.assertEqual(kind, "FORBIDDEN_403")

    async def test_connect_ws_once_403_sets_backoff_and_honest_redis_status(self):
        saved = {}

        async def fake_set_json(key, val, expire=None):
            saved[key] = val

        with (
            patch.object(primary_mod.redis_db, "set_json", side_effect=fake_set_json),
            patch.object(
                self.node,
                "_authorize_ws_url",
                new=AsyncMock(return_value=("FORBIDDEN_403", "", "Authorize HTTP 403")),
            ),
            patch.object(self.node, "start_streamer_thread") as mock_start,
            patch(
                "strategy_engine.state_builder.get_active_market_window_status",
                return_value=(True, 0.0),
            ),
        ):
            self.node.rest_valid = True
            await self.node._connect_ws_once(["NSE_INDEX|Nifty 50", "NSE_INDEX|Nifty Bank"])

        mock_start.assert_not_called()
        self.assertFalse(self.node.is_connected)
        self.assertFalse(self.node._connect_in_progress)
        self.assertEqual(self.node._consecutive_403, 1)
        st = saved.get("SYSTEM:UPSTOX_STATUS")
        self.assertIsNotNone(st)
        self.assertFalse(st["connected"])
        self.assertTrue(st["token_valid"])
        self.assertEqual(st["failure_kind"], "FORBIDDEN_403")
        self.assertGreaterEqual(st["retry_in_s"], 55.0)
        self.assertEqual(st["instruments"], 2)

    async def test_open_tick_resets_backoff_and_stop_tears_down_cleanly(self):
        saved = {}

        async def fake_set_json(key, val, expire=None):
            saved[key] = val

        mock_streamer = MagicMock()
        mock_streamer.force_close = MagicMock()
        self.node.streamer = mock_streamer
        self.node.loop = types.SimpleNamespace(is_running=lambda: False)

        with patch("strategy_engine.state_builder.get_active_market_window_status", return_value=(True, 0.0)):
            gen = self.node._connection_gen
            self.node.on_error("Handshake status 403 Forbidden", gen_id=gen)
            self.node.on_close(None, None, gen_id=gen)
            self.assertEqual(self.node._consecutive_403, 1)

            self.node.on_open(gen_id=gen)
            self.assertTrue(self.node.is_connected)
            self.assertEqual(self.node.ws_error, "")

            # First real tick resets failure streaks
            self.node.on_market_data({"feeds": {}}, gen_id=gen)
            self.assertEqual(self.node._consecutive_403, 0)
            self.assertEqual(self.node._consecutive_ws_failures, 0)

        with patch.object(primary_mod.redis_db, "set_json", side_effect=fake_set_json):
            await self.node.stop()

        mock_streamer.force_close.assert_called_once()
        self.assertFalse(self.node.is_running)
        self.assertFalse(self.node.is_connected)
        self.assertFalse(saved["SYSTEM:UPSTOX_STATUS"]["connected"])

    async def test_offhours_gate_blocks_ws_before_0830_and_after_market_hours(self):
        saved = {}

        async def fake_set_json(key, val, expire=None):
            saved[key] = val

        with (
            patch.object(primary_mod.redis_db, "set_json", side_effect=fake_set_json),
            patch.object(self.node, "_authorize_ws_url", new=AsyncMock()) as mock_auth,
            patch.object(self.node, "start_streamer_thread") as mock_start,
            patch(
                "strategy_engine.state_builder.get_active_market_window_status",
                return_value=(False, 51300.0),
            ),
        ):
            self.node.rest_valid = True
            self.node.token_valid = True
            await self.node._connect_ws_once(["NSE_INDEX|Nifty 50"])

        mock_auth.assert_not_awaited()
        mock_start.assert_not_called()
        self.assertFalse(self.node.is_connected)
        st = saved.get("SYSTEM:UPSTOX_STATUS")
        self.assertIsNotNone(st)
        self.assertEqual(st["failure_kind"], "OFF_HOURS_STANDBY")
        self.assertEqual(st["fallback_feed"], "UPSTOX_REST + GROWW + NSE")
        self.assertGreaterEqual(st["retry_in_s"], 51000.0)
        self.assertNotIn("SYSTEM:UPSTOX_WS_COOLDOWN", saved)

    async def test_cooldown_persistence_across_restarts_and_token_change_reset(self):
        store = {}

        async def fake_set_json(key, val, expire=None):
            store[key] = val

        async def fake_get_json(key):
            return store.get(key)

        with (
            patch.object(primary_mod.redis_db, "set_json", side_effect=fake_set_json),
            patch.object(primary_mod.redis_db, "get_json", side_effect=fake_get_json),
            patch.object(self.node, "_authorize_ws_url", new=AsyncMock(return_value=("FORBIDDEN_403", "", "Authorize HTTP 403"))),
            patch.object(self.node, "start_streamer_thread"),
            patch("strategy_engine.state_builder.get_active_market_window_status", return_value=(True, 0.0)),
            patch.object(primary_mod.settings, "UPSTOX_ANALYTICS_TOKEN", "tok_A"),
        ):
            self.node.rest_valid = True
            await self.node._connect_ws_once(["NSE_INDEX|Nifty 50"])
            self.assertIn("SYSTEM:UPSTOX_WS_COOLDOWN", store)
            saved_next_ts = self.node._next_ws_attempt_ts

            # New PrimaryDataNode instance (restart) with SAME token restores active cooldown
            node2 = PrimaryDataNode()
            node2.is_running = True
            await node2._restore_ws_cooldown()
            self.assertEqual(node2._consecutive_403, 1)
            self.assertAlmostEqual(node2._next_ws_attempt_ts, saved_next_ts, places=1)

        # Restart with a BRAND-NEW token clears stale 403 cooldown immediately
        with (
            patch.object(primary_mod.redis_db, "set_json", side_effect=fake_set_json),
            patch.object(primary_mod.redis_db, "get_json", side_effect=fake_get_json),
            patch.object(primary_mod.settings, "UPSTOX_ANALYTICS_TOKEN", "tok_B_fresh"),
        ):
            node3 = PrimaryDataNode()
            await node3._restore_ws_cooldown()
            self.assertEqual(node3._consecutive_403, 0)
            self.assertEqual(node3._next_ws_attempt_ts, 0.0)
            self.assertEqual(store["SYSTEM:UPSTOX_WS_COOLDOWN"], {})

    async def test_market_window_boundary_at_0830_and_1545(self):
        from strategy_engine.state_builder import get_active_market_window_status

        ist = pytz.timezone("Asia/Kolkata")
        before_0830 = ist.localize(datetime.datetime(2026, 12, 18, 8, 29, 0))
        at_0830 = ist.localize(datetime.datetime(2026, 12, 18, 8, 30, 0))
        in_market = ist.localize(datetime.datetime(2026, 12, 18, 15, 44, 59))
        after_close = ist.localize(datetime.datetime(2026, 12, 18, 15, 45, 1))

        ok1, wait1 = get_active_market_window_status(before_0830)
        ok2, wait2 = get_active_market_window_status(at_0830)
        ok3, wait3 = get_active_market_window_status(in_market)
        ok4, wait4 = get_active_market_window_status(after_close)

        self.assertFalse(ok1)
        self.assertAlmostEqual(wait1, 60.0, places=1)
        self.assertTrue(ok2)
        self.assertEqual(wait2, 0.0)
        self.assertTrue(ok3)
        self.assertEqual(wait3, 0.0)
        self.assertFalse(ok4)
        # Friday 15:45:01 -> Monday 08:30:00 (~64.75h)
        self.assertGreater(wait4, 200000.0)


if __name__ == "__main__":
    unittest.main()
