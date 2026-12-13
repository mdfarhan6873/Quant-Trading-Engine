# Production Forensics (Dec 8–11, 2026) & Institutional Quant Architecture Redesign

> **Scope:** Complete root-cause audit of live/paper production telemetry (`dec11_data/trading_records.db`, `50,432` Docker log lines from `2026-12-11`, VPS commit `bedf99f`) and concrete engineering blueprint to transform the engine from a noisy LLM-echoing scalper into a disciplined, high-win-rate, high-profit-factor quantitative trading system.

---

## 1. Executive Scorecard: Why the Current System Bleeds Capital

Across the 4 production sessions stored in `trading_records.db` (`2026-12-08` to `2026-12-11`), PAPER capital fell from **₹50,000.00 → ₹43,877.05** (**-₹6,122.95 / -12.25%**).

### Complete Audited Round-Trip Ledger (`trade_logs`, IDs 1–21)

| Date | Mode | Entry → Exit (IST) | Hold Time | Contract | Entry → Exit (₹) | Gross PnL (₹) | Net PnL incl. ₹120 RT Fees | Balance After (₹) | Exit Trigger / Reason |
| :--- | :--- | :--- | ---: | :--- | :---: | ---: | ---: | ---: | :--- |
| 2026-12-08 | PAPER | `11:30:24` → `11:39:06` | `523s` (8m43s) | `OPT:NIFTY:26050CE` | `120.42 → 106.48` | `-906.10` | `-1,026.10` | `48,973.90` | Thesis Invalidation Exit (EMA9 + 5m/15m + CVD) |
| 2026-12-09 | PAPER | `09:39:37` → `10:42:51` | `3,794s` (63m14s) | `OPT:NIFTY:25900CE` | `288.21 → 229.00` | `-3,848.65` | `-3,968.65` | `45,005.25` | `ORB_INDEX_STOP` (index `25912.8` vs `25912.95`) |
| 2026-12-10 | LIVE | *External* → `09:42:25` | N/A | `OPT:NIFTY:25950PE` | *adopted* → `168.50` | `+341.25` | — | `18,938.87` | AI Exit before `-220pt` crash (`NO_EDGE_WAIT`) |
| 2026-12-10 | PAPER | `13:56:52` → `13:59:25` | `152s` (2m32s) | `OPT:NIFTY:25850PE` | `186.74 → 188.86` | `+137.80` | `+17.80` | `45,023.05` | Breakeven Cost-Lock SL Hit (`₹188.85 <= ₹189.0`) |
| 2026-12-10 | PAPER | `14:12:06` → `14:13:22` | `76s` (1m16s) | `OPT:NIFTY:25850PE` | `202.49 → 203.81` | `+85.80` | `-34.20` | `44,988.85` | Breakeven Cost-Lock SL Hit (`₹204.35 <= ₹205.0`) |
| 2026-12-11 | PAPER | `10:15:12` → `10:17:03` | `111s` (1m51s) | `OPT:NIFTY:25800PE` | `194.89 → 199.86` | `+323.05` | `+203.05` | `45,191.90` | Breakeven Cost-Lock SL Hit (`₹199.85 <= ₹200.0`) |
| 2026-12-11 | PAPER | `10:18:44` → `10:19:17` | **`33s`** | `OPT:NIFTY:25800PE` | `206.04 → 195.96` | `-655.20` | `-775.20` | `44,416.70` | LLM `58% < 70%` (`REVERSAL_EXHAUSTION_FADE → NO_EDGE_WAIT`) |
| 2026-12-11 | PAPER | `10:38:51` → `10:39:58` | **`67s`** | `OPT:NIFTY:25750PE` | `189.34 → 185.96` | `-219.70` | `-339.70` | `44,077.00` | LLM `58% < 70%` (`REVERSAL_EXHAUSTION_FADE → NO_EDGE_WAIT`) |
| 2026-12-11 | PAPER | `14:34:53` → `14:35:08` | **`15s`** | `OPT:NIFTY:26000PE` | `188.99 → 187.76` | `-79.95` | `-199.95` | `43,877.05` | LLM `58% < 70%` (`REVERSAL_EXHAUSTION_FADE → NO_EDGE_WAIT`) |

### Key Performance Metrics (8 Closed PAPER Round-Trips)
- **Gross Win / Loss:** `3W / 5L` (**37.5%**), Gross Wins = **+₹546.65**, Gross Losses = **-₹5,709.60**, **Gross Profit Factor = 0.096**
- **Net Win / Loss (after ₹60/order = ₹120/round-trip charges):** `2W / 6L` (**25.0%**), Net Wins = **+₹220.85**, Net Losses = **-₹6,343.80**, **Net Profit Factor = 0.035**
- **Avg Winner Hold Time:** `113s` (`1.9 min`) vs **Avg Loser (Dec 11):** `38s` (`0.6 min`) / **Max Loser (Dec 09):** `63 min` (`-₹3,848.65`).
- **Inverted Risk-Reward Asymmetry:** Even "winning" trades (`+₹137.80`, `+₹85.80`, `+₹323.05`) were choked within 1–2 minutes for `+0.04R` to `+0.2R`, while losing trades lost `-0.5R` to `-3.8R`.

### Market Reality vs. System Behavior (`daily_sessions`)

| Date | Actual Market Regime | Nifty OHLC (Open / High / Low / Close) | Institutional Flow | What the System Actually Did |
| :--- | :--- | :---: | :---: | :--- |
| **2026-12-08** | `BALANCED_VALUE_ROTATION` (+268pt morning squeeze then fade) | `25,885.15 / 26,142.05 / 25,873.95 / 25,935.35` | FII `+683.6 Cr`, DII `+3,344.6 Cr` | Missed the entire `+268pt` morning rally; bought `26050CE` near top (`11:30`); `-₹906.10` gross. |
| **2026-12-09** | `BALANCED_VALUE_ROTATION` | `25,937.90 / 26,041.85 / 25,840.20 / 25,963.35` | FII `-10,230.4 Cr`, DII `+14,879.4 Cr` | `NARROW_ORB_TREND_DAY` bought `25900CE` at `26,006.2` (`09:39`) with zero option SL; lost **`-₹3,848.65`** at `25,912.8`. |
| **2026-12-10** | `LIQUIDATION_TREND_BEARISH` (**-304pt crash**) | `25,891.15 / 26,008.25 / 25,704.40 / 25,719.45` | FII `+3,412.2 Cr`, DII `-654.4 Cr` | Exited LIVE `25950PE` before crash; choked 2 afternoon PUTs in `152s` and `76s` (`+₹17.80` and `-₹34.20` net!). |
| **2026-12-11** | `TREND_DAY_BULLISH_EXPANSION` (**+404pt rally!**) | `25,590.35 / 25,953.90 / 25,549.90 / 25,921.80` | **FII `+4,985.6 Cr`, DII `+3,944.4 Cr`** | **Took ZERO (`0`) CALL trades out of `1,444` LLM calls.** Shorted **4 PUTs** at morning/afternoon dips; halted at `14:35:08` (`3/3` losses). |

---

## 2. Intraday Forensics of `2026-12-11`: Anatomy of a Broken Decision Loop

On **Friday, Dec 11, 2026**, Nifty rallied **+404.0 points** off its opening low (`25,549.90 → 25,953.90`), BankNifty rallied **+1,199.9 points** (`63,439.95 → 64,639.85`), and institutions poured in **+₹8,930 Cr** net equity buying (`FII +4,985.56 Cr`, `DII +3,944.39 Cr`). Yet our `docker_backend_2026-12-11.log` (`1,444` LLM calls between `09:15` and `15:40 IST`) reveals a total breakdown across five distinct phases:

```
LLM Actions on 2026-12-11 (1,444 decisions):
  OBSERVE    : 1,426  (98.75% — 401 at 0%, 798 at 55–68%, 17 at 70%, 17 blocked at 91–93%, 117 halted at 40%)
  ENTER_PUT  :     4  (All 4 counter-trend PUTs via REVERSAL_EXHAUSTION_FADE!)
  ENTER_CALL :     0  (ZERO Calls on a +404pt Bullish Expansion Day!)
  HOLD       :    11
  EXIT       :     3  (All 3 triggered at exact 58% confidence in 15s–67s!)
```

### Chronological Timeline (`2026-12-11`)

1. **`09:15:20 – 10:15:01` — Complete Opening Paralysis (`401` cycles of `OBSERVE 0%`, missing +154 pts):**
   Nifty surged from `25,590.35` (`09:15`) to `25,744.10` (`10:10`, high `25,754`). During this entire 60-minute opening rally, TokenRouter (`deepseek/deepseek-v4.1-flash-1017-free`) returned `OBSERVE (0%)` on every single call (`10–42s` apart) because `quant_signal` remained `NO_EDGE_WAIT` and the LLM mirrors `0%` whenever `quant_signal` is idle.

2. **`10:15:12 – 10:19:17` — Chasing Dip Bottoms & Choking Winners (`+₹323` & `-₹655`):**
   - `10:15:12`: After Nifty had already dropped **-47 pts** (`25,754 → 25,707`), `quant_alpha` flipped `NO_EDGE_WAIT → REVERSAL_EXHAUSTION_FADE` (`BEARISH_TOP_REVERSAL 100`). LLM selected **OTM** `25700PE` (`SL 128`, `TP 172`); `Deep ITM Engine` swapped it to `OPT:NIFTY:25800PE` (`₹194.89`).
   - `10:17:03` (`111s` held): As Nifty kept falling (`25,707 → 25,639`), the LLM-tightened / breakeven stop closed the winning PUT at **`₹199.85 <= ₹200.0`** (`+₹323.05` gross, `+₹203.05` net), forfeiting the rest of the drop.
   - `10:18:44`: System re-entered `25800PE` at a worse price (`₹206.04`) after spot had dropped `-69 pts` to `25,685`.
   - `10:19:17` (**33 seconds later!**): `quant_signal.playbook` flickered back to `NO_EDGE_WAIT` on a 1-tick bounce (`25,689`). LLM dropped `confidence` to **`58%`**, triggering `AI_HOLD_MIN_CONFIDENCE` (`< 70%`) auto-`EXIT` for **`-₹655.20`** gross.

3. **`10:26:05 – 11:17:00` — 16 High-Confidence Entries Blocked (`ORB_INSIDE_CHOP_GUARD`):**
   Spot traded inside the morning range (`25,637 – 25,678`), which fell inside the wide `09:15–09:29` Opening Range (`25,549.90 – 25,692+`). Sixteen LLM entries at `91–93%` confidence were hard-blocked by `risk_manager.py` (`ORB_INSIDE_CHOP_GUARD:WAIT_RANGE_BREAK`), while at `10:38:51` one slip-through `25750PE` shorted at `25,648.5` (within `9.5 pts` of the `25,639` low!) and panicked out **67 seconds later** (`10:39:58`, `58%`) for **`-₹219.70`**.

4. **`11:25:00 – 14:34:00` — Missing 100% of the +305-Point Main Institutional Rally (`0 CALLs`):**
   Nifty climbed continuously from **`25,648.55` (`11:25`) → `25,950` (`14:20`)** (`+301+ pts`), breaking well above `ORB_HIGH`, `VWAP`, and `PDH`-approach. Yet **`quant_alpha` stayed in `NO_EDGE_WAIT`**, and the LLM hovered passively at **`OBSERVE (55%–70%)`** for 3 straight hours because **Cumulative `NIFTY_CVD` had inverted to `-189,000` (`5m -87.4k`)**, failing every bullish `quant_alpha` and `risk_manager` check.

5. **`14:34:53 – 14:35:08` — Shorting the Exact Dip Bottom & Permanent Halt (`15s` hold):**
   On a routine pullback from `25,950` to `25,886.8` (`-63.2 pts`), the corrupted `-189k` CVD + `drop_30m >= 22` triggered `BEARISH_TOP_REVERSAL 84`. LLM bought `26000PE` (`14:34:53`, swapped from LLM's OTM `25800PE` `SL 86/TP 128`) **at the exact bottom minute (`25,886.2` low before Nifty rallied +52 pts to `25,938.65` by `14:50`)**. **15 seconds later (`14:35:08`)**, `playbook` flipped to `NO_EDGE_WAIT`, LLM dropped to `58%`, auto-exited for `-₹79.95`, hit `MAX_CONSECUTIVE_LOSSES = 3/3` at only `-₹631.80` daily gross loss, and **discarded `235` decisions for the rest of the day**.

---

## 3. The 9 Root Causes Proven in Code

### RC-1: Corrupted Futures CVD Engine (`-189,000` on a `+404pt` Rally)
- **Files:** `data_ingestion/orderflow_engine.py:37-51, 121-137` and `data_ingestion/live_market_poller.py:1534-1596, 1688, 1796`.
- **Mechanism:**
  1. Both `primary_node.py` (via `orderflow_engine.process_tick`) and `live_market_poller.py` (via `_advance_fut_cvd`) write concurrently to the same Redis key `METRIC:CVD:NIFTY50`. Look at `live_market_poller.py:1688` & `1796`: `require_stale=False` bypasses the staleness check (`line 1558`) so `live_market_poller` polls `LTP:FUT:NIFTY:CURR` every 1.5s even when `upstox_ws` is active, computing `dv = fut_vol - prev_f["volume"]` across an entire 1.5-second batch and signing **100% of `dv`** (`+dv` or `-dv`) using a single-millisecond `fut_ltp <= b_bid` check (`lines 1571-1576`)!
  2. When institutions execute **passive limit bids (absorption)** or when Upstox `vtt` (cumulative volume) refreshes asynchronously with `bidAskQuote`, `ltp <= best_bid` flips entire multi-thousand-contract intervals negative (`-dv`) during a rising market.
- **Downstream Impact:** `NIFTY_CVD` accumulated to **`-189,000` (`5m -87.4k`)** by `14:34` on a `+404pt` up-day. That simultaneously:
  - Gave `-16` Bearish weight inside `evaluate_quant_alpha` (`quant_alpha.py:166-174`);
  - Blocked `SQUEEZE_WRITER_UNWIND` (`eff_cvd >= 3500`, `quant_alpha.py:449`), `PULLBACK_TREND_CONTINUATION` (`eff_cvd >= 1800`, `line 489`), and `VWAP_RECLAIM_BREAKDOWN` (`eff_cvd >= 2200`, `line 538`);
  - Blocked any LLM `ENTER_CALL` in `risk_manager.py:2024` (`SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE` when `dcvd < 1500`);
  - Convinced the LLM (`trade_logs id=20`) to buy a PUT at the bottom citing `"CVD -189k (5m -87.4k sellers)"`.

### RC-2: `REVERSAL_EXHAUSTION_FADE` Short-Circuits Trend & Enters at Pullback Bottoms
- **File:** `strategy_engine/quant_alpha.py:234-345, 430-441` and `strategy_engine/state_builder.py:642-652, 2778, 2862`.
- **Mechanism:**
  1. `REVERSAL_EXHAUSTION_FADE` (`line 430`) evaluates **ahead** of `SQUEEZE_WRITER_UNWIND` and `PULLBACK_TREND_CONTINUATION` and fires at `signal_confidence = 90..96` whenever `drop_30m >= 22`, `ema9_dist <= -3.0`, `mom5 <= -11`, `mom15 <= -16`, `eff_cvd <= -2000`, and `bear_rev_score >= 72`.
  2. In `state_builder.py:643-645`, breaking any minor 5m swing low by `2 pts` after a `22pt` pullback marks `market_structure = "BEARISH_CHOCH"`. Thus any ordinary 30–60pt bull-flag pullback scores `>= 72` (`EMA9 +22, VEL_FLIP +22, CVD +16, CHoCH +14 = 74`) and orders the LLM (`state_builder.py:2862`) to **IMMEDIATELY `ENTER_PUT`** — *47 to 106 points AFTER the drop began*, right as the pullback finishes and the primary uptrend resumes (`25,648.5` at `10:38`, `25,886.8` at `14:34`).
  3. Zero macro/institutional context check (`FII +4,985 Cr`, rising `spot_eq_vwap`, `ABOVE_ORB_HIGH`, `BULLISH` higher-timeframe structure) suppresses counter-trend fades on `TREND_DAY_BULLISH_EXPANSION` days.

### RC-3: `AI_HOLD_MIN_CONFIDENCE = 70%` + Unstable Playbook = `15s–67s` Whipsaw Churn
- **Files:** `core/config.py:78`, `strategy_engine/llm_client.py:602-606`, `strategy_engine/state_builder.py:1742`.
- **Mechanism:** Whenever an open trade experiences a single 10-second pullback tick, `quant_alpha.py` stops meeting `reversal_score >= 72` / `mom5 <= -11` and resets `playbook = NO_EDGE_WAIT`, `reversal_detected = NONE`.
- On the next `10s` LLM evaluation (`brain.py:196`), DeepSeek sees `NO_EDGE_WAIT` and lowers `HOLD` `confidence` to `58%`. `llm_client.py:603` converts **any `HOLD < 70%` into an immediate `EXIT`**, bypassing minimum hold time, bypassing whether spot is still below EMA9 (`id=21` spot was still `19 pts` below EMA9!), and booking an instant `-₹80` to `-₹655` loss + ₹120 round-trip fees in **15s, 33s, and 67s**.

### RC-4: Commit `03e40ca` LLM Tightening & Low BE Threshold Choke Every Runner
- **Files:** `strategy_engine/state_builder.py:2870`, `strategy_engine/risk_manager.py:940-951, 2471-2501`.
- **Mechanism:**
  1. `state_builder.py:2870` commands the LLM on every `HOLD` (every 10s!): *"raise `stop_loss` closer to buy price or above buy price to lock profit"*.
  2. `_apply_target_updates_unlocked` (`risk_manager.py:941-950`) accepts *any* higher `stop_loss` from the LLM without checking a minimum profit cushion (`>= +1.0R`), immediately setting `pos["breakeven_locked"] = True` and `pos["trailing_sl"] = sl_r` as soon as `sl_r >= avg_price`.
  3. Thus on Dec 10 (`13:56`, `14:12`) and Dec 11 (`10:15`), as soon as options crept `+₹2.2` to `+₹5.1` (`1%–2.6%`) in profit, the stop snapped to `₹189.0`, `₹205.0`, `₹200.0` and wicked out on routine 1-tick option spread noise (`+₹137.80`, `+₹85.80`, `+₹323.05` gross), missing huge subsequent directional legs!
  4. Even without LLM tightening, `risk_manager.py:2494-2495` arms `breakeven_locked` at only `8.5%` premium excursion (`~₹16` on a ₹190 option, only ~25–30 Nifty points) with `be_floor = avg + ₹4.5`, far tighter than normal Nifty 5m pullback noise.

### RC-5: Trend Playbooks Locked Out During Real Expansion Days
- **Files:** `strategy_engine/quant_alpha.py:473-567`, `strategy_engine/llm_client.py` / `brain.py`.
- **Mechanism:** `PULLBACK_TREND_CONTINUATION` (`quant_alpha.py:473-495`) requires a conjunction of strict thresholds (`rsi_f < 76.0`, `dist_ema9_atr <= 1.45`, `eff_cvd >= 1800`, `mom15 >= 28` after `13:30` unless BankNifty aligns, `orb_state != INSIDE_ORB`). During Dec 11's `11:40–14:30` rally, RSI stayed elevated, `eff_cvd` was poisoned (`-189k`), and pullbacks rarely touched deep negative EMA9 distance cleanly—producing `NO_EDGE_WAIT` for 3 hours while Nifty climbed `+305 pts`. Meanwhile, `brain.py` treats the LLM as a passive interpreter (`OBSERVE 0%–70%` in `98.75%` of calls) rather than independently surfacing setups.

### RC-6: Unbounded Stop Risk in `NARROW_ORB_TREND_DAY` (Dec 09 `-₹3,848.65`) vs. Rigid `ORB_INSIDE_CHOP_GUARD` (Dec 11)
- **Files:** `strategy_engine/orb_trend_day.py:14-46, 234`, `strategy_engine/risk_manager.py:2069-2077`, `strategy_engine/state_builder.py:698-708`.
- **Mechanism:**
  - On **Dec 09**, `NARROW_ORB_TREND_DAY` disabled hard option stop-loss (`orb_trend_day.py:14-16`), placing `index_stop` at the opposite OR boundary (`~94 index pts` away) and `DISASTER_STOP_FRACTION = 0.55`, causing a single-trade **`-₹3,848.65`** wipeout (`-7.7%` of equity) when the `09:39` breakout rotated inside a balanced day.
  - On **Dec 11**, `09:15–09:29` carved a wide opening range (`~25,549.9–25,692`). `risk_manager.py:2069` blocked `16` intraday entries (`10:26–11:17`) with `ORB_INSIDE_CHOP_GUARD:WAIT_RANGE_BREAK` simply because price was below the morning spike high (`25,692`), even when local structure formed clean tradable pivots.

### RC-7: LLM-Quant Role Inversion, OTM Strike Hallucinations & Latency Overhead
- **Mechanism:** On every `ENTER_PUT` on Dec 11 (`id=14, 16, 18, 20`), the LLM selected an **OTM/ATM strike** (`25700PE` at spot `25,702`/`25,649`, `25800PE` at spot `25,888`) and computed SL/TP on that OTM premium (`SL 128`, `SL 86`). `Deep ITM Engine` (`risk_manager.py:2268-2271`) rightly upgraded the order to ITM (`25800PE`, `25750PE`, `26000PE`) and discarded the mismatched SL/TP — proving the LLM cannot reliably do strike selection or numeric price targeting in fast loops. Calling a free cloud LLM (`1,444` times/day, experiencing occasional `ReadTimeout` and HTTP `500` failover) to decide entries, choose strikes, and trail stops every `10s` misuses an LLM for sub-second numerical control.

### RC-8: Counter-Productive Halt Logic & RAG Self-Poisoning
- **Files:** `strategy_engine/risk_manager.py:589-591, 1126-1130`, `strategy_engine/episodic_memory.py`.
- **Mechanism:** `MAX_CONSECUTIVE_LOSSES = 3` permanently halts the entire engine for the rest of the day (`235x` discarded decisions after `14:35:08` on Dec 11) even when net daily loss is tiny (`-₹631.80`, just `12.6%` of the `₹5,000` daily risk budget) and caused by `15s–67s` self-inflicted churn exits. Furthermore, `_record_closed_episode` saves those broken 15s–67s PUT exits (`ids 17, 18, 19`) into `historical_episodes` with `win_rate_pct = 0.0`, biasing Bayesian cluster stats (`PUT 1W/3L`) regardless of underlying regime quality.

### RC-9: Simulator-vs-Production Reality Gap
- **File:** `scripts/world_market_stress_simulator.py:980-1155`.
- **Mechanism:** The stress simulator achieved `69% WR / 2.36x PF` because it: (a) injects clean synthetic proposals when `evaluate_quant_alpha` returns `NO_EDGE_WAIT`, masking live alpha starvation; (b) does **not** simulate `AI_HOLD_MIN_CONFIDENCE = 70%` panic exits (`llm_client.py:603`); (c) does **not** simulate LLM `HOLD` stop-tightening to `+₹2–5` (`_apply_target_updates_unlocked`); and (d) uses clean signed `dcvd` instead of noisy batch Lee-Ready snapshots (`NIFTY_CVD = -189k`).

---

## 4. Target Architecture: "Institutional Quant v3"

To think and trade like a top-tier systematic options desk (targeting **Win Rate ≥ 55–62%** and **Net Profit Factor ≥ 2.0–2.5**), the engine must **invert control** cleanly: **deterministic math owns timing, orderflow, strikes, and stops; the AI owns macro regime framing, anomaly/news detection, and asymmetric trap vetting.**

```mermaid
flowchart LR
    D["Live Market Data (WS/REST Quotes, 1m/5m Bars, OC)"] --> OF["Orderflow v3 (BVC + Rolling 5m/15m Delta Z-Score + OI Flow)"]
    OF --> REG["Auction & Regime Engine (TREND_UP / TREND_DOWN / BALANCE / PIN)"]
    REG --> QA["Deterministic Setup Engine (Pullback-to-Value, IB Breakout, Failed Auction)"]
    QA --> SS["Deterministic ITM Strike & 1R Risk Calculator"]
    SS --> AI["Event-Driven AI CIO (Regime Veto/Approve Only on Candidates & 15m Shifts)"]
    AI --> RM["Hard Risk Guard & R-Multiple Trailing Exit Engine"]
```

### Pillar 1: Clean Separation of Duties (Math Executes; AI Frames & Vetoes)
| Responsibility | Current (Broken) | Target (`Quant v3`) |
| :--- | :--- | :--- |
| **Signal Timing & Setup** | LLM (`1,444` calls/day) copies `quant_alpha` | **Deterministic `quant_alpha.py` (`< 2ms`)** owns setups & timing cleanly |
| **Strike Selection** | LLM picks OTM → swapped by `RiskManager` | **Python `strike_selector`** picks liquid `0.60–0.72` Delta ITM **before** AI audit |
| **Initial SL / Target / Trail** | LLM guesses SL/TP + tightens to `+₹3` every `10s` | **Volatility-normalized `R`-multiple engine** (`1R = f(Delta, ATR_5m)`), immutable by chat prompt |
| **Role of the LLM** | Spammed every `10–35s`; auto-exits at `58%` conf | **Event-Driven AI Strategist:** Runs on pre-open, `15m` regime transitions, & candidate entry audit (`APPROVE` vs `VETO_TRAP` with macro/news context). **Zero `10s` `HOLD` stop-micromanagement** |

### Pillar 2: Repair the Orderflow & CVD Engine (`data_ingestion/`)
1. **Single-Writer Ownership & De-Duplication:** Only ONE engine (`orderflow_engine.py` on WS ticks, or `live_market_poller.py` ONLY when WS age `> 12s` via `require_stale=True`) updates `METRIC:CVD:*`. Immediately remove `require_stale=False` calls in `live_market_poller.py:1688, 1796`.
2. **Tick-Rule Elimination on Polled Snapshots → BVC + Rolling Windows:**
   - Replace raw `ltp <= best_bid` all-or-nothing volume assignment on multi-tick intervals with **Bulk Volume Classification (BVC)** scaled by intrabar displacement `(ltp - prev_ltp) / max(1.0, atr_1m_est)`.
   - Track **Rolling 5m, 15m, and 30m Volume Delta Z-Scores** instead of unbounded full-day cumulative `NIFTY_CVD` (so morning noise cannot poison afternoon rallies at `-189k`).
3. **Multi-Source Flow Confirmation:** Combine **Futures BVC Delta + Spot 5m/15m Rate-of-Change + Option Net Buying Pressure** (`CE` vs `PE` 15m OI unwinding + active bid/ask volume lift) into a composite `flow_consensus` score. No single futures metric glitch can veto a `+305pt` trend day.

### Pillar 3: Institutional Regime & Playbook Redesign (`strategy_engine/quant_alpha.py`)

#### A. Continuous Intraday Day-Type & Regime Classifier
Classify the session dynamically every minute into one of four institutional states:
- `TREND_UP`: `spot > spot_eq_vwap` (sustained `>= 10` bars), rising `vwap_slope_15m > 0`, `ema9 > ema21`, higher lows intact, breadth/OI supportive (`above IB_high` or `above prev VAH`).
- `TREND_DOWN`: inverse (`spot < spot_eq_vwap`, `vwap_slope_15m < 0`, `ema9 < ema21`, lower highs intact).
- `BALANCE_ROTATION`: rotating around `spot_eq_vwap` / developing `POC` (`|vwap_zscore| < 1.0`, compressed `ADX < 18`, symmetrical OI).
- `EXPIRY_PIN`: `DTE < 0.6`, `LONG_GAMMA_PIN`, high two-sided straddle writing near `MaxPain`.

**Iron-Clad Anti-Countertrend Filter:** When the day is classified `TREND_UP`, **ordinary pullback fades (`PUT`) are forbidden** while Spot holds above rising `spot_eq_vwap` or `ema21_5m`. Short setups require a **Tier-A Structural Failure** (loss of VWAP + failed retest OR `VAH_REJECTION` back into value + BankNifty confirming breakdown), completely preventing Dec 11's 4 counter-trend PUTs!

#### B. Four High-Expectancy Core Playbooks (Replacing `REVERSAL_EXHAUSTION_FADE` & `NO_EDGE_WAIT` Starvation)
1. **`TREND_PULLBACK_TO_VALUE` (Highest R:R Core Engine):**
   - **Condition:** Regime is `TREND_UP` (`ema9 > ema21`, `spot > spot_eq_vwap`). Wait for price to pull back toward **EMA9 or VWAP (`-0.30 <= dist_ema9_atr <= +1.10`)** on declining counter-volume, then trigger **on the FIRST 1m/5m curl higher** (`ltp > prev_1m_high`, `mom5 >= +6`, `eff_flow > 0`).
   - **Critical Fix:** Remove the hard `rsi_f < 76` lockout when entering on a **pullback curl** (`dist_ema9_atr <= 1.1` & `drop_from_30m_high >= 10 pts`), capturing strong trend continuations like `11:45–14:20` on Dec 11 cleanly!
2. **`CONSOLIDATION_EXPANSION_BREAKOUT` (Fixes `10:26–11:17` `ORB_INSIDE_CHOP_GUARD`):**
   - Replace the static `09:15–09:29` ORB cage after `10:15 IST` with **60m Volatility Contraction (`BB/ATR squeeze`) + Developing Value-Area Breakout (`spot > dev_vah` & `vwap`)** backed by rising volume (`1.3x` 20m avg) and OI short-covering (`ce_oi_shift_15m < 0` for CALLs, `pe_oi_shift_15m < 0` for PUTs).
   - Fixes wide-ORB days (`117pt` Dec 11 morning range) where waiting for stale `09:29` highs blocks legitimate mid-morning breakouts.
3. **`FAILED_AUCTION_REVERSAL` (Replacing Broken `REVERSAL_EXHAUSTION_FADE`):**
   - **Only trigger AT structural liquidity sweeps**, NEVER `47–106 pts` late into a dip!
   - Criteria (e.g., Top Failure): Spot sweeps above `PDH` / `dev_vah` / `day_high` and **re-enters back inside within 3–10 bars**, accompanied by `BEARISH_ABSORPTION` or `BEARISH_SMT_DIVERGENCE`, `spot < vwap` OR `failed lower-high bounce below ema9` (`mom5 <= -12`, **drop off high `<= 35 pts` max** so we never short after `-65 pts`!).
4. **`VWAP_ACCEPTANCE_TREND_DRIVE` (Opening & Midday Regime Flips):**
   - Captures morning expansion drives (`09:25–10:15` once 2 consecutive 5m closes hold decisively outside Initial Balance / VWAP with broad heavyweight participation `>= 65%` aligned, solving the Dec 11 `09:15–10:15` 0% miss).

### Pillar 4: Institutional R-Multiple Exit & Trailing Engine (`strategy_engine/risk_manager.py`)

Eliminate panic `58%` exits, `15s` churn, `+₹3` BE chokes, and uncapped `-₹3,848` ORB losses with deterministic **R-Multiple Geometry**:

- **Define 1 Risk Unit (`1R`) at Entry:**
  $$\text{SL\_dist} = \text{clip}\!\left(0.95 \times |\Delta| \times \text{ATR}_{5m},\; \max(10.0,\; 0.11 \times P_{\text{entry}}),\; \min(0.18 \times P_{\text{entry}},\; 32.0)\right)$$
  Cap per-trade Rupee risk strictly at **<= 2.5% of account capital (`<= ₹1,250` on ₹50,000)**. *(Applies to ALL setups including `NARROW_ORB_TREND_DAY` — preventing another `-₹3,848` Dec 09 hit!)*

- **Kill Hair-Trigger Confidence Exits & Premature LLM Tightening:**
  1. Set `AI_HOLD_MIN_CONFIDENCE = 0` (disable automatic `58% < 70%` panic dumps).
  2. Enforce a **Minimum Structural Hold Window (`180s`)**: within the first 3 minutes, only the **Hard Protective SL (`-1.0R`)** or a massive **Spot VWAP+EMA21 adverse break** can exit — never minor 1-tick noise or `NO_EDGE_WAIT` flips.
  3. **Gate AI SL/TP Updates:** `ai_tighten_only` must NEVER raise `stop_loss` to breakeven until **open profit `>= +1.1R` (`>= +15%`)**.

- **Asymmetric Runner Management (`Target Profit Factor >= 2.2`):**
  | Open Profit Excursion | Stop Action | Rationale |
  | :--- | :--- | :--- |
  | `< +1.1R` | Keep Hard SL at `-1.0R` | Lets normal 10–15pt Nifty pullbacks breathe without `+₹85` BE chokes |
  | **`+1.1R` reached** | Move SL to **True Breakeven (`entry + fee_pad`)** | Risk-free trade only *after* genuine impulse confirmation |
  | **`+1.6R` reached** | Scale `50%` (if `>= 2` lots) OR Lock **`+0.6R`** | Secures real profit above fees (`>= +₹600–₹800`) |
  | **`+2.5R+` runner** | Trail dynamically under **5m Swing Low / 5m EMA9 (`0.85 * Delta * ATR_5m`)** | Captures full `100–300pt` Nifty expansions (`+2.5R to +5.0R`) |
  | **`> 20 min` dead flat** | Exit if `abs(pnl) < 0.25R` & range `< 0.5 * ATR` | Frees capital from genuine theta chop without cutting active trends |

### Pillar 5: Smart Circuit Breakers, Cooldowns & Production-Parity Replay (`scripts/`)
1. **Circuit Breaker Reform:** Separate **Whipsaw Pause** from **Capital Halt**:
   - `2` consecutive losses → automatic **15-minute cooldown** + force regime re-evaluation (`BALANCE` chop shield).
   - `3` consecutive losses **if net loss `< 50%` of `MAX_DAILY_LOSS`** → **30-minute cooldown** (NOT permanent shutdown for the rest of a +300pt day like Dec 11 at `-₹631.80`!).
   - **Hard Daily Capital Halt** triggers unconditionally at **`-₹2,500` (`-5.0%` daily drawdown)** or **`4` consecutive losses** (`MAX_DAILY_LOSS` tuned appropriately).
2. **Protect RAG Episodic Memory:** Only log completed trades meeting valid setup & minimum hold criteria (`>= 60s` and non-glitch fills), tagged with exact `day_regime` (`TREND_UP`, `BALANCE`, etc.) so morning chop lessons never block afternoon trend continuations.
3. **Exact Production-Parity Replay Harness (`scripts/replay_production_days.py`):**
   Build a deterministic historical replay runner using **actual Dec 8–11 1-minute Nifty/BankNifty/Options data** + full `RiskManager` + full `PaperTrader` slippage & ₹120/RT fees + realistic tick-level exit loop. **Gate every future release on achieving `PF >= 1.8` and positive net expectancy across Dec 8, Dec 9, Dec 10, AND Dec 11 replays simultaneously**, alongside the 25-regime stress suite in `scripts/world_market_stress_simulator.py`.

---

## 5. Phased Implementation Plan (Ready for Code Execution)

| Phase | Target Files | Exact Change | Expected Impact |
| :---: | :--- | :--- | :--- |
| **P0 (Emergency)** | `core/config.py`, `llm_client.py`, `risk_manager.py`, `orb_trend_day.py` | Disable `AI_HOLD_MIN_CONFIDENCE` panic exits (`0`), enforce `180s` min hold before thesis-decay exit, block `ai_tighten_only` BE lock until `>= +1.1R`, cap ALL playbook SLs at `<= 2.5%` equity (`-₹1,250`) | Stops `15s–67s` churn, stops `+₹85` BE chokes, prevents `-₹3,848` tail losses |
| **P1 (Data Truth)** | `data_ingestion/orderflow_engine.py`, `data_ingestion/live_market_poller.py` | Single-writer `METRIC:CVD`, replace snapshot `ltp <= bid` with BVC, add rolling 5m/15m/30m Delta Z-score | Eliminates `-189k` CVD poisoning so bullish trends are never blocked |
| **P2 (Quant Alpha)** | `strategy_engine/quant_alpha.py`, `strategy_engine/state_builder.py` | Add Intraday Regime State Machine (`TREND_UP/DOWN`), enforce Anti-Countertrend filter, cap `FAILED_AUCTION_REVERSAL` (`<= 35pt` off extreme), add `TREND_PULLBACK_TO_VALUE` & `CONSOLIDATION_EXPANSION_BREAKOUT`, decouple wide stale `09:29` ORB after `10:15` | Stops shorting dip bottoms; captures `09:30–10:15` & `11:30–14:30` trend legs |
| **P3 (AI Redesign)** | `strategy_engine/brain.py`, `strategy_engine/llm_client.py`, `strategy_engine/risk_manager.py` | Deterministic ITM strike selector pre-AI; move LLM to event-driven regime/trap vetoes (eliminate `10s` `HOLD` loop SL interference); adjust consecutive-loss escalation vs daily Rupee halt | Eliminates OTM hallucinations, latency drift, and unnecessary 14:35 lockouts |
| **P4 (Validation)** | `scripts/world_market_stress_simulator.py`, new historical Dec 8–11 replay test | Parity simulation matching live exit/slippage/fees across Dec 8–11 + 5,000 synthetic sessions | Proves `PF >= 1.8` & higher Win Rate before deploying to AWS Lightsail |
