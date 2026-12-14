# Daily Signal by Grok AI

**Binance USDⓈ-M Futures market scanner + technical signal dashboard + optional multi-exchange Demo/Live futures execution.**

> **Important:** Public market analysis is sourced independently from private exchange execution. Manual Trade and Auto Trade can route orders to enabled Bybit or Binance USD-M accounts in the selected Demo/Live mode. If no exchange is enabled, trades remain simulated in the local ledger. Exchange orders are real orders within the selected account environment; Live mode risks real funds. No signal, test, preflight or feature guarantees profit. Futures trading is high risk.

- Repository: https://github.com/tuhinfay/Daily-Signal-by-Grok-AI
- Working branch for this feature: **feature/multi-exchange-demo-live**
- Default dashboard port: **8083**
- Default database: **SQLite** (file: daily_signal.db)
- Python: **3.10+ recommended; Python 3.12 is used in CI**

---

## Contents

1. [What the application does](#1-what-the-application-does)
2. [How the system works](#2-how-the-system-works)
3. [Dashboard guide](#3-dashboard-guide)
4. [Signal plans and abbreviations](#4-signal-plans-and-abbreviations)
5. [Market Structure explained](#5-market-structure-explained)
6. [Data sources, refresh and limitations](#6-data-sources-refresh-and-limitations)
7. [Fresh Windows laptop / Windows VPS setup](#7-fresh-windows-laptop--windows-vps-setup)
8. [Fresh Ubuntu / Debian VPS setup](#8-fresh-ubuntu--debian-vps-setup)
9. [macOS local setup](#9-macos-local-setup)
10. [Start, stop, update and logs](#10-start-stop-update-and-logs)
11. [Database, backups and migration](#11-database-backups-and-migration)
12. [Configuration and V5 mode](#12-configuration-and-v5-mode)
13. [Tests and developer commands](#13-tests-and-developer-commands)
14. [Troubleshooting](#14-troubleshooting)
15. [API endpoints](#15-api-endpoints)
16. [Disclaimer](#16-disclaimer)
17. [Multi-exchange Demo/Live futures execution](#17-multi-exchange-demolive-futures-execution)
18. [Current release notes and exact configuration](#18-current-release-notes-and-exact-configuration-3-december-2026)

---

## 1. What the application does

Daily Signal scans Binance USDT-margined perpetual futures markets and displays possible LONG and SHORT setups. It combines price candles, technical indicators, trend alignment, volume, futures context and risk levels.

### Main features

| Feature | What it does |
|---|---|
| Signals | Shows possible LONG/SHORT plans with Entry, SL, TP1, TP2, score and reasons |
| Scalp / Day / Swing | Runs separate timeframe combinations for short, intraday and longer trades |
| Movers | Shows Binance Futures gainers and losers |
| Market Structure | Shows account positioning, taker buy/sell volume, order-book context, OI, funding and liquidation context when available |
| Daily price context | Shows current UTC daily candle Open/High/Low and 7D/30D/1Y price changes |
| Support / Resistance | Finds nearby confirmed local pivot levels on the signal's strategy timeframe |
| My Trades | Tracks local paper positions and exchange-backed positions, fills, venue margin/leverage, protection and trade history |
| Auto Trade | Evaluates qualified signals after each completed scan; routes to enabled exchanges or uses paper simulation when none are enabled |
| Backtesting | Runs historical strategy research on supplied OHLCV CSV files |
| V5 research tools | Includes quality scoring, hard filters, backtest, walk-forward and forward-paper validation components |

### What it does NOT do

- Public Binance market-data functions do not need a private API key.
- Exchange order execution is opt-in: the user must configure credentials, select Demo or Live, test the connection and turn a venue ON.
- A successful API connection test or read-only preflight does not submit an order.
- Binance USD-M order execution is rejected when the installed adapter cannot confirm native attached Stop Loss support; the app does not fall back to an unprotected order.
- A displayed signal is not a promise or probability of profit.
- A missing value is not zero. Some public endpoints may be delayed, rate-limited or unavailable.
- Paper-trading PnL is not the same as an exchange fill. Real fees, funding, slippage, spread, latency and liquidation can differ.

---

## 2. How the system works

### High-level flow

~~~mermaid
flowchart TD
    A[Binance public Futures data] --> B[Python scanner]
    C[Public exchange context / Marketlight] --> B
    B --> D[Technical indicators and timeframe analysis]
    D --> E[LONG / SHORT candidates]
    E --> F[Score, filters and risk levels]
    F --> G[Signals dashboard]
    G --> H{Manual Trade / Auto Trade}
    H --> I[Paper ledger when no venue is enabled]
    H --> X[CCXT execution manager for enabled venues]
    X --> Y[Per-exchange balance, symbol, tier and protection checks]
    Y --> Z[Demo or Live exchange order]
    I --> J[My Trades and history]
    Z --> J
    K[Binance public price WebSocket / REST] --> J
    L[Binance force-order WebSocket] --> M[Liquidation rolling buffer]
    M --> G
~~~

### Optional Smart Trailing (Manual Trade and Auto Trade)

- Smart Trailing is OFF by default and independently configurable per manual position or in Auto Trade advanced settings.
- Modes: OFF (keep standard fixed/callback trailing), ATR adaptive, Supertrend line, or Combined ATR + Supertrend.
- Activation profit is configurable (default 0.8%); ATR multiplier is configurable (default 2.0x, bounded 0.5–6x); indicator timeframe is configurable (5m, 15m, 1h, or 4h; default 15m).
- Adaptive inputs are refreshed from the last completed candle only. The stop candidate is monotonic: it can tighten but never widen the existing stop. Supertrend-only mode requires direction alignment with the position.
- For exchange-linked positions, the backend attempts a native stop update on each enabled venue and only advances the local stop after all active venue updates confirm. Failed updates are recorded and retried; the previous confirmed stop remains in the local ledger. Venue-side partial success can still leave different exchange stop levels, so inspect the exchange position if an update error is shown.
- The VPS must remain online for indicator refresh and adaptive decisions. A previously confirmed exchange-native stop remains on the venue if the VPS disconnects, but no new adaptive update can be calculated while offline. This feature is optional and must be forward-tested on Demo before Live use.
- Standard trailing and Smart Trailing are alternative modes; Smart Trailing does not use the fixed callback trail while enabled. It does not automatically change TP targets.

### Indicator and trade-management notes

- Supertrend is calculated with a causal Wilder-ATR band method (10-period, 3.0 multiplier) and contributes a small, capped confirmation to the 4H structure and selected entry-timeframe signal score. It is confirmation, not a standalone entry trigger.
- ATR remains the volatility input for initial structure-aware SL/TP levels. EMA and VWAP remain trend/intraday confirmations.
- Existing exchange-native trailing protection remains separate from Supertrend. Supertrend is not yet an automatic stop-replacement rule; do not assume a Supertrend flip will close or modify an exchange position. Any future adaptive trailing rollout should first be demo-tested with monotonic stop tightening and confirmed venue updates.

### Main folders and files

| Path | Purpose |
|---|---|
| api.py | FastAPI web server, API routes, dashboard page, scan loop, paper-trade logic |
| main.py | Optional command-line scanner |
| config.py | Scanner thresholds, indicator settings, defaults and V5 settings |
| requirements.txt | Python package list |
| start.bat | Windows background startup with health check |
| stop.bat | Windows service stop helper |
| scanner/binance_client.py | Binance Futures public market-data access |
| scanner/signal_engine.py | Scalp/Day/Swing signal calculations |
| scanner/indicators.py | EMA, RSI, MACD, ADX, ATR, Supertrend, Bollinger Bands, VWAP and volume profile |
| scanner/risk.py | Entry, Stop Loss and Take Profit calculations |
| scanner/risk_sizing.py | Quantity sizing against risk and exchange quantity constraints |
| scanner/market_structure.py | Causal market-structure evidence such as BOS, sweeps and swing sequences |
| scanner/liquidation_feed.py | Binance all-market liquidation force-order WebSocket collector |
| scanner/multi_exchange_data.py | Public context from several exchanges and Marketlight |
| scanner/db.py | SQLite / PostgreSQL persistence |
| scanner/backtest.py, backtesting.py, v5_backtest.py | Historical simulation and evaluation modules |
| scanner/forward_validation.py | V5 forward-paper validation rules |
| scripts/run_v5_backtest.py | V5 Hybrid backtest command-line runner |
| tests/ | Unit tests |

---

## Signal quality, scoring and data validation

- Signal scores are **confluence/quality scores, not win probabilities**. A score of 90 does not mean a 90% chance of profit. V4 and V5 use different scoring models and must not be compared as calibrated probabilities.
- V5 derivatives evidence treats near-neutral funding as neutral, penalizes crowded positioning only beyond the existing funding threshold, and caps the contribution from order-book imbalance. Small depth imbalances inside a neutral band do not create a directional bonus.
- Open-interest changes are interpreted together with price direction; OI by itself is not directional confirmation. Missing derivative observations do not create extra points.
- V5 rejects frames with duplicate/out-of-order timestamps or missing intervals in the recent validation window, in addition to its existing freshness and closed-candle checks.
- Missing EMA/momentum inputs do not silently become bearish observations. Available momentum inputs are averaged without counting unavailable indicators as bearish.
- VWAP is a rolling-window VWAP and Volume POC is a rolling approximation; neither is a complete session-anchored VWAP or full exchange volume profile.
- Cross-exchange recent-trade aggregation is sampled (bounded recent-trade snapshots), not a complete exchange-wide 1H/24H trade tape. It is contextual evidence only.
- Thresholds and weights require out-of-sample/backtest and forward-paper validation including fees, funding, spread and slippage. Do not enable Live execution based only on a high displayed score.

## 3. Dashboard guide

### Signals tab

Each signal card is a **trade plan idea**, not an instruction to place a live order.

Example layout (illustrative values only):

~~~text
SHORT  BTCUSDT   A   10x max   -2.4% 24H

TREND FOLLOW · swing · 1h entry · 4h · 1d
HTF bear/bear · ADX 29.8 · RSI 24.8

24H O: 67,000 · H: 68,200 · L: 65,900
7D -3.2% · 30D +4.8% · 1Y +22.0% · S: 65,500 · R: 68,500

ENTRY  67,100       MARKET 66,950
SL     68,000       TP1    65,300
TP2    63,900       TP1 RR 1:2.0
TP2 RR 1:3.5        SL %   1.34%
TP1 %  2.68%        TP2 %  4.77%
~~~

- **LONG** means the setup expects price to rise.
- **SHORT** means the setup expects price to fall.
- **Score / grade** ranks the available evidence. It is not a win probability.
- **Entry** is the planned entry price. **Market** is the latest observed price.
- **SL** is the planned Stop Loss. **TP1 / TP2** are planned profit-taking levels.
- **RR** is Risk:Reward. The exact meaning is explained in the glossary below.
- **24H O/H/L** are the active Binance UTC daily candle's Open, High and Low.
- **7D / 30D / 1Y** are close-to-close percentage changes calculated against daily candle history and current price.
- **S / R** are the nearest detected support and resistance levels. They may be unavailable if candle history is insufficient.

### My Trades tab

My Trades contains two distinct execution types:
- **Paper** — simulated locally; no exchange order is sent.
- **Exchange-backed** — an order/position created on each enabled venue in the selected Demo or Live mode. The exchange is authoritative for fills, position size, margin, leverage, liquidation and native protection.

A local trade record can be **OPEN**, **PENDING**, **CLOSED** or **CANCELED**. Each venue execution row can separately be **REJECTED**. If all enabled venues reject an entry, the app does not create a local open trade; the Auto Trade runtime records the rejection reason. For exchange-backed trades, PENDING means the venue limit order is waiting; the background sync checks venue order status. The card shows per-exchange results and rejection reasons when available.

The dashboard can show Entry Price, Current/Close Price, Quantity, Position Value, per-exchange fill/margin/leverage/liquidation, unrealized/realized PnL, SL/TP, Opened, Closed and Time. Main-card PnL/quantity may be reference estimates; venue values are authoritative.

**Time** on a closed trade means the elapsed duration between opening and closing. It is not the clock time of day.

### Auto Trade

Auto Trade evaluates signals after a scan completes. When one or more exchanges are enabled in the Exchanges tab, each eligible candidate is routed to those venues independently using the global Demo/Live mode. If no venue is enabled, Auto Trade creates simulated paper positions only.

The bot only attempts a trade when all configured conditions pass: strategy/timeframe, direction, watchlist, minimum score, minimum quality, minimum TP1 R:R, daily symbol limit, cooldown, open-position limit and daily-loss guard. It is normal for a scan to produce no order when no candidate qualifies. The Auto Trade panel reports the active route and the latest cycle/rejection details; check the exchange-specific reason before changing filters or size. The open-position limit counts only positions opened by Auto Trade; unrelated manual positions do not consume the bot's quota. A same-symbol OPEN/PENDING position still blocks a duplicate bot entry. If an exchange rejects an entry, the bot stores the response status and venue-specific rejection reason in the latest runtime record instead of silently treating the failure as a paper trade.

Auto Trade depends on Auto Scan completing a scan cycle. If the scan is stuck, rate-limited or stale, the bot will not receive a fresh signal cycle. Demo mode should be verified before considering Live. A paper result or mock test does not prove that real fills will match.

### Movers

Movers ranks the available Binance USDⓈ-M contracts by their 24-hour price change. A large percentage move alone is not a trade signal; check trend, liquidity, volatility and risk levels too.

---

## 4. Signal plans and abbreviations

### Trading styles

| Short name | Full name | Meaning | Timeframes used by the current V4 scanner |
|---|---|---|---|
| Scalp | Scalping | Short-duration setup; seeks smaller moves and needs close monitoring | 5m entry, 15m momentum, 1h structure, 4h regime |
| Day | Day trading | Intraday setup; normally planned to be managed within the day | 15m entry, 1h momentum, 4h trend, 1d regime |
| Swing | Swing trading | Holds a move for a longer period than a scalp/day setup | 1h entry, 4h structure/momentum, 1d regime |
| Hybrid | V5 Hybrid | Quality-first multi-timeframe model | 15m entry, 1h setup, 4h structure, 1d regime; 5m optional refinement |

The timeframe labels are candle intervals:
- **5m** = each candle represents 5 minutes.
- **15m** = 15 minutes.
- **1h** = 1 hour.
- **4h** = 4 hours.
- **1d / 1D** = 1 day.

A timeframe is not a guaranteed holding time. A 1h entry means the setup uses the 1-hour candle for entry analysis; it does not mean the trade must close after one hour.

### Direction and plan terms

| Abbreviation | Full term | Meaning |
|---|---|---|
| LONG | Long position | Directional idea expects price to rise |
| SHORT | Short position | Directional idea expects price to fall |
| ENTRY | Entry price | Planned price to open the simulated position |
| MARKET | Market price | Latest observed market price |
| SL | Stop Loss | Price level intended to limit the loss |
| TP | Take Profit | Price level intended to take profit |
| TP1 | Take Profit 1 | First target; often used for partial profit-taking |
| TP2 | Take Profit 2 | Further target for the remaining position |
| SL % | Stop distance percent | Absolute percentage distance between Entry and SL |
| TP1 % | TP1 return percent | Direction-adjusted percentage distance from Entry to TP1 |
| TP2 % | TP2 return percent | Direction-adjusted percentage distance from Entry to TP2 |
| RR | Risk:Reward | Expected reward divided by planned risk |
| TP1 RR | TP1 Risk:Reward | Reward-to-risk ratio calculated to TP1 |
| TP2 RR | TP2 Risk:Reward | Reward-to-risk ratio calculated to TP2 |
| S | Support | Nearby price area where buyers may previously have defended price |
| R | Resistance | Nearby price area where sellers may previously have defended price |
| HTF | Higher Timeframe | A larger candle interval used to check the broader trend |
| TF | Timeframe | Candle interval, such as 15m or 4h |
| 24H | 24 hours | Rolling 24-hour ticker change, unless explicitly labelled as daily candle |
| O | Open | Opening price of the active daily candle |
| H | High | Highest price reached in the active daily candle so far |
| L | Low | Lowest price reached in the active daily candle so far |
| 7D / 30D / 1Y | 7 days / 30 days / 1 year | Daily-candle close-to-close change compared with current price |

### Example: how to read Entry, SL and targets

Suppose a LONG plan has:

~~~text
Entry = 100
SL    = 98
TP1   = 104
TP2   = 107
~~~

- Planned risk distance = 100 - 98 = 2, or **2%** of Entry.
- TP1 reward distance = 104 - 100 = 4, or **4%**.
- TP1 RR = 4 / 2 = **1:2**.
- TP2 reward distance = 107 - 100 = 7, or **7%**.
- TP2 RR = 7 / 2 = **1:3.5**.

For a SHORT, the direction is reversed: SL is above Entry and profit targets are below Entry. Percentages in the UI are direction-adjusted for targets; SL % is displayed as an absolute distance.

### Signal setup names

| Setup | Meaning |
|---|---|
| TREND FOLLOW | Higher-timeframe direction and trend strength support the same side |
| REVERSAL / MEAN REVERT | Evidence suggests a possible turn or move back toward an average/value area |
| MOMENTUM BREAK | Momentum indicators show a strengthening directional move |
| CONFLUENCE | Several signals agree, but the setup does not fit one of the labels above |

These are descriptive labels for the setup logic, not guarantees that a reversal or breakout will happen.

### Score and grade

**V4 / current default scanner:** the signal score is a heuristic assembled from timeframe-specific evidence. The current default minimum score is 50. A+ / A / B labels are quality categories assigned by the scanner; they are not percentages or win probabilities.

**V5 Hybrid:** uses a separate 100-point evidence model:
| Category | Weight | What it evaluates |
|---|---:|---|
| Market Regime | 15 | Whether the broader market environment is suitable/known |
| HTF Alignment | 20 | Agreement between higher timeframes |
| Market Structure | 20 | Break of structure, sweep/reclaim and swing evidence |
| Momentum | 15 | Direction and strength of momentum |
| Volume / Futures | 15 | Volume and available futures evidence |
| Entry / Risk | 15 | Entry quality and risk conditions |

V5 grade bands in the scoring module: **A+ 85–100, A 75–84, B 65–74, C below 65**. V5 also applies hard filters; a high score cannot override invalid/stale data, an unclosed candle, excessive spread, insufficient RR or a score below its threshold.

---

## 5. Market Structure explained

The Market Structure panel combines several different kinds of market evidence. Do not interpret all rows as the same type of measurement.

### Long / Short %

This is Binance **Global Long/Short Account Ratio**:
- **Long %** = share of accounts in the sampled Binance Futures account-ratio dataset that are net long.
- **Short %** = share that are net short.
- Example: Long 62% / Short 38% means more accounts are long in that dataset.

**It is not the amount of USDT held by long and short positions.** It does not mean 62% of all position value is long. The dashboard does not convert these account percentages into fictional dollar amounts.

### Buy / Sell and Vol

These values come from Binance USDⓈ-M Futures kline quote-volume fields for the selected timeframe:
- **Buy** = taker-buy quote turnover, in USDT.
- **Sell** = total quote turnover minus taker-buy quote turnover.
- **Vol** = total quote turnover for that candle, in USDT.
- Example: Buy 30M / Sell 29.5M / Vol 59.5M means the candle has about 59.5 million USDT quote turnover, of which about 30 million is taker-buy turnover.

The current candle can still be forming, so its volume may change before the candle closes. These are not guaranteed full completed-period totals while the candle is live.

### OI

**OI = Open Interest.** It estimates the outstanding quantity/value of open futures contracts that have not been closed or settled.

- **OI TOTAL** = cross-exchange USDT notional from Marketlight when available; otherwise it falls back to the sum of supported direct CCXT venue notionals, then Binance's own OI value. Overlapping aggregate and venue totals are never added together.
- **OI 1H / 4H** = percentage change calculated separately for each venue, then median-blended across Binance, Bybit and OKX when history is available. **OI 24H** prefers Marketlight's cross-exchange aggregate change, falling back to the same venue median when unavailable.
- **Venues** = number of direct exchange OI snapshots currently contributing to the fallback coverage; Marketlight's aggregate is treated as one independent total source, not added to those venue values.
- Rising OI means more contracts are open; it does **not** by itself mean price will rise.
- Falling OI means positions/contracts are being reduced; it does **not** by itself prove a reversal.
- OI can be missing if an exchange endpoint does not return enough history, the symbol is unsupported, or a source is rate-limited. Partial venue coverage is expected.

### Funding

**Funding Rate** is the periodic payment rate used to keep perpetual futures prices aligned with the underlying market. A positive rate commonly means longs pay shorts; a negative rate commonly means shorts pay longs. The exact next payment and amount depend on the contract and exchange rules.

High positive funding can indicate crowded longs; high negative funding can indicate crowded shorts. Funding alone is not a directional signal.

### Order Book / Book Imbalance

The order book lists resting bids and asks. The current context samples up to 20 visible levels:
- More bid notional than ask notional gives positive imbalance.
- More ask notional than bid notional gives negative imbalance.
- **Book +10%** is a snapshot imbalance, not proof that price will rise.
- Orders can be canceled or changed quickly; order-book depth is not guaranteed liquidity.

### LIQ — Liquidations

Liquidation data represents forced position closures:
- **L** = estimated notional of liquidated LONG positions.
- **S** = estimated notional of liquidated SHORT positions.
- **1H / 4H / 1D** = rolling one-hour, four-hour and one-day windows.
- Example: 1H L 500K / S 120K means the feed observed about 500,000 USDT of long liquidations and 120,000 USDT of short liquidations in that window.

The local Binance force-order WebSocket is **forward-only**: collection begins when the app connects. It is not historical exchange-wide liquidation data. If the app has just started, older portions of the 4H/1D windows are not available from this local buffer. Marketlight hourly liquidation data may be used as a historical fallback when available. If neither source provides a value, the UI should show unavailable rather than treating missing data as a real zero.

### Support and Resistance

- **S (Support)**: nearest confirmed local pivot low below the current/analysis price.
- **R (Resistance)**: nearest confirmed local pivot high above the current/analysis price.
- The pivot detector checks neighbouring candles on both sides, so the pivot is only confirmed after later candles exist.
- Levels are taken from the relevant strategy timeframe: Scalp 15m, Day 1h, Swing 4h (Hybrid uses 1h for the displayed setup context).
- These are technical reference levels, not guaranteed bounce or rejection prices.

---

## 6. Data sources, refresh and limitations

### Data sources

| Data | Source / method | Important limitation |
|---|---|---|
| Candles, prices, 24H ticker and movers | Binance USDⓈ-M public Futures REST via CCXT / Binance endpoints | Public API rate limits apply |
| Long/Short account ratio | Binance Futures data endpoint | Account percentage, not USDT position size |
| Buy/Sell/Vol | Binance Futures kline quote turnover and taker-buy quote turnover | Current candle can be incomplete |
| OI and funding | Public Binance derivatives endpoints; selected context may include Bybit/OKX | Some fields may be missing or delayed |
| Order book | Public order-book snapshot | Short-lived snapshot; orders can change |
| Multi-exchange context | CCXT public APIs for Binance USD-M, Bybit, OKX, Gate.io, MEXC, KuCoin Futures and Hyperliquid | Some venues can timeout or lack the matching contract |
| Marketlight derivatives/liquidation | Marketlight public API; attribution is CC BY 4.0 | Depends on provider availability and coverage |
| Local liquidations | Binance USD-M + Bybit linear public WebSockets | Sampled venue feeds; collected while app is connected, in-memory 24h only |
| Trade storage | SQLite by default; PostgreSQL if configured | Stores paper records and local exchange execution metadata; the exchange remains authoritative for actual orders and positions |

### Signal scan frequency

- Automatic scanning is enabled by default and the saved dashboard preference is restored at startup.
- The scanner waits about **90 seconds after a completed scan** before starting the next automatic scan.
- A scan can take longer depending on Binance response times, number of pairs, rate limits and optional context requests. Therefore, it is not a strict “every 90 seconds from the clock” schedule.
- The scanner analyses up to 26 top-volume USDT pairs per scan cycle.
- If Binance rate-limits the IP, the scanner pauses and retries after its cooldown. During that time the dashboard may show older signals or a scan warning.
- Market Structure refresh for a symbol is bounded by a 30-second cache. Some values are only refreshed when the symbol is requested or included in the scan.
- Price monitoring uses public WebSocket/REST paths separately from the signal scan.

### Why a card can say Loading

The dashboard fetches signals and market context separately. “Loading” can remain while a request is pending, the scan is still running, the server is unreachable, or the browser has stale state. Check the health endpoint and server logs before assuming that no signal exists.

### Rate limits and missing data

Do not repeatedly refresh or start several copies of the app to force faster updates. That can increase API requests and cause Binance IP cooldowns. Missing fields should be read as **not available**, not as zero or neutral evidence.

---

## 7. Fresh Windows laptop / Windows VPS setup

These steps are for Windows 10/11 or Windows Server with a desktop session.

### Step 1 — Install Git

1. Download Git for Windows: https://git-scm.com/download/win
2. Run the installer using the default options.
3. Open **Command Prompt** and check:

~~~bat
git --version
~~~

### Step 2 — Install Python

1. Download Python 3.12 (64-bit): https://www.python.org/downloads/windows/
2. During installation, tick **Add python.exe to PATH**.
3. Finish installation and open a new Command Prompt.
4. Check:

~~~bat
py --version
python --version
~~~

If the command is not found, reopen Command Prompt or repair the Python PATH installation.

### Step 3 — Clone this branch

Choose a folder where the app and its database can remain permanently, for example D:\Apps.

~~~bat
cd /d D:\Apps
git clone --branch feature/multi-exchange-demo-live --single-branch https://github.com/tuhinfay/Daily-Signal-by-Grok-AI.git
cd Daily-Signal-by-Grok-AI
~~~

If the folder already exists, update it instead of cloning again:

~~~bat
cd /d D:\Apps\Daily-Signal-by-Grok-AI
git fetch origin
git switch feature/multi-exchange-demo-live
git pull --ff-only origin feature/multi-exchange-demo-live
~~~

### Step 4 — Create the virtual environment and install packages

~~~bat
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install --upgrade pip setuptools wheel
.venv\Scripts\python.exe -m pip install -r requirements.txt
~~~

The virtual environment keeps this project's Python packages separate from other applications on the laptop/VPS.

### Step 5 — Start the application

~~~bat
start.bat
~~~

The script checks dependencies, Python syntax and port 8083. It starts the server hidden in the background and checks /health. It does **not** open a browser automatically.

Open the dashboard yourself:
- Same laptop: http://127.0.0.1:8083
- From another device on the same private network: http://WINDOWS-PC-LAN-IP:8083

Health check: http://127.0.0.1:8083/health

### Step 6 — Stop the application

Double-click stop.bat, or run:

~~~bat
stop.bat
~~~

Wait for the message that the service stopped and port 8083 is free before starting it again.

### Windows quick checklist

- [ ] Git installed
- [ ] Python 3.12 installed and on PATH
- [ ] Correct folder and feature/multi-exchange-demo-live branch
- [ ] .venv created
- [ ] requirements.txt installed successfully
- [ ] start.bat reports healthy
- [ ] Dashboard opens at 127.0.0.1:8083

---

## 8. Fresh Ubuntu / Debian VPS setup

These instructions use an SSH terminal on a fresh Ubuntu/Debian server.

### Step 1 — Install system packages

~~~bash
sudo apt update
sudo apt upgrade -y
sudo apt install -y git curl ca-certificates build-essential python3 python3-venv python3-pip python3-dev
~~~

Check versions:

~~~bash
python3 --version
git --version
~~~

Python 3.10+ is recommended; Python 3.12 is used in CI.

### Step 2 — Create the project directory and clone

~~~bash
sudo mkdir -p /opt/daily-signal
sudo chown -R "$USER":"$USER" /opt/daily-signal
git clone --branch feature/multi-exchange-demo-live --single-branch https://github.com/tuhinfay/Daily-Signal-by-Grok-AI.git /opt/daily-signal
cd /opt/daily-signal
~~~

For an existing installation:

~~~bash
cd /opt/daily-signal
git fetch origin
git switch feature/multi-exchange-demo-live
git pull --ff-only origin feature/multi-exchange-demo-live
~~~

### Step 3 — Install Python dependencies

~~~bash
cd /opt/daily-signal
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip setuptools wheel
.venv/bin/python -m pip install -r requirements.txt
~~~

### Step 4 — First run in the foreground

Run this first so you can see startup errors:

~~~bash
cd /opt/daily-signal
.venv/bin/python -m uvicorn api:app --host 0.0.0.0 --port 8083
~~~

Open:
- Dashboard: http://YOUR_VPS_IP:8083
- Health: http://YOUR_VPS_IP:8083/health

Stop foreground mode with **Ctrl+C**.

### Step 5 — Run persistently with systemd (recommended)

Create a service file:

~~~bash
sudo nano /etc/systemd/system/daily-signal.service
~~~

Paste this configuration. Replace YOUR_LINUX_USERNAME with the Linux account that owns /opt/daily-signal:

~~~ini
[Unit]
Description=Daily Signal by Grok AI
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=YOUR_LINUX_USERNAME
WorkingDirectory=/opt/daily-signal
Environment=PYTHONUNBUFFERED=1
ExecStart=/opt/daily-signal/.venv/bin/python -m uvicorn api:app --host 0.0.0.0 --port 8083
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
~~~

Save and enable:

~~~bash
sudo systemctl daemon-reload
sudo systemctl enable --now daily-signal
sudo systemctl status daily-signal
~~~

View logs:

~~~bash
sudo journalctl -u daily-signal -f
~~~

Stop / start / restart:

~~~bash
sudo systemctl stop daily-signal
sudo systemctl start daily-signal
sudo systemctl restart daily-signal
~~~

### Step 6 — Firewall and safe access

If using UFW and you intentionally need direct access to port 8083:

~~~bash
sudo ufw allow OpenSSH
sudo ufw allow 8083/tcp
sudo ufw status
~~~

Do not enable UFW until you have allowed SSH, or you may lock yourself out.

**Security warning:** the dashboard has a backend username/password login and an HttpOnly session cookie, but you should still use a unique APP_PASSWORD, HTTPS, a firewall and preferably VPN/private-network access. Do not expose the service directly to the public internet without a properly configured reverse proxy and access controls. Never put exchange API secrets in browser JavaScript or source control.

---

## 9. macOS local setup

Install Git and Python 3.12 (for example, from the official Python installer or Homebrew), then open Terminal:

~~~bash
git clone --branch feature/multi-exchange-demo-live --single-branch https://github.com/tuhinfay/Daily-Signal-by-Grok-AI.git
cd Daily-Signal-by-Grok-AI
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m uvicorn api:app --host 127.0.0.1 --port 8083
~~~

Open http://127.0.0.1:8083. Press Ctrl+C in Terminal to stop.

---

## 10. Start, stop, update and logs

### Windows

| Task | Command |
|---|---|
| Start | start.bat |
| Stop | stop.bat |
| Update code | Stop the app, back up .env and the active database, then update/extract the intended feature/multi-exchange-demo-live build without overwriting local secrets or data |
| Update dependencies | .venv\Scripts\python.exe -m pip install -r requirements.txt |
| Check health | Open http://127.0.0.1:8083/health |

Windows log files:
- logs\server.log
- logs\server-error.log
- PID file: logs\server.pid

### Ubuntu / Debian with systemd

| Task | Command |
|---|---|
| Start | sudo systemctl start daily-signal |
| Stop | sudo systemctl stop daily-signal |
| Restart | sudo systemctl restart daily-signal |
| Status | sudo systemctl status daily-signal |
| Live logs | sudo journalctl -u daily-signal -f |

Update:

~~~bash
cd /opt/daily-signal
sudo systemctl stop daily-signal
git fetch origin
git pull --ff-only origin feature/multi-exchange-demo-live
.venv/bin/python -m pip install -r requirements.txt
sudo systemctl start daily-signal
sudo systemctl status daily-signal
~~~

### Health check

The health endpoint returns basic server status, whether a scan is running, whether auto scan is enabled, and the selected database backend:

~~~bash
curl http://127.0.0.1:8083/health
~~~

Expected response is JSON with status set to ok. A healthy HTTP server does not mean every market-data provider is currently returning data.

---

## 11. Database, backups and migration

### SQLite (default)

- No separate database server is required.
- Default database file: **daily_signal.db** in the application's working directory.
- Set DATA_DIR to use another persistent folder.
- Keep the project/database directory on persistent disk. Do not put the database inside a temporary directory.

Example backup while the application is stopped:

~~~bash
cp daily_signal.db daily_signal-backup-$(date +%F).db
~~~

On Windows, copy daily_signal.db to a safe backup folder after stopping the app.

### PostgreSQL / Neon (optional)

Set either DATABASE_URL or NEON_DATABASE_URL to a PostgreSQL connection string. Example format (replace all placeholders with your own credentials):

~~~text
postgresql://USER:PASSWORD@HOST:5432/DATABASE?sslmode=require
~~~

The application attempts PostgreSQL when a valid URL is configured. If PostgreSQL cannot be initialized, the current database layer logs the failure and falls back to SQLite. Check startup logs to confirm which backend is active.

Never commit a real database URL, password or API secret to Git. Use environment variables or your hosting provider's secret settings.

### Important backup rule

Before replacing a VPS, deleting a folder, switching database backend or reinstalling:
1. Stop the app.
2. Identify the active backend from /health or startup logs.
3. Back up the SQLite database file or take a PostgreSQL backup.
4. Keep a copy outside the project directory.
5. Restore and verify the data before deleting the old server.

Changing from SQLite to PostgreSQL does not automatically copy existing trades. A separate migration/export-import process is required.

---

## 12. Configuration and V5 mode

### Current default V4 configuration

The following values are defined in config.py:

| Setting | Default | Meaning |
|---|---:|---|
| TOP_N_PAIRS | 30 | CLI scanner's default number of pairs |
| MIN_VOLUME_USDT | 12,000,000 | Minimum 24h quote-volume filter |
| MIN_SCORE | 50 | Minimum V4 signal score |
| DEFAULT_LEVERAGE | 10 | Default paper-trade leverage setting |
| MAX_LEVERAGE | 150 | Application upper cap; actual symbol limit can be lower |
| RISK_PER_TRADE_PCT | 1.0 | Default risk percentage constant |
| ATR_SL_MULTIPLIER | 1.5 | Stop distance fallback multiplier |
| ATR_TP1_MULTIPLIER | 2.0 | TP1 fallback multiplier |
| ATR_TP2_MULTIPLIER | 3.5 | TP2 fallback multiplier |
| MIN_RR | 1.25 | Minimum TP1 reward-to-risk in the V4 risk calculator |

The web scan loop currently requests up to 26 pairs per scan. Config constants can have different purposes in the CLI scanner and web app.

### Technical indicator settings

| Name | Default | Meaning |
|---|---:|---|
| RSI_PERIOD | 14 | RSI lookback length |
| RSI_OVERSOLD | 38 | Oversold threshold used by signal logic |
| RSI_OVERBOUGHT | 62 | Overbought threshold used by signal logic |
| EMA_FAST / MID / SLOW / TREND | 9 / 21 / 50 / 200 | Exponential moving-average periods |
| MACD_FAST / SLOW / SIGNAL | 12 / 26 / 9 | MACD settings |
| ADX_PERIOD | 14 | ADX lookback |
| ADX_TREND_THRESHOLD | 18 | Trend-strength threshold |
| ADX_STRONG | 25 | Strong-trend threshold |
| BB_PERIOD / BB_STD | 20 / 2.0 | Bollinger Bands period and standard deviation |
| VWAP_WINDOW | 48 | Rolling VWAP candle window |
| VOLUME_PROFILE_WINDOW | 48 | Rolling volume-profile candle window |
| VOLUME_PROFILE_BINS | 24 | Price bins used by the POC proxy |
| STRUCTURE_WINDOW | 20 | Prior-candle structure reference window |

These are algorithm settings, not universal trading rules. Changing them changes signal behaviour and should be followed by tests and historical/forward evaluation.

### V5 is opt-in

V5 is disabled by default. The current default application path remains the V4 Scalp/Day/Swing scanner unless V5 is explicitly enabled.

V5 settings currently include:
- Hybrid timeframe plan: 1D regime, 4H structure, 1H setup, 15M entry and optional 5M refinement.
- Minimum score 75/100.
- Minimum RR 1:2.
- Maximum spread 0.10%.
- Maximum two open V5 paper positions.
- V5 risk sizing target 0.5% per trade, rounded down to exchange quantity step and checked against exchange minimum quantity/notional.
- Simulated paper execution only.

To enable V5 for an isolated test session in Linux:

~~~bash
cd /opt/daily-signal
sudo systemctl stop daily-signal
V5_ENABLED=true .venv/bin/python -m uvicorn api:app --host 0.0.0.0 --port 8083
~~~

This foreground command is for a temporary test; it does not change the systemd service configuration. To persist V5 mode, add the environment variable to the service's [Service] section, then run daemon-reload and restart.

For Windows, set the variable in the same Command Prompt before running start.bat:

~~~bat
set V5_ENABLED=true
start.bat
~~~

To return to default V4 mode in that Command Prompt:

~~~bat
set V5_ENABLED=false
start.bat
~~~

V5 should be evaluated in a separate staging/paper environment. Do not treat a successful unit test or historical backtest as proof of profitability. The V5 forward-validation endpoint requires at least 30 elapsed days and 30 closed paper trades before it can report READY_FOR_REVIEW.

---

## 13. Tests and developer commands

Activate the virtual environment, then run from the repository root.

### Compile Python files

~~~bash
python -m compileall -q api.py scanner tests scripts
~~~

### Run all unit tests

~~~bash
python -m unittest discover -s tests -v
~~~

### Embedded dashboard JavaScript syntax check (optional)

This check needs Node.js installed. It is also included in the GitHub Actions workflow.

~~~bash
python -c "import re; from api import PAGE; open('/tmp/daily-signal-dashboard.js', 'w').write(re.findall(r'<script>(.*?)</script>', PAGE, re.S)[-1])"
node --check /tmp/daily-signal-dashboard.js
~~~

On Windows, use a suitable temporary file path such as %TEMP%\daily-signal-dashboard.js in the Python command.

### Historical V5 Hybrid backtest

Prepare four CSV files with these columns:

~~~text
timestamp,open,high,low,close,volume
~~~

Use UTC timestamps, candle open times, oldest-to-newest ordering and the same symbol across files. The 1D file needs at least 205 completed daily candles for the daily EMA200 regime logic. Optional funding CSV columns: timestamp,funding_rate (decimal funding rate at settlement timestamps).

Example:

~~~bash
python scripts/run_v5_backtest.py --symbol BTCUSDT --15m btc_15m.csv --1h btc_1h.csv --4h btc_4h.csv --1d btc_1d.csv --funding btc_funding.csv --spread-pct 0.05
~~~

The backtest uses next-15m-open fills, estimated mark-price gap checks, explicit fee/slippage and supplied/assumed spread. It does not reconstruct historical order-book spread and mark price unless equivalent source data is supplied. Results are research estimates, not proof of future performance.

See [BACKTEST_GUIDE.md](BACKTEST_GUIDE.md) for the general backtest command and assumptions.

### V5 forward validation

After running V5 paper trading, query:

~~~bash
curl http://127.0.0.1:8083/api/v5/forward-validation
~~~

The endpoint reports COLLECTING_FORWARD_DATA until both maturity conditions are met: at least 30 elapsed days and at least 30 closed paper trades. See [V5_IMPLEMENTATION.md](V5_IMPLEMENTATION.md) for implementation and remaining validation work.

### CI workflow

GitHub Actions workflow: .github/workflows/v5-tests.yml. It installs requirements, compiles Python modules, checks embedded dashboard JavaScript with Node.js and runs the unit test suite for configured branch/PR events.

---

## 14. Troubleshooting

### Port 8083 is already in use

- Windows: run stop.bat from the same project folder. If it still reports another process, inspect the PID shown by PowerShell / Task Manager. Do not kill an unrelated application.
- Linux: check with sudo ss -ltnp | grep :8083 and stop the correct service/process.

### Windows start.bat closes but dashboard does not load

1. Open http://127.0.0.1:8083/health.
2. Check logs\server-error.log and logs\server.log.
3. Confirm that .venv\Scripts\python.exe exists.
4. Reinstall dependencies with .venv\Scripts\python.exe -m pip install -r requirements.txt.
5. Confirm that port 8083 is not occupied by another program.

### Python package installation fails

- Check internet connectivity.
- Update pip using the virtual environment's Python.
- Use a supported 64-bit Python version.
- On Linux, install python3-dev, build-essential and python3-venv.
- Read the first package error; do not repeatedly reinstall without addressing it.

### Dashboard shows old signals / scan warning

- Check /health and the dashboard's last-updated time.
- Check server logs for Binance rate-limit messages.
- Wait for the retry cooldown; do not launch multiple app copies.
- Confirm Auto Scan is enabled in the dashboard.

### Auto Trade is ON but no exchange order appears

1. Open **Exchanges** and confirm the selected mode is the intended **Demo** or **Live** mode.
2. Confirm at least one venue is **CONNECTED** and its API connection toggle is **ON**. A connected but OFF venue receives no orders.
3. Open /api/position-mode after logging in; engine should be MULTI_EXCHANGE and enabled_exchanges should list the intended venue. In /api/auto-trade, engine should be MULTI_EXCHANGE_DEMO or MULTI_EXCHANGE_LIVE. SIMULATED means no venue is enabled.
4. Open /api/auto-trade after logging in. Check config.enabled, engine, execution_mode and runtime. The latest cycle reports NO_QUALIFIED_SIGNAL, REJECTED, MAX_OPEN_REACHED, PAUSED_DAILY_LOSS or ERROR as applicable.
5. Check the Auto Trade panel for the last rejection detail. Common causes include a symbol not listed on the selected venue, minimum amount/notional, leverage tier, insufficient available USDT, invalid SL/TP side, unsupported native attached protection, API permission or network errors.
6. Check that Auto Scan is ON and that a scan has completed recently. Auto Trade runs after a completed scan; an old last_updated timestamp or scanning=true for an unusually long time means the bot may not yet have received a fresh cycle.
7. Check that the candidate meets strategy, score, quality, direction, watchlist and minimum R:R settings. A high-scoring Binance signal may still be unavailable on another exchange.
8. Use the read-only Exchange Preflight before testing an order. Preflight checks balance, market, leverage tier, amount limits and native SL/TP support; it does not set leverage or place/cancel orders.
9. Do not lower safeguards or switch to Live just to force an order. First resolve the exact rejection reason in Demo.

### Market Structure values show —

Possible causes:
- Binance endpoint did not return that metric.
- The symbol is not supported by the relevant public endpoint.
- Binance or another provider rate-limited/timed out.
- OI history does not contain enough points to calculate a change.
- Marketlight or a cross-exchange venue is temporarily unavailable.

### Liquidation shows — or zero

The local stream begins collecting after the app successfully connects. It cannot reconstruct liquidation events from before startup. A zero means no matching event was counted in the available window; an unavailable marker means the source did not provide usable data. The Marketlight fallback also depends on its public API coverage.

### Database unexpectedly appears empty

- Check /health and startup logs for SQLite vs PostgreSQL.
- Confirm the process is using the expected working directory and DATA_DIR.
- If DATABASE_URL is invalid/unreachable, the application may fall back to a new local SQLite file.
- Restore from a backup only after stopping the app.

### Browser does not show latest UI

Hard-refresh the browser (Ctrl+F5 on Windows) and check that the VPS pulled the intended branch and commit.

---

## 15. API endpoints

These endpoints are served by the FastAPI application on port 8083.

| Endpoint | Method | Purpose |
|---|---|---|
| / | GET | Dashboard HTML |
| /health | GET | Server, scan and database status |
| /api/signals | GET | Current signals; optional style filter |
| /api/market-structure/{symbol} | GET | Refresh/read market context for one symbol |
| /api/price-monitor | GET | Price monitor status |
| /api/trades | GET | Paper and exchange-backed trade list/account context |
| /api/trades | POST | Create a paper trade or route to all enabled exchange venues |
| /api/trades/{id}/close | POST | Close a paper position or reduce/close venue positions |
| /api/trades/{id} | PATCH | Update local trade fields and supported venue protection amendments |
| /api/auto-trade | GET / POST | Read/save bot configuration, active execution route and latest runtime diagnostics |
| /api/exchanges | GET | Read connection, balance and available account/order status |
| /api/exchanges/settings | POST | Set Demo/Live mode and enable/disable venues after connection checks |
| /api/exchanges/{exchange_id}/test | POST | Read-only private API connectivity test |
| /api/exchanges/preflight | POST | Read-only symbol, balance, tier, amount and native-protection preflight |
| /api/position-mode | GET | Current execution engine, selected mode and enabled venues |
| /api/v5/forward-validation | GET | V5 forward-paper validation status |
| /scan | GET | Request a scan and redirect to dashboard |

Example health request:

~~~bash
curl http://127.0.0.1:8083/health
~~~

Example signals request:

~~~bash
curl "http://127.0.0.1:8083/api/signals?style=all"
~~~

Supported style filters depend on the selected scanner mode; common V4 filters are scalp, day and swing.

---

## 16. Disclaimer

Daily Signal by Grok AI is an educational market-analysis and trading-automation tool. It is not financial advice, investment advice or a recommendation to buy or sell any asset. Demo orders are simulated by the venue; Live orders can lose real funds. Cryptocurrency futures are highly leveraged and can result in rapid loss of capital, including liquidation. Verify every order, understand exchange-specific contract rules and never risk money you cannot afford to lose.


### Latest signal-card presentation notes

- The 24-hour daily-candle Open/High/Low and 7D/30D/1Y changes are displayed once on each Signal card, followed by Support (S) and Resistance (R) on that same line.
- Positive 7D/30D/1Y changes are green; negative changes are red. Support is green and Resistance is red.
- Signal cards show a compact trend label for each available timeframe: **15M, 1H, 4H and 1D**.
- These timeframe labels are calculated from the timeframe candle close and EMA9/EMA21 alignment:
  - **UP**: Close > EMA9 > EMA21.
  - **DOWN**: Close < EMA9 < EMA21.
  - **SIDE**: the three values do not form either strict alignment.
- UP/DOWN/SIDE is a simple trend-state description, not a prediction or entry signal by itself. A timeframe can be omitted when there is not enough candle data.
- In Market Structure, Long % is green and Short % is red. Buy/Sell notionals are colored according to which side has the larger value; total volume follows the dominant Buy/Sell side for quick reading. Liquidated Long (L) is green and Short (S) is red.
- Market Structure table columns use fixed widths and right-aligned numeric cells to keep percentages and USDT amounts visually aligned on narrow screens.
- In My Trades, Support and Resistance are shown on their own line below the daily-price summary: S in green, R in red. Closed-trade Opened/Closed/Time values retain the regular 12px text size while the gaps are kept compact.


## Dashboard password and account reset

The dashboard uses backend username/password authentication and an HttpOnly session cookie. Configure a unique password before any internet-facing deployment:

- Set APP_USERNAME and a strong, unique APP_PASSWORD in the local .env or hosting provider's secret settings.
- Do not use a sample/default password on a public server.
- The session expires after 12 hours.
- Serve the dashboard over HTTPS and restrict network access with a firewall or VPN.
- Never publish .env, API keys, database URLs or exchange secrets in GitHub, screenshots or chat.

The Account tab includes **Clear All Trade & Account Data**. It asks for the dashboard password again, then permanently deletes local trade/account records and resets the local simulated account. It does not delete orders or positions from an exchange account. Before using it, separately verify and manage any exchange positions/orders in the exchange itself. This local reset cannot be undone.

---

## 17. Multi-exchange Demo/Live futures execution

This branch supports **Bybit and Binance USD-M Futures only** for optional exchange-backed execution. Bitget has been retired from the exchange registry and UI. Public market scanning and public liquidation data do not require exchange API credentials.

### Safe defaults and routing

- The default account mode is **Demo**.
- Default profit-taking allocation: TP1 closes 40%, TP2 closes 50% of the remaining position, and the final 30% is managed as a trailing runner. After TP1, a 0.25% fee-buffered stop is requested beyond average entry; this is not a guaranteed net-profit promise.
- Default DCA remains OFF. If deliberately enabled, the starting values are 1.5% adverse spacing, at most 2 adds, and 1.5x Martingale sizing (editable from 1.0x to 5.0x); DCA increases exposure and can increase losses.
- Bybit and Binance Demo/Live account modes are available, but **all exchange toggles are OFF by default**.
- On the first run after this update, a one-time settings migration removes the retired Bitget entry and turns both supported exchanges OFF. Manual ON/OFF choices are preserved after that migration.
- Changing Demo/Live mode turns all exchange toggles OFF.
- With no exchange enabled, Manual Trade and Auto Trade remain in local paper/simulation mode; no exchange orders are sent.
- Only a venue explicitly enabled by the user can receive orders. Live mode can use real funds, so verify the selected mode before enabling a venue.

### Execution checks

Before sending an entry, each selected venue is handled independently:

- Correct Demo or Live client; no silent fallback between environments.
- Active USDT-settled perpetual market and venue-specific symbol mapping.
- Contract size, amount/price precision, minimum/maximum quantity and notional.
- Leverage tier for the requested position value; optional per-venue maximum leverage.
- Available USDT balance, estimated margin and fee reserve.
- Margin mode and hedge/position-side parameters for the specific exchange.
- Native attached Stop Loss support. TP2 is app-managed and is deliberately not attached as a full-position venue take-profit because the strategy scales out in stages.
- Order ID, status, filled quantity/notional and later venue position/protection synchronization.

A venue without verifiable native attached Stop Loss support is rejected before entry. The app will not deliberately open an unprotected position as a fallback. A read-only preflight is available at POST /api/exchanges/preflight; it does not set leverage and does not create, modify or cancel orders.

### Venue support

| Venue | Account modes | Notes |
|---|---|---|
| Bybit | Demo and Live | Uses Bybit Demo Trading (not the separate Testnet environment); hedge positionIdx and venue protection parameters |
| Binance USD-M Futures | Demo/Testnet and Live | Demo uses the USD-M Futures Testnet credentials; execution is gated by the installed CCXT adapter's native Stop Loss support |

Additional limitations:
- TP1 and TP2 partial-profit triggers are app-managed and require the VPS application to remain online. TP1 closes 40% of the original size; TP2 closes 50% of the remaining position (30% of the original size), leaving a 30% runner.
- After TP1, the app requests a stop 0.25% beyond average entry (LONG above / SHORT below) to help cover round-trip costs, then starts a 0.3% trailing callback by default. Actual net profit is not guaranteed because fee tier, slippage, spread and funding vary.
- Bybit native trailing uses the position trading-stop endpoint; Binance USD-M uses a native trailing-stop-market order. Confirm actual protection on the exchange Demo account before Live use.
- Venue PnL, fills, quantity, margin, leverage and liquidation values are authoritative. Local PnL estimates can exclude fees, funding and slippage.
- A position closed directly on the exchange may need the app's next synchronization/reconciliation cycle before local trade history is fully reconciled.

### Configure exchange credentials

1. Stop the app before editing credentials.
2. Create the private .env file from the template: copy .env.example to .env only if .env does not already exist. Keep the real .env local to the VPS; never upload it to GitHub.
3. Add credentials for only the exchange and mode you intend to use.
4. Restart the app so the backend reloads .env.
5. Open **Exchanges**, choose Demo, press **Test API**, confirm CONNECTED and manually turn ON the venue.

Variable names:

| Exchange | Live variables | Demo variables |
|---|---|---|
| Bybit | BYBIT_API_KEY, BYBIT_SECRET_KEY | BYBIT_DEMO_API_KEY, BYBIT_DEMO_SECRET_KEY |
| Binance USD-M Futures | BINANCE_API_KEY, BINANCE_SECRET_KEY | BINANCE_DEMO_API_KEY, BINANCE_DEMO_SECRET_KEY |

Demo and Live credentials must be separate. Bybit Demo Trading is not the same as Bybit Testnet. Binance Demo variables refer to the USD-M Futures Testnet environment. Retired Bitget variables left in a local .env are ignored; remove them manually from the local .env only if you have verified the file and intend to clean it. The GitHub .env.example contains no Bitget variables.

Use the minimum permissions required:
- Read permission for account/balance and position visibility.
- Trade permission only on the key intended for order execution.
- Keep withdrawal and transfer permissions disabled.
- Bind the key to the server's fixed public IP where possible.
- Never commit .env or paste API secrets into chat, tickets or logs. If exposed, revoke the key immediately.

### Liquidation data sources

The liquidation panel displays the direct Binance USD-M public force-order stream and Bybit public linear-perpetual allLiquidation stream as one exchange-feed total, while keeping Marketlight aggregate values separate to avoid double counting. Bybit subscribes to the 100 highest-turnover USDT perpetuals, with a small fallback list if ticker discovery is unavailable. These public streams require no API keys, are sampled by the exchanges, are forward-only and retained in memory for up to 24 hours; they are not a complete historical liquidation archive. CoinGlass real-time liquidation WebSocket access requires a Standard or higher API plan, so it is not included as a free source.

### Safe deployment/update procedure

When downloading the branch ZIP manually on Windows or a VPS, use:

https://github.com/tuhinfay/Daily-Signal-by-Grok-AI/archive/refs/heads/feature/multi-exchange-demo-live.zip

1. Stop the running application.
2. Back up the active database and existing .env.
3. Extract the new ZIP into a **new folder** first; do not overwrite the old project in place.
4. Preserve the correct .env and configured database location.
5. Install/update dependencies using the new project's virtual environment: python -m pip install -r requirements.txt.
6. Start the new project and verify /health, login, /api/exchanges and the Exchanges tab.
7. Confirm Demo mode is selected and both exchange toggles are OFF before manually enabling a venue.
8. Keep the old project and backups until the new app and database are confirmed healthy.

Never copy .env or a live database into a public repository or ZIP.

### Official references

- Bybit Demo API: https://bybit-exchange.github.io/docs/v5/demo
- Bybit all-liquidation WebSocket: https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation
- Binance USD-M Futures API: https://developers.binance.com/docs/derivatives/usds-margined-futures/general-info
- CoinGlass liquidation WebSocket plans: https://docs.coinglass.com/reference/ws-liquidation-order


---

### Optional Scalping Full-Exit Mode
- Manual trades and Auto Trade can optionally use a single-target scalping mode that closes **100% of the remaining position** at the configured TP percentage; it does not use partial TP1/TP2 allocation.
- TP and SL percentages are calculated from the current average entry. After each successful DCA, both levels are recalculated from the new weighted-average entry.
- This mode is OFF by default. The exchange SL is installed natively where supported, but the single TP trigger and full-close action are app-managed: keep the VPS price monitor running. Configure the TP/SL percentages and verify the resulting exchange protection in Demo before using Live.

### Traditional and Hybrid Smart DCA
- DCA remains optional in both **Manual Trade → Advanced** and **Auto Trade → Advanced**. Users can choose **Traditional · Fixed %** or **Hybrid Smart · 1H + 4H**; Traditional remains the default so existing behaviour is preserved.
- Traditional mode retains the percentage-gap trigger, sizing multiplier, maximum order count, catch-up and reference selection.
- Hybrid Smart uses 4H swing Support/Resistance as the higher-timeframe zone and 1H swing levels for refinement. ATR sizes the zone; a 1H rejection/reclaim candle, RSI direction and volume ratio contribute to the confirmation score.
- Fixed % fallback is used only when the required 1H/4H zone history is unavailable and the fallback option is enabled. If zones are misaligned, invalidated or lack confirmation, the engine waits instead of placing a blind percentage add.
- Hybrid Smart has a configurable cooldown (default **300 seconds**) and one-fill-per-zone protection. The same zone cannot trigger another add until price leaves the zone and retests it. Set cooldown to 0 only if you deliberately want to disable the time delay; zone re-entry protection remains active.
- Maximum add count can be configured up to **100** (default remains 2). The existing 1.5x sizing multiplier remains the default; DCA increases exposure and liquidation risk, so use conservative position sizes and order limits.
- The three references remain distinct: **Original First Entry** (confirmed initial fill, immutable after the first DCA), **Current Average Entry** (weighted average of all confirmed fills), and **Previous DCA Fill** (last confirmed add fill). These values are displayed on running and closed trades. Pending or rejected orders do not become a DCA fill reference.
- Smart catch-up still prevents a burst of missed percentage orders when price gaps across multiple original-entry levels. It places at most one add per decision and advances the next reference step.
- Hybrid zone candles come from the scanner's cached public 1H/4H candle context. Order sizing and fills use the selected execution exchange's own ticker and confirmed order/position data. This keeps analysis and venue execution separate; small venue-to-venue price differences can remain.
- Neither DCA mode guarantees a fill at the exact low/high. Exchange latency, spread, slippage, fees, funding and liquidation remain relevant risks.

### Exchange execution latency
- Entry execution reuses short-lived market metadata, leverage-tier and confirmed symbol-setting caches, while sizing from the selected exchange's executable-side ask (LONG) or bid (SHORT) quote when available; the confirmed fill average becomes the trade's actual entry reference.
- A full close uses the exchange position size and submits a reduce-side market order. If the exchange response confirms the full fill, the hot path skips a redundant second position fetch.
- Conditional stop/trailing cleanup and detailed close fill/fee/funding accounting are reconciled in the background after the close confirmation. Cleanup and accounting remain retryable; the user-facing close request no longer waits for every history and cancellation endpoint.
- These optimizations reduce avoidable round trips but cannot remove exchange/network latency or guarantee a specific execution price.

## 18. Current release notes and exact configuration (3 December 2026)

This section records the current feature-branch behaviour so a fresh install or future maintainer can configure the same release consistently.

### Current exchange configuration

- Supported exchange execution venues: **Bybit and Binance USD-M Futures**. Bitget is retired and is not offered in the exchange registry/UI.
- Account mode defaults to **Demo**.
- Bybit and Binance are both **OFF by default**. A user must test the relevant API connection and manually enable a venue before it can receive orders.
- Switching between Demo and Main / Live turns all exchange toggles OFF again. Re-enable only the intended venue after checking the selected mode.
- With all venues OFF, manual and automatic trades remain local paper/simulation trades. No exchange order is sent.
- Bybit Demo uses Bybit Demo Trading credentials. Binance Demo uses USD-M Futures Testnet credentials. Live credentials are separate.
- Existing Bitget keys in a private local .env are not used by the current exchange registry. The sample configuration no longer contains Bitget entries.

### Login defaults

For a fresh local setup, the application currently uses:
- Username: `admin`
- Initial fallback password: `4980`

The backend reads `APP_USERNAME` and `APP_PASSWORD` from the process environment / local .env. If `APP_PASSWORD` is set in that environment, it overrides the fallback. Change the initial password to a strong, unique value before exposing the dashboard beyond a trusted private network. Do not put a real password in a tracked file.

Example private local .env entries:

~~~dotenv
APP_USERNAME=admin
APP_PASSWORD=replace-this-with-a-strong-private-password

BYBIT_API_KEY=
BYBIT_SECRET_KEY=
BYBIT_DEMO_API_KEY=
BYBIT_DEMO_SECRET_KEY=

BINANCE_API_KEY=
BINANCE_SECRET_KEY=
BINANCE_DEMO_API_KEY=
BINANCE_DEMO_SECRET_KEY=
~~~

The values above are placeholders except for the documented fresh-install fallback. Put actual API credentials only in your private local .env or hosting-provider secret settings. Never paste credentials into README, .env.example, GitHub issues, screenshots or chat.

### .env versus .env.example — important

- **.env.example belongs in GitHub:** it is a safe template with blank credential fields and documented variable names.
- **.env belongs only on the VPS / local machine:** it contains private login and exchange credentials.
- The repository .gitignore excludes `.env` and `.env.*`, with an explicit exception for `.env.example`. This prevents accidentally committing local secrets.
- Do not rename the tracked template to `.env` in GitHub and do not commit a real `.env`. A GitHub-hosted `.env` would expose secrets to anyone with repository access and potentially to the public.
- On a new VPS, copy the template to a local `.env` once, then fill it privately. On an existing VPS, **do not overwrite an existing .env**; preserve its credentials and change only the specific variables you intentionally need to update.
- After creating or editing the private .env, restart the application so the backend reloads the values.

Windows copy command (run inside the project folder, and only when .env does not already exist):

~~~bat
if not exist .env copy .env.example .env
notepad .env
~~~

Linux copy command (run inside the project folder, and only when .env does not already exist):

~~~bash
test -f .env || cp .env.example .env
nano .env
~~~

### Current liquidation feed implementation

The dashboard's direct exchange liquidation feed combines:
- Binance USD-M Futures public `!forceOrder@arr` WebSocket.
- Bybit public linear-perpetual `allLiquidation` WebSocket, subscribing to the 100 highest-turnover USDT perpetual symbols where ticker discovery succeeds, with a small fallback list.
- Signal and My Trades show one Long/Short pair per timeframe. Marketlight's cross-exchange aggregate is preferred when available; otherwise the direct Binance + Bybit WebSocket total is used. These overlapping sources are not added together, which would double-count some venue events.
- Bybit liquidation side mapping follows the Bybit stream convention: `Buy` indicates a liquidated long position; `Sell` indicates a liquidated short position.
- The direct collector is forward-only and keeps up to 24 hours of events in memory while connected. It is not a historical archive and cannot recover events from before startup.
- These public streams do not require private API credentials. CoinGlass real-time liquidation WebSocket is not included because access requires a paid Standard-or-higher plan.

### Movers Advanced View — historical range and reversal context

The Movers tab keeps its compact Top Gainers / Top Losers layout by default. The chart icon opens one shared Advanced View for every listed mover; closing it returns to the compact layout.

Advanced data is fetched on demand from Binance USDⓈ-M Futures daily klines and cached for 15 minutes. The historical calculations use **completed 1D candles only**. Binance 1D candles open at 00:00 UTC, matching the agreed Bangladesh 06:00 daily boundary. The live ticker price is compared with those completed candle closes.

For each mover, Advanced View shows:
- Current price and 24-hour quote volume.
- Price change over 1D, 2D, 3D, 4D and 7D horizons.
- Completed-candle 7D high/low and 20D high/low range context, including current position within the 20D range.
- ATR(14) as a volatility gauge and RSI(14) as momentum context.
- Momentum state (strengthening/slowing), reversal clues from RSI and completed-candle body/wick behaviour, and alerts when price is outside the recent 7D range or makes an unusually large daily move.

**Interpretation limits:** these are descriptive market-context signals, not guaranteed reversal predictions or trade entries. “Reversal risk” means a clue worth checking, not confirmation. The range/ATR values are historical, and live price can move beyond them. If there are not enough valid completed daily candles or Binance data is unavailable, the UI shows “—” / an unavailable state rather than inventing values.

Historical requests are made only after Advanced View is opened, not on every dashboard refresh. The endpoint caches the result for 15 minutes to reduce repeated REST calls. A first load can take longer because it fetches history for the current Gainers and Losers universe; the VPS must remain online while the request is running. If Binance rate limits the request, some symbols can remain unavailable until the next refresh window.

### My Trades presentation

- The My Trades value label is **Position Value** (not “Target Position Value”).
- The label change is presentation-only; it does not change position sizing, notional calculations, quantities or PnL calculations.

### Exchange dashboard, position linkage and execution responsiveness

- The Exchange tab presents each connected venue in a compact account card. **Open Positions**, **Open Orders** and **Recent Orders** are collapsed by default.
- Each disclosure state is stored in the browser's local storage per exchange and section. Expanding a section remains expanded across dashboard refreshes and page reloads on that browser until it is collapsed again.
- My Trades shows the premium exchange-linked position panel only when an actual venue order ID is present. Paper-only trades and rejected/unlinked exchange attempts do not display an exchange execution panel.
- Closing a linked exchange-backed trade sends a reduce-only close against the recorded venue execution. This explicit exit remains available even when the exchange's entry toggle is OFF; OFF prevents new entries, it must not disable an emergency exit. The UI confirms that the linked exchange position will be closed before sending the request.
- Independent Bybit and Binance entry requests are now submitted concurrently, so one slow venue does not needlessly wait for the other venue's preflight and order submission. Each venue still reports its own success/failure independently.

### VPS outage and protective-order limits

- Native Stop Loss is attached at exchange entry. TP2 is intentionally app-managed so it can close only 50% of the remaining position; the VPS must be online when TP2 is reached. Confirm the venue's **actual open position and attached protection** after entry; a successful app response alone is not enough.
- TP1 and TP2 partial-profit triggers require the VPS application to remain online. If the VPS stops, those app-managed triggers cannot run. After TP1, the app requests exchange-native fee-buffered SL and trailing protection; verify both directly on the venue.
- For positions that must remain protected during a VPS outage, use exchange-native stop-loss / take-profit protection and verify it on the exchange itself. Do not rely only on the dashboard's paper values or in-memory triggers.
- Restarting the VPS does not automatically guarantee the app has reconciled every open position. After restart, check the Exchanges tab and My Trades against the exchange's actual positions and open orders before enabling new entries.
- Exchange API keys should have futures trading permission only, withdrawals disabled, and IP restrictions where supported. Keep emergency exchange web access available independently of the VPS.

### Validation recorded for this release

The feature branch was validated with:
- **74 automated tests passing** in the latest full feature-branch test run.
- Python compile check passing.
- Dashboard JavaScript syntax validation passing.
- Git diff whitespace check passing.
- GitHub Actions “Application syntax checks” run 95 completed successfully after the exchange UI and execution updates; the latest full test workflow also completed all 74 unit tests successfully.
- Read-only public WebSocket connectivity checks: Binance force-order stream connected; Bybit linear liquidation subscription acknowledged; Bybit ticker discovery returned symbols.

These checks do not guarantee exchange order acceptance or profitability. No Live order was submitted as part of these validations. A GitHub code update does not deploy or restart an already-running VPS application.

### Safe update checklist for the existing Windows VPS

1. Identify the exact active project folder and branch before changing files.
2. Stop the application using that installation's stop procedure.
3. Back up the active database and preserve the existing private .env separately.
4. Confirm the target branch is `feature/multi-exchange-demo-live`; do not update `main`.
5. Fetch the latest feature-branch code and update only after confirming the local working tree will not be overwritten. If the folder contains uncommitted work, use a separate clean deployment folder instead of reset/clean/overwrite commands.
6. Install dependencies with that installation's virtual-environment Python: `.venv\\Scripts\\python.exe -m pip install -r requirements.txt`.
7. Confirm the private .env and database path are still correct. Never replace an existing .env with the example file.
8. Start the intended installation and check `/health`, login, the Exchanges page and the selected Demo mode.
9. Confirm both exchange toggles are OFF before any manual enabling.
10. Keep the previous project folder and backups until the new installation and its data are verified. Do not delete old folders or worktrees merely because a newer GitHub commit exists.

**Branch policy for this project:** current feature work belongs on `feature/multi-exchange-demo-live`. Do not commit or deploy these changes to `main` unless the repository owner explicitly asks for that.


### Exchange position cards and contract-agreement retry safety

- Exchange Open Positions now show the position's USDT notional value, entry price, quantity, leverage, and unrealized PnL in a compact card. Positive PnL is green, negative PnL is red, LONG is green, and SHORT is red.
- The displayed position value uses the venue's reported notional when available, otherwise contracts × contract size × entry price. If the exchange does not provide enough data, the value is shown as unavailable rather than guessed.
- Bybit contract Trading Terms / agreement errors (including retCodes 110123, 110125, and 110126) are stored as a per-symbol, per-exchange block in the app database. Subsequent signals for that symbol skip the blocked venue instead of repeatedly sending rejected orders; other eligible exchanges and symbols continue normally.
- The agreement block is not auto-cleared and the app never signs terms on the user's behalf. Accept the relevant contract agreement directly in Bybit first; then use that symbol's **Clear after accepting terms** control on the Exchange dashboard. The action only clears the local retry block; it does not sign or accept terms for you. This is intentionally conservative to prevent retry loops.

### Multi-timeframe trade context and indicator display

- Signal cards and Running/Closed Trades display trend badges in this order: **5M → 15M → 1H → 4H → 1D → HTF**. Running trades refresh their timeframe trend snapshot; closed trades retain the snapshot captured at close.
- My Trades also displays the trade's **Entry timeframe** separately from the trend badges, so the execution timeframe is clear.
- ADX and RSI values use consistent strength/direction colors on Signals and My Trades. Liquidation rows show Long/Short amounts without exposing feed/provider names.
- ATR and Supertrend are calculated in scanner/indicators.py. Standard strategy scoring awards Supertrend direction points on the selected structure and entry frames. The Hybrid V5 score now includes a separate 8-point Supertrend alignment category, averaging 4H structure and 15M entry direction; missing/mixed evidence earns partial or zero credit rather than an assumed pass.


### TradingView chart and signal-copy interaction

- A normal tap on a signal's **Chart** control opens that coin's Binance USDⓈ-M Futures chart directly on TradingView.
- Press and hold the same control for about 1.2 seconds to copy a public-ready signal post. It includes a short strategy-specific opening hook, coin name/symbol, LONG/SHORT, Scalp/Day/Swing style, entry zone, SL, TP1, TP2, TP1 R:R, a concise trade plan and coin/market-related hashtags.
- The copied text is informational and includes a risk reminder; it does not claim a guaranteed result or fabricate a win rate.
- The two separate community-indicator links were removed. The app does not attempt to inject community Pine Script indicators into TradingView; only **Open chart in TradingView** remains.

### Movers Advanced View — readability and 7-day watch plan
- Advanced Movers shows 1D/2D/3D/4D/7D returns in a compact five-column row so daily returns do not overlap on mobile.
- 24-hour quote volume is abbreviated as K / M / B (for example 267.69M or 4.72B).
- Current price is formatted with up to five decimal places rather than two; this reduces low-priced contracts displaying as `0`, but does not replace Binance tick-size precision formatting.
- Advanced labels use compact English descriptions for momentum, reversal clues and range status.
- A separate conditional 7-day watch plan may show LONG, SHORT or WAIT with an ATR-based entry zone, invalidation stop and two reference targets. It is informational only, does not place orders, does not change Movers ranking or the Signals list, and is not a forecast. Open the coin in Signals and review the existing strategy-specific analysis before considering any trade.


### December 5 — trade controls, exchange execution and Movers performance

- Running and Closed Trades now reuse the same colored timeframe chips as Signals: 5M, 15M, 1H, 4H, 1D and HTF. ADX and RSI also show an arrow for the indicator's own slope (rising, flat or falling); the arrow is not a price forecast. The indicator timeframe follows the selected Scalp/Day/Swing strategy.
- Win/Loss statistics spell out Breakeven instead of the ambiguous abbreviation BE.
- Manual exchange entries are persisted to My Trades immediately as Exchange Submitting and then submitted in a background task. The 2-second trade refresh reconciles the eventual exchange result; rejected entries are shown separately. The order is not described as open until the exchange response confirms it.
- My Trades exposes a Trailing Stop control for exchange-linked positions. The app submits native Bybit/Binance trailing protection and shows the exchange acknowledgement or error. Auto Trade also attempts to install its configured native trailing stop on exchange-backed positions.
- Exchange position summaries include venue-reported mark/entry, quantity, leverage, margin, margin mode, liquidation, SL and TP when the venue provides them. Open/recent order rows include trigger/reduce-only and fill details where available.
- Protection boundary: Stop Loss is submitted as native exchange protection. TP1/TP2 remain app-managed partial exits in this version and require the VPS process to stay online. The UI labels them APP/VPS rather than showing a false exchange-confirmed checkmark. A native trailing acknowledgement is not a guarantee against exchange-side rejection or market gaps; verify orders in the exchange app.
- Add Trade sizing preview uses a compact position-value / margin / quantity summary. The maximum-leverage option is shown as an ⚡ icon with an explanatory tooltip. Auto Trade now places standard trailing under Protection & Exits and separates DCA/scale controls from capital and trade limits.
- Movers Advanced defaults to the first 20 gainers and first 20 losers when enabled; the separate **All coins** control expands analysis to the complete currently loaded Movers lists. To keep the dashboard light, All-coins mode renders 20 cards per side at a time and adds a **Show next 20 coins** control. Default compact Movers cards remain limited to five per side.
- Advanced daily-candle history is fetched in background batches of five symbols. The endpoint caches results per symbol for 15 minutes, returns immediately with available data, and the UI polls to request the next batch rather than firing hundreds of simultaneous Binance requests. Rate-limit responses trigger a cooldown before retrying. All-coins mode can take longer because each listed contract needs its own daily-candle history request; symbols outside the current Movers lists are not included.
- V5 scoring reserves 8 of 100 points for Supertrend alignment across 4H structure and 15M entry. The remaining category weights are rebalanced to keep the total at 100. A displayed 100 is a capped confluence score, not a 100% win probability; hard spread, RR, data freshness and mark-price filters still apply.
- These updates are code-only on feature/multi-exchange-demo-live. They do not change main, the VPS .env, exchange API keys, or deploy/restart the VPS. No Live order was submitted during code validation.


## My Trades live context and risk estimates

- Running trade cards show the raw mark-price percentage move from average entry beside leverage, margin mode, strategy, 24H change and DCA count. Positive means mark is above average entry; negative means below.
- The SL/TP editor retains its existing price and PNL-percent fields and adds estimated USDT PnL at SL, TP1 and TP2 using the app's current reference quantity. Estimates exclude commissions, funding, slippage and venue-specific fills; exchange-linked reference quantities may differ from actual venue position quantities.
- Trailing Stop pre-fills an editable callback rate: an existing user setting is preserved; otherwise the current trade trailing recommendation is used, then ATR-derived volatility, then a conservative strategy fallback. The supported manual range remains 0.1–5% (or 0 to disable paper trailing).
- Running trade cards add a raw Market % tag showing mark price above or below average entry, beside the leverage / mode / strategy tags.
- Running-trade ADX/RSI refreshes in the background using completed candles, with a displayed last-update time. Closed trades retain their frozen close-time indicator snapshot. The previous-indicator lookup is explicitly imported so ADX/RSI slope directions can be calculated rather than silently falling back to FLAT.
- Signals ADX/RSI continue to follow the scanner's completed scan cycle; the dashboard polls signals every 20 seconds but does not fabricate tick-by-tick indicator changes between scans. Completed-candle indicators change only when their source timeframe closes.
- Movers Advanced requests page-specific 20-gainer/20-loser batches when showing the next page. All-coins mode still processes the full loaded Movers list in small background batches and renders only 20 cards per side at a time. Compact default remains five per side.


## My Trades live context and risk estimates

- The SL/TP editor retains its existing price and PNL-percent fields and adds estimated USDT PnL at SL, TP1 and TP2 using the app's current reference quantity. Estimates exclude commissions, funding, slippage and venue-specific fills; exchange-linked reference quantities may differ from actual venue position quantities.
- Trailing Stop pre-fills an editable callback rate: an existing user setting is preserved; otherwise the current trade trailing recommendation is used, then ATR-derived volatility, then a conservative strategy fallback. The supported manual range remains 0.1–5% (or 0 to disable paper trailing).
- Running-trade ADX/RSI refreshes in the background using completed candles, with a displayed last-update time. Closed trades retain their frozen close-time indicator snapshot. The previous-indicator lookup is explicitly imported so ADX/RSI slope directions can be calculated rather than silently falling back to FLAT.
- Signals ADX/RSI continue to follow the scanner's completed scan cycle; the dashboard polls signals every 20 seconds but does not fabricate tick-by-tick indicator changes between scans. Completed-candle indicators change only when their source timeframe closes.
- Movers Advanced requests page-specific 20-gainer/20-loser batches when showing the next page. All-coins mode still processes the full loaded Movers list in small background batches and renders only 20 cards per side at a time. Compact default remains five per side.


### December 6 — opposite-side hedge entries and share-card templates

- Auto Trade adds **Allow opposite-side hedge entries**. When enabled, a qualified opposite-direction signal can open a second position on the same coin while the first position remains open. Same-side duplicate entries remain blocked. Existing LONG and SHORT positions keep their own entry, SL, TP and trailing-management records.
- In hedge mode, the bot does not close the existing side merely because an opposite signal appears. The regular opposite-signal exit option remains applicable when hedge mode is OFF.
- The exchange execution layer submits side-specific position identifiers (Bybit `positionIdx` and Binance `positionSide`) and requests Hedge Mode. The exchange account must support and accept Hedge/Dual-Side mode; an existing venue position or account setting can prevent a mode switch. Verify the exchange's actual position mode and positions before enabling Auto Trade.
- Share Trade adds selectable **Daily Signal**, **Binance Futures** and **Bybit** card templates. The selected template is saved in the browser and the card values are populated from the selected trade. The Binance template uses the referral URL encoded in the supplied reference QR and referral code **1010539895**; it displays the requested profile heading **Win Rate 100% VIP Trader** as user-provided branding, not as a verified performance statistic.
- The existing Daily Signal share-card template remains available. Binance/Bybit exchange-specific cards are presentation templates; their PnL can be estimated from the app's recorded trade values and may differ from the exchange's final realized result after fees, funding and fills.
- These are code-only changes on `feature/multi-exchange-demo-live`. They do not update `main`, modify the VPS, access local API credentials, deploy/restart the application, or submit any exchange order.


### Share Trade cards and leverage selection
- Share Trade includes separate Daily Signal, Binance Futures, and Bybit card templates. The Binance template follows the supplied reference layout, including its fixed `YYYY-MM-DD HH:mm:ss` timestamp, profile image, Binance Futures mark, referral code, and QR image.
- Exchange-linked Binance/Bybit share cards read leverage from that venue's recorded execution details when available; paper trades use the app's configured leverage.
- Manual Add Trade keeps the numeric leverage input at `20x` by default. The adjacent `Max` checkbox is optional and requests each enabled exchange's supported maximum leverage when selected. Higher leverage increases liquidation risk.

## Social & Public Publishing

The Exchange tab includes server-side publishing adapters for Telegram, Facebook Pages and Binance Square.

### Connect credentials

1. Open **Exchange → Social & Public Publishing**.
2. Enter the platform credentials in its dedicated secure section and select **Save**.
3. Test Telegram and Facebook Page connections. Binance Square's official OpenAPI currently exposes publishing but no documented read-only credential-check endpoint; **Check Key Setup** only confirms that a key is saved. Use **Manual Public Post → Publish Now** only when you intend to publish a real post.
4. Enable the relevant auto-post preferences only after verifying the destination channel/Page/account.

Credentials are encrypted with Fernet before being stored in the application database. On first use the application creates a local `.social_credentials.key` file with restrictive permissions. **Back up this file together with the database**: losing it makes previously saved social credentials unreadable. The key file is ignored by Git and must never be uploaded to the repository. For portable deployments, you may instead supply a valid Fernet key using `SOCIAL_CREDENTIALS_KEY` in the private `.env` file; preserve the same key across restarts and backups.

### Platform requirements and behavior

- **Telegram:** Bot Token and destination Chat ID or channel `@username`. The bot must be added to the target group/channel and granted permission to post.
- **Facebook Page:** Page ID and Page Access Token with the Page's publishing permissions, including `pages_manage_posts`. This publishes to a Page, not a personal profile.
- **Binance Square:** Square OpenAPI Key from the Binance Square creator center. Text posts and image posts (up to four images per post) use Binance's official Square OpenAPI workflow: presigned image upload, processing-status polling, then content publish. This app currently attaches one generated Share Card image to automatic Running/Closed Trade posts and supports one optional image attachment for manual posts. A returned HTTP 504 may mean the submission reached Binance but its post ID is unavailable; check Square before retrying to avoid duplicates.
- **Manual Public Post** sends the text immediately to the selected destination; optionally attach one JPG, PNG, WEBP or GIF image (maximum 8 MB) to publish an image + caption. Telegram uses sendPhoto, Facebook Pages uses the Page photos endpoint, and Binance Square uploads the image before creating the post. The UI asks for confirmation because this creates a real public post.
- **Automatic signal posts** run from completed scanner cycles and are deduplicated per symbol/side/day, with the configured daily limit and minimum gap.
- **Automatic running-trade posts** attach a generated PNG using the existing Binance Futures share-card template and current trade values, then use the current unrealized PnL and are clearly labeled LIVE PnL. The once/update setting, filters, daily cap and minimum gap apply. Update mode groups changes into whole-USDT PnL buckets to avoid posting on every price tick.
- **Automatic closed-trade posts** attach a generated PNG using the existing Binance Futures share-card template and closed-trade values. They are disabled while **Require manual approval** is selected. Disable that safeguard only if you want qualifying closed results posted automatically. Closed-result posts are generated from the app's recorded realized PnL; exchange estimates can exclude final fees and funding.
- Bybit / ByX public publishing is not enabled because an official publishing API integration has not been verified.

Publishing is best-effort and requires the VPS process and network to be online. API credentials and publishing are independent of exchange trading API keys. Do not reuse exchange trading keys for social publishing.



---

## Exchange Adapter Architecture (Feature Branch)

Exchange execution adapters and public market-data adapters are registered separately.

### Execution adapter registry

```text
scanner/exchange_adapters.py
```

Each execution adapter declares its CCXT client ID, product types, demo-mode behavior, hedge-side parameters, reduce-only behavior, and native stop/trailing capabilities. Binance and Bybit are registered. Unsupported native protection is reported as unsupported; it must not be represented as enabled.

### Public market-data adapter registry

```text
scanner/market_data_adapters.py
```

Public market-data adapters do not require API credentials. They define the CCXT REST client and optional CCXT Pro WebSocket client. `scanner/live_market_data.py` provides a normalized WebSocket-first ticker manager with REST fallback and explicit source/staleness metadata. Market-order entry and DCA sizing also read the execution venue's own ticker instead of assuming the scanner's Binance reference price. The multi-exchange context collector obtains its venue list from this registry and uses public REST snapshots with its existing cache and background refresh.

### Adding another exchange

1. Add an execution adapter spec in `scanner/exchange_adapters.py` with the exact CCXT trading client ID, demo-mode method, hedge/one-way position parameters, and supported protection modes.
2. Add a public market-data spec in `scanner/market_data_adapters.py`. Use the correct market type (spot, swap, or future) and verify the venue's CCXT/CCXT Pro client identifiers.
3. Implement venue-specific order/protection behavior only where the venue requires it. Do not claim native trailing, SL, TP, or partial-close support until verified against the venue API.
4. Add adapter tests with mocked clients, then run the complete Python test suite and syntax checks.
5. Add the exchange to the UI/configuration only after demo-account order, fill, position, fee, close, and protection tests pass.

Execution and market-data support are separate capabilities: registering a public price adapter does not enable order placement, and registering an execution adapter does not imply WebSocket price support.

---

## 19. Runtime memory, storage and Auto Trade defaults

### RAM vs SSD

Daily Signal keeps short-lived, frequently accessed data in RAM and writes durable account/application records to the configured database.

| Data | Location | Retention / behavior |
|---|---|---|
| Active WebSocket connections and latest live ticker/indicator values | RAM | Replaced as new updates arrive; not an archive |
| Current scan DataFrames and indicator working arrays | RAM | Temporary for the scan; released when references leave scope |
| Cross-exchange snapshots and Marketlight responses | RAM | TTL cache, bounded to 200 symbols per cache |
| Cross-exchange OI history | RAM | Samples at most once per 5 minutes; 25-hour window and 310-point hard cap per symbol |
| Liquidation event buffers | RAM | 24-hour rolling window, maximum 12,000 events per venue |
| Active in-process worker state and small queues | RAM | Bounded by worker/queue limits |
| Account, trades, settings, Signal Analytics and publishing outbox | SQLite / configured PostgreSQL | Durable across process restarts |
| Application logs | Configured process/service log destination | Depends on the host's log configuration |

Historical candles fetched for analysis are temporary working data in the current implementation; the app does not create an unlimited all-market candle archive on disk. Backtest CSVs and exported research data should be stored on SSD when needed. Do not move live WebSocket objects or active indicator working arrays to disk.

The application does not need a manual RAM-cleanup button. Python releases temporary objects when they are no longer referenced; bounded caches, rolling windows and worker limits prevent indefinite growth. Database writes remain transaction-based and should not be replaced with a write on every market tick.

### Auto Trade groups and conservative defaults

The Auto Trade panel is arranged into seven groups: Bot & Strategy, Signal Filters, Entry & Execution, Position & Risk, DCA & Scale, Exit & Protection, and Special & Advanced.

| Setting | New-install default | Why |
|---|---:|---|
| Bot engine | OFF | No orders until explicitly enabled |
| Strategy | Day | General intraday default |
| Direction | Long + Short | No directional bias |
| Minimum quality / score | A / 75 | Keeps the existing quality-first threshold |
| Minimum TP1 R:R | 1.5 | Filters very low reward-to-risk setups |
| Entry mode | Market Entry | Avoids unfilled limit orders by default |
| Limit offset | 0.2% (only when Offset Limit is selected) | User-controlled alternative; not active in Market mode |
| Position value | 50 USDT notional | Editable; this is position value, not margin |
| Maximum open bot trades | 2 | Limits concurrent exposure |
| Maximum trades per coin per day | 2 | Reduces repeated entries |
| Coin cooldown | 60 minutes | Gives a coin time to reset after a close |
| Daily loss guard | 2% | Pauses new entries after the configured bot loss threshold |
| Standard trailing callback | 0.8% | Existing standard trailing behavior |
| DCA | OFF | Avoids automatically increasing exposure |
| DCA add-size multiplier | 1.0x | No martingale size escalation if DCA is deliberately enabled |
| DCA maximum add orders | 2 (UI allows up to 100) | Conservative starting cap |
| Profit lock / Smart Trailing / SL-TP overrides | OFF | Keeps signal-provided levels unless explicitly changed |
| Opposite signal exit | ON | Allows the bot's existing opposite-signal protection |
| Opposite-side hedge | OFF | Requires intentional Hedge Mode configuration |

Saved user settings are preserved when the app restarts; new defaults fill only missing settings. Every setting remains manually editable. Limit orders can remain pending if price never reaches the requested price; this version does not automatically convert an unfilled limit order into a market order. Test entry behavior and protection on Demo before enabling Live execution.

## Live Broadcast Studio and expanded Signal Analytics

- Account → Live Broadcast Studio is separate from the trading panels. Broadcast is OFF by default and exposes read-only Signals, Running Trades and Closed Trades data only while enabled.
- Generate/rotate the read-only broadcast token in the Account panel. Treat the token like a password: anyone holding it can view the broadcast feed. Turning Broadcast OFF immediately blocks token access; rotating the token invalidates the previous token.
- Open the Broadcast Screen from the Account panel. In OBS, add a Browser Source and use the generated /broadcast?token=... URL. OBS/video encoding should run on a separate PC where possible; the trading VPS only serves the small JSON feed. The broadcast screen refreshes data every 2 seconds and supports Signals/Running/Closed/All views, grid/focus layout and optional rotation.
- The broadcast page uses a Binance Futures-inspired dark trading layout with Daily Signal branding. It is not an official Binance interface and does not send or manage exchange orders.
- Account Management is collapsed by default; expand it to access the USDT amount input, Add Funds, Remove Funds and Clear All Trade & Account Data.
- Signal Analytics includes unique-coin counts, filters for period/strategy/direction/outcome/symbol/entry timeframe/score/drawdown, per-$ notional TP1/TP2/TP3 outcome scenarios, signal gaps, average target/SL hit times and a no-SL shadow follow-through view.
- Analytics ROI assumes one full notional amount per signal and a single selected target exit. It is a hypothetical price-move calculation, not exchange PnL: leverage, fees, funding, spread and slippage are excluded. No-SL statistics use observed scan snapshots, can miss intrainterval extremes and are not a tick-level backtest. New milestone timestamps are captured from this update onward; older records may have incomplete timing data.
