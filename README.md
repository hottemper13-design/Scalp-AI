# Scalp AI

Windows desktop app that calls fast **scalps** on Polymarket US 5-minute and 15-minute Bitcoin Up/Down markets.
It catches spot-price bursts on Coinbase, Kraken, Bitstamp and Binance.US before the Polymarket book reprices.
Each call comes with an entry cap, a take-profit, a contract stop, a BTC invalidation price and a max hold timer.
**Calls only: it never places orders.** It updates itself from this repo's GitHub Releases.

## Install
1. Download **ScalpAI.exe** from the latest [release](https://github.com/hottemper13-design/Scalp-AI/releases/latest).
2. Put it in a permanent folder, for example `Documents\Trading\Scalp AI`, and double-click it.
   Windows may say "Windows protected your PC" because the exe isn't code-signed. Click **More info → Run anyway**.

`settings.json`, `scalp_log.csv` and the error logs are created next to the exe. Updates never touch them.

## Live order book (recommended)
Set the Windows environment variables `PM_US_KEY` and `PM_US_SECRET` (from polymarket.us/developer). These are the same keys 15M Poly AI uses. Then restart the app.
The header then shows **LIVE BOOK**, and order-book updates arrive instantly.
Without keys, the app polls the book about once a second during scalp windows.
Polymarket rate-limits by IP, and your other bots share that limit, so expect pauses.
Calls pause whenever the book is more than 1.5 s old.

## Updates
Click **Check for update**. When a new version is out, it downloads in the background and its SHA-256 and self-test are checked. The button then turns green ("click to install").
It installs only when you click, unless you turn on automatic installs in Settings → App.

**Publishing a release:** bump `APP_VERSION` in `scalp_app.py` and push to `main`.
GitHub Actions builds the exe on Windows, self-tests it, and publishes release `vX.Y.Z`.

## How a call is made: the six gates
| Gate | Rule (defaults, all editable in Settings) |
|---|---|
| Data | At least 2 exchange feeds live, feeds within $25, book at most 1.5 s old, price to beat stamped, ~4 min of volatility data |
| Timing | 5m: 3:30 → 0:35 left · 15m: 10:00 → 0:45 left · 45 s cooldown per market |
| Momentum | 3/5/10/15 s burst ≥ 2.5σ and ≥ $10, 15 s range breakout, or 3+ exchanges sweeping. Must push away from or decisively across the strike. Blocked if the strike was crossed more than 2× in 90 s |
| Tape | ≥ 62% taker buy (UP) or sell (DOWN) over 10 s. Near the strike (within 0.15 × 1m ATR), needs ≥ 70% |
| Book | Spread ≤ 4¢, ask 25¢–82¢, ≥ $15 resting at the ask |
| Edge | Fair value − ask − taker fee ≥ 8¢, **and** the book is stale: fair value moved ≥ 4¢ in the burst while the ask moved ≤ 35% of that |

**Fair value** is the probability that the settlement average of BRTI over the last 60 s finishes at or above the price to beat.
It uses the time left, a blend of 1 s realized volatility and 1 m ATR, and the part of the closing average already printed.
The gap between the exchange composite and BRTI is learned each round from the stamped price to beat.

**Exit plan:** buy at or below ask + 2¢. The take-profit is 70% of the edge, clamped to 8–15¢. The contract stop is 7–10¢ below entry.
There is also a BTC invalidation price just beyond the breakout level, and a max hold of 25–45 s. The app alerts you when any exit triggers.

## Phone alerts
In Settings → Alerts: install the free **ntfy** app, subscribe to the topic shown, tick the box and send a test.

## Files
| File | What it is |
|---|---|
| `scalp_app.py` | Desktop app (window, chart, settings, alerts, updates) |
| `btc_scalp_caller.py` | Engine. Also runs alone in a terminal: `python btc_scalp_caller.py`, or `--stats` for a results report |
| `updater.py` | Self-update from GitHub Releases |
| `run_app.bat` | Run from Python without building |
| `build_exe.bat` | Build the exe locally |
