# Scalp AI

A real-time scalp **caller** for Polymarket US 5-minute and 15-minute Bitcoin Up/Down markets.
It never places orders. When it finds a call, it prints a colour-coded alert and beeps.
Each alert gives the entry cap, the take-profit, both stops and a max hold time. Every call is logged to `scalp_log.csv`.

## Setup (Windows)
1. Install Python 3.10 or newer from python.org and tick **Add to PATH**.
2. Download this repo (Code → Download ZIP) and unzip it to a folder, for example `Documents\Trading\Scalp AI`.
3. Double-click **Start Scalp AI.bat**. The first run installs the two packages it needs.

It needs about 4 minutes of live data before it can make calls, because it has to measure volatility first.

## Buttons
| File | What it does |
|---|---|
| `Start Scalp AI.bat` | Runs the caller |
| `Update Scalp AI.bat` | Installs the newest version from GitHub, if there is one |
| `Scalp AI Stats.bat` | Win rate, MFE/MAE and best hold time, split by 5m and 15m |

While the caller is running, a yellow line appears when an update is available. Press **U** to install it and restart, or **Q** to quit.
Updates only install when you click Update or press U. Before an update replaces a file, the old copy is saved to `backup\`.
If this repo is private, put a GitHub token with read access in a file named `github_token.txt` next to the script.

## How a call is made
1. **Spot data:** WebSocket trades and top-of-book from Coinbase, Kraken, Bitstamp and Binance.US.
   These are blended into a composite price weighted by volume and freshness. Binance.US lead-lag is tracked.
2. **Settlement model:** the market settles on the 60-second average of the CF Benchmarks BRTI.
   Fair value is the probability that this average finishes at or above the price to beat.
   It uses the time left, a blend of 1 s realized volatility and 1 m ATR, and the part of the closing average already printed.
   The gap between the composite and BRTI is learned each round from the stamped price to beat.
3. **Trigger:** a 3/5/10/15 s velocity burst, a 15 s micro-range breakout, or 3+ exchanges sweeping together.
   The move must push away from the strike or decisively across it.
4. **Stale book:** fair value moved at least 4¢ in the burst window, and the Polymarket ask followed by no more than 35% of that.
5. **Filters:** time-left window (5m: 3:30 to 0:35, 15m: 10:00 to 0:45), anti-chop (strike crossed more than 2 times in 90 s), strike pin, at least 62% one-sided taker flow over 10 s, spread at most 4¢, ask between 25¢ and 82¢, and at least $15 on the ask.
6. **Kill switch:** calls pause when fewer than 2 feeds are live, when feeds diverge by more than $25, or when the book is more than 1.5 s old.

All thresholds are constants at the top of `btc_scalp_caller.py`.

## Notes
- Polymarket US book data comes from the public gateway (`/v1/markets/{slug}/book`), polled every 0.25 s.
  The book is the **Up** (long) side, so a DOWN buy is priced at `1 - best Up bid`.
- If no BTC up/down market is live (for example between rounds), the status line says so and the caller keeps waiting.
- Errors go to `scalp_errors.log`. A dropped connection reconnects on its own.
- These are signals, not advice. Paper-trade them and check `--stats` before you size up.
