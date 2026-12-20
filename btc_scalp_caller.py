#!/usr/bin/env python3
"""
Scalp AI - btc_scalp_caller.py
==============================
Real-time scalp signal CALLER for Polymarket US 5-minute and 15-minute
Bitcoin Up/Down markets. It never places orders. It watches four spot
exchanges over WebSockets, finds short momentum bursts that the Polymarket US
book has not repriced yet, and prints a colour-coded alert (with a beep)
holding the entry cap, take-profit, stops and a max hold timer. Every call is
logged to scalp_log.csv with what happened 10/20/30/45 seconds later and at
settlement.

Usage
  python btc_scalp_caller.py            run the live caller
  python btc_scalp_caller.py --stats    report win rate / MFE / MAE / best hold
  python btc_scalp_caller.py --update   install the newest version from GitHub
  python btc_scalp_caller.py --snapshots 5   also log a market snapshot every 5 s

Keys while running:  U = install update (when one is available)   Q = quit

Settlement facts used by the model (Polymarket US crypto schema): Up = long
side, pays $1 if close >= open ("price to beat"); open and close are each the
average of the 60 one-second CF Benchmarks BRTI prints in [T-60s, T).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import math
import os
import random
import shutil
import subprocess
import sys
import threading
import time
import traceback
from bisect import bisect_left, bisect_right
from collections import deque
from datetime import datetime, timezone

VERSION = "1.0.0"

# =============================================================================
# CONFIGURATION
# =============================================================================
# --- Signal thresholds (contract prices are in dollars: 0.08 = 8 cents) -----
MIN_EDGE = 0.08                 # fair value must beat best ask by >= this
MAX_SPREAD = 0.04               # max Polymarket bid-ask spread
ASK_MIN, ASK_MAX = 0.25, 0.82   # only buy contracts priced inside this band
MIN_BOOK_DEPTH = 15.0           # $ resting at the best ask we would lift
COOLDOWN_SEC = 45               # min seconds between calls on the same market

# --- Momentum triggers -----------------------------------------------------
VELOCITY_WINDOW_SEC = 5         # main burst window (also used for stale check)
BURST_WINDOWS_SEC = (3, 5, 10, 15)
BURST_Z = 2.5                   # move must be >= Z * sigma * sqrt(window)
MIN_BURST_USD = 10.0            # and at least this many dollars
BREAKOUT_RANGE_SEC = 15         # micro range used for breakouts
BREAKOUT_BUFFER_ATR = 0.05      # break the range by this * 1m ATR
SWEEP_WINDOW_SEC = 2.0          # cross-exchange sweep window
SWEEP_MIN_EXCHANGES = 3         # exchanges that must move together
DECISIVE_CROSS_ATR = 0.10       # a strike cross must clear it by this * ATR

# --- Stale-book check ------------------------------------------------------
MIN_FAIR_MOVE = 0.04            # fair value must have moved >= 4c in the window
STALE_REPRICE_RATIO = 0.35      # book repriced <= 35% of the fair move = stale

# --- Filters ---------------------------------------------------------------
TAU_WINDOWS = {5: (35, 210), 15: (45, 600)}  # seconds-left band per horizon
CHOP_LOOKBACK_SEC = 90
CHOP_MAX_CROSSES = 2            # block if strike crossed more than this
PIN_ATR_MULT = 0.15             # pinned = within 0.15 * 1m ATR of strike...
PIN_FLOW_CONFIRM = 0.70         # ...unless taker flow is at least this one-sided
FLOW_WINDOW_SEC = 10
TAKER_RATIO_MIN = 0.62
MIN_FLOW_BTC = 0.25             # ignore flow ratios on tiny volume

# --- Data health kill switch -----------------------------------------------
MIN_LIVE_FEEDS = 2
MAX_FEED_DIVERGENCE = 25.0      # $ between highest and lowest live feed
MAX_BOOK_AGE_SEC = 1.5
FEED_STALE_SEC = 10.0           # a feed with no message for this long is dead
BOOK_POLL_SEC = 0.25            # Polymarket US book refresh interval

# --- Exit plan -------------------------------------------------------------
MAX_SLIPPAGE = 0.02
TP_MIN, TP_MAX, TP_GAP_FRACTION = 0.08, 0.15, 0.70
STOP_MIN, STOP_MAX = 0.07, 0.10
HOLD_MIN_SEC, HOLD_MAX_SEC = 25, 45
SPOT_INVALIDATION_ATR = 0.10    # buffer beyond the breakout level

# --- Model -----------------------------------------------------------------
SETTLE_AVG_SEC = 60             # BRTI averaging window at settlement
VOL_INFLATE = 1.15              # fatten tails a little (conservative)
FAIR_CLAMP = (0.02, 0.98)
EXCHANGE_WEIGHTS = {"coinbase": 1.0, "kraken": 1.0, "bitstamp": 1.0, "binanceus": 0.5}
BASIS_EWMA = 0.3                # learning rate for composite->BRTI basis
MAX_ABS_BASIS = 40.0
FEE_PER_CONTRACT = 0.0          # set if you want P&L stats net of fees

# --- Files / endpoints -----------------------------------------------------
HERE = os.path.dirname(os.path.abspath(__file__))
LOG_PATH = os.path.join(HERE, "scalp_log.csv")
ERROR_LOG = os.path.join(HERE, "scalp_errors.log")
PM_GATEWAY = "https://gateway.polymarket.us"
GITHUB_REPO = "hottemper13-design/scalp-ai"
GITHUB_BRANCH = "main"
UPDATE_CHECK_SEC = 900
SERIES_KEYS = {5: "btc-updown-5m", 15: "btc-updown-15m"}

FEED_URLS = {
    "coinbase": "wss://ws-feed.exchange.coinbase.com",
    "kraken": "wss://ws.kraken.com/v2",
    "bitstamp": "wss://ws.bitstamp.net",
    "binanceus": "wss://stream.binance.us:9443/stream?streams="
                 "btcusd@trade/btcusd@bookTicker/btcusdt@trade/btcusdt@bookTicker",
}

IS_WIN = os.name == "nt"

try:
    import aiohttp
    import websockets
except ImportError:  # pragma: no cover
    aiohttp = None
    websockets = None


# =============================================================================
# SMALL HELPERS
# =============================================================================
def now() -> float:
    return time.time()


def log_error(where: str, exc: BaseException | None = None) -> None:
    try:
        with open(ERROR_LOG, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now().isoformat(timespec='seconds')} [{where}] ")
            f.write(("".join(traceback.format_exception(exc)) if exc else "") + "\n")
    except Exception:
        pass


def fnum(x, default=None):
    """Parse a number, an Amount object {'value': '0.55'} or a string."""
    if x is None:
        return default
    if isinstance(x, dict):
        x = x.get("value", x.get("px"))
        if x is None:
            return default
    try:
        v = float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def parse_ts(x) -> float | None:
    """Unix seconds/ms (number or string) or ISO-8601 -> unix seconds."""
    if x in (None, ""):
        return None
    v = fnum(x)
    if v is not None:
        return v / 1000.0 if v > 1e12 else v
    try:
        s = str(x).replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def mmss(sec: float) -> str:
    sec = max(0, int(sec))
    return f"{sec // 60}:{sec % 60:02d}"


def utc_iso(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts or now(), timezone.utc).isoformat(timespec="milliseconds")


class Series:
    """Append-only (ts, value) series with time trimming and bisect lookups."""

    def __init__(self, keep_sec: float):
        self.keep = keep_sec
        self.ts: list[float] = []
        self.v: list[float] = []

    def add(self, t: float, value: float) -> None:
        self.ts.append(t)
        self.v.append(value)
        if len(self.ts) > 64 and t - self.ts[0] > self.keep * 1.5:
            cut = bisect_left(self.ts, t - self.keep)
            del self.ts[:cut]
            del self.v[:cut]

    def last(self):
        return self.v[-1] if self.v else None

    def at(self, t: float):
        """Value as of time t (last sample at or before t)."""
        i = bisect_right(self.ts, t) - 1
        return self.v[i] if i >= 0 else None

    def window(self, t0: float, t1: float) -> list[float]:
        return self.v[bisect_left(self.ts, t0):bisect_right(self.ts, t1)]

    def span(self) -> float:
        return self.ts[-1] - self.ts[0] if len(self.ts) > 1 else 0.0


# =============================================================================
# SPOT FEEDS
# =============================================================================
class Feed:
    def __init__(self, name: str):
        self.name = name
        self.bid = self.ask = self.last = None
        self.book_ts = self.trade_ts = self.msg_ts = 0.0
        self.trades: deque = deque()          # (ts, qty, side +1 taker buy / -1 taker sell)
        self.prices = Series(240)
        self.connected = False
        self.reconnects = 0

    def price(self, t: float):
        if self.bid and self.ask and t - self.book_ts < 3.0:
            return (self.bid + self.ask) / 2.0
        return self.last

    def live(self, t: float) -> bool:
        return self.connected and (t - self.msg_ts) < FEED_STALE_SEC and self.price(t) is not None

    def on_book(self, bid, ask, t):
        if bid and ask and 0 < bid <= ask:
            self.bid, self.ask, self.book_ts, self.msg_ts = bid, ask, t, t
            self.prices.add(t, (bid + ask) / 2.0)

    def on_trade(self, px, qty, side, t):
        if not px or px <= 0:
            return
        self.last, self.trade_ts, self.msg_ts = px, t, t
        if qty and qty > 0:
            self.trades.append((t, qty, side))
        while self.trades and t - self.trades[0][0] > 120:
            self.trades.popleft()
        if not (self.bid and t - self.book_ts < 3.0):
            self.prices.add(t, px)

    def volume(self, t, window):
        return sum(q for ts, q, _ in self.trades if t - ts <= window)


class BinanceUSFeed(Feed):
    """Binance.US streams BTCUSD and BTCUSDT; prefer USD, fall back to USDT."""

    def __init__(self):
        super().__init__("binanceus")
        self.sub = {s: Feed(s) for s in ("btcusd", "btcusdt")}

    def _pick(self, t):
        usd, usdt = self.sub["btcusd"], self.sub["btcusdt"]
        if usd.msg_ts and t - usd.msg_ts < FEED_STALE_SEC:
            return usd
        return usdt

    def route(self, sym, kind, t, *a):
        f = self.sub.get(sym)
        if not f:
            return
        f.connected = True
        f.on_book(*a, t) if kind == "book" else f.on_trade(*a, t)
        pick = self._pick(t)
        self.msg_ts = t
        if f is pick:
            if kind == "book":
                self.on_book(*a, t)
            else:
                self.on_trade(*a, t)
        elif kind == "trade":  # still count other-symbol trades as flow
            self.trades.append((t, a[1], a[2]))


async def run_feed(feed: Feed, stop: asyncio.Event):
    url = FEED_URLS[feed.name]
    backoff = 1.0
    while not stop.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                          open_timeout=10, close_timeout=2,
                                          max_size=2 ** 22) as ws:
                await subscribe_feed(feed, ws)
                feed.connected = True
                backoff = 1.0
                while not stop.is_set():
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    t = now()
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    if handle_feed_msg(feed, msg, t) == "reconnect":
                        break
        except asyncio.CancelledError:
            raise
        except Exception as e:  # network errors, timeouts, bad frames
            log_error(f"feed {feed.name}", e)
        feed.connected = False
        if isinstance(feed, BinanceUSFeed):
            for s in feed.sub.values():
                s.connected = False
        feed.reconnects += 1
        await asyncio.sleep(backoff + random.random())
        backoff = min(backoff * 2, 30)


async def subscribe_feed(feed: Feed, ws):
    if feed.name == "coinbase":
        await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"],
                                  "channels": ["ticker", "matches", "heartbeat"]}))
    elif feed.name == "kraken":
        await ws.send(json.dumps({"method": "subscribe", "params": {
            "channel": "ticker", "symbol": ["BTC/USD"], "event_trigger": "bbo"}}))
        await ws.send(json.dumps({"method": "subscribe", "params": {
            "channel": "trade", "symbol": ["BTC/USD"], "snapshot": False}}))
    elif feed.name == "bitstamp":
        for ch in ("live_trades_btcusd", "order_book_btcusd"):
            await ws.send(json.dumps({"event": "bts:subscribe", "data": {"channel": ch}}))
    # binance.us subscribes through the URL


def handle_feed_msg(feed: Feed, msg, t):
    n = feed.name
    if n == "coinbase":
        typ = msg.get("type")
        if typ == "ticker":
            feed.on_book(fnum(msg.get("best_bid")), fnum(msg.get("best_ask")), t)
        elif typ == "match":  # 'side' is the MAKER side
            feed.on_trade(fnum(msg.get("price")), fnum(msg.get("size")),
                          1 if msg.get("side") == "sell" else -1, t)
        elif typ in ("heartbeat", "subscriptions", "last_match"):
            feed.msg_ts = t
    elif n == "kraken":
        ch = msg.get("channel")
        if ch == "ticker":
            for d in msg.get("data", []):
                feed.on_book(fnum(d.get("bid")), fnum(d.get("ask")), t)
        elif ch == "trade" and msg.get("type") == "update":
            for d in msg.get("data", []):
                feed.on_trade(fnum(d.get("price")), fnum(d.get("qty")),
                              1 if d.get("side") == "buy" else -1, t)
        elif ch in ("heartbeat", "status"):
            feed.msg_ts = t
    elif n == "bitstamp":
        ev, ch, d = msg.get("event"), msg.get("channel", ""), msg.get("data") or {}
        if ev == "bts:request_reconnect":
            return "reconnect"
        if ev == "trade":
            feed.on_trade(fnum(d.get("price")), fnum(d.get("amount")),
                          1 if int(d.get("type", 0)) == 0 else -1, t)
        elif ev == "data" and ch.startswith("order_book"):
            bids, asks = d.get("bids") or [], d.get("asks") or []
            if bids and asks:
                feed.on_book(fnum(bids[0][0]), fnum(asks[0][0]), t)
        else:
            feed.msg_ts = t
    elif n == "binanceus":
        stream, d = msg.get("stream", ""), msg.get("data") or {}
        sym = stream.split("@")[0]
        if stream.endswith("@trade"):  # m = buyer is maker -> taker SELL
            feed.route(sym, "trade", t, fnum(d.get("p")), fnum(d.get("q")),
                       -1 if d.get("m") else 1)
        elif stream.endswith("@bookTicker"):
            feed.route(sym, "book", t, fnum(d.get("b")), fnum(d.get("a")))
    return None


# =============================================================================
# SPOT ENGINE: composite, volatility, flow, lead-lag, basis
# =============================================================================
class SpotEngine:
    def __init__(self, feeds: dict[str, Feed]):
        self.feeds = feeds
        self.fine = Series(1200)      # composite every 0.25 s
        self.sec = Series(1800)       # composite every 1 s
        self.basis = 0.0              # BRTI - composite, learned from price_to_beat
        self.basis_n = 0
        self.lead_lag = None          # + seconds = Binance.US leads
        self._last_sec = 0

    # ---- composite ----------------------------------------------------
    def live_feeds(self, t):
        return [f for f in self.feeds.values() if f.live(t)]

    def composite(self, t):
        live = self.live_feeds(t)
        if not live:
            return None
        vols = {f.name: f.volume(t, 60) for f in live}
        tot = sum(vols.values()) or 1.0
        num = den = 0.0
        for f in live:
            age = t - max(f.book_ts, f.trade_ts)
            w = EXCHANGE_WEIGHTS.get(f.name, 0.5) * (0.5 + vols[f.name] / tot) * math.exp(-age / 2.0)
            num += w * f.price(t)
            den += w
        return num / den if den > 0 else None

    def divergence(self, t):
        px = [f.price(t) for f in self.live_feeds(t)]
        return (max(px) - min(px)) if len(px) >= 2 else 0.0

    def sample(self, t):
        c = self.composite(t)
        if c is None:
            return
        self.fine.add(t, c)
        s = int(t)
        if s != self._last_sec:
            self._last_sec = s
            self.sec.add(float(s), c)

    def index_est(self, price):
        return None if price is None else price + self.basis

    # ---- volatility -----------------------------------------------------
    def sigma_1s(self, t):
        """$ per sqrt(second): blend of 1 s realized vol and 1 m ATR."""
        vals = self.sec.window(t - 300, t)
        est = []
        if len(vals) >= 60:
            d = [b - a for a, b in zip(vals, vals[1:])]
            m = sum(d) / len(d)
            est.append(math.sqrt(sum((x - m) ** 2 for x in d) / max(1, len(d) - 1)))
        atr = self.atr_1m(t)
        if atr:
            est.append(atr / (1.596 * math.sqrt(60)))  # E[range] = 1.596 sigma sqrt(T)
        if not est:
            return None
        return max(0.5, sum(est) / len(est)) * VOL_INFLATE

    def atr_1m(self, t, n=14):
        start = (int(t) // 60) * 60
        bars, prev_close = [], None
        for k in range(n + 1, 0, -1):
            v = self.sec.window(start - 60 * k, start - 60 * (k - 1) - 0.5)
            if len(v) < 20:
                prev_close = None
                continue
            hi, lo = max(v), min(v)
            tr = hi - lo if prev_close is None else max(hi, prev_close) - min(lo, prev_close)
            bars.append(tr)
            prev_close = v[-1]
        bars = bars[-n:]
        return sum(bars) / len(bars) if len(bars) >= 3 else None

    # ---- flow ---------------------------------------------------------
    def flow(self, t, window=FLOW_WINDOW_SEC):
        buy = sell = 0.0
        for f in self.feeds.values():
            for ts, q, side in f.trades:
                if t - ts <= window:
                    if side > 0:
                        buy += q
                    else:
                        sell += q
        tot = buy + sell
        return (buy / tot if tot > 0 else 0.5), tot

    # ---- lead-lag -------------------------------------------------------
    def update_lead_lag(self, t, horizon=120, max_lag=3):
        b = self.feeds.get("binanceus")
        others = [self.feeds[k] for k in ("coinbase", "kraken") if k in self.feeds]
        if not b or not others:
            return
        grid = [t - horizon + i for i in range(horizon + 1)]

        def rets(series_list):
            vals = []
            for g in grid:
                xs = [s.prices.at(g) for s in series_list]
                xs = [x for x in xs if x]
                vals.append(sum(xs) / len(xs) if xs else None)
            return [(v2 - v1) if (v1 and v2) else 0.0 for v1, v2 in zip(vals, vals[1:])]

        rb, ro = rets([b]), rets(others)
        if sum(abs(x) for x in rb) == 0 or sum(abs(x) for x in ro) == 0:
            self.lead_lag = None
            return
        best, best_c = 0, -2.0
        for lag in range(-max_lag, max_lag + 1):
            # lag > 0: Binance at time i predicts others at i+lag
            pairs = [(rb[i], ro[i + lag]) for i in range(len(rb)) if 0 <= i + lag < len(ro)]
            xs, ys = zip(*pairs)
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            sxy = sum((x - mx) * (y - my) for x, y in pairs)
            sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
            sy = math.sqrt(sum((y - my) ** 2 for y in ys))
            c = sxy / (sx * sy) if sx > 0 and sy > 0 else -2
            if c > best_c:
                best, best_c = lag, c
        self.lead_lag = best if best_c > 0.2 else 0

    # ---- basis calibration ----------------------------------------------
    def calibrate_basis(self, window_start, ptb):
        vals = self.sec.window(window_start - SETTLE_AVG_SEC, window_start - 0.5)
        if len(vals) < SETTLE_AVG_SEC * 0.8:
            return
        obs = ptb - sum(vals) / len(vals)
        if abs(obs) > MAX_ABS_BASIS * 2:
            return
        self.basis = obs if self.basis_n == 0 else (1 - BASIS_EWMA) * self.basis + BASIS_EWMA * obs
        self.basis = clamp(self.basis, -MAX_ABS_BASIS, MAX_ABS_BASIS)
        self.basis_n += 1


def fair_up_prob(spot_idx, ptb, tau, sigma, observed_avg=None):
    """P(close avg >= price to beat). Close = mean of BRTI over [end-60s, end)."""
    W = SETTLE_AVG_SEC
    if tau > W:
        mean = spot_idx
        var = sigma ** 2 * (tau - W) + sigma ** 2 * W / 3.0
    else:
        elapsed = W - tau
        obs = observed_avg if observed_avg is not None else spot_idx
        mean = (obs * elapsed + spot_idx * tau) / W
        var = sigma ** 2 * tau ** 3 / (3.0 * W * W)
    sd = math.sqrt(max(var, 0.25))
    return clamp(norm_cdf((mean - ptb) / sd), *FAIR_CLAMP)


# =============================================================================
# POLYMARKET US
# =============================================================================
class Market:
    def __init__(self, slug, horizon, start, end):
        self.slug, self.horizon, self.start, self.end = slug, horizon, start, end
        self.ptb = None
        self.basis_done = False
        self.yes_bid = self.yes_ask = None
        self.yes_bid_qty = self.yes_ask_qty = 0.0
        self.state = ""
        self.book_ts = 0.0
        self.book_hist = Series(120)     # (ts, (bid, ask))
        self.fair_hist = Series(120)
        self.last_signal_ts = 0.0
        self.status = "waiting"
        self.settle_price = None
        self.poll_interval = BOOK_POLL_SEC

    def tau(self, t):
        return self.end - t

    def side_quote(self, direction):
        """(ask, bid, ask_depth_usd) for buying UP (yes) or DOWN (no)."""
        if self.yes_bid is None or self.yes_ask is None:
            return None, None, 0.0
        if direction > 0:
            return self.yes_ask, self.yes_bid, self.yes_ask_qty * self.yes_ask
        no_ask, no_bid = 1.0 - self.yes_bid, 1.0 - self.yes_ask
        return no_ask, no_bid, self.yes_bid_qty * no_ask

    def side_ask_at(self, direction, t):
        q = self.book_hist.at(t)
        if not q:
            return None
        bid, ask = q
        return ask if direction > 0 else (1.0 - bid if bid is not None else None)


def market_info(m: dict):
    """Return (horizon, start, end, ptb, settle) for a BTC up/down market or None."""
    slug = (m.get("slug") or "").lower()
    apt = m.get("assetPriceTerms") or {}
    meta = m.get("metadata") or {}
    horizon_s = str(apt.get("horizon") or meta.get("crypto_horizon") or "").lower()
    series = str(meta.get("event_series") or "").lower()
    asset = str(apt.get("asset") or meta.get("crypto_asset_slug") or "").lower()
    idx = str(apt.get("indexSymbol") or meta.get("crypto_index_symbol") or "").upper()
    mtype = str(apt.get("marketType") or meta.get("crypto_market_type") or "").lower()
    is_btc = asset in ("btc", "bitcoin") or idx == "BRTI" or "btc-updown" in slug or series.startswith("btc-")
    is_updown = "updown" in mtype or "updown" in slug or "updown" in series
    if not (is_btc and is_updown):
        return None
    horizon = None
    for h in (15, 5):
        if horizon_s in (f"{h}m", f"{h}min") or series == SERIES_KEYS[h] or f"updown-{h}m" in slug:
            horizon = h
            break
    if horizon is None:
        return None
    start = parse_ts(apt.get("windowStart")) or parse_ts(meta.get("interval_start"))
    end = parse_ts(apt.get("windowEnd")) or parse_ts(meta.get("interval_end"))
    if end is None:
        end = parse_ts(m.get("endDate"))
    if start is None and end is not None:
        start = end - horizon * 60
    if start is None or end is None:
        return None
    ptb = fnum(apt.get("priceToBeat")) or fnum(meta.get("price_to_beat"))
    settle = fnum(apt.get("settlementPrice")) or fnum(meta.get("asset_settlement_price"))
    return horizon, start, end, ptb, settle


class Polymarket:
    def __init__(self, session):
        self.s = session
        self.current: dict[int, Market] = {}
        self.all: dict[str, Market] = {}
        self.last_discovery_ok = 0.0
        self.discovery_note = ""

    async def get(self, path, params=None):
        async with self.s.get(PM_GATEWAY + path, params=params) as r:
            if r.status == 429:
                raise RuntimeError("429")
            if r.status == 404:
                return None
            r.raise_for_status()
            return await r.json(content_type=None)

    async def discover(self):
        t = now()
        found: dict[int, Market] = {}
        candidates = []
        try:
            iso = lambda x: datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            params = {"active": "true", "closed": "false", "limit": "200",
                      "endDateMin": iso(t - 60), "endDateMax": iso(t + 20 * 60)}
            try:
                data = await self.get("/v1/markets", params)
            except Exception:
                data = await self.get("/v1/markets", {"active": "true", "closed": "false", "limit": "500"})
            candidates = (data or {}).get("markets") or []
        except Exception as e:
            log_error("discover list", e)
        for m in candidates:
            info = market_info(m)
            if info:
                self._consider(found, m.get("slug"), info, t)
        # Fallback: guess this window's slug from the time (format is not a
        # public contract, so this only runs if the list call found nothing).
        for h in (5, 15):
            if h in found:
                continue
            ws = (int(t) // (h * 60)) * h * 60
            stamp = datetime.fromtimestamp(ws, timezone.utc).strftime("%Y-%m-%d-%H%M").lower()
            for slug in (f"btc-updown-{h}m-{stamp}z", f"cpc-btc-updown-{h}m-{stamp}z"):
                try:
                    data = await self.get(f"/v1/market/slug/{slug}")
                except Exception:
                    data = None
                m = (data or {}).get("market") if data else None
                info = market_info(m) if m else None
                if info:
                    self._consider(found, m.get("slug") or slug, info, t)
                    break
        for h, mk in found.items():
            self.current[h] = mk
        for h in list(self.current):
            if self.current[h].end <= t:
                del self.current[h]
        self.discovery_note = "" if found else "no live BTC up/down market found (between rounds?)"
        if found:
            self.last_discovery_ok = t

    def _consider(self, found, slug, info, t):
        horizon, start, end, ptb, settle = info
        if not slug or not (start - 2 <= t < end):
            return
        mk = self.all.get(slug)
        if mk is None:
            mk = Market(slug, horizon, start, end)
            self.all[slug] = mk
        if ptb and not mk.ptb:
            mk.ptb = ptb
        if settle:
            mk.settle_price = settle
        found[horizon] = mk

    async def refresh_market(self, mk: Market):
        data = await self.get(f"/v1/market/slug/{mk.slug}")
        m = (data or {}).get("market") if data else None
        if not m:
            return
        info = market_info(m)
        if info:
            _, _, _, ptb, settle = info
            if ptb:
                mk.ptb = ptb
            if settle:
                mk.settle_price = settle

    async def poll_book(self, mk: Market):
        data = await self.get(f"/v1/markets/{mk.slug}/book")
        md = (data or {}).get("marketData") or {}
        bids = [(fnum(b.get("px")), fnum(b.get("qty"), 0.0)) for b in md.get("bids") or []]
        offers = [(fnum(o.get("px")), fnum(o.get("qty"), 0.0)) for o in md.get("offers") or []]
        bids = [b for b in bids if b[0] is not None]
        offers = [o for o in offers if o[0] is not None]
        t = now()
        mk.state = md.get("state") or ""
        if bids:
            bb = max(p for p, _ in bids)
            mk.yes_bid, mk.yes_bid_qty = bb, sum(q for p, q in bids if p == bb)
        else:
            mk.yes_bid, mk.yes_bid_qty = None, 0.0
        if offers:
            ba = min(p for p, _ in offers)
            mk.yes_ask, mk.yes_ask_qty = ba, sum(q for p, q in offers if p == ba)
        else:
            mk.yes_ask, mk.yes_ask_qty = None, 0.0
        mk.book_ts = t
        mk.book_hist.add(t, (mk.yes_bid, mk.yes_ask))


# =============================================================================
# DISPLAY
# =============================================================================
class C:
    R, G, Y, B, M, CY, W, DIM, BOLD, RST = ("\033[91m", "\033[92m", "\033[93m", "\033[94m",
                                            "\033[95m", "\033[96m", "\033[97m", "\033[2m",
                                            "\033[1m", "\033[0m")


def enable_ansi() -> bool:
    if not sys.stdout.isatty():
        return False
    if not IS_WIN:
        return True
    try:
        import ctypes
        k = ctypes.windll.kernel32
        h = k.GetStdHandle(-11)
        mode = ctypes.c_uint32()
        if k.GetConsoleMode(h, ctypes.byref(mode)):
            k.SetConsoleMode(h, mode.value | 0x0004)
            return True
    except Exception:
        pass
    return False


class Display:
    def __init__(self):
        self.ansi = enable_ansi()
        if not self.ansi:
            for k in ("R", "G", "Y", "B", "M", "CY", "W", "DIM", "BOLD", "RST"):
                setattr(C, k, "")
        self.lines = 0
        self.last_plain = 0.0
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    def _clear(self):
        if self.ansi and self.lines:
            sys.stdout.write(f"\033[{self.lines}F\033[J")
        self.lines = 0

    def status(self, lines: list[str]):
        if not self.ansi:  # plain consoles: print a status block every 15 s
            if now() - self.last_plain > 15:
                self.last_plain = now()
                print("\n".join(lines), flush=True)
            return
        width = max(40, shutil.get_terminal_size((120, 30)).columns - 1)
        self._clear()
        out = []
        for ln in lines:
            visible, n, i = [], 0, 0
            while i < len(ln):  # truncate on visible width, keep ANSI codes
                if ln[i] == "\033":
                    j = ln.find("m", i)
                    visible.append(ln[i:j + 1])
                    i = j + 1
                    continue
                if n < width:
                    visible.append(ln[i])
                n += 1
                i += 1
            out.append("".join(visible) + C.RST)
        sys.stdout.write("\n".join(out) + "\n")
        sys.stdout.flush()
        self.lines = len(out)

    def alert(self, text: str, beep=True):
        self._clear()
        sys.stdout.write(text + "\n")
        if beep:
            sys.stdout.write("\a")
            if IS_WIN:
                try:
                    import winsound
                    winsound.Beep(1200, 120)
                    winsound.Beep(1600, 160)
                except Exception:
                    pass
        sys.stdout.flush()

    def info(self, text):
        self._clear()
        print(text, flush=True)


# =============================================================================
# CSV LOGGING + OUTCOME TRACKING
# =============================================================================
FIELDS = [
    "row_type", "signal_id", "logged_utc", "version", "slug", "horizon", "direction", "trigger",
    "tau_sec", "ptb", "btc_composite", "btc_index_est", "basis", "sigma_1s", "atr_1m",
    "vel_3s", "vel_5s", "vel_15s", "taker_ratio", "flow_btc", "binance_lead_sec",
    "feeds_live", "feed_divergence", "yes_bid", "yes_ask", "yes_bid_qty", "yes_ask_qty",
    "side_ask", "side_depth_usd", "fair", "edge", "max_entry", "tp", "stop",
    "spot_invalidation", "max_hold_sec", "entry", "px_10s", "px_20s", "px_30s", "px_45s",
    "mfe", "mae", "tp_hit_sec", "stop_hit_sec", "spot_inval_sec", "plan_exit",
    "plan_exit_sec", "plan_pnl", "settle_up", "settle_source", "settlement_price", "settle_pnl",
]
CHECKPOINTS = (10, 20, 30, 45)


class CsvLog:
    def __init__(self, path=LOG_PATH):
        self.path = path
        self.lock = threading.Lock()
        if os.path.exists(path):
            try:
                with open(path, newline="", encoding="utf-8") as f:
                    header = next(csv.reader(f), [])
                if header != FIELDS:
                    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                    os.replace(path, path.replace(".csv", f"_old_{stamp}.csv"))
            except Exception as e:
                log_error("csv header", e)

    def write(self, row: dict):
        with self.lock:
            for attempt in range(3):
                try:
                    new = not os.path.exists(self.path)
                    with open(self.path, "a", newline="", encoding="utf-8") as f:
                        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
                        if new:
                            w.writeheader()
                        w.writerow({k: ("" if v is None else (round(v, 5) if isinstance(v, float) else v))
                                    for k, v in row.items()})
                    return
                except PermissionError:  # file open in Excel on Windows
                    time.sleep(0.2)
                except Exception as e:
                    log_error("csv write", e)
                    return


class Tracker:
    """Follows each signal's contract price to score the plan."""

    def __init__(self, sig: dict, mk: Market):
        self.sig, self.mk = sig, mk
        self.t0 = sig["_t"]
        self.dir = sig["_dir"]
        self.entry = sig["entry"]
        self.path: list[tuple[float, float]] = []
        self.done_short = False
        self.done_settle = False
        self.cp = {}
        self.tp_hit = self.stop_hit = self.inval_hit = None

    def update(self, t, spot_idx):
        el = t - self.t0
        if el < 0 or self.done_short:
            return
        _, bid, _ = self.mk.side_quote(self.dir)
        if bid is not None and t - self.mk.book_ts < 3:
            self.path.append((el, bid))
            if self.tp_hit is None and bid >= self.sig["tp"]:
                self.tp_hit = el
            if self.stop_hit is None and bid <= self.sig["stop"]:
                self.stop_hit = el
        inv = self.sig["spot_invalidation"]
        if spot_idx is not None and self.inval_hit is None:
            if (self.dir > 0 and spot_idx < inv) or (self.dir < 0 and spot_idx > inv):
                self.inval_hit = el
        for c in CHECKPOINTS:
            if c not in self.cp and el >= c:
                self.cp[c] = self.path[-1][1] if self.path else None

    def px_at(self, el):
        best = None
        for e, p in self.path:
            if e <= el:
                best = p
        return best

    def finish_short(self, log: CsvLog):
        self.done_short = True
        e, hold = self.entry, self.sig["max_hold_sec"]
        prices = [p for el, p in self.path if el <= max(CHECKPOINTS)]
        mfe = (max(prices) - e) if prices else None
        mae = (min(prices) - e) if prices else None
        events = [(self.tp_hit, "TP"), (self.stop_hit, "STOP"), (self.inval_hit, "SPOT_INVAL")]
        events = sorted([x for x in events if x[0] is not None and x[0] <= hold])
        if events:
            when, kind = events[0]
            exit_px = self.sig["tp"] if kind == "TP" else self.px_at(when)
        else:
            when, kind = hold, "TIMER"
            exit_px = self.px_at(hold)
        pnl = (exit_px - e - FEE_PER_CONTRACT) if exit_px is not None else None
        log.write({"row_type": "OUTCOME", "signal_id": self.sig["signal_id"], "logged_utc": utc_iso(),
                   "slug": self.sig["slug"], "horizon": self.sig["horizon"],
                   "direction": self.sig["direction"], "entry": e,
                   **{f"px_{c}s": self.cp.get(c) for c in CHECKPOINTS},
                   "mfe": mfe, "mae": mae, "tp_hit_sec": self.tp_hit, "stop_hit_sec": self.stop_hit,
                   "spot_inval_sec": self.inval_hit, "plan_exit": kind, "plan_exit_sec": when,
                   "plan_pnl": pnl})

    def finish_settle(self, log: CsvLog, up_won: bool, source: str, settle_px):
        self.done_settle = True
        won = up_won if self.dir > 0 else (not up_won)
        log.write({"row_type": "SETTLE", "signal_id": self.sig["signal_id"], "logged_utc": utc_iso(),
                   "slug": self.sig["slug"], "horizon": self.sig["horizon"],
                   "direction": self.sig["direction"], "entry": self.entry,
                   "settle_up": int(up_won), "settle_source": source, "settlement_price": settle_px,
                   "ptb": self.mk.ptb,
                   "settle_pnl": (1.0 if won else 0.0) - self.entry - FEE_PER_CONTRACT})


# =============================================================================
# SIGNAL ENGINE
# =============================================================================
class Caller:
    def __init__(self, spot: SpotEngine, pm: Polymarket, disp: Display, log: CsvLog):
        self.spot, self.pm, self.disp, self.log = spot, pm, disp, log
        self.trackers: list[Tracker] = []
        self.signal_count = 0
        self.update_note = ""

    # ---- data health ------------------------------------------------------
    def health(self, t, mk: Market | None = None):
        live = self.spot.live_feeds(t)
        if len(live) < MIN_LIVE_FEEDS:
            return f"PAUSED: only {len(live)} spot feed(s) live"
        div = self.spot.divergence(t)
        if div > MAX_FEED_DIVERGENCE:
            return f"PAUSED: feeds diverge ${div:.0f}"
        if mk is not None and (t - mk.book_ts) > MAX_BOOK_AGE_SEC:
            return f"PAUSED: book {t - mk.book_ts:.1f}s old"
        return None

    def velocity(self, t, w):
        p_now, p0 = self.spot.fine.last(), self.spot.fine.at(t - w)
        return (p_now - p0) if (p_now is not None and p0 is not None) else None

    def observed_avg(self, mk: Market, t):
        vals = self.spot.sec.window(mk.end - SETTLE_AVG_SEC, t)
        return (sum(vals) / len(vals) + self.spot.basis) if vals else None

    def fair(self, mk: Market, t, price=None):
        sigma = self.spot.sigma_1s(t)
        price = self.spot.fine.last() if price is None else price
        if sigma is None or price is None or mk.ptb is None:
            return None
        tau = mk.tau(t)
        obs = self.observed_avg(mk, t) if tau < SETTLE_AVG_SEC else None
        return fair_up_prob(self.spot.index_est(price), mk.ptb, tau, sigma, obs)

    def crosses(self, mk, t):
        vals = self.spot.sec.window(t - CHOP_LOOKBACK_SEC, t)
        signs = [1 if v + self.spot.basis >= mk.ptb else -1 for v in vals]
        return sum(1 for a, b in zip(signs, signs[1:]) if a != b)

    # ---- trigger detection ---------------------------------------------
    def triggers(self, t, sigma, atr):
        """Return list of (direction, label, window, breakout_level)."""
        out = []
        fine = self.spot.fine
        p = fine.last()
        if p is None:
            return out
        for w in BURST_WINDOWS_SEC:
            v = self.velocity(t, w)
            if v is None or fine.span() < w:
                continue
            z = v / (sigma * math.sqrt(w))
            if abs(z) >= BURST_Z and abs(v) >= MIN_BURST_USD:
                prior = fine.window(t - w - BREAKOUT_RANGE_SEC, t - w)
                lvl = (max(prior) if v > 0 else min(prior)) if prior else fine.at(t - w)
                out.append((1 if v > 0 else -1, f"{w}s burst {v:+.0f}$ z={z:+.1f}", w, lvl))
        # micro-range breakout: range of [t-3-15, t-3], broken now
        prior = fine.window(t - 3 - BREAKOUT_RANGE_SEC, t - 3)
        if len(prior) >= BREAKOUT_RANGE_SEC * 2 and atr:
            hi, lo, buf = max(prior), min(prior), BREAKOUT_BUFFER_ATR * atr
            if p > hi + buf:
                out.append((1, f"15s range breakout +{p - hi:.0f}$", VELOCITY_WINDOW_SEC, hi))
            elif p < lo - buf:
                out.append((-1, f"15s range breakdown -{lo - p:.0f}$", VELOCITY_WINDOW_SEC, lo))
        # cross-exchange sweep
        need = max(5.0, 1.5 * sigma * math.sqrt(SWEEP_WINDOW_SEC))
        ups = downs = 0
        for f in self.spot.feeds.values():
            if not f.live(t):
                continue
            a, b = f.prices.at(t - SWEEP_WINDOW_SEC), f.prices.last()
            if a and b:
                ups += (b - a) >= need
                downs += (a - b) >= need
        if ups >= SWEEP_MIN_EXCHANGES and downs == 0:
            out.append((1, f"sweep {ups} exchanges up", VELOCITY_WINDOW_SEC, fine.at(t - SWEEP_WINDOW_SEC)))
        elif downs >= SWEEP_MIN_EXCHANGES and ups == 0:
            out.append((-1, f"sweep {downs} exchanges down", VELOCITY_WINDOW_SEC, fine.at(t - SWEEP_WINDOW_SEC)))
        return out

    # ---- main evaluation for one market --------------------------------
    def evaluate(self, mk: Market, t):
        h = self.health(t, mk)
        if h:
            return h
        if mk.ptb is None:
            return "waiting for price to beat"
        sigma, atr = self.spot.sigma_1s(t), self.spot.atr_1m(t)
        if sigma is None or atr is None:
            return "warming up volatility (needs ~4 min of data)"
        fair_up = self.fair(mk, t)
        if fair_up is None:
            return "no fair value"
        mk.fair_hist.add(t, fair_up)
        tau = mk.tau(t)
        lo, hi = TAU_WINDOWS[mk.horizon]
        if not (lo <= tau <= hi):
            return f"outside scalp window ({mmss(hi)}-{mmss(lo)} left)"
        if t - mk.last_signal_ts < COOLDOWN_SEC:
            return f"cooldown {COOLDOWN_SEC - (t - mk.last_signal_ts):.0f}s"
        if mk.yes_bid is None or mk.yes_ask is None:
            return "book empty"
        spread = mk.yes_ask - mk.yes_bid
        if spread > MAX_SPREAD + 1e-9:
            return f"spread {spread * 100:.0f}c > {MAX_SPREAD * 100:.0f}c"
        trig = self.triggers(t, sigma, atr)
        if not trig:
            return "no momentum burst"
        dirs = {d for d, *_ in trig}
        if len(dirs) > 1:
            return "mixed triggers"
        d = dirs.pop()
        w = max(x[2] for x in trig)
        label = " + ".join(x[1] for x in trig)
        level = max(x[3] for x in trig) if d > 0 else min(x[3] for x in trig)

        idx_now = self.spot.index_est(self.spot.fine.last())
        idx_then = self.spot.index_est(self.spot.fine.at(t - w))
        dist = idx_now - mk.ptb
        away = (d > 0 and dist > 0) or (d < 0 and dist < 0)
        crossed = idx_then is not None and ((idx_then - mk.ptb) * dist < 0)
        decisive = abs(dist) >= DECISIVE_CROSS_ATR * atr
        if not away:
            return "move is toward the strike, not away/across"
        if crossed and not decisive:
            return "strike cross not decisive yet"

        crosses = self.crosses(mk, t)
        if crosses > CHOP_MAX_CROSSES:
            return f"chop: strike crossed {crosses}x in {CHOP_LOOKBACK_SEC}s"
        ratio, vol = self.spot.flow(t)
        dir_ratio = ratio if d > 0 else 1.0 - ratio
        if abs(dist) < PIN_ATR_MULT * atr and dir_ratio < PIN_FLOW_CONFIRM:
            return "strike pin without volume confirmation"
        if vol < MIN_FLOW_BTC:
            return f"thin tape ({vol:.2f} BTC in {FLOW_WINDOW_SEC}s)"
        if dir_ratio < TAKER_RATIO_MIN:
            return f"tape {dir_ratio * 100:.0f}% < {TAKER_RATIO_MIN * 100:.0f}% taker {'buy' if d > 0 else 'sell'}"

        ask, _, depth = mk.side_quote(d)
        if ask is None or not (ASK_MIN <= ask <= ASK_MAX):
            return f"ask {ask if ask is None else round(ask, 2)} outside {ASK_MIN}-{ASK_MAX}"
        if depth < MIN_BOOK_DEPTH:
            return f"ask depth ${depth:.0f} < ${MIN_BOOK_DEPTH:.0f}"
        fair_side = fair_up if d > 0 else 1.0 - fair_up
        edge = fair_side - ask
        if edge < MIN_EDGE:
            return f"edge {edge * 100:+.0f}c < {MIN_EDGE * 100:.0f}c"

        # stale book: fair value moved, the book has not followed
        f_then = mk.fair_hist.at(t - w)
        if f_then is None:
            f_then = self.fair(mk, t - w, self.spot.fine.at(t - w))
        ask_then = mk.side_ask_at(d, t - w)
        if f_then is None or ask_then is None:
            return "not enough book history for stale check"
        fair_move = (fair_up - f_then) * d
        book_move = ask - ask_then
        if fair_move < MIN_FAIR_MOVE:
            return f"fair moved only {fair_move * 100:.0f}c"
        if book_move > STALE_REPRICE_RATIO * fair_move:
            return f"book already repriced ({book_move * 100:+.0f}c of {fair_move * 100:.0f}c)"

        self.fire(mk, t, d, label, w, level, ask, depth, fair_side, edge, sigma, atr,
                  ratio, vol, tau, fair_move, book_move)
        return "SIGNAL"

    # ---- fire -------------------------------------------------------------
    def fire(self, mk, t, d, label, w, level, ask, depth, fair_side, edge, sigma, atr,
             ratio, vol, tau, fair_move, book_move):
        mk.last_signal_ts = t
        self.signal_count += 1
        entry = ask
        max_entry = min(0.99, ask + MAX_SLIPPAGE)
        tp_dist = clamp(TP_GAP_FRACTION * edge, TP_MIN, TP_MAX)
        tp = min(0.99, entry + tp_dist)
        stop_dist = clamp(0.5 * tp_dist + 0.03, STOP_MIN, STOP_MAX)
        stop = max(0.01, entry - stop_dist)
        buf = SPOT_INVALIDATION_ATR * atr
        inval = (level - buf) if d > 0 else (level + buf)
        idx_now = self.spot.index_est(self.spot.fine.last())
        if d > 0 and inval >= idx_now:
            inval = idx_now - max(buf, 0.5 * abs(self.velocity(t, w) or 0))
        if d < 0 and inval <= idx_now:
            inval = idx_now + max(buf, 0.5 * abs(self.velocity(t, w) or 0))
        hold = int(clamp(HOLD_MIN_SEC + (edge - MIN_EDGE) * 200, HOLD_MIN_SEC, HOLD_MAX_SEC))
        hold = int(max(10, min(hold, tau - 25)))
        lead = self.spot.lead_lag
        lead_txt = ""
        if lead and lead > 0:
            lead_txt = f" | Binance.US leading ~{lead}s"
        elif lead and lead < 0:
            lead_txt = f" | Binance.US lagging ~{-lead}s"

        sid = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}-{mk.horizon}m-{'UP' if d > 0 else 'DN'}"
        dir_txt = "UP" if d > 0 else "DOWN"
        col = C.G if d > 0 else C.R
        exit_clock = datetime.fromtimestamp(t + hold).strftime("%H:%M:%S")
        cmp = "below" if d > 0 else "above"
        text = "\n".join([
            f"{col}{C.BOLD}{'=' * 18}  SCALP {dir_txt}  {mk.horizon}m  {'=' * 18}{C.RST}",
            f"{C.W}{mk.slug}{C.RST}   {datetime.now().strftime('%H:%M:%S')}   T-left {mmss(tau)}",
            f"  Fair {fair_side:.2f} vs ask {ask:.2f}  ->  {col}{C.BOLD}edge +{edge * 100:.0f}c{C.RST}"
            f"   (fair moved {fair_move * 100:+.0f}c, book {book_move * 100:+.0f}c)",
            f"  Trigger: {label}{lead_txt}",
            f"  {C.BOLD}ENTRY {C.RST} buy {dir_txt} at or below {C.BOLD}{max_entry:.2f}{C.RST}"
            f"  (ask {ask:.2f} + {MAX_SLIPPAGE * 100:.0f}c max slip, ${depth:.0f} on the ask)",
            f"  {C.G}{C.BOLD}TARGET{C.RST} limit sell at {C.BOLD}{tp:.2f}{C.RST} (+{tp_dist * 100:.0f}c)"
            f" right after you fill",
            f"  {C.R}{C.BOLD}STOP  {C.RST} contract {C.BOLD}{stop:.2f}{C.RST} (-{stop_dist * 100:.0f}c)"
            f"  OR BTC index {cmp} {C.BOLD}{inval:,.2f}{C.RST}",
            f"  {C.Y}{C.BOLD}HOLD  {C.RST} max {hold}s -> exit at market by {C.BOLD}{exit_clock}{C.RST}",
            f"  {C.DIM}PTB {mk.ptb:,.2f}  BTC idx {idx_now:,.2f} ({idx_now - mk.ptb:+.2f})  "
            f"vol {sigma:.2f}$/s^0.5  ATR1m {atr:.0f}$  tape {ratio * 100:.0f}% buy / {vol:.2f} BTC{C.RST}",
            f"{col}{'=' * 56}{C.RST}",
        ])
        self.disp.alert(text)

        sig = {
            "row_type": "SIGNAL", "signal_id": sid, "logged_utc": utc_iso(t), "version": VERSION,
            "slug": mk.slug, "horizon": mk.horizon, "direction": dir_txt, "trigger": label,
            "tau_sec": round(tau, 1), "ptb": mk.ptb, "btc_composite": self.spot.fine.last(),
            "btc_index_est": idx_now, "basis": self.spot.basis, "sigma_1s": sigma, "atr_1m": atr,
            "vel_3s": self.velocity(t, 3), "vel_5s": self.velocity(t, 5), "vel_15s": self.velocity(t, 15),
            "taker_ratio": ratio, "flow_btc": vol, "binance_lead_sec": lead,
            "feeds_live": len(self.spot.live_feeds(t)), "feed_divergence": self.spot.divergence(t),
            "yes_bid": mk.yes_bid, "yes_ask": mk.yes_ask, "yes_bid_qty": mk.yes_bid_qty,
            "yes_ask_qty": mk.yes_ask_qty, "side_ask": ask, "side_depth_usd": depth,
            "fair": fair_side, "edge": edge, "max_entry": max_entry, "tp": tp, "stop": stop,
            "spot_invalidation": inval, "max_hold_sec": hold, "entry": entry,
        }
        self.log.write(sig)
        sig.update({"_t": t, "_dir": d})
        self.trackers.append(Tracker(sig, mk))

    # ---- trackers -------------------------------------------------------
    def update_trackers(self, t):
        idx = self.spot.index_est(self.spot.fine.last())
        for tr in self.trackers:
            if not tr.done_short:
                tr.update(t, idx)
                if t - tr.t0 >= max(max(CHECKPOINTS), tr.sig["max_hold_sec"]) + 0.5:
                    tr.finish_short(self.log)
        self.trackers = [tr for tr in self.trackers if not (tr.done_short and tr.done_settle)]

    def settle_estimate(self, mk: Market):
        vals = self.spot.sec.window(mk.end - SETTLE_AVG_SEC, mk.end - 0.5)
        if len(vals) < SETTLE_AVG_SEC * 0.7 or mk.ptb is None:
            return None
        return sum(vals) / len(vals) + self.spot.basis

    def tracked_markets(self):
        return {tr.mk.slug: tr.mk for tr in self.trackers}


# =============================================================================
# UPDATER (GitHub, click-to-install)
# =============================================================================
def _gh_token():
    p = os.path.join(HERE, "github_token.txt")
    try:
        with open(p, encoding="utf-8") as f:
            return f.read().strip() or None
    except OSError:
        return os.environ.get("SCALP_AI_GITHUB_TOKEN")


def _gh_get(path: str) -> bytes:
    import urllib.parse
    import urllib.request
    url = (f"https://api.github.com/repos/{GITHUB_REPO}/contents/"
           f"{urllib.parse.quote(path)}?ref={GITHUB_BRANCH}")
    req = urllib.request.Request(url, headers={"Accept": "application/vnd.github.raw",
                                               "User-Agent": f"ScalpAI/{VERSION}"})
    tok = _gh_token()
    if tok:
        req.add_header("Authorization", f"Bearer {tok}")
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.read()


def _vtuple(v):
    try:
        return tuple(int(x) for x in str(v).strip().split("."))
    except ValueError:
        return (0,)


def check_update():
    """Return (remote_version, manifest) or (None, None)."""
    try:
        man = json.loads(_gh_get("version.json").decode("utf-8"))
        rv = man.get("version")
        if rv and _vtuple(rv) > _vtuple(VERSION):
            return rv, man
    except Exception as e:
        log_error("check_update", e)
    return None, None


def install_update(force=False) -> tuple[bool, str]:
    try:
        man = json.loads(_gh_get("version.json").decode("utf-8"))
    except Exception as e:
        return False, f"could not reach GitHub ({e})"
    rv = man.get("version", "?")
    if not force and _vtuple(rv) <= _vtuple(VERSION):
        return False, f"already up to date (v{VERSION})"
    files = man.get("files") or ["btc_scalp_caller.py"]
    staged = {}
    for name in files:
        if os.path.isabs(name) or ".." in name.replace("\\", "/").split("/"):
            continue
        try:
            staged[name] = _gh_get(name)
        except Exception as e:
            return False, f"download failed for {name} ({e}); nothing changed"
    if "btc_scalp_caller.py" in staged:
        try:
            compile(staged["btc_scalp_caller.py"], "btc_scalp_caller.py", "exec")
        except SyntaxError as e:
            return False, f"new version failed a syntax check ({e}); nothing changed"
    backup = os.path.join(HERE, "backup", f"v{VERSION}_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
    changed = []
    for name, data in staged.items():
        dst = os.path.join(HERE, name)
        try:
            with open(dst, "rb") as f:
                if f.read() == data:
                    continue  # unchanged: never rewrite a running .bat
        except OSError:
            pass
        if os.path.exists(dst):
            os.makedirs(os.path.dirname(os.path.join(backup, name)), exist_ok=True)
            shutil.copy2(dst, os.path.join(backup, name))
        os.makedirs(os.path.dirname(dst) or HERE, exist_ok=True)
        tmp = dst + ".new"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, dst)
        changed.append(name)
    if any(n.endswith("requirements.txt") for n in changed):
        subprocess.call([sys.executable, "-m", "pip", "install", "-q", "-r",
                         os.path.join(HERE, "requirements.txt")])
    return True, f"updated v{VERSION} -> v{rv} ({', '.join(changed) or 'no file changes'})"


# =============================================================================
# KEYBOARD
# =============================================================================
class Keys:
    def __init__(self):
        self.q: deque = deque()
        if not IS_WIN and sys.stdin and sys.stdin.isatty():
            threading.Thread(target=self._posix, daemon=True).start()

    def _posix(self):
        for line in sys.stdin:
            for ch in line.strip().lower():
                self.q.append(ch)

    def poll(self):
        if IS_WIN:
            try:
                import msvcrt
                while msvcrt.kbhit():
                    ch = msvcrt.getwch()
                    self.q.append(ch.lower())
            except Exception:
                pass
        return self.q.popleft() if self.q else None


# =============================================================================
# MAIN LOOPS
# =============================================================================
class App:
    def __init__(self, snapshots: float = 0.0):
        self.stop = asyncio.Event()
        self.feeds: dict[str, Feed] = {n: Feed(n) for n in ("coinbase", "kraken", "bitstamp")}
        self.feeds["binanceus"] = BinanceUSFeed()
        self.spot = SpotEngine(self.feeds)
        self.disp = Display()
        self.log = CsvLog()
        self.keys = Keys()
        self.snapshots = snapshots
        self.update_available = None
        self.restart = False
        self.pm: Polymarket | None = None
        self.caller: Caller | None = None
        self.book_tasks: dict[str, asyncio.Task] = {}
        self.status_by_slug: dict[str, str] = {}

    async def supervise(self, name, coro_fn, *args):
        while not self.stop.is_set():
            try:
                await coro_fn(*args)
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log_error(name, e)
                await asyncio.sleep(1.0)

    async def sampler(self):
        last_ll = 0.0
        while not self.stop.is_set():
            t = now()
            self.spot.sample(t)
            if t - last_ll > 5:
                last_ll = t
                self.spot.update_lead_lag(t)
            await asyncio.sleep(0.25)

    async def discovery(self):
        while not self.stop.is_set():
            try:
                await self.pm.discover()
            except Exception as e:
                log_error("discovery", e)
            t = now()
            # refresh price-to-beat for current markets until it is stamped
            for mk in list(self.pm.current.values()):
                if mk.ptb is None and t > mk.start:
                    try:
                        await self.pm.refresh_market(mk)
                    except Exception as e:
                        log_error("refresh ptb", e)
                if mk.ptb and not mk.basis_done:
                    self.spot.calibrate_basis(mk.start, mk.ptb)
                    mk.basis_done = True
            soon = any(mk.end - t < 5 for mk in self.pm.current.values())
            fast = len(self.pm.current) < 2 or soon or any(m.ptb is None for m in self.pm.current.values())
            await asyncio.sleep(2.0 if fast else 8.0)

    async def book_loop(self, mk: Market):
        while not self.stop.is_set():
            t = now()
            keep = (mk in self.pm.current.values()) or (mk.slug in self.caller.tracked_markets())
            if not keep or t > mk.end + 60:
                return
            try:
                await self.pm.poll_book(mk)
                mk.poll_interval = max(BOOK_POLL_SEC, mk.poll_interval * 0.9)
            except RuntimeError:  # 429
                mk.poll_interval = min(2.0, mk.poll_interval * 2)
            except Exception as e:
                log_error(f"book {mk.slug}", e)
                await asyncio.sleep(0.5)
            await asyncio.sleep(mk.poll_interval)

    async def settlement_loop(self):
        while not self.stop.is_set():
            t = now()
            for tr in list(self.caller.trackers):
                if tr.done_settle or t < tr.mk.end + 5:
                    continue
                mk = tr.mk
                if mk.settle_price is None and t < mk.end + 15 * 60:
                    try:
                        await self.pm.refresh_market(mk)
                    except Exception as e:
                        log_error("settle refresh", e)
                if mk.settle_price is not None and mk.ptb is not None:
                    tr.finish_settle(self.log, mk.settle_price >= mk.ptb, "polymarket", mk.settle_price)
                elif t > mk.end + 15 * 60:
                    est = self.caller.settle_estimate(mk)
                    if est is not None:
                        tr.finish_settle(self.log, est >= mk.ptb, "estimated", est)
                    else:
                        tr.done_settle = True
            await asyncio.sleep(20)

    async def update_loop(self):
        while not self.stop.is_set():
            rv, _ = await asyncio.to_thread(check_update)
            self.update_available = rv
            await asyncio.sleep(UPDATE_CHECK_SEC)

    def status_lines(self, t):
        feeds = " ".join(
            (C.G if f.live(t) else C.R) + {"coinbase": "CB", "kraken": "KR", "bitstamp": "BS",
                                           "binanceus": "BN"}[f.name] + C.RST
            for f in self.feeds.values())
        comp = self.spot.fine.last()
        sig = self.spot.sigma_1s(t)
        ratio, vol = self.spot.flow(t)
        ll = self.spot.lead_lag
        head = (f"{C.CY}{C.BOLD}Scalp AI v{VERSION}{C.RST} {feeds}  "
                f"BTC {comp:,.2f}" if comp else f"{C.CY}{C.BOLD}Scalp AI v{VERSION}{C.RST} {feeds}  BTC --")
        head += (f"  basis {self.spot.basis:+.1f}  vol {sig:.2f}" if sig else "  vol --")
        head += f"  tape {ratio * 100:.0f}%buy {vol:.1f}BTC  BN-lead {ll if ll is not None else '--'}s"
        head += f"  calls {self.caller.signal_count}"
        lines = [head]
        for h in (5, 15):
            mk = self.pm.current.get(h)
            if not mk:
                lines.append(f"  {h:>2}m  {C.DIM}{self.pm.discovery_note or 'searching...'}{C.RST}")
                continue
            tau = mk.tau(t)
            idx = self.spot.index_est(comp) if comp else None
            fair = mk.fair_hist.last()
            ptb = f"{mk.ptb:,.2f}" if mk.ptb else "--"
            dist = f"{idx - mk.ptb:+.1f}" if (idx and mk.ptb) else "--"
            book = (f"{mk.yes_bid:.2f}/{mk.yes_ask:.2f}" if mk.yes_bid is not None and mk.yes_ask is not None
                    else "--/--")
            st = self.status_by_slug.get(mk.slug, "")
            stc = C.G if st == "SIGNAL" else (C.R if st.startswith("PAUSED") else C.DIM)
            lines.append(f"  {h:>2}m  T-{mmss(tau)}  PTB {ptb} ({dist})  "
                         f"fair UP {fair:.2f}" if fair is not None else
                         f"  {h:>2}m  T-{mmss(tau)}  PTB {ptb} ({dist})  fair UP --")
            lines[-1] += f"  UP bid/ask {book}  {stc}{st}{C.RST}"
        if self.update_available:
            lines.append(f"  {C.Y}{C.BOLD}Update v{self.update_available} available - press U to install{C.RST}")
        lines.append(f"  {C.DIM}U = update   Q = quit   log: {os.path.basename(LOG_PATH)}{C.RST}")
        return lines

    async def engine_loop(self):
        last_draw = last_snap = 0.0
        while not self.stop.is_set():
            t = now()
            # spawn book pollers
            want = {mk.slug: mk for mk in self.pm.current.values()}
            want.update(self.caller.tracked_markets())
            for slug, mk in want.items():
                if t > mk.end + 60:
                    continue
                task = self.book_tasks.get(slug)
                if task is None or task.done():
                    self.book_tasks[slug] = asyncio.create_task(self.supervise(f"book {slug}", self.book_loop, mk))
            for mk in list(self.pm.current.values()):
                try:
                    self.status_by_slug[mk.slug] = self.caller.evaluate(mk, t)
                except Exception as e:
                    log_error("evaluate", e)
                    self.status_by_slug[mk.slug] = "eval error (see scalp_errors.log)"
            self.caller.update_trackers(t)
            if self.snapshots and t - last_snap >= self.snapshots:
                last_snap = t
                for mk in self.pm.current.values():
                    self.log.write({"row_type": "SNAPSHOT", "logged_utc": utc_iso(t), "version": VERSION,
                                    "slug": mk.slug, "horizon": mk.horizon, "tau_sec": round(mk.tau(t), 1),
                                    "ptb": mk.ptb, "btc_composite": self.spot.fine.last(),
                                    "btc_index_est": self.spot.index_est(self.spot.fine.last()),
                                    "basis": self.spot.basis, "sigma_1s": self.spot.sigma_1s(t),
                                    "vel_3s": self.caller.velocity(t, 3), "vel_5s": self.caller.velocity(t, 5),
                                    "vel_15s": self.caller.velocity(t, 15),
                                    "taker_ratio": self.spot.flow(t)[0], "flow_btc": self.spot.flow(t)[1],
                                    "feeds_live": len(self.spot.live_feeds(t)),
                                    "feed_divergence": self.spot.divergence(t),
                                    "yes_bid": mk.yes_bid, "yes_ask": mk.yes_ask, "fair": mk.fair_hist.last(),
                                    "trigger": self.status_by_slug.get(mk.slug, "")})
            key = self.keys.poll()
            if key == "q":
                self.stop.set()
            elif key == "u":
                if self.update_available:
                    self.disp.info(f"{C.Y}Installing update v{self.update_available}...{C.RST}")
                    ok, msg = await asyncio.to_thread(install_update)
                    self.disp.info((C.G if ok else C.R) + msg + C.RST)
                    if ok:
                        self.restart = True
                        self.stop.set()
                else:
                    self.disp.info(f"{C.DIM}No update available (v{VERSION} is current).{C.RST}")
            if t - last_draw > 0.5:
                last_draw = t
                self.disp.status(self.status_lines(t))
            await asyncio.sleep(0.1)

    async def run(self):
        timeout = aiohttp.ClientTimeout(total=4, connect=3)
        async with aiohttp.ClientSession(timeout=timeout,
                                         headers={"User-Agent": f"ScalpAI/{VERSION}"}) as session:
            self.pm = Polymarket(session)
            self.caller = Caller(self.spot, self.pm, self.disp, self.log)
            self.disp.info(f"{C.CY}{C.BOLD}Scalp AI v{VERSION}{C.RST} - Polymarket US BTC 5m/15m scalp caller "
                           f"(calls only, no orders). Warming up ~4 min for volatility...")
            tasks = [asyncio.create_task(self.supervise(f"feed {n}", run_feed, f, self.stop))
                     for n, f in self.feeds.items()]
            tasks += [asyncio.create_task(self.supervise(n, fn)) for n, fn in (
                ("sampler", self.sampler), ("discovery", self.discovery),
                ("settlement", self.settlement_loop), ("updates", self.update_loop))]
            try:
                await self.supervise("engine", self.engine_loop)
            finally:
                self.stop.set()
                for tk in tasks + list(self.book_tasks.values()):
                    tk.cancel()
                await asyncio.gather(*tasks, *self.book_tasks.values(), return_exceptions=True)


# =============================================================================
# --stats
# =============================================================================
def run_stats(path=LOG_PATH):
    if not os.path.exists(path):
        print(f"No log yet at {path}")
        return
    sig, out, st = {}, {}, {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rt, sid = r.get("row_type"), r.get("signal_id")
            if rt == "SIGNAL":
                sig[sid] = r
            elif rt == "OUTCOME":
                out[sid] = r
            elif rt == "SETTLE":
                st[sid] = r
    if not sig:
        print("No signals logged yet.")
        return

    def avg(xs):
        xs = [x for x in xs if x is not None]
        return sum(xs) / len(xs) if xs else None

    def c(x):
        return "--" if x is None else f"{x * 100:+.1f}c"

    print(f"\nScalp AI stats  ({len(sig)} signals in {os.path.basename(path)})\n" + "=" * 64)
    for h in ("5", "15", "all"):
        ids = [s for s, r in sig.items() if h == "all" or r.get("horizon") == h]
        if not ids:
            continue
        o = [out[s] for s in ids if s in out]
        sts = [st[s] for s in ids if s in st]
        pnl = [fnum(r.get("plan_pnl")) for r in o]
        wins = [p for p in pnl if p is not None and p > 0]
        tp_hits = sum(1 for r in o if r.get("plan_exit") == "TP")
        print(f"\n{h + 'm' if h != 'all' else 'ALL'} markets: {len(ids)} calls, {len(o)} scored")
        if o:
            print(f"  Plan win rate      {len(wins) / max(1, len([p for p in pnl if p is not None])) * 100:5.1f}%"
                  f"   (TP hit {tp_hits}/{len(o)})")
            print(f"  Avg plan P&L       {c(avg(pnl))} per contract")
            print(f"  Avg peak gain MFE  {c(avg(fnum(r.get('mfe')) for r in o))}")
            print(f"  Avg drawdown MAE   {c(avg(fnum(r.get('mae')) for r in o))}")
            best, best_v = None, None
            for cp in CHECKPOINTS:
                v = avg((fnum(r.get(f"px_{cp}s")) - fnum(r.get("entry")))
                        for r in o if fnum(r.get(f"px_{cp}s")) is not None and fnum(r.get("entry")) is not None)
                if v is not None:
                    print(f"    exit at +{cp:>2}s     {c(v)}")
                    if best_v is None or v > best_v:
                        best, best_v = cp, v
            if best:
                print(f"  Optimal hold       ~{best}s ({c(best_v)} avg)")
            exits = {}
            for r in o:
                exits[r.get("plan_exit")] = exits.get(r.get("plan_exit"), 0) + 1
            print("  Exits              " + ", ".join(f"{k} {v}" for k, v in sorted(exits.items())))
        if sts:
            sp = [fnum(r.get("settle_pnl")) for r in sts]
            sw = sum(1 for p in sp if p is not None and p > 0)
            print(f"  Hold-to-settle     win {sw}/{len(sts)} ({sw / len(sts) * 100:.0f}%), avg {c(avg(sp))}")
        for dname in ("UP", "DOWN"):
            dp = [fnum(out[s].get("plan_pnl")) for s in ids if s in out and sig[s].get("direction") == dname]
            dp = [p for p in dp if p is not None]
            if dp:
                print(f"  {dname:<5} calls        {len(dp)}, win {sum(p > 0 for p in dp) / len(dp) * 100:.0f}%,"
                      f" avg {c(avg(dp))}")
    print()


# =============================================================================
# ENTRY POINT
# =============================================================================
def main():
    ap = argparse.ArgumentParser(description="Scalp AI - Polymarket US BTC scalp caller")
    ap.add_argument("--stats", action="store_true", help="report results from scalp_log.csv")
    ap.add_argument("--update", action="store_true", help="install the newest version from GitHub")
    ap.add_argument("--force-update", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--snapshots", type=float, default=0.0, metavar="SEC",
                    help="also log a market snapshot every SEC seconds")
    ap.add_argument("--version", action="version", version=f"Scalp AI v{VERSION}")
    args = ap.parse_args()

    if args.stats:
        run_stats()
        return 0
    if args.update or args.force_update:
        ok, msg = install_update(force=args.force_update)
        print(msg)
        return 0 if ok or "up to date" in msg else 1
    if aiohttp is None or websockets is None:
        print("Missing packages. Run:  python -m pip install -r requirements.txt")
        return 1

    app = App(snapshots=args.snapshots)
    try:
        if IS_WIN and sys.version_info >= (3, 12):
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as r:
                r.run(app.run())
        else:
            if IS_WIN:
                asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
            asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
    print(f"\n{C.RST}Scalp AI stopped. Calls this session: "
          f"{app.caller.signal_count if app.caller else 0}. Log: {LOG_PATH}")
    if app.restart:
        print("Restarting with the new version...\n")
        return subprocess.call([sys.executable, os.path.abspath(__file__)] + sys.argv[1:])
    return 0


if __name__ == "__main__":
    sys.exit(main())
