# =============================================================================
#  scalp_app.py  -  Scalp AI desktop app (Polymarket US BTC 5m / 15m scalp caller)
# -----------------------------------------------------------------------------
#  Window around btc_scalp_caller.py: the active scalp call with its exit plan
#  and hold timer, both markets side by side with their six gates, a live chart
#  against the price to beat, the call log, stats, settings, phone alerts (ntfy)
#  and self-update from GitHub Releases. Built into ScalpAI.exe by GitHub Actions.
#  Calls only - it never places orders.
# =============================================================================

import os
import secrets
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

APP_NAME = "Scalp AI"
APP_VERSION = "2.1.0"                    # bump + push to main = new release
UPDATE_REPO_DEFAULT = "hottemper13-design/Scalp-AI"
UPDATE_CHECK_MINUTES = 30


def _self_test():
    """`ScalpAI.exe --self-test`: import everything, run quick checks, exit 0 if OK.
    Used by the release build and by the updater before it swaps in a new version."""
    import tempfile
    import traceback
    report = os.path.join(tempfile.gettempdir(), "scalpai_selftest.txt")
    try:
        import importlib
        os.environ["SCALP_AI_DATA_DIR"] = tempfile.mkdtemp(prefix="scalpai_selftest_")
        for mod in ("PySide6.QtCore", "PySide6.QtGui", "PySide6.QtWidgets", "PySide6.QtNetwork",
                    "requests", "aiohttp", "websockets", "nacl.signing", "polymarket_us",
                    "polymarket_us.auth", "btc_scalp_caller", "updater"):
            importlib.import_module(mod)
        e = sys.modules["btc_scalp_caller"]
        assert abs(e.norm_cdf(0.0) - 0.5) < 1e-9
        assert 0.49 < e.fair_up_prob(100000, 100000, 300, 3.0) < 0.51
        assert e.fair_up_prob(100100, 100000, 120, 3.0) > 0.7
        info = e.market_info({"slug": "cpc-btc-updown-15m-2026-12-20-2115z",
                              "assetPriceTerms": {"horizon": "15m", "windowStart": "1797801300",
                                                  "windowEnd": "1797802200", "priceToBeat": "97000.5"}})
        assert info and info[0] == 15 and info[3] == 97000.5
        assert abs(e.taker_fee(0.5) - 0.0275) < 1e-9
        with open(report, "w", encoding="utf-8") as fh:
            fh.write("OK\n")
        os._exit(0)
    except BaseException:  # noqa: BLE001
        try:
            with open(report, "w", encoding="utf-8") as fh:
                fh.write(traceback.format_exc())
        except OSError:
            pass
        os._exit(3)


if "--self-test" in sys.argv:
    _self_test()

import json                                                     # noqa: E402

import requests                                                 # noqa: E402
from PySide6.QtCore import QObject, QPointF, QRectF, Qt, QTimer, QUrl, Signal, Slot  # noqa: E402
from PySide6.QtGui import (QAction, QBrush, QColor, QDesktopServices, QFont, QIcon,  # noqa: E402
                           QLinearGradient, QPainter, QPainterPath, QPen, QPixmap, QPolygonF)
from PySide6.QtNetwork import QLocalServer, QLocalSocket       # noqa: E402
from PySide6.QtWidgets import (QApplication, QButtonGroup, QCheckBox, QDialog,  # noqa: E402
                               QDialogButtonBox, QDoubleSpinBox, QFormLayout, QFrame,
                               QGridLayout, QHBoxLayout, QHeaderView, QLabel, QLineEdit,
                               QMainWindow, QMenu, QMessageBox, QPlainTextEdit,
                               QPushButton, QSpinBox, QSystemTrayIcon, QTableWidget,
                               QTableWidgetItem, QTabWidget, QVBoxLayout, QWidget)

import btc_scalp_caller as eng                                  # noqa: E402
import updater as upd                                           # noqa: E402

DATA_DIR = Path(eng.DATA_DIR)
ERROR_LOG = DATA_DIR / "app_errors.log"

# ---------------------------------------------------------------- colors (15M / 5M Poly AI palette)
BG = "#0e1116"
PANEL = "#161b22"
PANEL2 = "#1c232c"
LINE = "#2a323d"
TEXT = "#e6edf3"
DIM = "#8b949e"
UP = "#2fbf71"
DOWN = "#f0565b"
WARN = "#e3b341"
LIVE = "#58a6ff"
ACCENT = "#a371f7"
LOGBG = "#0b0e12"

QSS = f"""
QMainWindow, QDialog {{ background: {BG}; }}
QWidget {{ color: {TEXT}; font-family: 'Segoe UI', system-ui, sans-serif; font-size: 10.5pt; }}
QFrame#header {{ background: {PANEL}; border-bottom: 1px solid {LINE}; }}
QFrame#card {{ background: {PANEL}; border: 1px solid {LINE}; border-radius: 10px; }}
QFrame#box {{ background: {PANEL2}; border-radius: 8px; }}
QFrame#mkt {{ background: {PANEL2}; border: 1px solid {LINE}; border-radius: 10px; }}
QLabel#cardTitle {{ color: {DIM}; font-size: 9pt; font-weight: 600; letter-spacing: 1px; }}
QLabel#dim {{ color: {DIM}; }}
QPushButton {{ background: {PANEL2}; color: {TEXT}; border: 1px solid {LINE}; border-radius: 7px;
               padding: 6px 12px; }}
QPushButton:hover {{ border-color: #4b5563; }}
QPushButton:checked {{ background: #2a2340; border-color: {ACCENT}; color: #fff; }}
QPushButton#seg {{ padding: 2px 10px; font-size: 8.5pt; border-radius: 6px; }}
QPushButton#update {{ border-color: #2f6f45; }}
QPushButton#updateReady {{ background: #1f7a46; border-color: {UP}; color: #fff; font-weight: 600; }}
QPlainTextEdit#log {{ background: {LOGBG}; border: none; border-radius: 8px; padding: 6px;
                      font-family: Consolas, 'Cascadia Mono', monospace; font-size: 9pt; }}
QTableWidget {{ background: {PANEL}; border: none; gridline-color: #20262f; font-size: 9.5pt; }}
QTableWidget::item {{ border-bottom: 1px solid #20262f; padding: 4px; }}
QHeaderView::section {{ background: {PANEL}; color: {DIM}; border: none; border-bottom: 1px solid {LINE};
                        padding: 4px 6px; font-size: 8.5pt; font-weight: 600; }}
QLineEdit, QSpinBox, QDoubleSpinBox, QComboBox {{ background: {LOGBG}; border: 1px solid {LINE};
                        border-radius: 6px; padding: 3px; }}
QTabWidget::pane {{ border: 1px solid {LINE}; border-radius: 8px; }}
QTabBar::tab {{ background: {PANEL}; padding: 6px 14px; border-top-left-radius: 6px;
               border-top-right-radius: 6px; margin-right: 2px; color: {DIM}; }}
QTabBar::tab:selected {{ background: {PANEL2}; color: {TEXT}; }}
QScrollBar:vertical {{ background: transparent; width: 10px; }}
QScrollBar::handle:vertical {{ background: #2d3540; border-radius: 5px; min-height: 30px; }}
QScrollBar::add-line, QScrollBar::sub-line {{ height: 0; }}
QCheckBox::indicator {{ width: 16px; height: 16px; }}
"""

# ---------------------------------------------------------------- app settings (in settings.json)
APP_DEFAULTS = {
    "NTFY_ENABLED": False, "NTFY_SERVER": "https://ntfy.sh", "NTFY_TOPIC": "",
    "ALERT_CALLS": True, "ALERT_EXITS": True, "ALERT_RESULTS": False,
    "SOUND": True, "CHECK_UPDATES": True, "AUTO_INSTALL_UPDATES": False, "UPDATE_REPO": "",
    "KEEP_IN_TRAY": True, "SKIPPED_UPDATE": "",
}


def read_settings() -> dict:
    eng.load_settings()                  # makes sure every engine key is in the file
    try:
        with open(eng.SETTINGS_PATH, "r", encoding="utf-8") as f:
            d = json.load(f)
            d = d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        d = {}
    changed = False
    for k, v in APP_DEFAULTS.items():
        if k not in d:
            d[k] = v
            changed = True
    if not d.get("NTFY_TOPIC"):
        d["NTFY_TOPIC"] = "scalpai-" + secrets.token_hex(5)
        changed = True
    for k in eng.SETTING_KEYS:
        if k not in d:
            d[k] = getattr(eng, k)
            changed = True
    if changed:
        write_settings(d)
    return d


def write_settings(d: dict) -> None:
    tmp = eng.SETTINGS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, indent=2)
    os.replace(tmp, eng.SETTINGS_PATH)
    eng.load_settings()                  # engine picks up new values immediately


def log_error(msg: str) -> None:
    try:
        with open(ERROR_LOG, "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}\n")
    except OSError:
        pass


def send_push(server, topic, title, body, tags="zap", priority="high", blocking=False):
    def go():
        try:
            r = requests.post(f"{server.rstrip('/')}/{topic}", data=body.encode("utf-8"),
                              headers={"Title": title.encode("latin-1", "replace").decode("latin-1"),
                                       "Priority": priority, "Tags": tags}, timeout=10)
            r.raise_for_status()
            return True, "sent"
        except Exception as exc:  # noqa: BLE001
            log_error(f"push failed: {exc}")
            return False, str(exc)
    if blocking:
        return go()
    threading.Thread(target=go, daemon=True).start()
    return True, "queued"


def play_sound(kind="call"):
    try:
        import winsound
        if kind == "call":
            winsound.Beep(1200, 110)
            winsound.Beep(1600, 160)
        else:
            winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
    except Exception:  # noqa: BLE001
        QApplication.beep()


def make_icon(size: int = 64) -> QIcon:
    ico = os.path.join(getattr(sys, "_MEIPASS", _HERE), "app.ico")
    if os.path.exists(ico):
        return QIcon(ico)
    pm = QPixmap(size, size)
    pm.fill(Qt.GlobalColor.transparent)
    p = QPainter(pm)
    p.setRenderHint(QPainter.RenderHint.Antialiasing)
    p.setBrush(QColor(ACCENT))
    p.setPen(Qt.PenStyle.NoPen)
    p.drawRoundedRect(2, 2, size - 4, size - 4, 12, 12)
    p.setPen(QColor("#ffffff"))
    p.setFont(QFont("Segoe UI", int(size * 0.5), QFont.Weight.Bold))
    p.drawText(pm.rect(), Qt.AlignmentFlag.AlignCenter, "S")
    p.end()
    return QIcon(pm)


def fmt(v, spec="{:,.2f}", none="--"):
    try:
        return spec.format(v) if v is not None else none
    except (ValueError, TypeError):
        return none


def fnum(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def mmss(sec):
    sec = max(0, int(sec or 0))
    return f"{sec // 60}:{sec % 60:02d}"


def clock(ts):
    return datetime.fromtimestamp(ts).strftime("%I:%M %p").lstrip("0")


def cents(x, plus=True):
    if x is None:
        return "--"
    return f"{x * 100:+.0f}c" if plus else f"{x * 100:.0f}c"


# =============================================================================
#  WIDGETS
# =============================================================================
def lbl(text="", name=None, css=None, wrap=False):
    w = QLabel(text)
    if name:
        w.setObjectName(name)
    if css:
        w.setStyleSheet(css)
    w.setWordWrap(wrap)
    return w


class Card(QFrame):
    def __init__(self, title: str = ""):
        super().__init__()
        self.setObjectName("card")
        self.lay = QVBoxLayout(self)
        self.lay.setContentsMargins(14, 12, 14, 14)
        self.lay.setSpacing(8)
        self.title_row = QHBoxLayout()
        if title:
            self.title_row.addWidget(lbl(title.upper(), "cardTitle"))
        self.title_row.addStretch()
        if title:
            self.lay.addLayout(self.title_row)


class StatBox(QFrame):
    def __init__(self, caption, big=16):
        super().__init__()
        self.setObjectName("box")
        self.big = big
        v = QVBoxLayout(self)
        v.setContentsMargins(10, 8, 10, 8)
        v.setSpacing(1)
        self.cap = lbl(caption, css=f"color:{DIM};font-size:8.5pt;")
        self.val = lbl("--", css=f"font-size:{big}px;font-weight:700;")
        v.addWidget(self.cap)
        v.addWidget(self.val)

    def set(self, text, color=None):
        self.val.setText(text)
        self.val.setStyleSheet(f"font-size:{self.big}px;font-weight:700;" + (f"color:{color};" if color else ""))


class ProbBar(QWidget):
    """DOWN-red -> grey -> UP-green bar with a white pin at fair P(Up)."""
    def __init__(self, h=22):
        super().__init__()
        self.setFixedHeight(h)
        self.p = None

    def set(self, p):
        self.p = p
        self.update()

    def paintEvent(self, _):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        hh = self.height()
        r = QRectF(2, hh / 2 - 5, self.width() - 4, 10)
        g = QLinearGradient(r.left(), 0, r.right(), 0)
        g.setColorAt(0, QColor(DOWN))
        g.setColorAt(0.5, QColor("#3a3f47"))
        g.setColorAt(1, QColor(UP))
        p.setPen(Qt.PenStyle.NoPen)
        p.setBrush(g)
        p.drawRoundedRect(r, 5, 5)
        if self.p is not None:
            x = r.left() + max(0.0, min(1.0, self.p)) * r.width()
            p.setBrush(QColor("#ffffff"))
            p.drawRoundedRect(QRectF(x - 2, 2, 4, hh - 4), 2, 2)


class HoldBar(QWidget):
    """Hold timer: shrinks from full to empty over the max hold."""
    def __init__(self):
        super().__init__()
        self.setFixedHeight(10)
        self.frac, self.col = 0.0, QColor(LINE)

    def set(self, frac, color):
        self.frac, self.col = max(0.0, min(1.0, frac)), QColor(color)
        self.update()

    def paintEvent(self, _):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        r = QRectF(1, 1, self.width() - 2, self.height() - 2)
        p.setPen(Qt.PenStyle.NoPen)
        p.setBrush(QColor("#232a33"))
        p.drawRoundedRect(r, 4, 4)
        if self.frac > 0:
            p.setBrush(self.col)
            p.drawRoundedRect(QRectF(r.left(), r.top(), r.width() * self.frac, r.height()), 4, 4)


class GateRow(QWidget):
    LABELS = ["Data", "Timing", "Momentum", "Tape", "Book", "Edge"]
    COLORS = {"pass": UP, "fail": DOWN, "warn": WARN, "wait": "#2d3540"}

    def __init__(self):
        super().__init__()
        h = QHBoxLayout(self)
        h.setContentsMargins(0, 0, 0, 0)
        h.setSpacing(5)
        self.items = []
        for name in self.LABELS:
            col = QVBoxLayout()
            col.setSpacing(3)
            bar = QFrame()
            bar.setFixedHeight(5)
            t = lbl(name, css=f"color:{DIM};font-size:8pt;")
            t.setAlignment(Qt.AlignmentFlag.AlignCenter)
            col.addWidget(bar)
            col.addWidget(t)
            h.addLayout(col)
            self.items.append(bar)
        self.set(["wait"] * 6)

    def set(self, states):
        for bar, st in zip(self.items, states):
            bar.setStyleSheet(f"background:{self.COLORS.get(st, '#2d3540')};border-radius:2px;")


class Chip(QLabel):
    def set(self, text, ok):
        dot = UP if ok else DOWN
        self.setText(f"<span style='color:{dot}'>&#9679;</span> {text}")
        self.setStyleSheet(f"background:{PANEL2};border:1px solid {LINE};border-radius:7px;"
                           f"padding:5px 9px;font-size:9pt;")


class MarketCard(QFrame):
    """One market (5m or 15m): countdown, fair value, both sides' edge, gates, status."""
    def __init__(self, horizon):
        super().__init__()
        self.h = horizon
        self.setObjectName("mkt")
        v = QVBoxLayout(self)
        v.setContentsMargins(12, 10, 12, 10)
        v.setSpacing(6)
        top = QHBoxLayout()
        top.addWidget(lbl(f"<span style='color:{ACCENT}'>{horizon}M</span> BTC",
                          css="font-size:15px;font-weight:700;"))
        top.addStretch()
        self.count = lbl("--:--", css="font-size:22px;font-weight:700;")
        top.addWidget(self.count)
        v.addLayout(top)
        self.window = lbl("searching for market…", css=f"color:{DIM};font-size:8.5pt;")
        v.addWidget(self.window)
        self.pbar = ProbBar(18)
        v.addWidget(self.pbar)
        self.fair = lbl("fair P(Up) --", css=f"color:{DIM};font-size:9pt;")
        self.fair.setAlignment(Qt.AlignmentFlag.AlignCenter)
        v.addWidget(self.fair)
        g = QGridLayout()
        g.setHorizontalSpacing(8)
        g.setVerticalSpacing(3)
        self.vals = {}
        for i, k in enumerate(("Price to beat", "BTC (index est.)", "Distance")):
            g.addWidget(lbl(k, css=f"color:{DIM};font-size:9pt;"), i, 0)
            b = lbl("--", css="font-size:9.5pt;font-weight:600;")
            b.setAlignment(Qt.AlignmentFlag.AlignRight)
            g.addWidget(b, i, 1)
            self.vals[k] = b
        v.addLayout(g)
        sides = QHBoxLayout()
        sides.setSpacing(8)
        self.side = {}
        for sd, col in (("UP", UP), ("DOWN", DOWN)):
            f = QFrame()
            f.setObjectName("sidebox")
            f.setStyleSheet(f"QFrame#sidebox {{ background:{PANEL}; border:1px solid {LINE}; "
                            f"border-top:3px solid {col}; border-radius:8px; }}")
            f.setMinimumHeight(84)
            fl = QVBoxLayout(f)
            fl.setContentsMargins(9, 6, 9, 7)
            fl.setSpacing(2)
            hd = QHBoxLayout()
            hd.addWidget(lbl(sd, css="font-size:10pt;font-weight:700;border:none;"))
            hd.addStretch()
            ask = lbl("ask --", css=f"color:{DIM};font-size:9pt;border:none;")
            hd.addWidget(ask)
            fl.addLayout(hd)
            edge = lbl("--", css="font-size:17px;font-weight:700;border:none;")
            edge.setMinimumHeight(24)
            fl.addWidget(edge)
            sub = lbl("", css=f"color:{DIM};font-size:8pt;border:none;")
            fl.addWidget(sub)
            sides.addWidget(f)
            self.side[sd] = (ask, edge, sub)
        v.addLayout(sides)
        self.gates = GateRow()
        v.addWidget(self.gates)
        self.status = lbl("", css=f"color:{DIM};font-size:9pt;", wrap=True)
        self.status.setMinimumHeight(34)
        v.addWidget(self.status)
        self.book = lbl("", css=f"color:{DIM};font-size:8.5pt;")
        v.addWidget(self.book)

    def set(self, m, now):
        if not m:
            self.count.setText("--:--")
            self.count.setStyleSheet("font-size:22px;font-weight:700;")
            self.window.setText("no live market (between rounds?)")
            self.pbar.set(None)
            self.fair.setText("fair P(Up) --")
            for b in self.vals.values():
                b.setText("--")
            for ask, edge, sub in self.side.values():
                ask.setText("ask --")
                edge.setText("--")
                edge.setStyleSheet("font-size:17px;font-weight:700;border:none;")
                sub.setText("")
            self.gates.set(["wait"] * 6)
            self.status.setText("")
            self.book.setText("")
            return
        tau = m["end"] - now
        lo, hi = m["tau_lo"], m["tau_hi"]
        in_win = lo <= tau <= hi
        self.count.setText(mmss(tau))
        self.count.setStyleSheet("font-size:22px;font-weight:700;"
                                 + (f"color:{LIVE};" if in_win else (f"color:{WARN};" if tau < lo else "")))
        self.window.setText(f"window {clock(m['start'])} – {clock(m['end'])}  ·  scalps {mmss(hi)} → {mmss(lo)} left"
                            + ("  ·  OPEN" if in_win else ""))
        fu = m.get("fair_up")
        self.pbar.set(fu)
        self.fair.setText(f"fair P(Up) {fu:.0%}" if fu is not None else "fair P(Up) --")
        ptb, idx = m.get("ptb"), m.get("idx")
        self.vals["Price to beat"].setText(fmt(ptb))
        self.vals["BTC (index est.)"].setText(fmt(idx))
        dist = (idx - ptb) if (idx and ptb) else None
        self.vals["Distance"].setText(fmt(dist, "{:+,.2f}"))
        self.vals["Distance"].setStyleSheet("font-size:9.5pt;font-weight:600;" +
                                            (f"color:{UP if dist >= 0 else DOWN};" if dist is not None else ""))
        for sd, key, p in (("UP", "up", fu), ("DOWN", "down", (1 - fu) if fu is not None else None)):
            ask_l, edge_l, sub_l = self.side[sd]
            a, b, depth = m.get(key) or (None, None, 0)
            ask_l.setText(f"ask {fmt(a, '{:.2f}')}")
            if a is None or p is None:
                edge_l.setText("--")
                edge_l.setStyleSheet("font-size:17px;font-weight:700;border:none;")
                sub_l.setText(f"model {p:.0%}" if p is not None else "")
                continue
            net = p - a - eng.taker_fee(a)
            col = UP if net >= eng.MIN_EDGE else (WARN if net > 0 else DOWN)
            edge_l.setText(f"{net * 100:+.1f}c")
            edge_l.setStyleSheet(f"font-size:17px;font-weight:700;border:none;color:{col};")
            sub_l.setText(f"model {p:.0%} · bid {fmt(b, '{:.2f}')} · ${depth:,.0f}")
        self.gates.set(m.get("gates") or ["wait"] * 6)
        st = m.get("status") or ""
        col = UP if st == "SIGNAL" else (DOWN if st.startswith("PAUSED") else DIM)
        self.status.setText(f"<span style='color:{col}'>{'SCALP CALLED' if st == 'SIGNAL' else st}</span>")
        age = m.get("book_age")
        if m.get("book_live"):
            feed = f"<span style='color:{UP}'>&#9679;</span> live book"
        elif age is not None:
            feed = f"<span style='color:{WARN if age > eng.MAX_BOOK_AGE_SEC else UP}'>&#9679;</span> book polled {age:.1f}s ago"
        else:
            feed = "no order book yet"
        yb, ya = m.get("yes_bid"), m.get("yes_ask")
        spread = (ya - yb) if (ya is not None and yb is not None) else None
        self.book.setText(f"{feed}  ·  spread {cents(spread, False)}  ·  {m['slug']}")


class PriceChart(QWidget):
    """BTC (index estimate) vs price to beat for one market, with scalp + settle windows."""
    def __init__(self):
        super().__init__()
        self.setMinimumHeight(200)
        self.m = None

    def set(self, m):
        self.m = m
        self.update()

    def paintEvent(self, _):
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing)
        r = QRectF(self.rect()).adjusted(4, 6, -64, -20)
        m = self.m
        series = (m or {}).get("series") or []
        if not m or len(series) < 2:
            p.setPen(QColor(DIM))
            p.drawText(self.rect(), Qt.AlignmentFlag.AlignCenter, "Waiting for price feeds and market…")
            return
        w0, w1, strike = m["start"], m["end"], m.get("ptb")
        t0, t1 = w0 - 120, w1
        ys = [v for _, v in series] + ([strike] if strike else [])
        lo, hi = min(ys), max(ys)
        pad = max((hi - lo) * 0.12, 10.0)
        lo, hi = lo - pad, hi + pad
        X = lambda t: r.left() + (t - t0) / (t1 - t0) * r.width()
        Y = lambda v: r.bottom() - (v - lo) / (hi - lo) * r.height()
        p.fillRect(QRectF(QPointF(X(w1 - m["tau_hi"]), r.top()), QPointF(X(w1 - m["tau_lo"]), r.bottom())),
                   QColor(88, 166, 255, 26))
        p.fillRect(QRectF(QPointF(X(w1 - 60), r.top()), QPointF(X(w1), r.bottom())), QColor(227, 179, 65, 30))
        p.fillRect(QRectF(QPointF(X(w0 - 60), r.top()), QPointF(X(w0), r.bottom())), QColor(255, 255, 255, 12))
        p.setFont(QFont("Segoe UI", 8))
        for i in range(5):
            v = lo + (hi - lo) * i / 4
            y = Y(v)
            p.setPen(QPen(QColor("#20262f"), 1))
            p.drawLine(QPointF(r.left(), y), QPointF(r.right(), y))
            p.setPen(QColor(DIM))
            p.drawText(QPointF(r.right() + 6, y + 4), f"{v:,.0f}")
        for k, name in ((w0, "open"), (w1 - m["tau_hi"], "scalps"), (w1 - 60, "settle")):
            p.drawText(QPointF(X(k) + 3, r.bottom() + 14), name)
        if strike:
            p.setPen(QPen(QColor(ACCENT), 1.5, Qt.PenStyle.DashLine))
            p.drawLine(QPointF(r.left(), Y(strike)), QPointF(r.right(), Y(strike)))
            p.drawText(QPointF(r.left() + 4, Y(strike) - 5), f"price to beat {strike:,.2f}")
        last = series[-1][1]
        col = QColor(UP if (strike is None or last >= strike) else DOWN)
        path = QPainterPath(QPointF(X(series[0][0]), Y(series[0][1])))
        for t, v in series[1:]:
            path.lineTo(X(t), Y(v))
        p.setPen(QPen(col, 2))
        p.drawPath(path)
        p.setBrush(col)
        p.drawEllipse(QPointF(X(series[-1][0]), Y(last)), 4, 4)
        # call markers
        for tc, d in m.get("calls") or []:
            if not tc or tc < t0:
                continue
            x = X(tc)
            yv = None
            for t, v in series:
                if t >= tc:
                    yv = v
                    break
            y = Y(yv if yv is not None else last)
            c = QColor(UP if d == "UP" else DOWN)
            p.setPen(Qt.PenStyle.NoPen)
            p.setBrush(c)
            tri = QPolygonF([QPointF(x, y - 9), QPointF(x - 6, y - 18), QPointF(x + 6, y - 18)]) if d == "UP" else \
                QPolygonF([QPointF(x, y + 9), QPointF(x - 6, y + 18), QPointF(x + 6, y + 18)])
            p.drawPolygon(tri)
        p.setPen(QPen(QColor(DIM), 1, Qt.PenStyle.DotLine))
        xn = X(min(time.time(), t1))
        p.drawLine(QPointF(xn, r.top()), QPointF(xn, r.bottom()))


# =============================================================================
#  SETTINGS
# =============================================================================
SPEC = {
    "Strategy": [
        ("MIN_EDGE", "Minimum edge after fee (dollars, 0.08 = 8c)", "float", (0.0, 0.5, 0.01, 2)),
        ("MIN_FAIR_MOVE", "Fair value must move in the burst (dollars)", "float", (0.0, 0.5, 0.01, 2)),
        ("STALE_REPRICE_RATIO", "Book counts as stale if it repriced less than (share of fair move)",
         "float", (0.0, 1.0, 0.05, 2)),
        ("BURST_Z", "Burst size needed (sigmas)", "float", (1.0, 6.0, 0.1, 1)),
        ("MIN_BURST_USD", "Burst size needed (dollars)", "float", (0, 500, 1, 0)),
        ("TAKER_RATIO_MIN", "One-sided taker flow over 10 s", "float", (0.5, 0.95, 0.01, 2)),
        ("MIN_FLOW_BTC", "Ignore tape with less volume than (BTC in 10 s)", "float", (0, 50, 0.05, 2)),
        ("CHOP_MAX_CROSSES", "Block if strike crossed more than (times in 90 s)", "int", (0, 20)),
        ("PIN_ATR_MULT", "Strike pin zone (x 1-min ATR)", "float", (0, 2, 0.05, 2)),
        ("TAU5_MAX", "5m: start calling at (seconds left)", "int", (40, 299)),
        ("TAU5_MIN", "5m: stop calling at (seconds left)", "int", (0, 250)),
        ("TAU15_MAX", "15m: start calling at (seconds left)", "int", (60, 899)),
        ("TAU15_MIN", "15m: stop calling at (seconds left)", "int", (0, 800)),
        ("COOLDOWN_SEC", "Cooldown between calls on one market (s)", "int", (0, 600)),
    ],
    "Book & data": [
        ("MAX_SPREAD", "Max bid-ask spread (dollars)", "float", (0.01, 0.2, 0.01, 2)),
        ("ASK_MIN", "Lowest ask to buy", "float", (0.01, 0.99, 0.01, 2)),
        ("ASK_MAX", "Highest ask to buy", "float", (0.01, 0.99, 0.01, 2)),
        ("MIN_BOOK_DEPTH", "Min $ resting at the ask", "float", (0, 10000, 5, 0)),
        ("TAKER_FEE_COEF", "Taker fee coefficient (fee = coef x p x (1-p))", "float", (0, 0.5, 0.01, 3)),
        ("MAX_BOOK_AGE_SEC", "Pause if the order book is older than (s)", "float", (0.5, 30, 0.5, 1)),
        ("REST_POLL_FAST_SEC", "No API key: poll book every (s) during scalp windows", "float", (0.5, 30, 0.5, 1)),
        ("REST_POLL_SLOW_SEC", "No API key: poll book every (s) otherwise", "float", (1, 120, 1, 0)),
        ("MIN_LIVE_FEEDS", "Pause if fewer exchange feeds live than", "int", (1, 4)),
        ("MAX_FEED_DIVERGENCE", "Pause if exchanges disagree by more than ($)", "float", (1, 500, 1, 0)),
        ("VOL_INFLATE", "Volatility safety factor", "float", (0.8, 2.0, 0.05, 2)),
    ],
    "Exits": [
        ("MAX_SLIPPAGE", "Max slippage over the ask (dollars)", "float", (0, 0.1, 0.01, 2)),
        ("TP_MIN", "Take-profit at least (dollars)", "float", (0.01, 0.5, 0.01, 2)),
        ("TP_MAX", "Take-profit at most (dollars)", "float", (0.01, 0.5, 0.01, 2)),
        ("TP_GAP_FRACTION", "Take-profit = this share of the edge", "float", (0.1, 1.0, 0.05, 2)),
        ("STOP_MIN", "Contract stop at least (dollars)", "float", (0.01, 0.5, 0.01, 2)),
        ("STOP_MAX", "Contract stop at most (dollars)", "float", (0.01, 0.5, 0.01, 2)),
        ("HOLD_MIN_SEC", "Max hold, shortest (s)", "int", (5, 300)),
        ("HOLD_MAX_SEC", "Max hold, longest (s)", "int", (5, 300)),
        ("SPOT_INVAL_EXIT", "Exit when BTC snaps back past the breakout level (off = warning only)", "bool", None),
        ("FEE_PER_CONTRACT", "Extra cost per contract in stats (dollars)", "float", (0, 0.2, 0.005, 3)),
    ],
    "Alerts": [
        ("ALERT_CALLS", "Alert on every scalp call", "bool", None),
        ("ALERT_EXITS", "Alert when it's time to exit (target, stop, BTC snap-back, time up)", "bool", None),
        ("ALERT_RESULTS", "Alert with each call's result", "bool", None),
        ("SOUND", "Play a sound on alerts", "bool", None),
        ("NTFY_ENABLED", "Send push notifications to my phone (ntfy)", "bool", None),
        ("NTFY_TOPIC", "ntfy topic", "str", None),
        ("NTFY_SERVER", "ntfy server", "str", None),
    ],
    "App": [
        ("CHECK_UPDATES", "Check GitHub for updates", "bool", None),
        ("AUTO_INSTALL_UPDATES", "Install updates by themselves (otherwise only when I click)", "bool", None),
        ("UPDATE_REPO", "Update source (owner/repo; blank = built-in)", "str", None),
        ("KEEP_IN_TRAY", "Keep running in the system tray when closed", "bool", None),
    ],
}


class SettingsDialog(QDialog):
    def __init__(self, parent, settings: dict):
        super().__init__(parent)
        self.setWindowTitle(f"{APP_NAME} - Settings")
        self.setMinimumWidth(600)
        self.settings = dict(settings)
        self.widgets = {}
        lay = QVBoxLayout(self)
        tabs = QTabWidget()
        for tab, rows in SPEC.items():
            w = QWidget()
            form = QFormLayout(w)
            form.setLabelAlignment(Qt.AlignmentFlag.AlignLeft)
            for key, label, kind, extra in rows:
                val = self.settings.get(key)
                if kind == "bool":
                    ed = QCheckBox()
                    ed.setChecked(bool(val))
                elif kind == "int":
                    ed = QSpinBox()
                    ed.setRange(*extra)
                    ed.setValue(int(val or 0))
                elif kind == "float":
                    ed = QDoubleSpinBox()
                    ed.setRange(extra[0], extra[1])
                    ed.setSingleStep(extra[2])
                    ed.setDecimals(extra[3])
                    ed.setValue(float(val or 0))
                else:
                    ed = QLineEdit(str(val or ""))
                self.widgets[key] = (kind, ed)
                form.addRow(label, ed)
            if tab == "Book & data":
                authed = bool(eng._env(*eng.KEY_ENV_NAMES) and eng._env(*eng.SECRET_ENV_NAMES))
                note = QLabel("<b>Live order book:</b> set Windows environment variables PM_US_KEY and "
                              "PM_US_SECRET (from polymarket.us/developer), then restart the app. Same keys as "
                              f"15M Poly AI. Key found: <b>{'YES' if authed else 'no'}</b>. Without a key the book "
                              "is polled, which is slower and shares Polymarket's rate limit with your other bots.")
                note.setWordWrap(True)
                note.setObjectName("dim")
                form.addRow(note)
            if tab == "Alerts":
                note = QLabel("<b>Phone setup:</b> install the free <b>ntfy</b> app, tap +, enter the "
                              "topic above, Subscribe. Then tick the box and press Send test.")
                note.setWordWrap(True)
                form.addRow(note)
                test = QPushButton("Send test notification")
                test.clicked.connect(self.send_test)
                form.addRow(test)
            if tab == "App":
                info = QLabel(f"Version {APP_VERSION} (engine {eng.VERSION})<br>Data folder: {DATA_DIR}")
                info.setObjectName("dim")
                info.setWordWrap(True)
                form.addRow(info)
                openf = QPushButton("Open data folder")
                openf.clicked.connect(lambda: QDesktopServices.openUrl(QUrl.fromLocalFile(str(DATA_DIR))))
                form.addRow(openf)
            tabs.addTab(w, tab)
        lay.addWidget(tabs)
        bb = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        bb.accepted.connect(self.accept_if_valid)
        bb.rejected.connect(self.reject)
        lay.addWidget(bb)

    def values(self) -> dict:
        out = {}
        for key, (kind, ed) in self.widgets.items():
            if kind == "bool":
                out[key] = ed.isChecked()
            elif kind == "int":
                out[key] = int(ed.value())
            elif kind == "float":
                out[key] = float(ed.value())
            else:
                out[key] = ed.text().strip()
        return out

    def send_test(self):
        v = self.values()
        ok, msg = send_push(v["NTFY_SERVER"], v["NTFY_TOPIC"], f"{APP_NAME} test", "Alerts are working.",
                            blocking=True)
        (QMessageBox.information if ok else QMessageBox.warning)(
            self, "ntfy", f"Test sent to '{v['NTFY_TOPIC']}'." if ok else f"Could not send: {msg}")

    def accept_if_valid(self):
        v = self.values()
        problems = []
        if v["TAU5_MIN"] >= v["TAU5_MAX"]:
            problems.append("5m: 'start calling at' must be more seconds than 'stop calling at'.")
        if v["TAU15_MIN"] >= v["TAU15_MAX"]:
            problems.append("15m: 'start calling at' must be more seconds than 'stop calling at'.")
        if v["ASK_MIN"] >= v["ASK_MAX"]:
            problems.append("Lowest ask must be below highest ask.")
        if v["TP_MIN"] > v["TP_MAX"] or v["STOP_MIN"] > v["STOP_MAX"] or v["HOLD_MIN_SEC"] > v["HOLD_MAX_SEC"]:
            problems.append("Each 'at least' / 'shortest' must not be above its 'at most' / 'longest'.")
        if v["UPDATE_REPO"] and not upd.valid_repo(v["UPDATE_REPO"]):
            problems.append("Update source must look like owner/repo.")
        if not v["NTFY_SERVER"].startswith("https://"):
            problems.append("ntfy server must start with https://")
        if problems:
            QMessageBox.warning(self, APP_NAME, "\n".join(problems))
            return
        self.settings.update(v)
        self.accept()


def call_rows():
    rows = []
    for sid, r in eng.CALLS.items():
        if not r.get("direction") or not r.get("logged_utc"):
            continue
        rows.append((r.get("logged_utc"), sid, r))
    rows.sort()
    return [r for _, _, r in rows]


def row_time(r):
    from datetime import datetime as _dt
    try:
        return _dt.fromisoformat(str(r.get("logged_utc")).replace("Z", "+00:00")).astimezone()
    except (ValueError, TypeError):
        return None


class HistoryDialog(QDialog):
    COLS = [("logged_utc", "time"), ("horizon", "mkt"), ("direction", "call"), ("entry", "entry"),
            ("tp", "target"), ("stop", "stop"), ("edge", "edge"), ("tau_sec", "left"),
            ("trigger", "trigger"), ("plan_exit", "exit"), ("plan_pnl", "plan P&L"),
            ("mfe", "MFE"), ("mae", "MAE"), ("settle_pnl", "settle P&L")]

    def __init__(self, parent):
        super().__init__(parent)
        self.setWindowTitle(f"{APP_NAME} - Call history")
        self.resize(1200, 580)
        lay = QVBoxLayout(self)
        top = QHBoxLayout()
        self.summary = lbl("", css=f"color:{DIM};")
        top.addWidget(self.summary)
        top.addStretch()
        openb = QPushButton("Open CSV")
        openb.clicked.connect(lambda: QDesktopServices.openUrl(QUrl.fromLocalFile(eng.LOG_PATH)))
        top.addWidget(openb)
        lay.addLayout(top)
        self.table = QTableWidget(0, len(self.COLS))
        self.table.setHorizontalHeaderLabels([c[1] for c in self.COLS])
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        lay.addWidget(self.table)
        self.fill()

    def fill(self):
        rows = list(reversed(call_rows()))
        self.table.setRowCount(len(rows))
        for i, r in enumerate(rows):
            for j, (k, _) in enumerate(self.COLS):
                v = r.get(k, "")
                if k == "logged_utc":
                    tt = row_time(r)
                    v = tt.strftime("%m-%d %I:%M:%S %p") if tt else v
                elif k in ("plan_pnl", "settle_pnl", "mfe", "mae", "edge"):
                    v = cents(fnum(v)) if fnum(v) is not None else ""
                elif k in ("entry", "tp", "stop"):
                    v = fmt(fnum(v), "{:.2f}", "")
                it = QTableWidgetItem(str(v))
                if k == "direction":
                    it.setForeground(QBrush(QColor(UP if v == "UP" else DOWN)))
                if k in ("plan_pnl", "settle_pnl") and fnum(r.get(k)) is not None:
                    it.setForeground(QBrush(QColor(UP if fnum(r.get(k)) > 0 else DOWN)))
                self.table.setItem(i, j, it)
        scored = [fnum(r.get("plan_pnl")) for r in rows if fnum(r.get("plan_pnl")) is not None]
        if scored:
            self.summary.setText(f"{len(rows)} calls · {len(scored)} scored · plan win rate "
                                 f"{sum(p > 0 for p in scored) / len(scored):.0%} · avg {cents(sum(scored) / len(scored))}"
                                 " per contract")
        else:
            self.summary.setText(f"{len(rows)} calls")


# =============================================================================
#  AUTO-UPDATE (same flow as 15M Poly AI)
# =============================================================================
class UpdateManager(QObject):
    checked = Signal(object, str, bool)
    progress = Signal(int)
    downloaded = Signal(object, str)
    failed = Signal(str)

    def check(self, repo: str, manual: bool):
        def go():
            try:
                self.checked.emit(upd.check_latest(repo, APP_VERSION), "", manual)
            except Exception as exc:  # noqa: BLE001
                self.checked.emit(None, str(exc), manual)
        threading.Thread(target=go, daemon=True).start()

    def download(self, info):
        def go():
            try:
                path = upd.download(info, Path(sys.executable).parent, APP_VERSION, self.progress.emit)
                if upd.is_frozen():
                    try:
                        upd.self_test(path)
                    except upd.UpdateError:
                        try:
                            path.unlink()
                        except OSError:
                            pass
                        raise
                self.downloaded.emit(info, str(path))
            except Exception as exc:  # noqa: BLE001
                self.failed.emit(str(exc))
        threading.Thread(target=go, daemon=True).start()


class AlertBridge(QObject):
    """Engine thread -> GUI thread."""
    alert = Signal(str, str, str)


# =============================================================================
#  MAIN WINDOW
# =============================================================================
class MainWindow(QMainWindow):
    def __init__(self, start_engine=True):
        super().__init__()
        self.settings = read_settings()
        self.setWindowTitle(f"{APP_NAME}  v{APP_VERSION}")
        self.setWindowIcon(make_icon())
        self.resize(1500, 1000)
        self.quitting = False
        self.started_at = time.time()
        self.events_seen = ""
        self.update_info = None
        self.update_path = None
        self.downloading = False
        self.install_when_ready = False
        self.chart_h = 15
        self.calls_sig = None

        root = QWidget()
        self.setCentralWidget(root)
        outer = QVBoxLayout(root)
        outer.setContentsMargins(0, 0, 0, 0)
        outer.setSpacing(0)

        # ---- header
        hdr = QFrame()
        hdr.setObjectName("header")
        hl = QHBoxLayout(hdr)
        hl.setContentsMargins(16, 10, 16, 10)
        hl.setSpacing(12)
        hl.addWidget(lbl(f"<span style='color:{ACCENT}'>Scalp</span> AI",
                         css="font-size:17px;font-weight:700;letter-spacing:.3px;"))
        hl.addWidget(lbl(f"v{APP_VERSION}", css=f"color:{DIM};font-size:9pt;"))
        self.mode_lbl = lbl("CALL ONLY", css=f"color:{LIVE};border:1px solid #1f4a7a;border-radius:11px;"
                                             "padding:3px 9px;font-size:9pt;font-weight:600;")
        hl.addWidget(self.mode_lbl)
        self.book_pill = lbl("")
        hl.addWidget(self.book_pill)
        hl.addStretch()
        self.upd_lbl = lbl("", css=f"color:{DIM};font-size:9pt;")
        hl.addWidget(self.upd_lbl)
        self.update_btn = QPushButton("Check for update")
        self.update_btn.setObjectName("update")
        self.update_btn.clicked.connect(self.on_update_button)
        hl.addWidget(self.update_btn)
        for text, fn in (("History", self.open_history), ("Settings", self.open_settings)):
            b = QPushButton(text)
            b.clicked.connect(fn)
            hl.addWidget(b)
        outer.addWidget(hdr)

        main = QHBoxLayout()
        main.setContentsMargins(16, 14, 16, 14)
        main.setSpacing(14)
        left = QVBoxLayout()
        left.setSpacing(14)
        right = QVBoxLayout()
        right.setSpacing(14)
        main.addLayout(left, 135)
        main.addLayout(right, 100)
        outer.addLayout(main, 1)

        # ---- hero: active scalp call
        hero = Card()
        top = QHBoxLayout()
        top.setSpacing(18)
        cl = QVBoxLayout()
        cl.setSpacing(2)
        self.count_lbl = lbl("--", css="font-size:46px;font-weight:700;")
        self.count_cap = lbl("", css=f"color:{DIM};font-size:9pt;")
        cl.addWidget(self.count_lbl)
        cl.addWidget(self.count_cap)
        top.addLayout(cl)
        vr = QVBoxLayout()
        vr.setSpacing(3)
        self.call_big = lbl("STARTING", css=f"font-size:26px;font-weight:800;letter-spacing:.5px;color:{DIM};")
        self.call_sub = lbl("", css=f"color:{DIM};", wrap=True)
        self.call_live = lbl("", wrap=True)
        vr.addWidget(self.call_big)
        vr.addWidget(self.call_sub)
        vr.addWidget(self.call_live)
        top.addLayout(vr, 1)
        hero.lay.addLayout(top)
        self.hold = HoldBar()
        hero.lay.addWidget(self.hold)
        kv = QHBoxLayout()
        kv.setSpacing(10)
        self.box_entry = StatBox("Buy at or below")
        self.box_tp = StatBox("Take-profit (limit sell)")
        self.box_stop = StatBox("Contract stop")
        self.box_inval = StatBox("BTC warning level")
        self.box_pnl = StatBox("Live bid · P&L")
        for b in (self.box_entry, self.box_tp, self.box_stop, self.box_inval, self.box_pnl):
            kv.addWidget(b)
        hero.lay.addLayout(kv)
        left.addWidget(hero)

        # ---- both markets
        mc = Card("Markets")
        mrow = QHBoxLayout()
        mrow.setSpacing(12)
        self.mcard = {5: MarketCard(5), 15: MarketCard(15)}
        mrow.addWidget(self.mcard[5])
        mrow.addWidget(self.mcard[15])
        mc.lay.addLayout(mrow)
        left.addWidget(mc)

        # ---- chart
        cc = Card("BTC vs price to beat")
        self.seg = QButtonGroup(self)
        for h in (5, 15):
            b = QPushButton(f"{h}m")
            b.setObjectName("seg")
            b.setCheckable(True)
            b.setChecked(h == self.chart_h)
            b.clicked.connect(lambda _=False, hh=h: self.set_chart(hh))
            self.seg.addButton(b)
            cc.title_row.addWidget(b)
        self.chart = PriceChart()
        cc.lay.addWidget(self.chart)
        left.addWidget(cc, 1)

        # ---- calls
        calls = Card("Calls")
        self.calls_tbl = QTableWidget(0, 8)
        self.calls_tbl.setHorizontalHeaderLabels(["TIME", "MKT", "CALL", "ENTRY", "TARGET", "STOP", "EDGE", "RESULT"])
        self.calls_tbl.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.calls_tbl.verticalHeader().hide()
        self.calls_tbl.setShowGrid(False)
        self.calls_tbl.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.calls_tbl.setSelectionMode(QTableWidget.SelectionMode.NoSelection)
        self.calls_tbl.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self.calls_tbl.setMinimumHeight(150)
        calls.lay.addWidget(self.calls_tbl)
        left.addWidget(calls, 1)

        # ---- today
        today = Card("Today")
        st = QHBoxLayout()
        st.setSpacing(18)
        self.stat = {}
        for k in ("Day P&L", "W / L", "Win rate", "Avg / call"):
            col = QVBoxLayout()
            col.setSpacing(0)
            col.addWidget(lbl(k, css=f"color:{DIM};font-size:8.5pt;"))
            v = lbl("--", css="font-size:18px;font-weight:700;")
            col.addWidget(v)
            st.addLayout(col)
            self.stat[k] = v
        st.addStretch()
        today.lay.addLayout(st)
        self.guards_lbl = lbl("", css=f"color:{DIM};font-size:9pt;", wrap=True)
        today.lay.addWidget(self.guards_lbl)
        right.addWidget(today)

        # ---- feeds & drivers
        fc = Card("Price feeds")
        fr = QGridLayout()
        fr.setSpacing(8)
        self.chips = []
        for i in range(4):
            c = Chip()
            c.set("--", False)
            fr.addWidget(c, i // 2, i % 2)
            self.chips.append(c)
        fc.lay.addLayout(fr)
        self.basis_lbl = lbl("", css=f"color:{DIM};font-size:9pt;", wrap=True)
        fc.lay.addWidget(self.basis_lbl)
        dr = QHBoxLayout()
        dr.setSpacing(8)
        self.drv = {}
        for k in ("Velocity 3s", "Velocity 15s", "Tape 10s", "Binance lead", "σ $/√s"):
            b = StatBox(k, big=14)
            dr.addWidget(b)
            self.drv[k] = b
        fc.lay.addLayout(dr)
        right.addWidget(fc)

        # ---- activity
        ac = Card("Activity")
        self.events = QPlainTextEdit()
        self.events.setObjectName("log")
        self.events.setReadOnly(True)
        self.events.setMaximumBlockCount(800)
        ac.lay.addWidget(self.events)
        right.addWidget(ac, 1)

        # ---- tray
        self.tray = None
        if QSystemTrayIcon.isSystemTrayAvailable():
            self.tray = QSystemTrayIcon(make_icon(), self)
            m = QMenu()
            a_show = QAction("Show", self)
            a_show.triggered.connect(self.show_normal)
            a_quit = QAction("Quit", self)
            a_quit.triggered.connect(self.quit_app)
            m.addAction(a_show)
            m.addAction(a_quit)
            self.tray.setContextMenu(m)
            self.tray.activated.connect(lambda r: self.show_normal()
                                        if r == QSystemTrayIcon.ActivationReason.Trigger else None)
            self.tray.setToolTip(APP_NAME)
            self.tray.show()

        # ---- engine + alerts
        self.bridge = AlertBridge()
        self.bridge.alert.connect(self.on_alert)
        eng.LISTENERS.append(lambda k, t, b: self.bridge.alert.emit(k, t, b))
        if start_engine:
            eng.run_in_background()

        # ---- updates
        self.updater = UpdateManager()
        self.updater.checked.connect(self.on_update_checked)
        self.updater.progress.connect(self.on_update_progress)
        self.updater.downloaded.connect(self.on_update_downloaded)
        self.updater.failed.connect(self.on_update_failed)
        upd.cleanup_old_versions()
        QTimer.singleShot(15_000, lambda: self.check_updates(False))
        self.update_timer = QTimer(self)
        self.update_timer.timeout.connect(lambda: self.check_updates(False))
        self.update_timer.start(UPDATE_CHECK_MINUTES * 60_000)
        if "--updated" in sys.argv:
            QTimer.singleShot(1500, lambda: self.events.appendPlainText(f"*** Updated to v{APP_VERSION} ***"))

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.refresh)
        self.timer.start(250)

    def set_chart(self, h):
        self.chart_h = h
        for b in self.seg.buttons():
            b.setChecked(b.text() == f"{h}m")

    # ---------- refresh ----------
    def refresh(self):
        now = time.time()
        self.refresh_events()
        s = eng.SNAPSHOT
        if not s:
            waited = int(now - self.started_at)
            self.call_big.setText("STARTING")
            self.call_sub.setText(f"Connecting to price feeds and Polymarket… ({waited}s)"
                                  + ("  Taking longer than usual - see Activity." if waited > 20 else ""))
            return
        mk = s.get("markets") or {}

        # header pill: book source
        if s.get("ws"):
            self.book_pill.setText("LIVE BOOK")
            self.book_pill.setStyleSheet(f"color:{UP};border:1px solid #2f6f45;border-radius:11px;"
                                         "padding:3px 9px;font-size:9pt;font-weight:600;")
        else:
            why = "rate limited" if s.get("cooling") else ("no API key" if not s.get("authed") else s.get("ws_note"))
            self.book_pill.setText(f"POLLED BOOK · {why}")
            self.book_pill.setStyleSheet(f"color:{WARN};border:1px solid #6b5a22;border-radius:11px;"
                                         "padding:3px 9px;font-size:9pt;font-weight:600;")

        # hero
        active = [a for a in s.get("active") or [] if not a.get("done") or a["elapsed"] < a["max_hold_sec"] + 20]
        stale = now - (s.get("ts") or now)
        if active:
            a = active[-1]
            d = a["direction"]
            col = UP if d == "UP" else DOWN
            left_s = max(0.0, a["max_hold_sec"] - a["elapsed"])
            self.count_lbl.setText(f"{int(left_s)}s")
            self.count_lbl.setStyleSheet("font-size:46px;font-weight:700;" + (f"color:{WARN};" if left_s < 10 else ""))
            self.count_cap.setText(f"hold timer · exit by {datetime.fromtimestamp(a['t0'] + a['max_hold_sec']):%I:%M:%S %p}")
            self.call_big.setText(f"SCALP {d}  ·  {a['horizon']}m")
            self.call_big.setStyleSheet(f"font-size:26px;font-weight:800;letter-spacing:.5px;color:{col};")
            self.call_sub.setText(f"Fair {fnum(a.get('fair')):.2f} vs ask {fnum(a.get('side_ask')):.2f} → "
                                  f"<b style='color:{col}'>edge {cents(fnum(a.get('edge')))} after fee</b>  ·  "
                                  f"{' + '.join(str(a.get('trigger', '')).split(' + ')[:2])}")
            txt = a.get("live_status", "")
            lcol = UP if "TARGET" in txt else (DOWN if ("STOP" in txt or "snapped" in txt or "TIME" in txt) else TEXT)
            self.call_live.setText(f"<span style='color:{lcol};font-weight:700'>{txt}</span>")
            pnl = a.get("pnl")
            self.hold.set(left_s / max(1, a["max_hold_sec"]), UP if (pnl or 0) >= 0 else DOWN)
            self.box_entry.set(fmt(fnum(a.get("max_entry")), "{:.2f}"))
            self.box_tp.set(f"{fnum(a.get('tp')):.2f}  ({cents(fnum(a['tp']) - fnum(a['entry']))})", UP)
            self.box_stop.set(f"{fnum(a.get('stop')):.2f}  ({cents(fnum(a['stop']) - fnum(a['entry']))})", DOWN)
            self.box_inval.set(f"{'<' if d == 'UP' else '>'} {fnum(a.get('spot_invalidation')):,.0f}",
                               DOWN if eng.SPOT_INVAL_EXIT else DIM)
            self.box_pnl.set(f"{fmt(a.get('cur_bid'), '{:.2f}')}  ·  {cents(pnl)}",
                             (UP if pnl >= 0 else DOWN) if pnl is not None else None)
        else:
            self.count_lbl.setStyleSheet("font-size:46px;font-weight:700;")
            nxt = []
            for h, m in mk.items():
                tau = m["end"] - now
                if m["tau_lo"] <= tau <= m["tau_hi"]:
                    nxt.append((0, h))
                elif tau > m["tau_hi"]:
                    nxt.append((tau - m["tau_hi"], h))
            health = s.get("health")
            if not s.get("warm"):
                head, col = "WARMING UP", DIM
                need = max(0, 240 - int(now - s.get("started", now)))
                sub = f"Measuring volatility from live prices - first calls possible in about {need // 60}:{need % 60:02d}."
            elif health:
                head, col, sub = "PAUSED", DOWN, health.replace("PAUSED: ", "Data kill switch: ")
            elif any(w == 0 for w, _ in nxt):
                open_h = [h for w, h in nxt if w == 0]
                head, col = "WATCHING", LIVE
                sub = (f"Scalp window open on {' and '.join(f'{h}m' for h in sorted(open_h))}. Waiting for a "
                       "momentum burst the Polymarket book hasn't priced yet.")
            else:
                head, col = "WAITING", DIM
                if nxt:
                    w, h = min(nxt)
                    sub = f"Next scalp window: {h}m opens in {int(w)}s."
                else:
                    sub = s.get("discovery_note") or "Waiting for the next rounds."
            if nxt and min(nxt)[0] > 0:
                self.count_lbl.setText(mmss(min(nxt)[0]))
                self.count_cap.setText("until the next scalp window")
            else:
                self.count_lbl.setText("--")
                self.count_cap.setText("no active call")
            self.call_big.setText(head)
            self.call_big.setStyleSheet(f"font-size:26px;font-weight:800;letter-spacing:.5px;color:{col};")
            self.call_sub.setText(sub)
            self.call_live.setText("")
            self.hold.set(0, LINE)
            for b in (self.box_entry, self.box_tp, self.box_stop, self.box_inval, self.box_pnl):
                b.set("--")
        if stale > 10:
            self.call_sub.setText(f"<span style='color:{DOWN};font-weight:700'>Engine not responding "
                                  f"(last update {int(stale)}s ago) - see Activity / scalp_errors.log</span>")

        # markets + chart
        for h in (5, 15):
            self.mcard[h].set(mk.get(h), now)
        self.chart.set(mk.get(self.chart_h))

        # today
        self.refresh_stats(s)

        # feeds + drivers
        for chip, f in zip(self.chips, s.get("feeds") or []):
            chip.set(f"{f['name']} {fmt(f.get('price'), '{:,.2f}')}", f.get("live"))
        bn = s.get("basis_n") or 0
        self.basis_lbl.setText(
            f"Composite {fmt(s.get('composite'))}  ·  BRTI basis {s.get('basis', 0):+.2f} "
            f"({'learned from ' + str(bn) + ' opens' if bn else 'not learned yet'})  ·  "
            f"exchanges ${s.get('divergence') or 0:,.2f} apart  ·  {s.get('live_feeds', 0)}/4 live")
        v3, v15, fr_, fv, ld, sg = (s.get("vel3"), s.get("vel15"), s.get("flow_ratio"), s.get("flow_vol"),
                                    s.get("lead"), s.get("sigma"))
        self.drv["Velocity 3s"].set(fmt(v3, "{:+,.0f}"), (UP if v3 >= 0 else DOWN) if v3 is not None else None)
        self.drv["Velocity 15s"].set(fmt(v15, "{:+,.0f}"), (UP if v15 >= 0 else DOWN) if v15 is not None else None)
        self.drv["Tape 10s"].set(f"{fr_ * 100:.0f}% buy" if fv else "--",
                                 (UP if fr_ >= 0.62 else (DOWN if fr_ <= 0.38 else None)) if fv else None)
        self.drv["Binance lead"].set(f"{ld:+d}s" if ld is not None else "--")
        self.drv["σ $/√s"].set(fmt(sg, "{:.2f}"))

        self.refresh_calls()
        if self.tray:
            self.tray.setToolTip(f"{APP_NAME}\n{self.call_big.text()}")
        self.maybe_auto_install(s, active)

    def refresh_stats(self, s):
        today = datetime.now().date()
        rows = [r for r in call_rows() if (row_time(r) and row_time(r).date() == today)]
        pnl = [fnum(r.get("plan_pnl")) for r in rows if fnum(r.get("plan_pnl")) is not None]
        day = sum(pnl) if pnl else 0.0
        w = sum(1 for p in pnl if p > 0)
        lo = len(pnl) - w
        self.stat["Day P&L"].setText(cents(day) if pnl else "+0c")
        self.stat["Day P&L"].setStyleSheet(f"font-size:18px;font-weight:700;color:{UP if day >= 0 else DOWN};")
        self.stat["W / L"].setText(f"{w} / {lo}")
        self.stat["Win rate"].setText(f"{w / len(pnl):.1%}" if pnl else "--")
        self.stat["Avg / call"].setText(cents(day / len(pnl)) if pnl else "--")
        self.guards_lbl.setText(
            f"{len(rows)} calls today (P&L per 1 contract, following the exit plan, after taker fee)  ·  "
            f"needs edge ≥ {eng.MIN_EDGE * 100:.0f}c after fee, spread ≤ {eng.MAX_SPREAD * 100:.0f}c, "
            f"ask {eng.ASK_MIN:.2f}–{eng.ASK_MAX:.2f}  ·  API key: {'found' if s.get('authed') else 'not set'}")

    def refresh_calls(self):
        rows = call_rows()[-40:]
        sig = (len(rows), tuple((r.get("plan_exit"), r.get("settle_pnl")) for r in rows[-5:]))
        if sig == self.calls_sig:
            return
        self.calls_sig = sig
        self.calls_tbl.clearSpans()
        if not rows:
            self.calls_tbl.setRowCount(1)
            it = QTableWidgetItem("No calls yet. Scalps fire only inside the scalp windows when all six gates pass.")
            it.setForeground(QBrush(QColor(DIM)))
            self.calls_tbl.setItem(0, 0, it)
            self.calls_tbl.setSpan(0, 0, 1, 8)
            return
        rows = list(reversed(rows))
        self.calls_tbl.setRowCount(len(rows))
        for i, r in enumerate(rows):
            tt = row_time(r)
            pnl = fnum(r.get("plan_pnl"))
            if r.get("plan_exit"):
                res = f"{r.get('plan_exit')} {cents(pnl)}"
                rc = UP if (pnl or 0) > 0 else DOWN
            else:
                res, rc = "open", LIVE
            d = r.get("direction")
            vals = [tt.strftime("%I:%M:%S %p").lstrip("0") if tt else "", f"{r.get('horizon')}m", d,
                    fmt(fnum(r.get("entry")), "{:.2f}"), fmt(fnum(r.get("tp")), "{:.2f}"),
                    fmt(fnum(r.get("stop")), "{:.2f}"), cents(fnum(r.get("edge"))), res]
            for j, v in enumerate(vals):
                it = QTableWidgetItem(str(v))
                if j == 2:
                    it.setForeground(QBrush(QColor(UP if d == "UP" else DOWN)))
                    f = it.font()
                    f.setBold(True)
                    it.setFont(f)
                if j == 7:
                    it.setForeground(QBrush(QColor(rc)))
                self.calls_tbl.setItem(i, j, it)

    def refresh_events(self):
        evs = list(eng.EVENTS)
        if not evs or evs[-1] == self.events_seen:
            return
        start = 0
        if self.events_seen in evs:
            start = len(evs) - evs[::-1].index(self.events_seen)
        import html as _html
        for line in evs[start:]:
            ts, _, text = line.partition("] ")
            low = text.lower()
            if text.startswith(">>>"):
                style = "color:#fff;font-weight:700;background:#24303f"
            elif text.startswith("EXIT"):
                style = f"color:{WARN};font-weight:700"
            elif text.startswith("RESULT") and ("+" in text.split("->")[-1]):
                style = f"color:{UP}"
            elif text.startswith("RESULT"):
                style = f"color:{DOWN}"
            elif "live order book: connected" in low or "feed connected" in low or low.startswith("market "):
                style = f"color:{LIVE}"
            elif "error" in low or "crash" in low or "failed" in low or "refused" in low or "dropped" in low:
                style = f"color:{DOWN}"
            elif "rate limit" in low or "no polymarket" in low or "polling" in low:
                style = f"color:{WARN}"
            else:
                style = f"color:{TEXT}"
            self.events.appendHtml(f"<span style='color:#566170'>{ts.strip('[')}</span> "
                                   f"<span style='{style}'>{_html.escape(text)}</span>")
        self.events_seen = evs[-1]

    # ---------- alerts ----------
    @Slot(str, str, str)
    def on_alert(self, kind, title, body):
        st = self.settings
        want = {"call": st.get("ALERT_CALLS"), "exit": st.get("ALERT_EXITS"),
                "result": st.get("ALERT_RESULTS")}.get(kind, False)
        if not want:
            return
        if st.get("SOUND"):
            play_sound("call" if kind == "call" else "other")
        if self.tray:
            self.tray.showMessage(title, body, QSystemTrayIcon.MessageIcon.Information, 10000)
        if kind == "call" and self.isMinimized():
            self.show_normal()
        if st.get("NTFY_ENABLED") and st.get("NTFY_TOPIC"):
            tags = {"call": "zap", "exit": "warning", "result": "checkered_flag"}.get(kind, "bell")
            prio = "urgent" if kind in ("call", "exit") else "default"
            send_push(st["NTFY_SERVER"], st["NTFY_TOPIC"], f"Scalp: {title}", body, tags, prio)

    # ---------- dialogs ----------
    def open_settings(self):
        dlg = SettingsDialog(self, self.settings)
        if dlg.exec():
            fresh = read_settings()
            fresh.update(dlg.settings)
            self.settings = fresh
            try:
                write_settings(fresh)
                eng.event("Settings saved and applied.")
            except OSError as e:
                QMessageBox.warning(self, APP_NAME, f"Couldn't save settings: {e}")

    def open_history(self):
        HistoryDialog(self).exec()

    # ---------- updates ----------
    def update_repo(self):
        return self.settings.get("UPDATE_REPO") or UPDATE_REPO_DEFAULT

    def check_updates(self, manual: bool):
        if self.downloading or (not manual and not self.settings.get("CHECK_UPDATES")):
            return
        self.updater.check(self.update_repo(), manual)

    @Slot(object, str, bool)
    def on_update_checked(self, info, error, manual):
        if error:
            log_error(f"update check failed: {error}")
            if manual:
                QMessageBox.warning(self, APP_NAME, f"Couldn't check for updates:\n{error}")
            return
        if info is not None and not manual and info.version == self.settings.get("SKIPPED_UPDATE"):
            return
        if info is None or not upd.is_newer(info.version, APP_VERSION):
            if manual:
                QMessageBox.information(self, APP_NAME, f"You're on the latest version (v{APP_VERSION}).")
            return
        self.update_info = info
        if not upd.is_frozen():
            self.update_btn.setText(f"v{info.version} available - open page")
            return
        if self.update_path:
            return
        # download in the background; install only on click (or auto, if turned on)
        self.install_when_ready = manual
        self.start_update_download()

    def start_update_download(self):
        if self.downloading or not self.update_info:
            return
        self.downloading = True
        self.update_btn.setText(f"Downloading v{self.update_info.version}… 0%")
        self.updater.download(self.update_info)

    @Slot(int)
    def on_update_progress(self, pct):
        if self.update_info:
            self.update_btn.setText(f"Downloading v{self.update_info.version}… {pct}%")

    @Slot(object, str)
    def on_update_downloaded(self, info, path):
        self.downloading = False
        self.update_path = path
        self.update_btn.setText(f"Update to v{info.version} - click to install")
        self.set_update_ready(True)
        self.upd_lbl.setText("ready")
        self.update_btn.setToolTip(info.notes[:1500] or info.page_url)
        if self.install_when_ready:
            self.install_update()

    @Slot(str)
    def on_update_failed(self, msg):
        self.downloading = False
        self.install_when_ready = False
        log_error(f"update failed: {msg}")
        if "self-test" in msg and self.update_info:
            self.settings["SKIPPED_UPDATE"] = self.update_info.version
            write_settings(self.settings)
            self.update_btn.setText(f"v{self.update_info.version} failed its safety check - staying on v{APP_VERSION}")
            return
        self.update_btn.setText("Update download failed - click to retry")

    def set_update_ready(self, ready: bool):
        self.update_btn.setObjectName("updateReady" if ready else "update")
        self.update_btn.style().unpolish(self.update_btn)
        self.update_btn.style().polish(self.update_btn)

    def on_update_button(self):
        if not self.update_info:
            self.check_updates(True)
            return
        if not upd.is_frozen():
            QDesktopServices.openUrl(QUrl(self.update_info.page_url))
        elif self.update_path:
            if QMessageBox.question(self, APP_NAME, f"Restart now to install v{self.update_info.version}?"
                                    ) == QMessageBox.StandardButton.Yes:
                self.install_update()
        else:
            self.install_when_ready = True
            self.start_update_download()

    def maybe_auto_install(self, s, active):
        """Auto-install (if turned on) only with no call open and no scalp window open."""
        if not (self.update_path and self.settings.get("AUTO_INSTALL_UPDATES")) or active:
            return
        now = time.time()
        for m in (s.get("markets") or {}).values():
            if m["tau_lo"] - 5 <= m["end"] - now <= m["tau_hi"] + 30:
                return
        self.install_update()

    def install_update(self):
        path, self.update_path = self.update_path, None
        if not path:
            return
        try:
            upd.apply_and_restart(Path(path), ["--updated"])
        except Exception as exc:  # noqa: BLE001
            log_error(f"update install failed: {exc}")
            self.update_btn.setText(f"Update install failed: {exc}")
            return
        self.quit_app()

    # ---------- window ----------
    def show_normal(self):
        self.showNormal()
        self.raise_()
        self.activateWindow()

    def closeEvent(self, event):
        if not self.quitting and self.tray and self.settings.get("KEEP_IN_TRAY"):
            event.ignore()
            self.hide()
            self.tray.showMessage(APP_NAME, "Still watching for scalps in the background. "
                                  "Right-click the tray icon to quit.",
                                  QSystemTrayIcon.MessageIcon.Information, 4000)
            return
        event.accept()
        self.quit_app()

    def quit_app(self):
        self.quitting = True
        try:
            eng.stop_engine()
        except Exception:  # noqa: BLE001
            pass
        if self.tray:
            self.tray.hide()
        QApplication.quit()


def main():
    def excepthook(t, v, tb):
        import traceback
        log_error("".join(traceback.format_exception(t, v, tb)))
    sys.excepthook = excepthook
    if sys.platform == "win32":
        try:
            import ctypes
            ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("ScalpAI.App")
        except Exception:  # noqa: BLE001
            pass
    app = QApplication(sys.argv)
    app.setApplicationName(APP_NAME)
    app.setQuitOnLastWindowClosed(False)
    app.setStyleSheet(QSS)
    key = "ScalpAI-single-instance"
    probe = QLocalSocket()
    probe.connectToServer(key)
    if "--updated" in sys.argv:                 # the old version is still shutting down
        deadline = time.time() + 20
        while probe.waitForConnected(300) and time.time() < deadline:
            probe.disconnectFromServer()
            time.sleep(0.5)
            probe = QLocalSocket()
            probe.connectToServer(key)
    if probe.waitForConnected(500):
        probe.write(b"show")
        probe.flush()
        probe.waitForBytesWritten(500)
        probe.disconnectFromServer()
        sys.exit(0)
    QLocalServer.removeServer(key)
    server = QLocalServer()
    server.listen(key)
    win = MainWindow()
    server.newConnection.connect(lambda: (server.nextPendingConnection(), win.show_normal()))
    win.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
