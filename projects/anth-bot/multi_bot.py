#!/usr/bin/env python3
"""Unified Multi-Symbol Cross-DEX Equity Perp Live Arbitrage Engine (equity-multi-v3).

Scans QQQ, SPY, top US equities + high-volatility SNDK & ANT (12 symbols, 38 venue pairs)
across Arcus, Hyperliquid (xyz + Entropy/io), and Lighter.

v3 Optimizations (Captain Playbook Alignment):
  1. 3-Stage Time-Decaying Dynamic Exit:
     - Stage 1 (5s..quickHoldSec 180s): fast scalp lock-in (`quickTpBp=8bp` + trailing pullback
       or >=50% convergence) + full reversion to 0bp/anchor.
     - Stage 2 (>= dynMedMin 30m): switches exit target from frozen entry anchor to LIVE 2h
       rolling median (`dynMinBp=-1bp`) to prevent multi-hour basis-drift capital lockup.
     - Stage 3 (>= softExitMin 90m): opportunistic soft scratch (`>=-softLossBp`) before hard timeout.
  2. Zero Pre-Open REST Blocking + Full WS Path + TLS Keep-Warm:
     - Background leverage pre-warming & 25s TLS connection keep-warm (including HL requests.Session).
     - Immediate 0ms Leg-1 dispatch when WS books & account cache are fresh.
     - Arcus single-socket WS `l2Orderbook` + `bbo` + `orders` push + WS RPC `placeOrder` (REST fallback).
  3. 10-Second Rolling Median Granularity (`BUCKET_MS=10_000`, 720 samples/2h) + P50/P90/P95
     execution latency & slippage telemetry (`S.perf`).
  4. Added `SNDK` 4-venue powerhouse (`Arcus #33` x `HL xyz:SNDK` x `HL io:SNDK` x `Lighter #11649`).
"""
import asyncio
import datetime as dt
import hashlib
import hmac
import json
import logging
import math
import os
import secrets
import statistics
import threading
import time
import traceback
import urllib.parse
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from itertools import combinations
from pathlib import Path

import aiohttp
from aiohttp import web
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

try:
    from zoneinfo import ZoneInfo
    _NY_TZ = ZoneInfo("America/New_York")
except Exception:
    _NY_TZ = None

HERE = Path(__file__).resolve().parent
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("eq-multi")


def load_env():
    f = HERE / ".env"
    if not f.exists():
        return
    for ln in f.read_text(encoding="utf-8").splitlines():
        ln = ln.strip()
        if not ln or ln.startswith("#") or "=" not in ln:
            continue
        k, v = ln.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


load_env()
ENV = os.environ.get

BIND = ENV("BIND_HOST", "127.0.0.1")
PORT = int(ENV("PORT", "8787"))
CONTROL_TOKEN = ENV("CONTROL_TOKEN", "")
LIVE_ENABLED = ENV("LIVE_ENABLED", "0") == "1"
DRY_RUN = ENV("DRY_RUN", "0") == "1"

HL_INFO = "https://api.hyperliquid.xyz/info"
HL_WS = "wss://api.hyperliquid.xyz/ws"
HL_ADDR = ENV("HL_ACCOUNT_ADDRESS", "").strip()
HL_KEY = ENV("HL_API_PRIVATE_KEY", "").strip()

LT_URL = ENV("LIGHTER_URL", "https://mainnet.zklighter.elliot.ai").rstrip("/")
LT_API = LT_URL + "/api/v1"
LT_WS = LT_URL.replace("https://", "wss://") + "/stream?readonly=true"
LT_ACCT = int(ENV("LIGHTER_ACCOUNT_INDEX", "0"))
LT_KEY_IDX = int(ENV("LIGHTER_API_KEY_INDEX", "0"))
LT_KEY = ENV("LIGHTER_API_PRIVATE_KEY", "").strip()

ARCUS_REST = "https://api.arcus.xyz"
ARCUS_WS = "wss://api.arcus.xyz/v1/ws"
ARCUS_ADDR = ENV("ARCUS_ADDRESS", "").strip()
ARCUS_AI = int(ENV("ARCUS_ACCOUNT_INDEX", "0"))
ARCUS_KEY = ENV("ARCUS_API_KEY", "").strip().lower()
ARCUS_PRIV = ENV("ARCUS_API_PRIVATE_KEY", "").strip()

ASTER_REST = ENV("ASTER_REST", "https://fapi.asterdex.com").rstrip("/")
ASTER_WS = ENV("ASTER_WS", "wss://fstream.asterdex.com").rstrip("/")
ASTER_PRIV = ENV("ASTER_PRIVATE_KEY", "").strip()
ASTER_GIVEN_ADDR = ENV("ASTER_GIVEN_ADDR", "").strip()

EDGEX_BASE = ENV("EDGEX_BASE_URL", "https://edgex-prod-v2.edgex.exchange").rstrip("/")
EDGEX_ASSET_BASE = ENV("EDGEX_ASSET_BASE_URL", "https://spot.edgex.exchange").rstrip("/")
EDGEX_ACCOUNT_ID = int(ENV("EDGEX_ACCOUNT_ID", "0") or 0)
EDGEX_PRIVATE_KEY = ENV("EDGEX_PRIVATE_KEY", "").strip()
EDGEX_API_KEY = ENV("EDGEX_API_KEY", "").strip()
EDGEX_SECRET = ENV("EDGEX_SECRET", "").strip()
EDGEX_PASSPHRASE = ENV("EDGEX_PASSPHRASE", "").strip()
BP_REST = ENV("BACKPACK_BASE_URL", "https://api.backpack.exchange").rstrip("/")
BP_API_KEY = ENV("BACKPACK_API_KEY", "").strip()
BP_API_SECRET = ENV("BACKPACK_API_SECRET", "").strip()
ONDO_REST = ENV("ONDO_BASE_URL", "https://api.ondoperps.xyz").rstrip("/")
ONDO_KEY_ID = ENV("ONDO_KEY_ID", "").strip()
ONDO_API_SECRET = ENV("ONDO_API_SECRET", "").strip()

STATE_F = Path(ENV("MULTI_STATE_FILE", str(HERE / "state_multi.json")))
BUCKETS_F = STATE_F.with_name("buckets_multi.json")
WAL_F = STATE_F.with_name("intent_wal.json")
CONTROL_HTML = Path(ENV("MULTI_CONTROL_HTML", str(HERE / "control_multi.html")))
TICK_SEC = 0.08
BUCKET_MS = 10_000
QUOTE_MAX_AGE_MS = 4500
LT_MAX_AGE_MS = 300_000
ASTER_MAX_AGE_MS = 30_000
FAST_PATH_BOOK_MS = 2200
EXEC_FRESH_MS = 1800
EQUITY_MAX_AGE_MS = 25000
BOOK_WAKE = asyncio.Event()

SYMBOLS = [
    dict(sym="QQQ",   label="QQQ",   arcus="QQQ-USD",   arcus_id=24, xyz=None,        io=None, lt_id=129,   aster="QQQUSDT",  edgex="QQQUSDC",  bp="QQQ.US_USDC_PERP",   ondo="QQQ-USD.P"),
    dict(sym="SPY",   label="SPY",   arcus="SPY-USD",   arcus_id=23, xyz=None,        io=None, lt_id=128,   aster="SPYUSDT",  edgex="SPYUSDC",  bp="SPY.US_USDC_PERP",   ondo="SPY-USD.P"),
    dict(sym="NVDA",  label="NVDA",  arcus="NVDA-USD",  arcus_id=28, xyz="xyz:NVDA",  io=None, lt_id=110,   aster="NVDAUSDT", edgex="NVDAUSDC", bp="NVDA.US_USDC_PERP",  ondo="NVDA-USD.P"),
    dict(sym="SNDK",  label="SNDK",  arcus="SNDK-USD",  arcus_id=33, xyz="xyz:SNDK",  io=None, lt_id=11649, aster="SNDKUSDT", edgex=None,       bp="SNDK.US_USDC_PERP",  ondo="SNDK-USD.P"),
    dict(sym="AAPL",  label="AAPL",  arcus="AAPL-USD",  arcus_id=30, xyz="xyz:AAPL",  io=None, lt_id=113,   aster="AAPLUSDT", edgex="AAPLUSDC", bp="AAPL.US_USDC_PERP",  ondo="AAPL-USD.P"),
    dict(sym="MSFT",  label="MSFT",  arcus="MSFT-USD",  arcus_id=32, xyz="xyz:MSFT",  io=None, lt_id=115,   aster="MSFTUSDT", edgex="MSFTUSDC", bp=None,                 ondo="MSFT-USD.P"),
    dict(sym="GOOGL", label="GOOGL", arcus="GOOGL-USD", arcus_id=14, xyz="xyz:GOOGL", io=None, lt_id=116,   aster="GOOGLUSDT",edgex="GOOGLUSDC",bp="GOOGL.US_USDC_PERP", ondo="GOOGL-USD.P"),
    dict(sym="AMZN",  label="AMZN",  arcus="AMZN-USD",  arcus_id=31, xyz="xyz:AMZN",  io=None, lt_id=114,   aster="AMZNUSDT", edgex="AMZNUSDC", bp="AMZN.US_USDC_PERP",  ondo="AMZN-USD.P"),
    dict(sym="META",  label="META",  arcus="META-USD",  arcus_id=15, xyz="xyz:META",  io=None, lt_id=117,   aster="METAUSDT", edgex="METAUSDC", bp="META.US_USDC_PERP",  ondo="META-USD.P"),
    dict(sym="TSLA",  label="TSLA",  arcus="TSLA-USD",  arcus_id=29, xyz="xyz:TSLA",  io=None, lt_id=112,   aster="TSLAUSDT", edgex="TSLAUSDC", bp="TSLA.US_USDC_PERP",  ondo="TSLA-USD.P"),
    dict(sym="ORCL",  label="ORCL",  arcus="ORCL-USD",  arcus_id=37, xyz="xyz:ORCL",  io=None, lt_id=165,   aster="ORCLUSDT", edgex="ORCLUSDC", bp=None,                 ondo="ORCL-USD.P"),
    dict(sym="ANT",   label="ANT",   arcus="ANT-USD",   arcus_id=88, xyz="xyz:ANT",   io=None, lt_id=10902, aster="ANTUSDT",  edgex="ANTUSDC",  bp="ANT.US_USDC_PERP",   ondo="ANT-USD.P"),
    dict(sym="MU",    label="MU",    arcus="MU-USD",    arcus_id=16, xyz="xyz:MU",    io=None, lt_id=164,   aster="MUUSDT",   edgex="MUUSDC",   bp="MU.US_USDC_PERP",    ondo="MU-USD.P"),
    dict(sym="AMD",   label="AMD",   arcus="AMD-USD",   arcus_id=9,  xyz="xyz:AMD",   io=None, lt_id=138,   aster="AMDUSDT",  edgex="AMDUSDC",  bp="AMD.US_USDC_PERP",   ondo="AMD-USD.P"),
    dict(sym="MSTR",  label="MSTR",  arcus="MSTR-USD",  arcus_id=47, xyz="xyz:MSTR",  io=None, lt_id=122,   aster="MSTRUSDT", edgex="MSTRUSDC", bp=None,                 ondo="MSTR-USD.P"),
    dict(sym="CRCL",  label="CRCL",  arcus="CRCL-USD",  arcus_id=19, xyz="xyz:CRCL",  io=None, lt_id=121,   aster="CRCLUSDT", edgex="CRCLUSDC", bp="CRCL.US_USDC_PERP",  ondo="CRCL-USD.P"),
    dict(sym="SPCX",  label="SPCX",  arcus="SPCX-USD",  arcus_id=38, xyz="xyz:SPCX",  io=None, lt_id=194,   aster="SPCXUSDT", edgex="SPCXUSDC", bp="SPCX.US_USDC_PERP",  ondo="SPCX-USD.P"),
    dict(sym="SKHY",  label="SKHY",  arcus="SKHY-USD",  arcus_id=44, xyz="xyz:SKHY",  io=None, lt_id=216,   aster="SKHYUSDT", edgex=None,       bp="SKHY.US_USDC_PERP",  ondo="SKHY-USD.P"),
    dict(sym="HOOD",  label="HOOD",  arcus="HOOD-USD",  arcus_id=18, xyz="xyz:HOOD",  io=None, lt_id=108,   aster="HOODUSDT", edgex="HOODUSDC", bp="HOOD.US_USDC_PERP",  ondo="HOOD-USD.P"),
    dict(sym="NBIS",  label="NBIS",  arcus="NBIS-USD",  arcus_id=46, xyz="xyz:NBIS",  io=None, lt_id=189,   aster="NBISUSDT", edgex=None,       bp=None,                 ondo="NBIS-USD.P"),
    dict(sym="XAU",   label="XAU黄金", arcus=None,      arcus_id=None, xyz=None,      io=None, lt_id=92,    aster="XAUUSDT",  edgex="XAUUSDC",  bp="PAXG_USDC_PERP",     ondo="XAU-USD.P"),
    dict(sym="PAXG",  label="PAXG黄金", arcus=None,     arcus_id=None, xyz=None,      io=None, lt_id=48,    aster="PAXGUSDT", edgex=None,       bp=None,                 ondo=None),
]

SYM_MAP = {s["sym"]: s for s in SYMBOLS}
SYM_ORDER = [s["sym"] for s in SYMBOLS]
ARCUS_SYM_TO_BASE = {s["arcus"]: s["sym"] for s in SYMBOLS if s.get("arcus")}
ARCUS_ID_TO_BASE = {s["arcus_id"]: s["sym"] for s in SYMBOLS if s.get("arcus_id") is not None}
HL_COIN_TO_TARGET = {}
for _s in SYMBOLS:
    if _s.get("xyz"):
        HL_COIN_TO_TARGET[_s["xyz"]] = (_s["sym"], "xyz")
    if _s.get("io"):
        HL_COIN_TO_TARGET[_s["io"]] = (_s["sym"], "io")
LT_ID_TO_BASE = {s["lt_id"]: s["sym"] for s in SYMBOLS if s.get("lt_id") is not None}
ASTER_SYM_TO_BASE = {s["aster"]: s["sym"] for s in SYMBOLS if s.get("aster")}

ALL_VENUES = ("arcus", "xyz", "io", "lt", "aster", "edgex", "bp", "ondo")
ACTIVE_TRADE_VENUES = ("arcus", "lt", "aster", "edgex", "bp", "ondo")
WALLETS = ("arcus", "hl", "lt", "aster", "edgex", "bp", "ondo")
ACTIVE_WALLETS = ("arcus", "hl", "lt", "aster", "edgex", "bp", "ondo")
ETF_HALF_SYMS = frozenset(("QQQ", "SPY"))
GOLD_FAMILY = frozenset(("XAU", "PAXG"))
CORE_BLUECHIP_SYMS = ["QQQ", "SPY", "NVDA", "AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA"]
VENUE_SHORT = {"arcus": "Arcus", "xyz": "HL-xyz", "io": "HL-io", "lt": "Lighter", "aster": "Aster", "edgex": "EdgeX", "bp": "Backpack", "ondo": "Ondo"}
WALLET_LABELS = {"arcus": "Arcus", "hl": "Hyperliquid (xyz)", "lt": "Lighter", "aster": "Aster", "edgex": "EdgeX", "bp": "Backpack", "ondo": "Ondo Perps"}


def sym_bp_scale(sym: str) -> float:
    return 0.5 if sym in ETF_HALF_SYMS else 1.0


def sym_venues(sym: str):
    meta = SYM_MAP[sym]
    out = []
    if meta.get("arcus"):
        out.append("arcus")
    if meta.get("xyz"):
        out.append("xyz")
    if meta.get("io"):
        out.append("io")
    if meta.get("lt_id") is not None:
        out.append("lt")
    if meta.get("aster"):
        out.append("aster")
    if meta.get("edgex"):
        out.append("edgex")
    if meta.get("bp"):
        out.append("bp")
    if meta.get("ondo"):
        out.append("ondo")
    return out


def sym_trade_venues(sym: str):
    return [v for v in sym_venues(sym) if v in ACTIVE_TRADE_VENUES]


def sym_pairs(sym: str):
    # v5.0: ONLY trade fast off-chain venues (Aster 27ms + Arcus 75ms + Lighter 0% fee). Hyperliquid (900ms L1) excluded!
    return list(combinations(sym_trade_venues(sym), 2))


def venue_wallet(vid: str) -> str:
    return "hl" if vid in ("xyz", "io") else vid


DEF_CFG = dict(
    margin=24.0,
    lev=8.0,
    maxNotional=192.0,
    maxConcurrent=3.0,
    maxUtilPct=80.0,
    openBp=22.5,
    maxOpenBp=500.0,
    unlockSec=10.0,
    medMin=180.0,
    maxHoldMin=0.0,
    stopBp=150.0,
    stopConfirmSec=5.0,
    feeArcus=0.0225,
    feeXyz=0.009,
    feeIo=0.009,
    feeLt=0.0,
    feeAster=0.0125,
    feeEdgex=0.0441,
    feeBp=0.05,
    feeOndo=0.05,
    slipCapBp=8.0,
    cooldownSec=8.0,
    confirmSec=0.0,
    minProfitBp=10.0,
    minHoldSec=5.0,
    # Stage 1 profit-locked trailing harvest
    quickHoldSec=180.0,
    quickTpBp=6.0,
    trailBp=2.5,
    trailHoldSec=12.0,
    tpPct=55.0,
    tpMinBp=8.0,
    # Legacy keys kept for UI compatibility (unused in v5.0 profit-locked exit)
    dynMedMin=30.0,
    dynMinBp=2.0,
    # Stage 3 soft profit-locked timeout (>= softExitMin, unwind ONLY when net profit >= softMinProfitBp!)
    softExitMin=90.0,
    softLossBp=0.0,
    softMinProfitBp=2.0,
    # HL disabled in v5.0
    hlAloFirst=0.0,
    aloWaitSec=2.4,
    # v5.0 Dual-Track 0% Maker Standing Traps (ON by default; QQQ/SPY auto 0.5x scaled!)
    dualTrack=1.0,
    makerOpenBp=18.0,
    makerMinNetBp=8.0,
    makerWaitSec=5.5,
    entrySlices=3.0,
    weekendPause=1.0,
    enabledSymbols=list(CORE_BLUECHIP_SYMS),
    knownSymbols=list(SYM_ORDER),
)

NUMERIC_CFG_KEYS = [k for k, v in DEF_CFG.items() if isinstance(v, (int, float))]


def now_ms() -> int:
    return int(time.time() * 1000)


def finite(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except Exception:
        return None


def pct_stat(vals: list, q: float):
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(math.ceil(q / 100.0 * len(s))) - 1))
    return round(float(s[idx]), 2)


def pct_bundle(vals: list):
    if not vals:
        return dict(n=0, p50=None, p90=None, p95=None)
    return dict(n=len(vals), p50=pct_stat(vals, 50), p90=pct_stat(vals, 90), p95=pct_stat(vals, 95))


def us_eastern_dt(t_ms: int) -> dt.datetime:
    utc_dt = dt.datetime.fromtimestamp(t_ms / 1000.0, tz=dt.timezone.utc)
    if _NY_TZ is not None:
        return utc_dt.astimezone(_NY_TZ)
    y = utc_dt.year
    mar1 = dt.datetime(y, 3, 1, tzinfo=dt.timezone.utc)
    mar_sun2 = mar1 + dt.timedelta(days=(6 - mar1.weekday()) % 7 + 7, hours=7)
    nov1 = dt.datetime(y, 11, 1, tzinfo=dt.timezone.utc)
    nov_sun1 = nov1 + dt.timedelta(days=(6 - nov1.weekday()) % 7, hours=6)
    off = -4 if mar_sun2 <= utc_dt < nov_sun1 else -5
    return utc_dt.astimezone(dt.timezone(dt.timedelta(hours=off)))


def is_us_weekend(t_ms: int) -> bool:
    et = us_eastern_dt(t_ms)
    wd = et.weekday()
    mins = et.hour * 60 + et.minute
    if wd == 4 and mins >= 20 * 60 + 5:
        return True
    if wd == 5:
        return True
    if wd == 6 and mins < 19 * 60 + 55:
        return True
    return False


def us_bell_guard(t_ms: int) -> str | None:
    """Pause new entries during the NYSE/Nasdaq opening-bell auction whip (09:29:45-09:33:00 ET)
    and closing-bell RTH transition (15:59:50-16:00:30 ET) when cross-DEX oracles jump asynchronously."""
    et = us_eastern_dt(t_ms)
    if et.weekday() >= 5:
        return None
    sec_of_day = et.hour * 3600 + et.minute * 60 + et.second
    if (9 * 3600 + 29 * 60 + 45) <= sec_of_day <= (9 * 3600 + 33 * 60):
        return "美股开盘竞价保护窗(3分)"
    if (15 * 3600 + 59 * 60 + 50) <= sec_of_day <= (16 * 3600 + 30):
        return "美股收盘切换保护窗"
    return None


def quantize_dec(value: float, unit_str: str, up: bool = False):
    v = Decimal(str(value))
    u = Decimal(str(unit_str))
    q = v / u
    steps = int(q.to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN))
    return format(steps * u, "f"), steps


def hl_fmt_px(px: float, sz_dec: int, is_buy: bool) -> float:
    max_dec = max(0, 6 - int(sz_dec))
    if px <= 0:
        return 0.0
    mag = int(math.floor(math.log10(px)))
    sig_dec = max(0, 4 - mag)
    dec = min(max_dec, sig_dec)
    step = 10.0 ** (-dec)
    if is_buy:
        return round(math.ceil(px / step - 1e-12) * step, dec)
    return round(math.floor(px / step + 1e-12) * step, dec)


def redact_tree(obj):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            kl = str(k).lower()
            if any(w in kl for w in ("private", "secret", "token", "signature")) and kl != "tok":
                out[k] = "<REDACTED>"
            else:
                out[k] = redact_tree(v)
        return out
    if isinstance(obj, list):
        return [redact_tree(x) for x in obj]
    return obj


# ------------------------- Persistent State -------------------------

class State:
    def __init__(self):
        self.mode = "stopped"
        self.cfg = dict(DEF_CFG)
        self.positions = []
        self.entryIntent = None
        self.single_legs = []
        self.recoveries = []
        self.trades = []
        self.olog = []
        self.buckets = {}  # "SYM:va_vb" -> {10s_bucket_ms: mid_spread_bp}
        self.perf = dict(opens=[], legs={v: [] for v in ALL_VENUES})
        self.alert = None
        self.cool = 0
        self.busy = False
        self.quoting = None  # active Dual-Track ALO quote metadata when resting
        self.loss = dict(
            limitUsd=5.0,
            triggered=False,
            triggeredAt=None,
            triggeredLoss=None,
            baseline=None,
            last=None,
            netLoss=0.0,
            ready=False,
            anomaly=None,
            resetAt=None,
        )
        self._save_lock = threading.Lock()
        self._wal_lock = threading.Lock()
        self._bkt_lock = threading.Lock()
        self._state_dirty = False
        self._state_flush_task = None
        self.load()

    @property
    def pos(self):
        return self.positions[0] if self.positions else None

    def load(self):
        if not STATE_F.exists():
            return
        try:
            d = json.loads(STATE_F.read_text(encoding="utf-8"))
            self.mode = d.get("mode", "stopped")
            raw_cfg = d.get("cfg") or {}
            merged = dict(DEF_CFG)
            if isinstance(raw_cfg, dict):
                merged.update(raw_cfg)
            en = merged.get("enabledSymbols")
            prev_known = set(raw_cfg.get("knownSymbols") or []) if isinstance(raw_cfg, dict) else set()
            if not isinstance(en, list):
                en_clean = list(SYM_ORDER)
            else:
                en_clean = [s for s in en if s in SYM_MAP]
                # Auto-enable newly introduced watchlist symbols (e.g. SNDK) once on upgrade
                for s in SYM_ORDER:
                    if s not in prev_known and s not in en_clean:
                        en_clean.append(s)
            merged["enabledSymbols"] = en_clean
            merged["knownSymbols"] = list(SYM_ORDER)
            self.cfg = merged
            raw_ps = d.get("positions")
            if isinstance(raw_ps, list):
                self.positions = [p for p in raw_ps if isinstance(p, dict) and p.get("sym")]
            elif isinstance(d.get("pos"), dict) and d["pos"].get("sym"):
                self.positions = [d["pos"]]
            else:
                self.positions = []
            for p in self.positions:
                p.setdefault("id", f"{p['sym']}_{p.get('t', now_ms())}")
                p.setdefault("track", "taker")
                p.setdefault("trackLabel", "双轨制·挂单" if p["track"] == "maker" else "主轨·吃单")
                p.setdefault("note", "")
            self.entryIntent = d.get("entryIntent") or None
            raw_sl = d.get("single_legs")
            self.single_legs = [
                dict(x) for x in raw_sl
                if isinstance(x, dict) and x.get("sym") and x.get("vid")
            ] if isinstance(raw_sl, list) else []
            self.recoveries = d.get("recoveries") or []
            self.trades = d.get("trades") or []
            self.olog = d.get("olog") or []
            state_saved_at = int(d.get("savedAt") or 0)
            b = None
            if BUCKETS_F.exists():
                try:
                    bd = json.loads(BUCKETS_F.read_text(encoding="utf-8"))
                    if isinstance(bd, dict):
                        b = bd.get("buckets") if isinstance(bd.get("buckets"), dict) else bd
                except Exception as be:
                    log.warning("Buckets load warning: %s", be)
            if b is None:
                b = d.get("buckets") or {}
            self.buckets = {
                k: {int(ts): float(v) for ts, v in m.items()}
                for k, m in b.items()
                if isinstance(m, dict)
            }
            if isinstance(d.get("perf"), dict):
                pf = d["perf"]
                self.perf["opens"] = list(pf.get("opens") or [])[-200:]
                lg = pf.get("legs") or {}
                for v in ALL_VENUES:
                    self.perf["legs"][v] = list(lg.get(v) or [])[-300:]
            self.alert = d.get("alert")
            if isinstance(d.get("loss"), dict):
                self.loss.update(d["loss"])
            if WAL_F.exists():
                try:
                    wd = json.loads(WAL_F.read_text(encoding="utf-8"))
                    if isinstance(wd, dict) and int(wd.get("ts") or 0) > state_saved_at:
                        if "entryIntent" in wd:
                            self.entryIntent = wd.get("entryIntent") or None
                        cj_map = wd.get("closeJournals") or {}
                        if isinstance(cj_map, dict):
                            for p in self.positions:
                                pid = p.get("id")
                                if pid in cj_map:
                                    p["closeJournal"] = cj_map[pid]
                except Exception as we:
                    log.warning("WAL load warning: %s", we)
        except Exception as e:
            log.warning("State load warning: %s", e)

    def _snapshot_json(self) -> str:
        payload = dict(
            savedAt=now_ms(),
            mode=self.mode,
            cfg=dict(self.cfg),
            pos=self.pos,
            positions=list(self.positions),
            entryIntent=self.entryIntent,
            single_legs=[{k: v for k, v in sl.items() if not str(k).startswith("_")} for sl in list(self.single_legs)],
            recoveries=list(self.recoveries[-500:]),
            trades=list(self.trades[-500:]),
            olog=list(self.olog[-250:]),
            perf=dict(
                opens=list(self.perf["opens"][-200:]),
                legs={v: list(self.perf["legs"].get(v, [])[-300:]) for v in ALL_VENUES},
            ),
            alert=self.alert,
            loss=dict(self.loss),
        )
        return json.dumps(payload, ensure_ascii=False)

    def _write_atomic(self, target: Path, raw: str, lock: threading.Lock):
        with lock:
            tmp = target.with_suffix(".json.tmp")
            tmp.write_text(raw, encoding="utf-8")
            try:
                os.chmod(tmp, 0o600)
            except Exception:
                pass
            os.replace(tmp, target)

    def _write_json(self, raw: str):
        self._write_atomic(STATE_F, raw, self._save_lock)

    def save_wal(self):
        """Ultra-fast (<0.3ms) crash-safe WAL for hot order dispatch paths (entryIntent + closeJournals only)."""
        try:
            cjs = {p["id"]: p.get("closeJournal") for p in list(self.positions) if isinstance(p, dict) and p.get("id") and p.get("closeJournal")}
            raw = json.dumps(dict(ts=now_ms(), entryIntent=self.entryIntent, closeJournals=cjs), ensure_ascii=False)
            self._write_atomic(WAL_F, raw, self._wal_lock)
        except Exception as err:
            log.warning("WAL save warning: %s", err)

    async def _flush_state_loop(self):
        try:
            # Yield briefly so any immediately-following V.order() dispatches first with 0ms stall
            await asyncio.sleep(0.02)
            while self._state_dirty:
                self._state_dirty = False
                raw = self._snapshot_json()
                await asyncio.to_thread(self._write_json, raw)
                if self._state_dirty:
                    await asyncio.sleep(0.05)
        except Exception as err:
            log.warning("Async state flush warning: %s", err)
        finally:
            self._state_flush_task = None
            if self._state_dirty:
                self._schedule_state_flush()

    def _schedule_state_flush(self):
        self._state_dirty = True
        try:
            loop = asyncio.get_running_loop()
            if self._state_flush_task is None or self._state_flush_task.done():
                self._state_flush_task = loop.create_task(self._flush_state_loop())
        except RuntimeError:
            self._state_dirty = False
            self._write_json(self._snapshot_json())

    def save(self):
        self._schedule_state_flush()

    def save_async(self):
        """Non-blocking coalesced background state save (never blocks hot order dispatch)."""
        self._schedule_state_flush()

    def _write_buckets_snap(self, snap: list, cutoff: int):
        clean = {}
        for k, items in snap:
            sub = {str(ts): round(v, 3) for ts, v in items if ts >= cutoff}
            if sub:
                clean[k] = sub
        raw = json.dumps(dict(savedAt=now_ms(), buckets=clean), ensure_ascii=False)
        self._write_atomic(BUCKETS_F, raw, self._bkt_lock)

    async def save_buckets_async(self):
        """Periodic off-loop persistence of 3h median buckets (0ms event-loop block)."""
        cutoff = now_ms() - 3 * 3600 * 1000
        snap = []
        keys = list(self.buckets.keys())
        for idx, k in enumerate(keys):
            m = self.buckets.get(k)
            if m:
                if len(m) > 1200:
                    for old_ts in [ts for ts in list(m.keys()) if ts < cutoff]:
                        m.pop(old_ts, None)
                if m:
                    snap.append((k, list(m.items())))
            if (idx + 1) % 40 == 0:
                await asyncio.sleep(0)
        await asyncio.to_thread(self._write_buckets_snap, snap, cutoff)

    def rec_leg_ms(self, vid: str, ms: float):
        arr = self.perf["legs"].setdefault(vid, [])
        arr.append(round(float(ms), 1))
        if len(arr) > 350:
            del arr[:-300]

    def rec_open_perf(self, sym: str, pk: str, leg1_ms: float, hedge_ms: float, total_ms: float, slip_bp: float):
        arr = self.perf["opens"]
        arr.append(dict(
            t=now_ms(), sym=sym, pk=pk,
            leg1Ms=round(leg1_ms, 1), hedgeMs=round(hedge_ms, 1),
            openMs=round(total_ms, 1), slipBp=round(slip_bp, 2),
        ))
        if len(arr) > 250:
            del arr[:-200]

    def note(self, kind: str, msg: str, **extra):
        entry = dict(t=now_ms(), kind=kind, msg=msg)
        self.olog.append(entry)
        if len(self.olog) > 300:
            self.olog = self.olog[-250:]
        if extra:
            log.info("[%s] %s %s", kind, msg, extra)
        else:
            log.info("[%s] %s", kind, msg)


S = State()


def active_leverage() -> int:
    try:
        return max(1, min(10, int(round(float(S.cfg.get("lev", 3))))))
    except Exception:
        return 3


def plan_notional() -> float:
    return round(float(S.cfg.get("margin", 40.0)) * active_leverage(), 2)


def max_concurrent() -> int:
    try:
        return max(1, min(8, int(round(float(S.cfg.get("maxConcurrent", 3.0))))))
    except Exception:
        return 3


def max_util_frac() -> float:
    try:
        return max(0.15, min(0.85, float(S.cfg.get("maxUtilPct", 65.0)) / 100.0))
    except Exception:
        return 0.65


def held_sym_set() -> set:
    s = {p["sym"] for p in S.positions} | {sl["sym"] for sl in getattr(S, "single_legs", [])}
    if s & GOLD_FAMILY:
        s |= GOLD_FAMILY
    return s


def held_sym_venues() -> set:
    """v8.9.5 Disjoint (sym, venue) mutex: allows concurrent positions on the same symbol across completely disjoint venue pairs."""
    sv = set()
    for p in S.positions:
        syms = GOLD_FAMILY if p["sym"] in GOLD_FAMILY else (p["sym"],)
        for s in syms:
            if p.get("a"):
                sv.add((s, p["a"]))
            if p.get("b"):
                sv.add((s, p["b"]))
    for sl in getattr(S, "single_legs", []):
        syms = GOLD_FAMILY if sl["sym"] in GOLD_FAMILY else (sl["sym"],)
        for s in syms:
            if sl.get("vid"):
                sv.add((s, sl["vid"]))
    return sv


def pair_conflicts_held(sym: str, va: str, vb: str, held_sv: set | None = None) -> bool:
    sv = held_sym_venues() if held_sv is None else held_sv
    return (sym, va) in sv or (sym, vb) in sv


def enabled_set():
    en = S.cfg.get("enabledSymbols")
    if not isinstance(en, list):
        return set(SYM_ORDER)
    return {s for s in en if s in SYM_MAP}


# ------------------------- Real-Time Multi-Symbol Order Books -------------------------

class MultiBooks:
    def __init__(self):
        self.books = {
            s: {v: dict(bids=[], asks=[], t=0) for v in sym_venues(s)}
            for s in SYM_ORDER
        }
        self.lt_b = {s: {} for s in SYM_ORDER}
        self.lt_a = {s: {} for s in SYM_ORDER}
        self.lt_t = {s: 0 for s in SYM_ORDER}
        self.fund = {s: {} for s in SYM_ORDER}
        self.ws_conn = {"arcus": False, "hl": False, "lt": False, "aster": False, "edgex": False, "bp": False, "ondo": False}
        self.ws_msg_t = {"arcus": 0, "hl": 0, "lt": 0, "aster": 0, "edgex": 0, "bp": 0, "ondo": 0}

    def get(self, sym: str, vid: str):
        if vid == "lt":
            bids = sorted(((float(k), v) for k, v in self.lt_b[sym].items() if v > 0), reverse=True)
            asks = sorted(((float(k), v) for k, v in self.lt_a[sym].items() if v > 0))
            return dict(bids=bids, asks=asks, t=self.lt_t[sym])
        return self.books[sym].get(vid) or dict(bids=[], asks=[], t=0)

    def top(self, sym: str, vid: str):
        b = self.get(sym, vid)
        if not b["bids"] or not b["asks"]:
            return None, None, 0
        bid, ask = b["bids"][0][0], b["asks"][0][0]
        if bid <= 0 or ask <= 0 or bid > ask:
            return None, None, 0
        return bid, ask, b["t"]

    def ws_healthy(self, vid: str, t: int) -> bool:
        w = venue_wallet(vid)
        if not self.ws_conn.get(w):
            return False
        max_idle = 90_000 if w == "lt" else 15_000
        return 0 <= t - self.ws_msg_t.get(w, 0) <= max_idle

    def fresh(self, sym: str, vid: str, t: int, max_age_ms: int | None = None) -> bool:
        bid, ask, ts = self.top(sym, vid)
        if not (bid and ask):
            return False
        if max_age_ms is not None:
            return ts > 0 and 0 <= t - ts <= max_age_ms
        if vid == "lt":
            if not self.ws_healthy("lt", t):
                return False
            return 0 <= t - ts <= LT_MAX_AGE_MS
        if vid in ("aster", "edgex", "bp", "ondo"):
            if not self.ws_healthy(vid, t):
                return False
            return 0 <= t - ts <= ASTER_MAX_AGE_MS
        if not self.ws_healthy(vid, t) and (t - ts > 2500):
            return False
        return 0 <= t - ts <= QUOTE_MAX_AGE_MS

    def vwap_depth_marginal(self, sym: str, vid: str, side_buy: bool, notional: float, max_span_bp: float = 15.0):
        b = self.get(sym, vid)
        levels = b["asks"] if side_buy else b["bids"]
        if not levels:
            return None, 0.0, None
        best = levels[0][0]
        if best <= 0:
            return None, 0.0, None
        limit_px = best * (1.0 + max_span_bp / 1e4) if side_buy else best * (1.0 - max_span_bp / 1e4)
        rem_usd = max(1.0, notional)
        tot_qty = 0.0
        tot_usd = 0.0
        span_usd = 0.0
        marg_px = best
        for px, sz in levels:
            if px <= 0 or sz <= 0:
                continue
            lvl_usd = px * sz
            if (side_buy and px <= limit_px) or ((not side_buy) and px >= limit_px):
                span_usd += lvl_usd
            if rem_usd > 1e-6:
                take_usd = min(rem_usd, lvl_usd)
                tot_usd += take_usd
                tot_qty += take_usd / px
                rem_usd -= take_usd
                marg_px = px
        if rem_usd > 1e-3 or tot_qty <= 0:
            return None, span_usd, None
        return tot_usd / tot_qty, span_usd, marg_px

    def vwap_and_depth(self, sym: str, vid: str, side_buy: bool, notional: float, max_span_bp: float = 15.0):
        vw, sp, _ = self.vwap_depth_marginal(sym, vid, side_buy, notional, max_span_bp)
        return vw, sp


B = MultiBooks()


# ------------------------- Wallets & Positions Cache -------------------------

WAL = {
    "arcus": dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "hl":    dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "lt":    dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "aster": dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "edgex": dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "bp":    dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
    "ondo":  dict(equity=None, avail=None, keyOk=False, t=0, pos={}),
}


def wallet_snapshot_fresh(wid: str, max_age_ms: int = EQUITY_MAX_AGE_MS) -> bool:
    stamp = WAL[wid]["t"]
    return stamp > 0 and 0 <= now_ms() - stamp <= max_age_ms


def cached_pos(sym: str, vid: str) -> float:
    if vid == "arcus":
        return float((WAL["arcus"]["pos"].get(sym) or {}).get("qty") or 0.0)
    if vid in ("xyz", "io"):
        return float((WAL["hl"]["pos"].get((sym, vid)) or {}).get("qty") or 0.0)
    if vid == "aster":
        return float((WAL["aster"]["pos"].get(sym) or {}).get("qty") or 0.0)
    if vid == "edgex":
        return float((WAL["edgex"]["pos"].get(sym) or {}).get("qty") or 0.0)
    if vid == "bp":
        return float((WAL["bp"]["pos"].get(sym) or {}).get("qty") or 0.0)
    if vid == "ondo":
        return float((WAL["ondo"]["pos"].get(sym) or {}).get("qty") or 0.0)
    return float((WAL["lt"]["pos"].get(sym) or {}).get("qty") or 0.0)


def any_open_positions():
    out = []
    for sym in SYM_ORDER:
        for vid in sym_trade_venues(sym):
            q = cached_pos(sym, vid)
            if q != 0:
                out.append((sym, vid, q))
    return out


def any_open_positions_for_sym(sym: str):
    out = []
    for vid in sym_trade_venues(sym):
        q = cached_pos(sym, vid)
        if q != 0:
            out.append((sym, vid, q))
    return out


def any_open_positions_on_venues(sym: str, va: str, vb: str):
    out = []
    for vid in (va, vb):
        q = cached_pos(sym, vid)
        if q != 0:
            out.append((sym, vid, q))
    return out


def wallet_util_pct(wid: str):
    eq = WAL[wid].get("equity")
    av = WAL[wid].get("avail")
    if eq is None or av is None or eq <= 0:
        return None
    return round(max(0.0, min(100.0, (eq - av) / eq * 100.0)), 1)


def pair_margin_room(wa: str, wb: str):
    """Return (max_margin_per_leg_usd, reason) respecting each venue's maxUtilPct cap and available balance."""
    cap_f = max_util_frac()
    rooms = {}
    for w in {wa, wb}:
        if not wallet_snapshot_fresh(w):
            return 0.0, f"{w} 账户尚未核实"
        eq = WAL[w].get("equity")
        av = WAL[w].get("avail")
        if eq is None or av is None or eq <= 0:
            return 0.0, f"{w} 余额未就绪"
        used = max(0.0, eq - av)
        cap_room = max(0.0, eq * cap_f - used)
        cash_room = max(0.0, av / 1.05)
        rooms[w] = min(cap_room, cash_room)
    if wa == wb:
        allowed = rooms[wa] / 2.0
    else:
        allowed = min(rooms[wa], rooms[wb])
    if allowed <= 0.0:
        return 0.0, f"单所占用已达 {cap_f * 100:.0f}% 上限"
    return allowed, ""


# ------------------------- Arcus WS Order/RPC Multiplexing -------------------------

ARCUS_RPC_SEQ = 1000
ARCUS_RPC_FUTS = {}     # req_id -> asyncio.Future
ARCUS_ORD_EVENTS = {}   # orderId -> dict(ev=asyncio.Event, fill_ev=asyncio.Event, data=dict)
HL_ORD_EVENTS = {}      # str(oid) -> dict(ev=asyncio.Event, fill_ev=asyncio.Event, data=dict)


def record_hl_order_ws(items):
    if not isinstance(items, list):
        return
    for it in items:
        if not isinstance(it, dict):
            continue
        o = it.get("order") or {}
        oid = str(o.get("oid") or "")
        if not oid:
            continue
        st = str(it.get("status") or "").lower()
        orig = finite(o.get("origSz")) or 0.0
        rem = finite(o.get("sz"))
        filled = max(0.0, orig - rem) if (rem is not None and orig >= rem) else 0.0
        lpx = finite(o.get("limitPx"))
        slot = HL_ORD_EVENTS.setdefault(oid, dict(ev=asyncio.Event(), fill_ev=asyncio.Event(), data=dict(tids=set())))
        d = slot["data"]
        d["status"] = st
        if filled > float(d.get("filled") or 0.0):
            d["filled"] = filled
        if lpx is not None and d.get("avgPx") is None:
            d["avgPx"] = lpx
        if filled > 0 or st in ("filled", "canceled", "rejected", "margincanceled"):
            slot["fill_ev"].set()
        if st in ("filled", "canceled", "rejected", "margincanceled"):
            slot["ev"].set()
    if len(HL_ORD_EVENTS) > 250:
        for k in list(HL_ORD_EVENTS.keys())[:100]:
            HL_ORD_EVENTS.pop(k, None)


def record_hl_fills_ws(payload):
    if not isinstance(payload, dict) or payload.get("isSnapshot"):
        return
    fills = payload.get("fills")
    if not isinstance(fills, list):
        return
    for f in fills:
        if not isinstance(f, dict):
            continue
        oid = str(f.get("oid") or "")
        if not oid:
            continue
        sz = finite(f.get("sz")) or 0.0
        px = finite(f.get("px"))
        tid = f.get("tid")
        if sz <= 0 or px is None:
            continue
        slot = HL_ORD_EVENTS.setdefault(oid, dict(ev=asyncio.Event(), fill_ev=asyncio.Event(), data=dict(tids=set())))
        d = slot["data"]
        tids = d.setdefault("tids", set())
        if tid is not None and tid in tids:
            continue
        if tid is not None:
            tids.add(tid)
        prev_q = float(d.get("fillQty") or 0.0)
        prev_not = float(d.get("fillNot") or 0.0)
        new_q = prev_q + sz
        new_not = prev_not + sz * px
        d["fillQty"] = new_q
        d["fillNot"] = new_not
        d["filled"] = max(float(d.get("filled") or 0.0), new_q)
        d["avgPx"] = new_not / new_q
        slot["fill_ev"].set()


def fill_receipt(requested, filled, average, terminal, **extra):
    """Cumulative exchange evidence for one order. An absent quantity is unknown."""
    quantity, average = finite(filled), finite(average)
    valid = quantity is not None and 0 <= quantity <= requested
    if not valid:
        quantity, average, terminal = 0.0, None, False
    if not quantity or not average or average <= 0:
        average = None
    return dict(ok=quantity > 0, filled=quantity, avgPx=average,
                priceConfirmed=average is not None, quantityConfirmed=valid,
                terminal=bool(terminal), uncertain=not terminal,
                ioc_miss=bool(terminal and quantity == 0), **extra)


def merge_order_receipt(previous, new):
    """Bind a cumulative price to its quantity, including reordered status messages."""
    if not new:
        return previous
    if not previous:
        return dict(new)
    if not new.get("quantityConfirmed"):
        return previous
    if not previous.get("quantityConfirmed"):
        return dict(new)
    if new["filled"] < previous["filled"]:
        return previous
    result = dict(new)
    if new["filled"] == previous["filled"]:
        if previous.get("priceConfirmed") and not result.get("priceConfirmed"):
            result.update(avgPx=previous["avgPx"], priceConfirmed=True)
        if previous.get("terminal"):
            result.update(terminal=True, uncertain=False, ioc_miss=result["filled"] == 0)
    return result


def arcus_receipt(data, requested, oid):
    status = str(data.get("status") or data.get("state") or "").upper()
    filled = finite(data.get("filledSize"))
    if filled is None:
        original, remaining = finite(data.get("originalSize")), finite(data.get("remainingSize"))
        if original is not None and remaining is not None and 0 <= remaining <= original:
            filled = float(Decimal(str(original)) - Decimal(str(remaining)))
    if filled is None and status == "REJECTED":
        filled = 0
    average = finite(data.get("avgFillPrice") or data.get("averagePrice"))
    terminal = status in ("CANCELED", "EXPIRED", "REJECTED", "FILLED")
    if status == "FILLED" and math.isfinite(requested) and filled != requested:
        terminal = False
    return fill_receipt(requested, filled, average, terminal, oid=oid)


def aster_receipt(data, requested, oid):
    filled = finite(data.get("executedQty"))
    average = finite(data.get("avgPrice"))
    if filled and filled > 0 and (not average or average <= 0):
        quote = finite(data.get("cumQuote"))
        if quote and quote > 0:
            average = quote / filled
    status = str(data.get("status") or "").upper()
    terminal = status in ("CANCELED", "EXPIRED", "REJECTED", "FILLED")
    if status == "FILLED" and math.isfinite(requested) and filled != requested:
        terminal = False
    return fill_receipt(requested, filled, average, terminal, oid=oid)


def record_arcus_order_ws(c: dict):
    oid = str(c.get("orderId") or "")
    if not oid:
        return
    st = str(c.get("status") or c.get("state") or "").upper()
    slot = ARCUS_ORD_EVENTS.setdefault(oid, dict(ev=asyncio.Event(), fill_ev=asyncio.Event(), data={}))
    # Preserve the cumulative fill evidence when a later status omits quantity or price.
    raw = dict(c)
    previous = slot.get("raw")
    if previous:
        old, new = arcus_receipt(previous, math.inf, oid), arcus_receipt(raw, math.inf, oid)
        if old["quantityConfirmed"] and (not new["quantityConfirmed"] or new["filled"] < old["filled"]):
            raw.update(filledSize=old["filled"], avgFillPrice=old["avgPx"])
        elif new["filled"] == old["filled"] and not new["priceConfirmed"]:
            raw["avgFillPrice"] = old["avgPx"]
        if old["terminal"] and (not new["quantityConfirmed"] or old["filled"] >= new["filled"]):
            raw["status"] = previous.get("status")
    slot["raw"] = raw
    receipt = arcus_receipt(raw, math.inf, oid)
    slot["data"].update(status=st, filled=receipt["filled"], avgPx=receipt["avgPx"],
                        reason=c.get("rejectionReason") or "")
    if receipt["filled"] > 0 or st in ("FILLED", "PARTIALLY_FILLED", "CANCELED", "REJECTED", "EXPIRED"):
        slot.setdefault("fill_ev", asyncio.Event()).set()
    if st in ("FILLED", "CANCELED", "REJECTED", "EXPIRED"):
        slot["ev"].set()
    # Prune old order events
    if len(ARCUS_ORD_EVENTS) > 200:
        for k in list(ARCUS_ORD_EVENTS.keys())[:80]:
            ARCUS_ORD_EVENTS.pop(k, None)


# ------------------------- Venue Clients -------------------------

class MultiClients:
    def __init__(self):
        self.ready = False
        self.startup_snapshot_ready = False
        self.startup_reconciled = False
        self.account_locks = {wid: asyncio.Lock() for wid in WALLETS}
        self.err = None
        self.http = None
        self.hl = None
        self.lt = None
        self.arcus_ed = None
        self.arcus_pub = ""
        self.arcus_ws = None
        self.arc_spec = {}
        self.hl_spec = {}
        self.lt_spec = {}
        self.aster_spec = {}
        self.edgex = None
        self.edgex_spec = {}
        self.edgex_cid_to_sym = {}
        self.bp_priv = None
        self.bp_spec = {}
        self.bp_sym_to_base = {}
        self.bp_taker_pct = 0.05
        self.bp_maker_pct = 0.02
        self.ondo_spec = {}
        self.ondo_mkt_to_base = {}
        self.ondo_taker_pct = 0.05
        self.ondo_maker_pct = 0.02
        self.aster_signer = ""
        self.aster_dual_side = False
        self._aster_last_s = 0
        self._aster_nonce_i = 0
        self._lev_cache = {}
        self._lev_actual = {}

    def session(self) -> aiohttp.ClientSession:
        if self.http is None or self.http.closed:
            conn = aiohttp.TCPConnector(limit=64, ttl_dns_cache=300, keepalive_timeout=60)
            self.http = aiohttp.ClientSession(connector=conn, timeout=aiohttp.ClientTimeout(total=6.0))
        return self.http

    def _apply_arcus_markets(self, mkts: list):
        for m in mkts:
            mid = int(m.get("marketId", -1))
            sym = ARCUS_ID_TO_BASE.get(mid) or ARCUS_SYM_TO_BASE.get(m.get("marketDisplayName", ""))
            if not sym:
                continue
            ppm = finite(m.get("effectiveTakerFeePpm"))
            taker_pct = (ppm / 10_000.0) if ppm is not None else None
            outside = bool(m.get("isOutsideRth"))
            lo_b = finite(m.get("lowerTradingBound")) if outside else None
            hi_b = finite(m.get("upperTradingBound")) if outside else None
            self.arc_spec[sym] = dict(
                id=mid,
                tick=str(m.get("tickSize", "0.01")),
                step=str(m.get("stepSize", "0.0000001")),
                min_qty=float(m.get("minOrderSize") or 0.001),
                taker_pct=taker_pct,
                outside_rth=outside,
                lower_bound=lo_b,
                upper_bound=hi_b,
            )
            B.fund[sym]["arcus"] = finite(m.get("fundingRate"))

    async def refresh_arcus_markets(self):
        s = self.session()
        async with s.get(f"{ARCUS_REST}/v1/markets") as r:
            if r.status == 200:
                mkts = (await r.json()).get("markets") or []
                self._apply_arcus_markets(mkts)

    async def load_specs(self):
        s = self.session()
        try:
            await self.refresh_arcus_markets()
            log.info("Arcus specs loaded: %d/%d", len(self.arc_spec), len(SYM_ORDER))
        except Exception as e:
            log.warning("Arcus spec load failed: %s", e)

        for dex in ("xyz",):
            try:
                async with s.post(HL_INFO, json={"type": "metaAndAssetCtxs", "dex": dex}) as r:
                    if r.status == 200:
                        res = await r.json()
                        for u, c in zip(res[0]["universe"], res[1]):
                            coin = u.get("name", "")
                            if coin in HL_COIN_TO_TARGET:
                                sym, vid = HL_COIN_TO_TARGET[coin]
                                gm = (str(u.get("growthMode") or "").lower() == "enabled")
                                self.hl_spec[coin] = dict(
                                    sz_dec=int(u.get("szDecimals", 3)),
                                    max_lev=int(u.get("maxLeverage", 10)),
                                    margin_mode=u.get("marginMode"),
                                    growth_mode=gm,
                                    taker_pct=0.00864 if gm else 0.0864,
                                    maker_pct=0.00288 if gm else 0.0288,
                                )
                                B.fund[sym][vid] = finite(c.get("funding"))
            except Exception as e:
                log.warning("HL %s spec load failed: %s", dex, e)
        log.info("HL specs loaded: %d coins", len(self.hl_spec))

        try:
            async with s.get(f"{LT_API}/orderBooks") as r:
                if r.status == 200:
                    rows = (await r.json()).get("order_books") or []
                    for row in rows:
                        mid = int(row.get("market_id", -1))
                        sym = LT_ID_TO_BASE.get(mid)
                        if sym:
                            self.lt_spec[sym] = dict(
                                id=mid,
                                sz_dec=int(row.get("supported_size_decimals", 3)),
                                px_dec=int(row.get("supported_price_decimals", 2)),
                                min_base=float(row.get("min_base_amount") or 0.01),
                                min_quote=float(row.get("min_quote_amount") or 10.0),
                            )
                    log.info("Lighter specs loaded: %d/%d", len(self.lt_spec), len(SYM_ORDER))
        except Exception as e:
            log.warning("Lighter spec load failed: %s", e)

        try:
            async with s.get(f"{ASTER_REST}/fapi/v1/exchangeInfo") as r:
                if r.status == 200:
                    rows = (await r.json()).get("symbols") or []
                    for row in rows:
                        asym = (row.get("symbol") or "").upper()
                        sym = ASTER_SYM_TO_BASE.get(asym)
                        if not sym or row.get("status") != "TRADING":
                            continue
                        flts = {f.get("filterType"): f for f in (row.get("filters") or [])}
                        raw_tick = str((flts.get("PRICE_FILTER") or {}).get("tickSize") or "0.01")
                        raw_step = str((flts.get("LOT_SIZE") or {}).get("stepSize") or "0.01")
                        tick_s = format(Decimal(raw_tick).normalize(), "f")
                        step_s = format(Decimal(raw_step).normalize(), "f")
                        sz_dec = max(0, -Decimal(step_s).as_tuple().exponent)
                        px_dec = max(0, -Decimal(tick_s).as_tuple().exponent)
                        min_qty = float((flts.get("LOT_SIZE") or {}).get("minQty") or step_s)
                        min_not = float((flts.get("MIN_NOTIONAL") or {}).get("notional") or 5.0)
                        self.aster_spec[sym] = dict(
                            symbol=asym, tick=tick_s, step=step_s,
                            sz_dec=sz_dec, px_dec=px_dec,
                            min_qty=min_qty, min_notional=min_not,
                            taker_pct=None, maker_pct=0.0,
                        )
                    log.info("Aster specs loaded: %d/%d", len(self.aster_spec), len(SYM_ORDER))
        except Exception as e:
            log.warning("Aster spec load failed: %s", e)

    async def reconcile_startup(self, results=None):
        """Accept only complete, recent account snapshots before resuming a persisted position."""
        if results is None:
            results = await self.read_all_accounts()
        required = set(ACTIVE_WALLETS)
        required.update(venue_wallet(p[k]) for p in S.positions for k in ("a", "b") if p.get(k) in ALL_VENUES)
        snapshots = dict(zip(WALLETS, results))
        unavailable = [w for w in required if not isinstance(snapshots.get(w), tuple)
                       or not wallet_snapshot_fresh(w)]
        if unavailable:
            self.startup_snapshot_ready = self.startup_reconciled = False
            self.err = "等待有效账户快照：" + ", ".join(sorted(unavailable))
            return False

        tracked = set()
        anomalies = []
        if getattr(S, "entryIntent", None):
            anomalies.append("开仓发送记录尚未核销，需核实两腿订单终态及持仓")
        for p in S.positions:
            sym, va, vb = p.get("sym"), p.get("a"), p.get("b")
            qty = finite(p.get("qty"))
            if (sym not in SYM_MAP or va not in ALL_VENUES or vb not in ALL_VENUES or va == vb
                    or not qty or qty <= 0 or p.get("dir") not in ("L", "S")):
                p["reconcileRequired"] = True
                anomalies.append(f"{sym} 本地仓位记录不完整")
                continue
            tracked.update(((sym, va), (sym, vb)))
            pa, pb = cached_pos(sym, va), cached_pos(sym, vb)
            expected = qty if p["dir"] == "L" else -qty
            if p.get("closing") or (math.isclose(pa, expected, abs_tol=2e-3, rel_tol=1e-3)
                                    and math.isclose(pb, -expected, abs_tol=2e-3, rel_tol=1e-3)):
                p.pop("reconcileRequired", None)
                continue
            p["reconcileRequired"] = True
            anomalies.append(f"{sym}({va}={pa:g}, {vb}={pb:g})")

        for sl in getattr(S, "single_legs", []) or []:
            if sl.get("sym") and sl.get("vid"):
                tracked.add((sl["sym"], sl["vid"]))
        stray = [(s, v, q) for s, v, q in any_open_positions() if (s, v) not in tracked]
        self.startup_snapshot_ready = True
        self.startup_reconciled = not (anomalies or stray)
        if not self.startup_reconciled:
            self.err = f"启动对账异常：仓量或方向不符={anomalies}，未登记持仓={stray}"
            S.alert = self.err
            log.warning("%s", self.err)
            S.note("err", self.err)
        else:
            self.err = None
            if isinstance(S.alert, str) and S.alert.startswith(("启动对账异常", "⚠️ 启动对账")):
                S.alert = None
            S.note("sys", f"五所账户核对完成，已登记 {len(S.positions)} 笔仓位")
        S.save()
        return self.startup_reconciled

    async def init(self):
        try:
            await self.load_specs()
            if ARCUS_PRIV and ARCUS_ADDR:
                self.arcus_ed = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(ARCUS_PRIV))
                derived = self.arcus_ed.public_key().public_bytes_raw().hex().lower()
                if ARCUS_KEY and ARCUS_KEY != derived:
                    raise RuntimeError("ARCUS_API_KEY does not match ARCUS_API_PRIVATE_KEY")
                self.arcus_pub = derived
                WAL["arcus"]["keyOk"] = True
            else:
                raise RuntimeError("Missing Arcus credentials")

            if HL_KEY and HL_ADDR:
                try:
                    from eth_account import Account
                    from hyperliquid.exchange import Exchange
                    from hyperliquid.utils import constants
                    self.hl = await asyncio.to_thread(
                        Exchange,
                        Account.from_key(HL_KEY),
                        constants.MAINNET_API_URL,
                        account_address=HL_ADDR,
                        perp_dexs=["", "xyz", "io"],
                        timeout=8,
                    )
                    WAL["hl"]["keyOk"] = True
                except Exception as he:
                    log.warning("HL read-only init skipped (HL trading disabled in v5.0): %s", he)
                    WAL["hl"]["keyOk"] = False

            if not (LT_KEY and LT_ACCT):
                raise RuntimeError("Missing Lighter credentials")
            import lighter
            self.lt = lighter.SignerClient(
                url=LT_URL,
                account_index=LT_ACCT,
                api_private_keys={LT_KEY_IDX: LT_KEY},
            )
            chk = self.lt.check_client()
            if chk:
                raise RuntimeError(f"Lighter check_client failed: {chk}")
            WAL["lt"]["keyOk"] = True

            if ASTER_PRIV:
                from eth_account import Account
                self.aster_signer = Account.from_key(ASTER_PRIV).address
                st_dual, d_dual = await self._aster_req("GET", "/fapi/v3/positionSide/dual", {})
                if st_dual == 200 and isinstance(d_dual, dict):
                    self.aster_dual_side = bool(d_dual.get("dualSidePosition"))
                # Query actual equity-perp commission rate on NVDAUSDT so fee table is 100% live-accurate
                st_fee, d_fee = await self._aster_req("GET", "/fapi/v3/commissionRate", {"symbol": "NVDAUSDT"})
                if st_fee == 200 and isinstance(d_fee, dict):
                    t_pct = finite(d_fee.get("takerCommissionRate"))
                    m_pct = finite(d_fee.get("makerCommissionRate"))
                    if t_pct is not None:
                        for sp in self.aster_spec.values():
                            sp["taker_pct"] = t_pct * 100.0
                            if m_pct is not None:
                                sp["maker_pct"] = m_pct * 100.0
                WAL["aster"]["keyOk"] = True
                log.info("Aster V3 client ready (dualSide=%s, specs=%d)", self.aster_dual_side, len(self.aster_spec))
            else:
                raise RuntimeError("Missing ASTER_PRIVATE_KEY")

            if EDGEX_ACCOUNT_ID and EDGEX_PRIVATE_KEY and EDGEX_API_KEY and EDGEX_SECRET and EDGEX_PASSPHRASE:
                try:
                    from edgex_sdk import Client as EdgeXClient
                    self.edgex = EdgeXClient(
                        base_url=EDGEX_BASE,
                        asset_base_url=EDGEX_ASSET_BASE,
                        account_id=EDGEX_ACCOUNT_ID,
                        trading_private_key=EDGEX_PRIVATE_KEY,
                        api_key=EDGEX_API_KEY,
                        api_passphrase=EDGEX_PASSPHRASE,
                        api_secret=EDGEX_SECRET,
                    )
                    meta_res = await self.edgex.get_metadata()
                    clist = ((meta_res or {}).get("data") or {}).get("contractList") or []
                    name_to_sym = {m["edgex"]: m["sym"] for m in SYMBOLS if m.get("edgex")}
                    for c in clist:
                        cname = str(c.get("contractName") or "")
                        sym_e = name_to_sym.get(cname)
                        if not sym_e or not c.get("enableDisplay", True) or not c.get("enableTrade", True):
                            continue
                        cid = str(c.get("contractId") or "")
                        step_s = str(c.get("stepSize") or "0.01")
                        tick_s = str(c.get("tickSize") or "0.01")
                        sz_dec = len(step_s.split(".")[1].rstrip("0")) if "." in step_s else 0
                        self.edgex_spec[sym_e] = dict(
                            contract_id=cid, name=cname, tick=tick_s, step=step_s, sz_dec=sz_dec,
                            min_qty=float(c.get("minOrderSize") or 0.01),
                            taker_pct=float(c.get("defaultTakerFeeRate") or 0.000441) * 100.0,
                            maker_pct=float(c.get("defaultMakerFeeRate") or 0.000392) * 100.0,
                        )
                        self.edgex_cid_to_sym[cid] = sym_e
                    WAL["edgex"]["keyOk"] = True
                    log.info("EdgeX V2 client ready (specs=%d)", len(self.edgex_spec))
                except Exception as ee:
                    log.warning("EdgeX V2 init failed: %s", ee)
                    WAL["edgex"]["keyOk"] = False
            else:
                WAL["edgex"]["keyOk"] = False

            if BP_API_KEY and BP_API_SECRET:
                try:
                    import base64 as _b64
                    from cryptography.hazmat.primitives.asymmetric import ed25519 as _ed25519
                    self.bp_priv = _ed25519.Ed25519PrivateKey.from_private_bytes(_b64.b64decode(BP_API_SECRET))
                    ac_code, ac_data = await self._bp_req("GET", "/api/v1/account", "accountQuery")
                    if ac_code == 200 and isinstance(ac_data, dict):
                        tf = finite(ac_data.get("futuresTakerFee"))
                        mf = finite(ac_data.get("futuresMakerFee"))
                        if tf is not None:
                            self.bp_taker_pct = tf / 100.0
                        if mf is not None:
                            self.bp_maker_pct = mf / 100.0
                    async with self.session().get(f"{BP_REST}/api/v1/markets") as r_bp:
                        mkts_bp = await r_bp.json() if r_bp.status == 200 else []
                    bp_name_to_sym = {m["bp"]: m["sym"] for m in SYMBOLS if m.get("bp")}
                    for mk in (mkts_bp or []):
                        msym = str(mk.get("symbol") or "")
                        sym_b = bp_name_to_sym.get(msym)
                        if not sym_b or not mk.get("visible", True):
                            continue
                        flt = mk.get("filters") or {}
                        tick_s = str((flt.get("price") or {}).get("tickSize") or "0.01")
                        step_s = str((flt.get("quantity") or {}).get("stepSize") or "0.01")
                        min_q = finite((flt.get("quantity") or {}).get("minQuantity")) or 0.01
                        sz_dec = len(step_s.split(".")[1].rstrip("0")) if "." in step_s else 0
                        self.bp_spec[sym_b] = dict(
                            symbol=msym, tick=tick_s, step=step_s, sz_dec=sz_dec, min_qty=min_q,
                            taker_pct=self.bp_taker_pct, maker_pct=self.bp_maker_pct,
                        )
                        self.bp_sym_to_base[msym] = sym_b
                    WAL["bp"]["keyOk"] = (ac_code == 200 and len(self.bp_spec) > 0)
                    log.info("Backpack client ready (specs=%d, taker=%.4f%%, maker=%.4f%%)", len(self.bp_spec), self.bp_taker_pct, self.bp_maker_pct)
                except Exception as be:
                    log.warning("Backpack init failed: %s", be)
                    WAL["bp"]["keyOk"] = False
            else:
                WAL["bp"]["keyOk"] = False

            if ONDO_KEY_ID and ONDO_API_SECRET:
                try:
                    async with self.session().get(f"{ONDO_REST}/v1/markets", headers={"User-Agent": "anth-bot/1.0"}) as r_on:
                        mkts_on = await r_on.json() if r_on.status == 200 else {}
                    plist_on = (((mkts_on or {}).get("result") or {}).get("perps") or {}).get("tradingPairs") or []
                    on_name_to_sym = {m["ondo"]: m["sym"] for m in SYMBOLS if m.get("ondo")}
                    for mk in plist_on:
                        msym = str(mk.get("market") or "")
                        sym_o = on_name_to_sym.get(msym)
                        if not sym_o or mk.get("disabled") or str(mk.get("tradingState") or "").upper() != "TRADING":
                            continue
                        tick_s = str(mk.get("quoteIncrement") or "0.01")
                        step_s = str(mk.get("baseIncrement") or "0.01")
                        sz_dec = len(step_s.split(".")[1].rstrip("0")) if "." in step_s else 0
                        tf_o = (finite(mk.get("takerFee")) or 0.0005) * 100.0
                        mf_o = (finite(mk.get("makerFee")) or 0.0002) * 100.0
                        max_lv = int(finite(mk.get("maxLeverage")) or 10)
                        self.ondo_spec[sym_o] = dict(
                            market=msym, tick=tick_s, step=step_s, sz_dec=sz_dec,
                            min_qty=float(step_s), taker_pct=tf_o, maker_pct=mf_o, max_lev=max_lv,
                        )
                        self.ondo_mkt_to_base[msym] = sym_o
                        self.ondo_taker_pct, self.ondo_maker_pct = tf_o, mf_o
                    bc_o, bres_o = await self._ondo_req("GET", "/v1/perps/balance")
                    WAL["ondo"]["keyOk"] = (bc_o == 200 and isinstance(bres_o, dict) and bres_o.get("success") is True and len(self.ondo_spec) > 0)
                    log.info("Ondo Perps client ready (specs=%d, taker=%.4f%%, maker=%.4f%%)", len(self.ondo_spec), self.ondo_taker_pct, self.ondo_maker_pct)
                except Exception as oe:
                    log.warning("Ondo Perps init failed: %s", oe)
                    WAL["ondo"]["keyOk"] = False
            else:
                WAL["ondo"]["keyOk"] = False

            await self.reconcile_startup()
            self.ready = True
            S.note("sys", f"多标的 v8.3 六所高速引擎就绪（{len(enabled_set())}/{len(SYM_ORDER)} 币 | Arcus+Lighter+Aster+EdgeX+Backpack+Ondo）")
        except Exception as e:
            self.ready = False
            self.err = str(e)
            S.note("err", f"客户端初始化失败: {e}")

    def actual_leverage(self, sym: str, vid: str) -> int:
        return int(self._lev_actual.get((sym, vid), active_leverage()))

    async def ensure_leverage(self, sym: str, vid: str, quiet: bool = False) -> bool:
        if vid == "arcus" or DRY_RUN:
            return True
        lev = active_leverage()
        key = (sym, vid)
        if self._lev_cache.get(key) == lev:
            return True
        tiers = []
        for lv_cand in (lev, 5, 3, 2):
            if lv_cand <= lev and lv_cand not in tiers:
                tiers.append(lv_cand)
        try:
            if vid in ("xyz", "io"):
                coin = SYM_MAP[sym][vid]
                max_lv = (self.hl_spec.get(coin) or {}).get("max_lev", 10)
                last_r = None
                for lv_try in [x for x in tiers if x <= max_lv] or [min(lev, max_lv)]:
                    r = await asyncio.to_thread(self.hl.update_leverage, lv_try, coin, False)
                    last_r = r
                    if isinstance(r, dict) and r.get("status") == "ok":
                        self._lev_cache[key] = lev
                        self._lev_actual[key] = int(lv_try)
                        if not quiet:
                            S.note("sys", f"HL {coin} 杠杆已设 {lv_try}x 逐仓" + (f" (原目标{lev}x降档)" if lv_try < lev else ""))
                        return True
                if not quiet:
                    S.note("err", f"HL {coin} 杠杆失败: {str(last_r)[:160]}")
                return False
            if vid == "lt":
                mid = SYM_MAP[sym]["lt_id"]
                last_err = None
                for lv_try in tiers:
                    _, resp, err = await self.lt.update_leverage(mid, self.lt.CROSS_MARGIN_MODE, lv_try)
                    last_err = err
                    if not err and (resp is None or getattr(resp, "code", 200) == 200):
                        self._lev_cache[key] = lev
                        self._lev_actual[key] = int(lv_try)
                        if not quiet:
                            S.note("sys", f"Lighter {sym}(#{mid}) 杠杆已设 {lv_try}x 全仓" + (f" (原目标{lev}x降档)" if lv_try < lev else ""))
                        return True
                if not quiet:
                    S.note("err", f"Lighter {sym}(#{mid}) 杠杆失败: {last_err}")
                return False
            if vid == "aster":
                asym = SYM_MAP[sym]["aster"]
                last_st, last_resp = 0, None
                for lv_try in tiers:
                    st_c, resp = await self._aster_req("POST", "/fapi/v3/leverage", {"symbol": asym, "leverage": str(lv_try)})
                    last_st, last_resp = st_c, resp
                    if st_c == 200:
                        self._lev_cache[key] = lev
                        self._lev_actual[key] = int(lv_try)
                        if not quiet:
                            S.note("sys", f"Aster {asym} 杠杆已设 {lv_try}x" + (f" (原目标{lev}x降档)" if lv_try < lev else ""))
                        return True
                if not quiet:
                    S.note("err", f"Aster {asym} 杠杆失败({last_st}): {str(last_resp)[:160]}")
                return False
            if vid == "ondo":
                sp = self.ondo_spec.get(sym)
                if not sp:
                    return False
                max_lv = int(sp.get("max_lev", 10))
                last_st, last_resp = 0, None
                for lv_try in [x for x in tiers if x <= max_lv] or [min(lev, max_lv)]:
                    st_c, resp = await self._ondo_req("POST", "/v1/perps/leverage", {"market": sp["market"], "leverage": str(lv_try)})
                    last_st, last_resp = st_c, resp
                    if st_c == 200 and isinstance(resp, dict) and resp.get("success"):
                        self._lev_cache[key] = lev
                        self._lev_actual[key] = int(lv_try)
                        if not quiet:
                            S.note("sys", f"Ondo {sp['market']} 杠杆已设 {lv_try}x" + (f" (原目标{lev}x降档)" if lv_try < lev else ""))
                        return True
                if not quiet:
                    S.note("err", f"Ondo {sp['market']} 杠杆失败({last_st}): {str(last_resp)[:160]}")
                return False
        except Exception as e:
            if not quiet:
                S.note("err", f"{sym}/{vid} 杠杆异常: {e}")
            return False
        return True

    async def warm_all_leverages(self):
        """Background pre-warming so first live signal fires in 0ms without leverage setup RTT."""
        if DRY_RUN:
            return
        await asyncio.sleep(2.5)
        cnt = 0
        for sym in SYM_ORDER:
            if sym not in enabled_set():
                continue
            for vid in sym_trade_venues(sym):
                if vid == "arcus":
                    continue
                if self._lev_cache.get((sym, vid)) != active_leverage():
                    ok = await self.ensure_leverage(sym, vid, quiet=True)
                    if ok:
                        cnt += 1
                    await asyncio.sleep(0.35)
        if cnt:
            S.note("sys", f"后台杠杆预热完成：已缓存 {cnt} 个合约通道 ({active_leverage()}x)")

    def calc_qty(self, sym: str, va: str, vb: str, notional: float, mid_px: float):
        decs = [3]
        mins = [10.0 / max(mid_px, 1e-6)]
        for vid in (va, vb):
            if vid == "arcus":
                sp = self.arc_spec.get(sym) or {}
                mins.append(float(sp.get("min_qty", 0.01)))
            elif vid in ("xyz", "io"):
                coin = SYM_MAP[sym][vid]
                sp = self.hl_spec.get(coin) or {}
                decs.append(int(sp.get("sz_dec", 3)))
                mins.append(10.5 / max(mid_px, 1e-6))
            elif vid == "lt":
                sp = self.lt_spec.get(sym) or {}
                decs.append(int(sp.get("sz_dec", 3)))
                mins.append(float(sp.get("min_base", 0.01)))
                mins.append(float(sp.get("min_quote", 10.0)) / max(mid_px, 1e-6))
            elif vid == "aster":
                sp = self.aster_spec.get(sym) or {}
                decs.append(int(sp.get("sz_dec", 2)))
                mins.append(float(sp.get("min_qty", 0.01)))
                mins.append(float(sp.get("min_notional", 5.0)) / max(mid_px, 1e-6))
            elif vid == "edgex":
                sp = self.edgex_spec.get(sym) or {}
                decs.append(int(sp.get("sz_dec", 2)))
                mins.append(float(sp.get("min_qty", 0.01)))
                mins.append(10.0 / max(mid_px, 1e-6))
            elif vid == "bp":
                sp = self.bp_spec.get(sym) or {}
                decs.append(int(sp.get("sz_dec", 2)))
                mins.append(float(sp.get("min_qty", 0.01)))
                mins.append(5.0 / max(mid_px, 1e-6))
            elif vid == "ondo":
                sp = self.ondo_spec.get(sym) or {}
                decs.append(int(sp.get("sz_dec", 2)))
                mins.append(float(sp.get("min_qty", 0.01)))
                mins.append(10.0 / max(mid_px, 1e-6))
        q_dec = min(max(0, min(decs)), 4)
        step = 10.0 ** (-q_dec)
        qty = math.floor((notional / mid_px) / step) * step
        qty = round(qty, q_dec)
        min_q = max(mins)
        return qty, min_q, q_dec

    async def refresh_one_book(self, sym: str, vid: str):
        s = self.session()
        try:
            if vid == "arcus":
                asym = SYM_MAP[sym]["arcus"]
                async with s.get(f"{ARCUS_REST}/v1/l2OrderBook/{asym}") as r:
                    if r.status == 200:
                        d = await r.json()
                        bl = [(float(p), float(q)) for p, q in (d.get("bids") or [])[:12] if float(q) > 0]
                        al = [(float(p), float(q)) for p, q in (d.get("asks") or [])[:12] if float(q) > 0]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["arcus"] = dict(bids=bl, asks=al, t=now_ms())
            elif vid in ("xyz", "io"):
                coin = SYM_MAP[sym][vid]
                async with s.post(HL_INFO, json={"type": "l2Book", "coin": coin}) as r:
                    if r.status == 200:
                        d = await r.json()
                        b, a = d["levels"]
                        bl = [(float(x["px"]), float(x["sz"])) for x in b[:12]]
                        al = [(float(x["px"]), float(x["sz"])) for x in a[:12]]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym][vid] = dict(bids=bl, asks=al, t=now_ms())
            elif vid == "lt":
                mid = SYM_MAP[sym]["lt_id"]
                async with s.get(f"{LT_API}/orderBookOrders", params={"market_id": mid, "limit": 15}) as r:
                    if r.status == 200:
                        d = await r.json()
                        bl = {str(x["price"]): float(x.get("remaining_base_amount") or x.get("size") or 0) for x in (d.get("bids") or [])}
                        al = {str(x["price"]): float(x.get("remaining_base_amount") or x.get("size") or 0) for x in (d.get("asks") or [])}
                        bl = {k: v for k, v in bl.items() if v > 0}
                        al = {k: v for k, v in al.items() if v > 0}
                        if bl and al and max(map(float, bl)) < min(map(float, al)):
                            B.lt_b[sym], B.lt_a[sym], B.lt_t[sym] = bl, al, now_ms()
            elif vid == "aster":
                asym = SYM_MAP[sym]["aster"]
                async with s.get(f"{ASTER_REST}/fapi/v1/depth", params={"symbol": asym, "limit": 10}) as r:
                    if r.status == 200:
                        d = await r.json()
                        bl = sorted(((float(p), float(q)) for p, q in (d.get("bids") or [])[:12] if float(q) > 0), key=lambda x: x[0], reverse=True)
                        al = sorted(((float(p), float(q)) for p, q in (d.get("asks") or [])[:12] if float(q) > 0), key=lambda x: x[0])
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["aster"] = dict(bids=bl, asks=al, t=now_ms())
            elif vid == "edgex" and self.edgex is not None:
                sp = self.edgex_spec.get(sym)
                if sp:
                    from edgex_sdk.quote.client import GetOrderBookDepthParams
                    d = await self.edgex.quote.get_order_book_depth(GetOrderBookDepthParams(contract_id=sp["contract_id"], limit=15))
                    rows = (d or {}).get("data") or []
                    bk = rows[0] if isinstance(rows, list) and rows else (rows if isinstance(rows, dict) else {})
                    bl = sorted(((float(x["price"]), float(x["size"])) for x in (bk.get("bids") or [])[:12] if float(x.get("size") or 0) > 0), key=lambda x: x[0], reverse=True)
                    al = sorted(((float(x["price"]), float(x["size"])) for x in (bk.get("asks") or [])[:12] if float(x.get("size") or 0) > 0), key=lambda x: x[0])
                    if bl and al and bl[0][0] <= al[0][0]:
                        B.books[sym]["edgex"] = dict(bids=bl, asks=al, t=now_ms())
                        B.ws_conn["edgex"] = True
                        B.ws_msg_t["edgex"] = now_ms()
            elif vid == "bp" and sym in self.bp_spec:
                sp = self.bp_spec[sym]
                async with s.get(f"{BP_REST}/api/v1/depth", params={"symbol": sp["symbol"], "limit": 20}) as r:
                    if r.status == 200:
                        d = await r.json()
                        bl = sorted(((float(p), float(q)) for p, q in (d.get("bids") or []) if float(q) > 0), key=lambda x: x[0], reverse=True)[:12]
                        al = sorted(((float(p), float(q)) for p, q in (d.get("asks") or []) if float(q) > 0), key=lambda x: x[0])[:12]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["bp"] = dict(bids=bl, asks=al, t=now_ms())
                            B.ws_conn["bp"] = True
                            B.ws_msg_t["bp"] = now_ms()
            elif vid == "ondo" and sym in self.ondo_spec:
                sp = self.ondo_spec[sym]
                async with s.get(f"{ONDO_REST}/v1/perps/depth", params={"market": sp["market"], "depth": 12}, headers={"User-Agent": "anth-bot/1.0"}) as r:
                    if r.status == 200:
                        d = (await r.json()).get("result") or {}
                        bl = sorted(((float(p), float(q)) for p, q in (d.get("bids") or []) if float(q) > 0), key=lambda x: x[0], reverse=True)[:12]
                        al = sorted(((float(p), float(q)) for p, q in (d.get("asks") or []) if float(q) > 0), key=lambda x: x[0])[:12]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["ondo"] = dict(bids=bl, asks=al, t=now_ms())
                            B.ws_conn["ondo"] = True
                            B.ws_msg_t["ondo"] = now_ms()
        except Exception as e:
            log.warning("refresh_one_book %s/%s: %s", sym, vid, e)

    async def refresh_pair_books(self, sym: str, va: str, vb: str):
        await asyncio.gather(self.refresh_one_book(sym, va), self.refresh_one_book(sym, vb))

    # -------- Account & Multi-Symbol Position Reads --------

    async def _read_wallet(self, wid, fetch):
        # REST reads from order confirmation and the balance poll can overlap. Serialize
        # publication per venue so an older response cannot overwrite a newer snapshot.
        async with self.account_locks[wid]:
            stamp = now_ms()
            try:
                eq, av, positions = await fetch()
                if wid in ACTIVE_WALLETS and (finite(eq) is None or finite(av) is None):
                    raise ValueError(f"{wid} 账户权益或可用余额无效")
                if not 0 <= now_ms() - stamp <= EQUITY_MAX_AGE_MS:
                    raise RuntimeError(f"{wid} 账户快照已过期")
            except (Exception, asyncio.CancelledError):
                WAL[wid]["t"] = 0
                raise
            WAL[wid].update(equity=eq, avail=av, pos=positions, t=stamp)
            return eq, av, positions

    async def read_arcus(self):
        return await self._read_wallet("arcus", self._fetch_arcus_account)

    async def _fetch_arcus_account(self):
        s = self.session()
        params = {"address": ARCUS_ADDR, "accountIndex": ARCUS_AI}
        async with s.get(f"{ARCUS_REST}/v1/account", params=params) as r:
            if r.status != 200:
                raise RuntimeError(f"Arcus 账户查询失败（{r.status}）")
            d = await r.json()
            eq = finite(d.get("equity", d.get("netQuoteBalance")))
            av = finite(d.get("freeCollateral", eq))
        async with s.get(f"{ARCUS_REST}/v1/positions", params=params) as r:
            if r.status != 200:
                raise RuntimeError(f"Arcus 持仓查询失败（{r.status}）")
            payload = await r.json()
        rows = payload.get("positions")
        if not isinstance(rows, (dict, list)):
            raise ValueError("Arcus 持仓列表缺失")
        pos_map = {}
        for row in (rows.values() if isinstance(rows, dict) else rows):
            if not isinstance(row, dict) or (row.get("marketId") is None and not row.get("market")):
                raise ValueError("Arcus 持仓记录无效")
            mid = int(row["marketId"]) if row.get("marketId") is not None else -1
            sym = ARCUS_ID_TO_BASE.get(mid) or ARCUS_SYM_TO_BASE.get(row.get("market"))
            if not sym:
                continue
            sz = finite(row.get("size", row.get("quantity")))
            if sz is None:
                raise ValueError(f"Arcus {sym} 持仓量无效")
            if str(row.get("side", "")).upper() == "SHORT" and sz > 0:
                sz = -sz
            if sz:
                if sym in pos_map:
                    raise ValueError(f"Arcus {sym} 存在多条非零仓位")
                pos_map[sym] = dict(qty=sz, entry=finite(row.get("entryPrice")), liq=finite(row.get("liquidationPrice")))
        return eq, av, pos_map

    async def read_hl(self):
        return await self._read_wallet("hl", self._fetch_hl_account)

    async def _fetch_hl_account(self):
        s = self.session()
        spot_r, xyz_r, io_r = await asyncio.gather(
            s.post(HL_INFO, json={"type": "spotClearinghouseState", "user": HL_ADDR}),
            s.post(HL_INFO, json={"type": "clearinghouseState", "user": HL_ADDR, "dex": "xyz"}),
            s.post(HL_INFO, json={"type": "clearinghouseState", "user": HL_ADDR, "dex": "io"}),
        )
        if any(r.status != 200 for r in (spot_r, xyz_r, io_r)):
            for response in (spot_r, xyz_r, io_r):
                response.release()
            raise RuntimeError("HL 账户查询失败")
        spot = await spot_r.json()
        ch_xyz = await xyz_r.json()
        ch_io = await io_r.json()

        usdc_total = usdc_avail = None
        for b in (spot.get("balances") or []):
            if b.get("coin") == "USDC":
                usdc_total = finite(b.get("total"))
                hold = finite(b.get("hold")) or 0.0
                usdc_avail = max(0.0, usdc_total - hold) if usdc_total is not None else None
        for pair in (spot.get("tokenToAvailableAfterMaintenance") or []):
            if isinstance(pair, list) and len(pair) == 2 and pair[0] == 0:
                av2 = finite(pair[1])
                if av2 is not None:
                    usdc_avail = av2

        pos_map = {}
        total_upnl = 0.0
        for ch in (ch_xyz, ch_io):
            if not isinstance(ch.get("assetPositions"), list):
                raise ValueError("HL 持仓列表缺失")
            for row in ch["assetPositions"]:
                p = row.get("position") or {}
                upnl = finite(p.get("unrealizedPnl")) or 0.0
                total_upnl += upnl
                coin = p.get("coin", "")
                if coin in HL_COIN_TO_TARGET:
                    sym, vid = HL_COIN_TO_TARGET[coin]
                    qty = finite(p.get("szi"))
                    if qty is None:
                        raise ValueError(f"HL {sym} 持仓量无效")
                    if qty:
                        pos_map[(sym, vid)] = dict(
                            qty=qty,
                            entry=finite(p.get("entryPx")),
                            liq=finite(p.get("liquidationPx")),
                        )
        eq = (usdc_total + total_upnl) if usdc_total is not None else None
        return eq, usdc_avail, pos_map

    async def read_lt(self):
        return await self._read_wallet("lt", self._fetch_lt_account)

    async def _fetch_lt_account(self):
        s = self.session()
        async with s.get(f"{LT_API}/account", params={"by": "index", "value": str(LT_ACCT)}) as r:
            if r.status != 200:
                raise RuntimeError(f"Lighter 账户查询失败（{r.status}）")
            d = await r.json()
        accts = d.get("accounts") or []
        if not accts:
            raise RuntimeError("Lighter account empty")
        a = accts[0]
        coll = finite(a.get("collateral"))
        avail = finite(a.get("available_balance", coll))
        pos_map = {}
        total_upnl = 0.0
        if not isinstance(a.get("positions"), list):
            raise ValueError("Lighter 持仓列表缺失")
        for p in a["positions"]:
            if not isinstance(p, dict) or p.get("market_id") is None:
                raise ValueError("Lighter 持仓记录无效")
            total_upnl += finite(p.get("unrealized_pnl")) or 0.0
            mid = int(p.get("market_id", -1))
            sym = LT_ID_TO_BASE.get(mid)
            if sym:
                raw_sz = finite(p.get("position"))
                sign = finite(p.get("sign"))
                if raw_sz is None or (raw_sz != 0 and sign not in (-1, 1)):
                    raise ValueError(f"Lighter {sym} 持仓量或方向无效")
                if raw_sz == 0:
                    continue
                qty = raw_sz * (1 if sign >= 0 else -1)
                if qty:
                    if sym in pos_map:
                        raise ValueError(f"Lighter {sym} 存在多条非零仓位")
                    pos_map[sym] = dict(
                        qty=qty,
                        entry=finite(p.get("avg_entry_price")),
                        liq=finite(p.get("liquidation_price")),
                    )
        eq = (coll + total_upnl) if coll is not None else None
        return eq, avail, pos_map

    def _aster_nonce(self) -> str:
        now_s = int(time.time())
        if now_s == self._aster_last_s:
            self._aster_nonce_i += 1
        else:
            self._aster_last_s = now_s
            self._aster_nonce_i = 0
        return str(now_s * 1_000_000 + self._aster_nonce_i)

    def _aster_sign(self, params: dict) -> str:
        from eth_account import Account
        try:
            from eth_account.messages import encode_typed_data as _enc_td
            use_new = True
        except ImportError:
            from eth_account.messages import encode_structured_data as _enc_td
            use_new = False
        d = {k: str(v) for k, v in (params or {}).items() if v is not None}
        d["signer"] = self.aster_signer
        d["nonce"] = self._aster_nonce()
        qs = urllib.parse.urlencode(d)
        td = {
            "types": {
                "EIP712Domain": [
                    {"name": "name", "type": "string"},
                    {"name": "version", "type": "string"},
                    {"name": "chainId", "type": "uint256"},
                    {"name": "verifyingContract", "type": "address"},
                ],
                "Message": [{"name": "msg", "type": "string"}],
            },
            "primaryType": "Message",
            "domain": {
                "name": "AsterSignTransaction",
                "version": "1",
                "chainId": 1666,
                "verifyingContract": "0x0000000000000000000000000000000000000000",
            },
            "message": {"msg": qs},
        }
        msg = _enc_td(full_message=td) if use_new else _enc_td(td)
        sig = Account.sign_message(msg, private_key=ASTER_PRIV).signature.hex()
        if not sig.startswith("0x"):
            sig = "0x" + sig
        return qs + "&signature=" + sig

    async def _aster_req(self, method: str, path: str, params: dict | None = None):
        s = self.session()
        qs = self._aster_sign(params or {})
        url = f"{ASTER_REST}{path}?{qs}"
        hdrs = {"Content-Type": "application/x-www-form-urlencoded", "User-Agent": "PythonApp/1.0"}
        async with s.request(method.upper(), url, headers=hdrs) as r:
            txt = await r.text()
            try:
                return r.status, json.loads(txt)
            except Exception:
                return r.status, txt[:220]

    async def read_aster(self):
        return await self._read_wallet("aster", self._fetch_aster_account)

    async def _fetch_aster_account(self):
        st_c, d = await self._aster_req("GET", "/fapi/v3/account", {})
        if st_c != 200 or not isinstance(d, dict):
            raise RuntimeError(f"Aster account err({st_c}): {str(d)[:160]}")
        eq = finite(d.get("totalMarginBalance", d.get("totalWalletBalance")))
        av = finite(d.get("availableBalance", eq))
        pos_map = {}
        if not isinstance(d.get("positions"), list):
            raise ValueError("Aster 持仓列表缺失")
        for row in d["positions"]:
            if not isinstance(row, dict) or not row.get("symbol"):
                raise ValueError("Aster 持仓记录无效")
            asym = (row.get("symbol") or "").upper()
            sym = ASTER_SYM_TO_BASE.get(asym)
            if not sym:
                continue
            sz = finite(row.get("positionAmt"))
            if sz is None:
                raise ValueError(f"Aster {sym} 持仓量无效")
            if sz == 0:
                continue
            ent = finite(row.get("entryPrice"))
            liq = finite(row.get("liquidationPrice"))
            if sym in pos_map:
                raise ValueError(f"Aster {sym} 存在多条非零仓位，需逐侧核实")
            pos_map[sym] = dict(qty=sz, entry=ent, liq=liq)
        return eq, av, pos_map

    async def read_edgex(self):
        return await self._read_wallet("edgex", self._fetch_edgex_account)

    async def _fetch_edgex_account(self):
        if self.edgex is None:
            return None, None, {}
        res_a, res_p = await asyncio.gather(
            self.edgex.account.get_account_asset(),
            self.edgex.account.get_account_positions(),
        )
        if not isinstance(res_a, dict) or res_a.get("code") != "SUCCESS":
            raise RuntimeError(f"EdgeX asset read failed: {str(res_a)[:120]}")
        da = res_a.get("data") or {}
        eq = av = None
        for c in (da.get("collateralAssetModelList") or da.get("collateralList") or []):
            if str(c.get("coinId") or "") in ("1000", "USDC", "") or eq is None:
                eq_c = finite(c.get("totalEquity"))
                av_c = finite(c.get("availableAmount") or c.get("availableBalance"))
                if eq_c is not None:
                    eq = eq_c
                if av_c is not None:
                    av = av_c
        if eq is None:
            eq = finite((da.get("account") or {}).get("totalEquity") or da.get("totalEquity"))
        if av is None:
            av = finite((da.get("account") or {}).get("availableBalance") or da.get("availableBalance")) or eq
        pos_map = {}
        plist = ((res_p or {}).get("data") or {}).get("positionList") or []
        for row in plist:
            cid = str(row.get("contractId") or "")
            sym = self.edgex_cid_to_sym.get(cid)
            if not sym:
                continue
            sz = finite(row.get("openSize") or row.get("size") or row.get("positionSize")) or 0.0
            if abs(sz) < 1e-9:
                continue
            side_s = str(row.get("side") or "").upper()
            if side_s == "SHORT" and sz > 0:
                sz = -sz
            ent = finite(row.get("avgEntryPrice") or row.get("openValue"))
            if ent and row.get("avgEntryPrice") is None and abs(sz) > 0:
                ent = abs(ent / sz)
            pos_map[sym] = dict(qty=sz, entry=ent, liq=finite(row.get("liquidatePrice")))
        return eq, av, pos_map

    async def _bp_req(self, method: str, path: str, instruction: str, params: dict | None = None):
        if self.bp_priv is None or not BP_API_KEY:
            return 0, {"error": "Backpack未配置"}
        import base64 as _b64
        ts = now_ms()
        win = 5000
        clean = {}
        for k, v in (params or {}).items():
            if v is None:
                continue
            if isinstance(v, bool):
                clean[k] = "true" if v else "false"
            else:
                clean[k] = str(v)
        qs = "&".join(f"{k}={clean[k]}" for k in sorted(clean))
        msg = f"instruction={instruction}" + (f"&{qs}" if qs else "") + f"&timestamp={ts}&window={win}"
        sig = _b64.b64encode(self.bp_priv.sign(msg.encode())).decode()
        hdrs = {
            "X-API-Key": BP_API_KEY,
            "X-Signature": sig,
            "X-Timestamp": str(ts),
            "X-Window": str(win),
            "Content-Type": "application/json",
        }
        url = f"{BP_REST}{path}"
        s = self.session()
        if method == "GET":
            if qs:
                url = f"{url}?{qs}"
            async with s.get(url, headers=hdrs) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}
        elif method == "POST":
            body = {k: v for k, v in (params or {}).items() if v is not None}
            async with s.post(url, headers=hdrs, json=body) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}
        else:
            body = {k: v for k, v in (params or {}).items() if v is not None}
            async with s.delete(url, headers=hdrs, json=body) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}

    async def read_bp(self):
        return await self._read_wallet("bp", self._fetch_bp_account)

    async def _fetch_bp_account(self):
        if self.bp_priv is None:
            return None, None, {}
        (c_col, col), (c_pos, plist) = await asyncio.gather(
            self._bp_req("GET", "/api/v1/capital/collateral", "collateralQuery"),
            self._bp_req("GET", "/api/v1/position", "positionQuery"),
        )
        if c_col != 200 or not isinstance(col, dict):
            raise RuntimeError(f"Backpack collateral read failed ({c_col}): {str(col)[:120]}")
        eq = finite(col.get("netEquity"))
        if eq is None:
            av_tot = finite(col.get("assetsValue")) or 0.0
            br_tot = finite(col.get("borrowLiability")) or 0.0
            upnl = finite(col.get("pnlUnrealized")) or 0.0
            eq = av_tot - br_tot + upnl
        av = finite(col.get("netEquityAvailable"))
        if av is None:
            av = eq
        pos_map = {}
        for row in (plist if (c_pos == 200 and isinstance(plist, list)) else []):
            msym = str(row.get("symbol") or "")
            sym = self.bp_sym_to_base.get(msym)
            if not sym:
                continue
            sz = finite(row.get("netQuantity")) or 0.0
            if abs(sz) < 1e-9:
                continue
            pos_map[sym] = dict(
                qty=sz,
                entry=finite(row.get("entryPrice")),
                liq=finite(row.get("estLiquidationPrice")),
            )
        return eq, av, pos_map

    async def _ondo_req(self, method: str, path: str, body: dict | None = None):
        if not ONDO_KEY_ID or not ONDO_API_SECRET:
            return 0, {"error": "Ondo未配置"}
        ts = str(now_ms())
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        sig = hmac.new(ONDO_API_SECRET.encode(), (ts + method.upper() + path + body_str).encode(), hashlib.sha256).hexdigest()
        hdrs = {
            "ONDO-KEY-ID": ONDO_KEY_ID,
            "ONDO-TIMESTAMP": ts,
            "ONDO-SIGN": sig,
            "Content-Type": "application/json",
            "User-Agent": "anth-bot/1.0",
        }
        url = f"{ONDO_REST}{path}"
        s = self.session()
        if method.upper() == "GET":
            async with s.get(url, headers=hdrs) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}
        elif method.upper() == "POST":
            async with s.post(url, headers=hdrs, data=body_str) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}
        else:
            async with s.delete(url, headers=hdrs, data=body_str) as r:
                txt = await r.text()
                try:
                    return r.status, json.loads(txt)
                except Exception:
                    return r.status, {"raw": txt[:300]}

    async def read_ondo(self):
        return await self._read_wallet("ondo", self._fetch_ondo_account)

    async def _fetch_ondo_account(self):
        if not ONDO_KEY_ID or not ONDO_API_SECRET:
            return None, None, {}
        (c_bal, bal_resp), (c_pos, pos_resp) = await asyncio.gather(
            self._ondo_req("GET", "/v1/perps/balance"),
            self._ondo_req("GET", "/v1/perps/positions"),
        )
        if c_bal != 200 or not isinstance(bal_resp, dict) or not bal_resp.get("success"):
            raise RuntimeError(f"Ondo balance read failed ({c_bal}): {str(bal_resp)[:120]}")
        br = bal_resp.get("result") or {}
        eq = finite(br.get("marginBalance"))
        if eq is None:
            eq = finite(br.get("walletBalance"))
        av = finite(br.get("availableMargin"))
        if av is None:
            av = eq
        pos_map = {}
        plist = (pos_resp.get("result") or []) if (c_pos == 200 and isinstance(pos_resp, dict) and pos_resp.get("success")) else []
        for row in plist:
            msym = str(row.get("market") or "")
            sym = self.ondo_mkt_to_base.get(msym)
            if not sym:
                continue
            direction = str(row.get("direction") or "").lower()
            if direction == "neutral":
                continue
            sz = finite(row.get("netQuantity")) or 0.0
            if abs(sz) < 1e-9:
                continue
            if direction == "short" and sz > 0:
                sz = -sz
            pos_map[sym] = dict(
                qty=sz,
                entry=finite(row.get("averageEntryPrice")),
                liq=finite(row.get("liquidationPrice")),
            )
        return eq, av, pos_map

    async def read_all_accounts(self):
        return await asyncio.gather(
            self.read_arcus(), self.read_hl(), self.read_lt(), self.read_aster(), self.read_edgex(), self.read_bp(), self.read_ondo(), return_exceptions=True
        )

    async def read_pos_pair(self, sym: str, va: str, vb: str):
        wallets = {venue_wallet(va), venue_wallet(vb)}
        tasks = []
        if "arcus" in wallets:
            tasks.append(self.read_arcus())
        if "hl" in wallets:
            tasks.append(self.read_hl())
        if "lt" in wallets:
            tasks.append(self.read_lt())
        if "aster" in wallets:
            tasks.append(self.read_aster())
        if "edgex" in wallets:
            tasks.append(self.read_edgex())
        if "bp" in wallets:
            tasks.append(self.read_bp())
        if "ondo" in wallets:
            tasks.append(self.read_ondo())
        await asyncio.gather(*tasks)
        if not all(wallet_snapshot_fresh(w) for w in wallets):
            raise RuntimeError("交易所持仓快照不可用")
        return cached_pos(sym, va), cached_pos(sym, vb)

    # -------- Order Execution (IOC, WS-first on Arcus) --------

    async def _arcus_send_ws_or_rest(self, body: dict, sig: str, ts: int, req_type: str = "placeOrder", rest_path: str = "/v1/placeOrder"):
        global ARCUS_RPC_SEQ
        ws = self.arcus_ws
        if ws is not None and not ws.closed:
            ARCUS_RPC_SEQ += 1
            req_id = ARCUS_RPC_SEQ
            fut = asyncio.get_running_loop().create_future()
            ARCUS_RPC_FUTS[req_id] = fut
            ws_sent = False
            try:
                await ws.send_json({
                    "type": "post",
                    "id": req_id,
                    "request": {
                        "type": req_type,
                        "payload": body,
                        "apiKey": self.arcus_pub,
                        "timestamp": str(ts),
                        "signature": sig,
                    },
                })
                ws_sent = True
                msg = await asyncio.wait_for(fut, timeout=2.5)
                st_code = int(msg.get("status") or 200)
                if st_code in (200, 202) and isinstance(msg.get("result"), dict):
                    return True, msg["result"], "WS"
                err_detail = msg.get("error") or msg.get("result") or msg
                return False, str(err_detail)[:220], "WS"
            except Exception as e:
                if ws_sent:
                    log.warning("Arcus WS %s sent but wait failed (skip REST replay): %s", req_type, e)
                    return False, f"WS timeout/err: {e}", "WS"
                log.warning("Arcus WS %s send failed before transmit, fallback REST: %s", req_type, e)
            finally:
                ARCUS_RPC_FUTS.pop(req_id, None)

        s = self.session()
        async with s.post(
            f"{ARCUS_REST}{rest_path}",
            headers={"Content-Type": "application/json", "X-API-Key": self.arcus_pub, "X-Timestamp": str(ts), "X-Signature": sig},
            json=body,
        ) as r:
            txt = await r.text()
            if r.status not in (200, 202):
                return False, txt[:200], "REST"
            try:
                return True, json.loads(txt), "REST"
            except Exception:
                return True, {"raw": txt[:120]}, "REST"

    async def cancel_arcus_order(self, sym: str, mid: int, oid: str) -> bool:
        if DRY_RUN or not oid:
            return True
        ts = time.time_ns()
        payload = (
            f'{{"ad":"{ARCUS_ADDR.lower()}","ai":{ARCUS_AI},"ct":{ts},'
            f'"id":"{oid}","m":{mid},"op":2,"v":1}}'
        )
        sig = self.arcus_ed.sign(payload.encode("utf-8")).hex()
        body = {
            "address": ARCUS_ADDR,
            "accountIndex": ARCUS_AI,
            "marketId": mid,
            "orderId": str(oid),
            "timestamp": ts,
        }
        ok, resp, via = await self._arcus_send_ws_or_rest(body, sig, ts, req_type="cancelOrder", rest_path="/v1/cancelOrder")
        if not ok and not any(k in str(resp).lower() for k in ("not found", "filled", "canceled", "closed")):
            S.note("err", f"[双轨制] Arcus {sym} ALO 撤单({via})异常: {resp}")
        return ok

    async def close_order_status(self, sym, vid, order):
        """Read one submitted order. A missing or failed query never confirms zero."""
        requested = finite(order.get("requestedQty"))
        if requested is None or requested <= 0:
            return None
        oid = str(order.get("oid") or "")
        try:
            if vid == "lt":
                client_id = order.get("clientOrderId")
                if not client_id:
                    return None
                token, err = self.lt.create_auth_token_with_expiry(api_key_index=LT_KEY_IDX)
                if err or not token:
                    return None
                result = await self.lt.order_api.account_orders(authorization=token,
                           client_order_indexes=str(client_id), account_index=LT_ACCT, _request_timeout=2.0)
                if result.code != 200:
                    return None
                for row in result.orders:
                    if (row.client_order_index != int(client_id) or row.market_index != self.lt_spec[sym]["id"]
                            or row.owner_account_index != LT_ACCT or row.is_ask == order["isBuy"]
                            or finite(row.initial_base_amount) != requested):
                        continue
                    filled, quote = finite(row.filled_base_amount), finite(row.filled_quote_amount)
                    average = quote / filled if quote and quote > 0 and filled and filled > 0 else None
                    terminal = row.status.startswith("canceled") or (row.status == "filled" and filled == requested)
                    return fill_receipt(requested, filled, average, terminal, oid=str(row.order_index),
                                        clientOrderId=client_id)
                return None
            if not oid:
                return None
            if vid == "aster":
                code, data = await self._aster_req("GET", "/fapi/v3/order",
                                {"symbol": self.aster_spec[sym]["symbol"], "orderId": oid})
                if (code != 200 or not isinstance(data, dict) or str(data.get("orderId")) != oid
                        or data.get("symbol") != self.aster_spec[sym]["symbol"]
                        or data.get("side") != ("BUY" if order["isBuy"] else "SELL")):
                    return None
                return aster_receipt(data, requested, oid)
            if vid != "arcus":
                return None
            slot = ARCUS_ORD_EVENTS.get(oid) or {}
            known = arcus_receipt(slot["raw"], requested, oid) if slot.get("raw") else None
            if known and known["terminal"] and (not known["filled"] or known["priceConfirmed"]):
                return known
            try:
                async with self.session().get(f"{ARCUS_REST}/v1/fills", params={
                        "address": ARCUS_ADDR, "accountIndex": ARCUS_AI, "limit": 8}) as response:
                    if response.status != 200:
                        return known
                    rows = (await response.json()).get("fills") or []
            except Exception:
                return known
            seen, sizes, amounts = set(), [], []
            for row in rows:
                if str(row.get("orderId") or "") != oid:
                    continue
                if row.get("marketId") is not None and str(row["marketId"]) != str(self.arc_spec[sym]["id"]):
                    continue
                fill_id = row.get("fillId") or row.get("tradeId") or row.get("id")
                if fill_id is not None and fill_id in seen:
                    continue
                seen.add(fill_id)
                qty, price = finite(row.get("size", row.get("quantity"))), finite(row.get("price"))
                if not qty or qty <= 0 or not price or price <= 0:
                    return known
                size = Decimal(str(qty))
                sizes.append(size)
                amounts.append(size * Decimal(str(price)))
            if not sizes:
                return known
            total = sum(sizes)
            # A recent page may omit earlier partial fills. Use its price only if
            # the sum covers the wire quantity or a confirmed cumulative quantity.
            target = known or order
            covered = total == Decimal(str(requested)) or (target.get("quantityConfirmed") and
                      total == Decimal(str(target["filled"])))
            if not covered:
                return known
            fills = fill_receipt(requested, float(total), float(sum(amounts) / total),
                                 total == Decimal(str(requested)) or bool(target.get("terminal")), oid=oid)
            return merge_order_receipt(known, fills)
        except Exception:
            # A failed history lookup carries no execution evidence.
            return None

    async def fetch_order_bill(self, sym, vid, order):
        """Fast direct exchange fill/commission lookup (<1s) for real PnL settlement."""
        oid = str(order.get("oid") or "")
        client_id = order.get("clientOrderId")
        try:
            if vid == "aster" and oid:
                sym_code = (self.aster_spec.get(sym) or {}).get("symbol")
                if not sym_code:
                    return None
                code, rows = await self._aster_req("GET", "/fapi/v3/userTrades", {"symbol": sym_code, "orderId": oid})
                if code != 200 or not isinstance(rows, list) or not rows:
                    return None
                tot_q = tot_not = tot_fee = tot_rpnl = 0.0
                for t in rows:
                    q = finite(t.get("qty")) or 0.0
                    px = finite(t.get("price")) or 0.0
                    if q > 0 and px > 0:
                        tot_q += q
                        tot_not += q * px
                    fee = finite(t.get("commission")) or 0.0
                    tot_fee += abs(fee)
                    rpnl = finite(t.get("realizedPnl")) or 0.0
                    tot_rpnl += rpnl
                if tot_q <= 0:
                    return None
                return dict(source="exchange_api", filled=tot_q, avgPx=tot_not / tot_q,
                            feeUsd=round(tot_fee, 8), realizedPnl=round(tot_rpnl, 8))
            if vid == "arcus" and oid:
                async with self.session().get(f"{ARCUS_REST}/v1/fills", params={
                        "address": ARCUS_ADDR, "accountIndex": ARCUS_AI, "limit": 30}) as resp:
                    if resp.status != 200:
                        return None
                    rows = (await resp.json()).get("fills") or []
                seen = set()
                tot_q = tot_not = tot_fee = 0.0
                for row in rows:
                    if str(row.get("orderId") or "") != oid:
                        continue
                    fid = row.get("fillId") or row.get("tradeId") or row.get("id")
                    if fid is not None and fid in seen:
                        continue
                    seen.add(fid)
                    q = finite(row.get("size", row.get("quantity"))) or 0.0
                    px = finite(row.get("price")) or 0.0
                    if q > 0 and px > 0:
                        tot_q += q
                        tot_not += q * px
                    fee = finite(row.get("fee", row.get("feeAmount", row.get("commission"))))
                    if fee is not None:
                        tot_fee += abs(fee)
                if tot_q <= 0:
                    return None
                return dict(source="exchange_api", filled=tot_q, avgPx=tot_not / tot_q,
                            feeUsd=round(tot_fee, 8))
            if vid == "lt" and client_id:
                token, err = self.lt.create_auth_token_with_expiry(api_key_index=LT_KEY_IDX)
                if err or not token:
                    return None
                result = await self.lt.order_api.account_orders(
                    authorization=token, client_order_indexes=str(client_id),
                    account_index=LT_ACCT, _request_timeout=2.0)
                if result.code != 200:
                    return None
                for row in result.orders:
                    if row.client_order_index != int(client_id) or row.owner_account_index != LT_ACCT:
                        continue
                    filled = finite(row.filled_base_amount) or 0.0
                    quote = finite(row.filled_quote_amount) or 0.0
                    if filled > 0 and quote > 0:
                        return dict(source="exchange_api", filled=filled, avgPx=quote / filled, feeUsd=0.0)
            if vid == "edgex" and oid and self.edgex is not None:
                from edgex_sdk.order.types import OrderFillTransactionParams
                res = await self.edgex.get_order_fill_transactions(OrderFillTransactionParams(filter_order_id_list=[oid]))
                rows = ((res or {}).get("data") or {}).get("dataList") or []
                tot_q = tot_not = tot_fee = 0.0
                for row in rows:
                    q = finite(row.get("fillSize")) or 0.0
                    px = finite(row.get("fillPrice")) or 0.0
                    if q > 0 and px > 0:
                        tot_q += q
                        tot_not += q * px
                    fee = finite(row.get("fillFee")) or 0.0
                    tot_fee += abs(fee)
                if tot_q > 0:
                    return dict(source="exchange_api", filled=tot_q, avgPx=tot_not / tot_q, feeUsd=round(tot_fee, 8))
            if vid == "bp" and oid and self.bp_priv is not None and sym in self.bp_spec:
                sp = self.bp_spec[sym]
                code, rows = await self._bp_req("GET", "/wapi/v1/history/fills", "fillHistoryQueryAll", {"orderId": str(oid), "symbol": sp["symbol"]})
                if code == 200 and isinstance(rows, list):
                    tot_q = tot_not = tot_fee = 0.0
                    for row in rows:
                        q = finite(row.get("quantity")) or 0.0
                        px = finite(row.get("price")) or 0.0
                        if q > 0 and px > 0:
                            tot_q += q
                            tot_not += q * px
                        tot_fee += abs(finite(row.get("fee")) or 0.0)
                    if tot_q > 0:
                        return dict(source="exchange_api", filled=tot_q, avgPx=tot_not / tot_q, feeUsd=round(tot_fee, 8))
            if vid == "ondo" and oid and ONDO_KEY_ID and ONDO_API_SECRET:
                code, resp = await self._ondo_req("GET", f"/v1/perps/orders/{oid}/fills")
                rows = (resp.get("result") or []) if (code == 200 and isinstance(resp, dict) and resp.get("success")) else []
                tot_q = tot_not = tot_fee = 0.0
                for row in rows:
                    q = finite(row.get("size")) or 0.0
                    px = finite(row.get("price")) or 0.0
                    if q > 0 and px > 0:
                        tot_q += q
                        tot_not += q * px
                    tot_fee += abs(finite(row.get("fee")) or 0.0) - abs(finite(row.get("feeRebate")) or 0.0)
                if tot_q > 0:
                    return dict(source="exchange_api", filled=tot_q, avgPx=tot_not / tot_q, feeUsd=round(max(0.0, tot_fee), 8))
        except Exception:
            return None
        return None

    async def fetch_pos_funding(self, sym: str, vid: str, start_ms: int, end_ms: int | None = None) -> float:
        """Read real settled funding payments (USD) for (sym, vid) since start_ms. Never raises."""
        try:
            if vid == "aster":
                asym = (self.aster_spec.get(sym) or {}).get("symbol")
                if not asym:
                    return 0.0
                params = {"symbol": asym, "incomeType": "FUNDING_FEE", "startTime": int(start_ms), "limit": 100}
                if end_ms:
                    params["endTime"] = int(end_ms)
                code, rows = await self._aster_req("GET", "/fapi/v3/income", params)
                if code == 200 and isinstance(rows, list):
                    return round(sum(finite(r.get("income")) or 0.0 for r in rows), 6)
            elif vid == "xyz" and HL_ADDR:
                coin = (SYM_MAP.get(sym) or {}).get("xyz")
                if not coin:
                    return 0.0
                payload = {"type": "userFunding", "user": HL_ADDR, "startTime": int(start_ms)}
                if end_ms:
                    payload["endTime"] = int(end_ms)
                async with self.session().post(HL_INFO, json=payload) as resp:
                    if resp.status == 200:
                        rows = await resp.json()
                        tot = 0.0
                        for r in (rows or []):
                            d = r.get("delta") or {}
                            if d.get("coin") == coin:
                                tot += finite(d.get("usdc")) or 0.0
                        return round(tot, 6)
            elif vid == "lt" and LT_ACCT:
                mid = (SYM_MAP.get(sym) or {}).get("lt_id")
                if mid is None:
                    return 0.0
                async with self.session().get(f"{LT_API}/positionFunding", params={"account_index": LT_ACCT, "market_id": mid, "limit": 50}) as resp:
                    if resp.status == 200:
                        rows = (await resp.json()).get("position_fundings") or []
                        tot = 0.0
                        for r in rows:
                            ts = int(r.get("timestamp") or 0)
                            if ts < 1e12:
                                ts *= 1000
                            if ts >= start_ms and (not end_ms or ts <= end_ms):
                                tot += finite(r.get("change")) or 0.0
                        return round(tot, 6)
            elif vid == "arcus" and ARCUS_ADDR:
                mid = (self.arc_spec.get(sym) or {}).get("id")
                async with self.session().get(f"{ARCUS_REST}/v1/fundingPayments", params={"address": ARCUS_ADDR, "accountIndex": ARCUS_AI, "limit": 50}) as resp:
                    if resp.status == 200:
                        rows = (await resp.json()).get("fundingPayments") or []
                        tot = 0.0
                        for r in rows:
                            if mid is not None and str(r.get("marketId")) != str(mid):
                                continue
                            ts = int(r.get("timestamp") or r.get("createdAt") or 0)
                            if ts < 1e12:
                                ts *= 1000
                            if ts >= start_ms and (not end_ms or ts <= end_ms):
                                tot += finite(r.get("payment", r.get("amount"))) or 0.0
                        return round(tot, 6)
            elif vid == "bp" and self.bp_priv is not None and sym in self.bp_spec:
                sp = self.bp_spec[sym]
                code, rows = await self._bp_req("GET", "/wapi/v1/history/funding", "fundingHistoryQueryAll", {"symbol": sp["symbol"], "limit": 100})
                if code == 200 and isinstance(rows, list):
                    tot = 0.0
                    for r in rows:
                        raw_t = r.get("intervalEndTimestamp") or r.get("timestamp")
                        ts = 0
                        if isinstance(raw_t, (int, float)):
                            ts = int(raw_t * 1000) if raw_t < 1e12 else int(raw_t)
                        elif isinstance(raw_t, str) and raw_t:
                            try:
                                ts = int(dt.datetime.fromisoformat(raw_t.replace("Z", "+00:00")).timestamp() * 1000)
                            except Exception:
                                ts = 0
                        if ts >= start_ms and (not end_ms or ts <= end_ms):
                            tot += finite(r.get("quantity")) or 0.0
                    return round(tot, 6)
            elif vid == "ondo" and ONDO_KEY_ID and ONDO_API_SECRET and sym in self.ondo_spec:
                sp = self.ondo_spec[sym]
                qs = f"market={sp['market']}&startTime={int(start_ms)}&limit=100"
                if end_ms:
                    qs += f"&endTime={int(end_ms)}"
                code, resp = await self._ondo_req("GET", f"/v1/perps/funding_fees?{qs}")
                rows = (resp.get("result") or []) if (code == 200 and isinstance(resp, dict) and resp.get("success")) else []
                return round(sum(finite(r.get("amount")) or 0.0 for r in rows), 6)
        except Exception:
            return 0.0
        return 0.0

    async def order_arcus_alo(self, sym: str, qty: float, is_buy: bool, leg2: str, dir_: str, va: str, vb: str, ob: float, pre_pos: float, entry_med: float = 0.0, ref_leg2: float | None = None, wait_sec_override: float | None = None, require_dual_track: bool = False, reduce_only: bool = False, target_px_override: float | None = None):
        """Post-Only (ALO) Passive Maker on Arcus: 0ms speed-bump bypass + 0% Maker fee.
        Supports both opening traps (`target_px_override`) and zero-fee `reduce_only` exits.
        Monitors WS orders push + event-driven BOOK_WAKE; cancels on hedge-leg/Aster jump."""
        t0 = time.perf_counter()
        sp = self.arc_spec.get(sym) or dict(id=SYM_MAP[sym]["arcus_id"], tick="0.01", step="0.0000001")
        mid = int(sp["id"])
        tick_f = float(sp["tick"])
        bid, ask, _ = B.top(sym, "arcus")
        if not (bid and ask):
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, terminal=True, via="ALO")
        # Rest strictly passive (buy <= bid, sell >= ask) so ALO never crosses
        if not reduce_only and (target_px_override is None or not math.isfinite(float(target_px_override)) or target_px_override <= 0):
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="挂单开仓缺少有效硬限价")
        if target_px_override is not None and target_px_override > 0:
            raw_px = min(bid, float(target_px_override)) if is_buy else max(ask, float(target_px_override))
        else:
            raw_px = bid if is_buy else ask
        if sp.get("outside_rth"):
            lo_b, hi_b = sp.get("lower_bound"), sp.get("upper_bound")
            if is_buy and hi_b and raw_px >= hi_b:
                raw_px = hi_b - tick_f
            elif (not is_buy) and lo_b and raw_px <= lo_b:
                raw_px = lo_b + tick_f
            if (lo_b and raw_px <= lo_b) or (hi_b and raw_px >= hi_b):
                return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, terminal=True, bound_blocked=True, via="ALO")

        px_str, px_ticks = quantize_dec(raw_px, sp["tick"], up=not is_buy)
        px_f = float(px_str)
        qty_str, qty_steps = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        side = "BUY" if is_buy else "SELL"
        tag = "[v5·0%平仓]" if reduce_only else ("[v5·0%埋伏]" if target_px_override else "[双轨制]")
        S.note("order", f"{tag} Arcus {sym} {'买' if is_buy else '卖'} {qty_str} ALO 挂单 {px_str} (0%费" + (", 只减仓)" if reduce_only else ")"))
        if DRY_RUN:
            return fill_receipt(sz, sz, px_f, True, via="ALO")

        good_til = int(time.time() * 1_000_000) + 40 * 86_400 * 1_000_000
        ts = time.time_ns()
        r_int = 1 if reduce_only else 0
        s_int = 0 if is_buy else 1
        # Arcus timeInForce enum: GTT=0, FOK=1, IOC=2, ALO=3
        payload = (
            f'{{"ad":"{ARCUS_ADDR.lower()}","ai":{ARCUS_AI},"ct":{ts},"g":{good_til * 1000},'
            f'"m":{mid},"op":1,"p":{px_ticks},"q":{qty_steps},'
            f'"r":{r_int},"s":{s_int},"t":3,"v":1}}'
        )
        sig = self.arcus_ed.sign(payload.encode("utf-8")).hex()
        body = {
            "address": ARCUS_ADDR,
            "accountIndex": ARCUS_AI,
            "marketId": mid,
            "orderSide": side,
            "orderType": "LIMIT",
            "quantity": qty_str,
            "price": px_str,
            "timeInForce": "ALO",
            "goodTilTime": str(good_til),
            "timestamp": ts,
        }
        if reduce_only:
            body["reduceOnly"] = True
        # Capture Aster leader reference price for 3rd-venue anti-sniper protection
        ast_b0, ast_a0, _ = B.top(sym, "aster")
        ref_leader = (ast_a0 if (not is_buy) else ast_b0) if (ast_b0 and ast_a0 and leg2 != "aster") else None
        ok_send, resp, via = await self._arcus_send_ws_or_rest(body, sig, ts)
        post_ms = (time.perf_counter() - t0) * 1000.0
        if not ok_send:
            rl = str(resp).lower()
            is_po_miss = any(k in rl for k in ("post", "alo", "cross", "match", "bound", "liquidity"))
            if is_po_miss:
                S.note("sys", f"[双轨制] Arcus {sym} ALO ({via}) 未挂入 ({post_ms:.0f}ms): {str(resp)[:140]}")
            else:
                S.note("err", f"[双轨制] Arcus {sym} ALO ({via}) 拒单: {resp}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=is_po_miss, raw=str(resp), reason=str(resp)[:120], uncertain=not is_po_miss, terminal=is_po_miss, quantityConfirmed=is_po_miss, via="ALO")

        oid = str(resp.get("orderId") or "")
        receipt = arcus_receipt(resp, sz, oid)
        order = dict(receipt, requestedQty=sz, isBuy=is_buy)
        if receipt["terminal"]:
            if receipt["filled"] and not receipt["priceConfirmed"] and oid:
                receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "arcus", order))
            S.rec_leg_ms("arcus", post_ms)
            return dict(receipt, via="ALO")
        if not oid:
            return dict(receipt, via="ALO")

        wait_sec = max(0.6, min(8.0, float(wait_sec_override if wait_sec_override is not None else S.cfg.get("makerWaitSec", 3.5))))
        deadline = time.perf_counter() + wait_sec
        slot = ARCUS_ORD_EVENTS.setdefault(oid, dict(ev=asyncio.Event(), fill_ev=asyncio.Event(), data={}))
        fill_ev = slot.setdefault("fill_ev", asyncio.Event())
        S.quoting = dict(sym=sym, venue="Arcus", side=("买" if is_buy else "卖"), px=px_f, qty=sz, since=now_ms())
        filled_confirmed = False
        last_yield_chk = 0.0
        try:
            while time.perf_counter() < deadline:
                if S.mode != "live" or ((not reduce_only) and require_dual_track and float(S.cfg.get("dualTrack", 0.0)) < 0.5):
                    break
                stale_why = alo_quote_stale(
                    sym, "arcus", px_f, is_buy, leg2, dir_, va, vb, ob, entry_med, ref_leg2,
                    strict=require_dual_track, reduce_only=reduce_only,
                    leader_vid=("aster" if leg2 != "aster" else None), ref_leader=ref_leader,
                    is_trap=bool(target_px_override),
                )
                if stale_why:
                    S.note("sys", f"{tag} Arcus {sym} 防狙击秒撤 ({stale_why})")
                    break
                now_p = time.perf_counter()
                if (not reduce_only) and require_dual_track and now_p - last_yield_chk >= 0.14:
                    last_yield_chk = now_p
                    if should_yield_maker_quote(sym, now_ms()):
                        S.note("sys", f"[双轨制] {sym} 主动让路（主轨爆发信号或持仓触发出场），秒撤挂单")
                        break
                if fill_ev.is_set():
                    if slot.get("raw"):
                        receipt = merge_order_receipt(receipt, arcus_receipt(slot["raw"], sz, oid))
                    if receipt["terminal"] or receipt["filled"]:
                        filled_confirmed = receipt["terminal"]
                        break
                    fill_ev.clear()
                rem = max(0.01, min(0.03, deadline - time.perf_counter()))
                BOOK_WAKE.clear()
                t_fill = asyncio.create_task(fill_ev.wait())
                t_book = asyncio.create_task(BOOK_WAKE.wait())
                done, pend = await asyncio.wait((t_fill, t_book), timeout=rem, return_when=asyncio.FIRST_COMPLETED)
                for pt in pend:
                    pt.cancel()
        finally:
            S.quoting = None

        if not filled_confirmed:
            for _c_try in range(3):
                try:
                    ok_c = await self.cancel_arcus_order(sym, mid, oid)
                    if ok_c:
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.08)
            # Wait up to 550ms for Arcus WS `orders` terminal confirmation (CANCELED vs race FILLED!)
            if not slot["ev"].is_set():
                try:
                    await asyncio.wait_for(slot["ev"].wait(), timeout=0.55)
                except asyncio.TimeoutError:
                    pass
        if slot.get("raw"):
            receipt = merge_order_receipt(receipt, arcus_receipt(slot["raw"], sz, oid))
        if not receipt["terminal"] or (receipt["filled"] and not receipt["priceConfirmed"]):
            order.update(receipt)
            receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "arcus", order))
        S.rec_leg_ms("arcus", (time.perf_counter() - t0) * 1000.0)
        return dict(receipt, via="ALO")

    async def order_arcus(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None):
        t0 = time.perf_counter()
        sp = self.arc_spec.get(sym) or dict(id=SYM_MAP[sym]["arcus_id"], tick="0.01", step="0.0000001")
        mid = int(sp["id"])
        tick_f = float(sp["tick"])
        worst = ref_px
        if reduce_only:
            worst = ref_px * (1.0 + slip_bp / 1e4) if is_buy else ref_px * (1.0 - slip_bp / 1e4)
        if sp.get("outside_rth"):
            lo_b, hi_b = sp.get("lower_bound"), sp.get("upper_bound")
            if is_buy and hi_b and worst >= hi_b:
                worst = hi_b - tick_f
            elif (not is_buy) and lo_b and worst <= lo_b:
                worst = lo_b + tick_f
            if (lo_b and worst <= lo_b) or (hi_b and worst >= hi_b):
                S.note("sys", f"Arcus {sym} 触及盘外价格带边界 [{lo_b}, {hi_b}]，跳过拒单")
                return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, terminal=True, bound_blocked=True)

        px_str, px_ticks = quantize_dec(worst, sp["tick"], up=is_buy if reduce_only else not is_buy)
        qty_str, qty_steps = quantize_dec(abs(qty), sp["step"], up=False)
        side = "BUY" if is_buy else "SELL"
        S.note("order", f"Arcus {sym} {'买' if is_buy else '卖'} {qty_str} IOC 限价 {px_str}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(float(qty_str), float(qty_str), ref_px, True)

        if pre_pos is None:
            pre_pos = cached_pos(sym, "arcus")

        good_til = int(time.time() * 1_000_000) + 40 * 86_400 * 1_000_000
        ts = time.time_ns()
        r_int = 1 if reduce_only else 0
        s_int = 0 if is_buy else 1
        payload = (
            f'{{"ad":"{ARCUS_ADDR.lower()}","ai":{ARCUS_AI},"ct":{ts},"g":{good_til * 1000},'
            f'"m":{mid},"op":1,"p":{px_ticks},"q":{qty_steps},'
            f'"r":{r_int},"s":{s_int},"t":2,"v":1}}'
        )
        sig = self.arcus_ed.sign(payload.encode("utf-8")).hex()
        body = {
            "address": ARCUS_ADDR,
            "accountIndex": ARCUS_AI,
            "marketId": mid,
            "orderSide": side,
            "orderType": "LIMIT",
            "quantity": qty_str,
            "price": px_str,
            "timeInForce": "IOC",
            "goodTilTime": str(good_til),
            "timestamp": ts,
        }
        if reduce_only:
            body["reduceOnly"] = True

        ok_send, resp, via = await self._arcus_send_ws_or_rest(body, sig, ts)
        if not ok_send:
            S.note("err", f"Arcus {sym} ({via}) 拒单: {resp}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, raw=str(resp), uncertain=True)

        oid = str(resp.get("orderId") or "")
        requested = float(qty_str)
        receipt = arcus_receipt(resp, requested, oid)
        if oid and not receipt["terminal"] and str(resp.get("status") or "").upper() not in ("EXPIRED", "REJECTED", "CANCELED"):
            slot = ARCUS_ORD_EVENTS.setdefault(oid, dict(ev=asyncio.Event(), data={}))
            try:
                await asyncio.wait_for(slot["ev"].wait(), timeout=0.22)
            except asyncio.TimeoutError:
                pass
            if slot.get("raw"):
                receipt = merge_order_receipt(receipt, arcus_receipt(slot["raw"], requested, oid))
        if oid and (not receipt["terminal"] or (receipt["filled"] and not receipt["priceConfirmed"])):
            receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "arcus",
                                          dict(receipt, requestedQty=requested, isBuy=is_buy)))
        el_ms = (time.perf_counter() - t0) * 1000.0
        S.rec_leg_ms("arcus", el_ms)
        S.note("fill", f"Arcus {sym} {via} {el_ms:.0f}ms qty={receipt['filled']:g} 终态={receipt['terminal']}")
        return receipt

    async def order_hl(self, sym: str, vid: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool):
        t0 = time.perf_counter()
        coin = SYM_MAP[sym][vid]
        sp = self.hl_spec.get(coin) or dict(sz_dec=3)
        sz_dec = int(sp["sz_dec"])
        worst = float(ref_px) * (1.0 + slip_bp / 1e4) if is_buy else float(ref_px) * (1.0 - slip_bp / 1e4)
        px = hl_fmt_px(worst, sz_dec, is_buy)
        sz = round(abs(qty), sz_dec)
        S.note("order", f"HL {coin} {'买' if is_buy else '卖'} {sz} IOC 限价 {px}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz, sz, ref_px, True)
        r = await asyncio.wait_for(
            asyncio.to_thread(self.hl.order, coin, is_buy, sz, px, {"limit": {"tif": "Ioc"}}, reduce_only),
            8.0,
        )
        el_ms = (time.perf_counter() - t0) * 1000.0
        S.rec_leg_ms(vid, el_ms)
        S.note("fill", f"HL {coin} 回报 ({el_ms:.0f}ms)", resp=str(r)[:220])
        try:
            st = r["response"]["data"]["statuses"][0]
            if "filled" in st:
                f = st["filled"]
                return fill_receipt(sz, f["totalSz"], f["avgPx"], True, oid=f.get("oid"))
            err = str(st.get("error", ""))
            ioc_miss = "could not immediately match" in err.lower()
            return fill_receipt(sz, 0 if err else None, None, bool(err), err=err)
        except Exception as e:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, err=str(e))

    async def order_hl_alo(self, sym: str, vid: str, qty: float, is_buy: bool, leg2: str, dir_: str, va: str, vb: str, ob: float, pre_pos: float, entry_med: float = 0.0, ref_leg2: float | None = None, wait_sec_override: float | None = None, allow_fallback_ioc: bool = True, require_dual_track: bool = False):
        """Post-Only (Alo) Maker Leg-1 on Hyperliquid: 0ms speed-bump bypass + 0% Maker fee.
        Monitors resting order with 20ms event-driven BOOK_WAKE stale-quote guard (median-adjusted + hedge-leg jump) to prevent toxic fills."""
        t0 = time.perf_counter()
        coin = SYM_MAP[sym][vid]
        sp = self.hl_spec.get(coin) or dict(sz_dec=3)
        sz_dec = int(sp["sz_dec"])
        bid, ask, _ = B.top(sym, vid)
        if not (bid and ask):
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, fallback_ioc=allow_fallback_ioc, via="ALO")
        # Round away from spread so Post-Only (Alo) rests cleanly at BBO without crossing
        px = hl_fmt_px(bid, sz_dec, is_buy=False) if is_buy else hl_fmt_px(ask, sz_dec, is_buy=True)
        sz = round(abs(qty), sz_dec)
        dust = max(1e-5, sz * 0.02)
        tag = "[双轨制] " if require_dual_track else ""
        S.note("order", f"{tag}HL {coin} {'买' if is_buy else '卖'} {sz} ALO 挂单 {px} (0ms免减速带/0%费)")
        if DRY_RUN:
            return dict(ok=True, filled=sz, avgPx=px, ioc_miss=False, via="ALO")

        try:
            r = await asyncio.wait_for(
                asyncio.to_thread(self.hl.order, coin, is_buy, sz, px, {"limit": {"tif": "Alo"}}, False),
                5.0,
            )
        except Exception as e:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, err=str(e), via="ALO")

        post_ms = (time.perf_counter() - t0) * 1000.0
        try:
            st = r["response"]["data"]["statuses"][0]
        except Exception as e:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, err=str(e), via="ALO")

        if "filled" in st:
            f = st["filled"]
            S.rec_leg_ms(vid, post_ms)
            S.note("fill", f"{tag}HL {coin} ALO 秒成 ({post_ms:.0f}ms) avgPx={f['avgPx']}")
            return dict(ok=True, filled=float(f["totalSz"]), avgPx=float(f["avgPx"]), ioc_miss=False, oid=f.get("oid"), via="ALO")

        if "error" in st:
            err = str(st.get("error", ""))
            el = err.lower()
            if "post only" in el or "immediately match" in el:
                if allow_fallback_ioc:
                    S.note("sys", f"HL {coin} ALO 触价直穿 ({post_ms:.0f}ms)，无缝转 IOC 抢单")
                else:
                    S.note("sys", f"{tag}HL {coin} ALO 触价直穿拒单 ({post_ms:.0f}ms)，双轨制不强吃单")
                return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, fallback_ioc=allow_fallback_ioc, via="ALO")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, err=err, via="ALO")

        oid = (st.get("resting") or {}).get("oid")
        if not oid:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, via="ALO")

        wait_sec = max(0.4, min(8.0, float(wait_sec_override if wait_sec_override is not None else S.cfg.get("aloWaitSec", 1.8))))
        deadline = time.perf_counter() + wait_sec
        s = self.session()
        oid_k = str(oid)
        slot = HL_ORD_EVENTS.setdefault(oid_k, dict(ev=asyncio.Event(), fill_ev=asyncio.Event(), data=dict(tids=set())))
        fill_ev = slot["fill_ev"]
        filled_confirmed = False
        ws_filled_qty = 0.0
        avg_px_st = None
        last_poll = 0.0
        last_yield_chk = 0.0
        S.quoting = dict(sym=sym, venue=VENUE_SHORT.get(vid, vid), side=("买" if is_buy else "卖"), px=px, qty=sz, since=now_ms())
        try:
            while time.perf_counter() < deadline:
                if S.mode != "live" or (require_dual_track and float(S.cfg.get("dualTrack", 0.0)) < 0.5):
                    break
                # 1. Instant (<15ms) HL WS orderUpdates / userFills push check!
                if fill_ev.is_set():
                    wd = slot["data"]
                    ost_ws = str(wd.get("status") or "").lower()
                    wf = float(wd.get("filled") or 0.0)
                    if wd.get("avgPx") is not None:
                        avg_px_st = float(wd["avgPx"])
                    if wf > ws_filled_qty:
                        ws_filled_qty = wf
                    if ost_ws == "filled" or ws_filled_qty >= sz - dust:
                        filled_confirmed = True
                        if ws_filled_qty < dust:
                            ws_filled_qty = sz
                        break
                    if ws_filled_qty >= dust:
                        # Partial fill arrived via WS -> break immediately to cancel rest & hedge filled part!
                        break
                    if ost_ws in ("canceled", "rejected", "margincanceled"):
                        break
                    fill_ev.clear()
                # 2. Instant (<25ms) adverse-selection / median-adjusted spread decay guard!
                stale_why = alo_quote_stale(sym, vid, px, is_buy, leg2, dir_, va, vb, ob, entry_med, ref_leg2, strict=require_dual_track)
                if stale_why:
                    S.note("sys", f"{tag}HL {coin} 防狙击秒撤 ({stale_why})")
                    break
                now_p = time.perf_counter()
                if require_dual_track and now_p - last_yield_chk >= 0.14:
                    last_yield_chk = now_p
                    if should_yield_maker_quote(sym, now_ms()):
                        S.note("sys", f"[双轨制] {sym} 主动让路（主轨爆发信号或持仓触发出场），秒撤挂单")
                        break
                # 3. Backup REST poll every 400ms only in case a WS message dropped
                if now_p - last_poll >= 0.40:
                    last_poll = now_p
                    try:
                        async with s.post(HL_INFO, json={"type": "orderStatus", "user": HL_ADDR, "oid": oid}) as rf:
                            if rf.status == 200:
                                od = await rf.json()
                                if od.get("status") == "order":
                                    info = od.get("order") or {}
                                    ost = str(info.get("status") or "").lower()
                                    if ost == "filled":
                                        filled_confirmed = True
                                        ws_filled_qty = sz
                                        avg_px_st = avg_px_st or finite((info.get("order") or {}).get("limitPx")) or px
                                        break
                                    if ost in ("canceled", "rejected", "margincanceled"):
                                        break
                    except Exception:
                        pass
                # 4. Wake IMMEDIATELY on EITHER HL WS fill push OR any orderbook tick (<=25ms max wait)
                rem = max(0.008, min(0.025, deadline - time.perf_counter()))
                BOOK_WAKE.clear()
                t_fill = asyncio.create_task(fill_ev.wait())
                t_book = asyncio.create_task(BOOK_WAKE.wait())
                done, pend = await asyncio.wait((t_fill, t_book), timeout=rem, return_when=asyncio.FIRST_COMPLETED)
                for pt in pend:
                    pt.cancel()
        finally:
            S.quoting = None

        # Fast-path: if HL WS confirmed FULL fill, return in 0ms without blocking on read_hl() REST RTT!
        if filled_confirmed and ws_filled_qty >= sz - dust:
            el_ms = (time.perf_counter() - t0) * 1000.0
            fill_px = avg_px_st or px
            S.rec_leg_ms(vid, el_ms)
            S.note("fill", f"{tag}HL {coin} ALO WS秒感成交 ({el_ms:.0f}ms, 0%费) qty={ws_filled_qty:.4f} @{fill_px}")
            return dict(ok=True, filled=round(ws_filled_qty, 6), avgPx=float(fill_px), ioc_miss=False, oid=oid, via="ALO")

        if not filled_confirmed:
            try:
                await asyncio.wait_for(asyncio.to_thread(self.hl.cancel, coin, oid), 4.0)
            except Exception:
                pass
            await asyncio.sleep(0.12)

        # Always verify actual on-chain HL position delta after cancel so any partial/race fill is 100% hedged!
        try:
            await self.read_hl()
        except Exception:
            pass
        delta = cached_pos(sym, vid) - pre_pos
        el_ms = (time.perf_counter() - t0) * 1000.0
        if abs(delta) >= dust:
            ent = (WAL["hl"]["pos"].get((sym, vid)) or {}).get("entry")
            fill_px = avg_px_st or ent or px
            S.rec_leg_ms(vid, el_ms)
            S.note("fill", f"{tag}HL {coin} ALO 被动成交 ({el_ms:.0f}ms, 0%费) qty={abs(delta):.4f} @{fill_px}")
            return dict(ok=True, filled=round(abs(delta), 6), avgPx=float(fill_px), ioc_miss=False, oid=oid, via="ALO")

        S.note("sys", f"{tag}HL {coin} ALO 撤单归零 ({el_ms:.0f}ms)，无成交无敞口")
        return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, oid=oid, via="ALO")

    async def order_lt(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None, *, client_order_id=None):
        t0 = time.perf_counter()
        sp = self.lt_spec.get(sym) or dict(id=SYM_MAP[sym]["lt_id"], sz_dec=3, px_dec=2)
        mid = int(sp["id"])
        sz_dec, px_dec = int(sp["sz_dec"]), int(sp["px_dec"])
        worst = ref_px
        if reduce_only:
            worst = ref_px * (1.0 + slip_bp / 1e4) if is_buy else ref_px * (1.0 - slip_bp / 1e4)
        if reduce_only:
            pint = int(math.ceil(worst * 10 ** px_dec)) if is_buy else int(math.floor(worst * 10 ** px_dec))
        else:
            _, pint = quantize_dec(worst, str(Decimal(1).scaleb(-px_dec)), up=not is_buy)
        bint = int(round(abs(qty) * 10 ** sz_dec))
        sz_real = bint / (10 ** sz_dec)
        kind = "市价只减仓" if reduce_only else "IOC 限价"
        S.note("order", f"Lighter {sym} {'买' if is_buy else '卖'} {sz_real} {kind} 最差价 {pint / 10 ** px_dec}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz_real, sz_real, ref_px, True)

        if pre_pos is None:
            pre_pos = cached_pos(sym, "lt")

        coi = client_order_id if client_order_id is not None else secrets.randbelow((1 << 40) - 1) + 1
        common = dict(market_index=mid, client_order_index=coi, base_amount=bint,
                      is_ask=not is_buy, reduce_only=reduce_only)
        if reduce_only:
            request = self.lt.create_market_order(avg_execution_price=pint, **common)
        else:
            request = self.lt.create_order(price=pint, order_type=self.lt.ORDER_TYPE_LIMIT,
                                           time_in_force=self.lt.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
                                           order_expiry=self.lt.DEFAULT_IOC_EXPIRY, **common)
        receipt = fill_receipt(sz_real, None, None, False, clientOrderId=coi)
        try:
            _, resp, err = await asyncio.wait_for(request, 8.0)
        except Exception as exc:
            S.note("err", f"Lighter {sym} 下单回报待核对 ({type(exc).__name__})")
            return receipt
        if err or resp is None or getattr(resp, "code", None) != 200:
            S.note("err", f"Lighter {sym} 下单未确认，保留委托编号核对")
            return receipt
        order = dict(clientOrderId=coi, requestedQty=sz_real, isBuy=is_buy)
        deadline = time.perf_counter() + 3.5
        for delay in (0.16, 0.22, 0.32, 0.42, 0.54, 0.68, 0.82):
            if time.perf_counter() >= deadline:
                break
            await asyncio.sleep(delay)
            receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "lt", order))
            if receipt["terminal"]:
                break
        el_ms = (time.perf_counter() - t0) * 1000.0
        S.rec_leg_ms("lt", el_ms)
        S.note("fill", f"Lighter {sym} {el_ms:.0f}ms qty={receipt['filled']:g} 终态={receipt['terminal']}")
        return receipt

    async def order_aster(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None):
        t0 = time.perf_counter()
        sp = self.aster_spec.get(sym) or dict(symbol=SYM_MAP[sym]["aster"], tick="0.01", step="0.01")
        asym = sp["symbol"]
        tick_f = float(sp["tick"])
        worst = float(ref_px)
        if reduce_only:
            worst = worst * (1.0 + slip_bp / 1e4) if is_buy else worst * (1.0 - slip_bp / 1e4)
        else:
            # Tighten entry IOC limit near live Aster BBO (+8bp max) so we don't needlessly trip off-hours -4217/-4218
            b1, a1, _ = B.top(sym, "aster")
            if is_buy and a1 and a1 > 0:
                worst = min(worst, a1 * 1.0008)
            elif (not is_buy) and b1 and b1 > 0:
                worst = max(worst, b1 * 0.9992)
        slot = ASTER_BOUNDS.get(sym)
        if slot and time.time() <= float(slot.get("until") or 0):
            if is_buy and slot.get("hi"):
                worst = min(worst, float(slot["hi"]) - tick_f)
            elif (not is_buy) and slot.get("lo"):
                worst = max(worst, float(slot["lo"]) + tick_f)
        px_str, _ = quantize_dec(worst, sp["tick"], up=is_buy if reduce_only else not is_buy)
        qty_str, _ = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        side = "BUY" if is_buy else "SELL"
        S.note("order", f"Aster {sym} {'买' if is_buy else '卖'} {qty_str} IOC 限价 {px_str}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz, sz, ref_px, True)

        params = {
            "symbol": asym,
            "side": side,
            "type": "LIMIT",
            "timeInForce": "IOC",
            "quantity": qty_str,
            "price": px_str,
            "newOrderRespType": "RESULT",
        }
        if self.aster_dual_side:
            params["positionSide"] = ("LONG" if is_buy else "SHORT") if (not reduce_only) else ("SHORT" if is_buy else "LONG")
        elif reduce_only:
            params["reduceOnly"] = "true"

        st_c, resp = await self._aster_req("POST", "/fapi/v3/order", params)
        # Instant 1-shot clamp & retry if Aster off-hours price band (-4217/-4218) rejected a wide limit
        if st_c == 400:
            bkind, bval = record_aster_bound(sym, resp)
            if bkind and bval and bval > 0:
                clamped = (bval - tick_f) if bkind == "hi" else (bval + tick_f)
                b1, a1, _ = B.top(sym, "aster")
                can_retry = (is_buy and bkind == "hi" and (not a1 or a1 <= clamped * 1.0005)) or (
                    (not is_buy) and bkind == "lo" and (not b1 or b1 >= clamped * 0.9995))
                if can_retry and clamped > 0:
                    px_retry, _ = quantize_dec(clamped, sp["tick"], up=not is_buy)
                    if px_retry != px_str:
                        params["price"] = px_retry
                        S.note("sys", f"Aster {sym} 触发盘后价格笼子({bval})，自动钳位至 {px_retry} 秒重试")
                        st_c, resp = await self._aster_req("POST", "/fapi/v3/order", params)
        el_ms = (time.perf_counter() - t0) * 1000.0
        if st_c != 200 or not isinstance(resp, dict):
            record_aster_bound(sym, resp)
            S.note("err", f"Aster {sym} 下单失败 ({el_ms:.0f}ms, HTTP {st_c}): {str(resp)[:180]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(resp)[:120], uncertain=not (400 <= st_c < 500 and st_c not in (408, 429)), terminal=400 <= st_c < 500 and st_c not in (408, 429))

        oid = str(resp.get("orderId") or "")
        receipt = aster_receipt(resp, sz, oid)
        if oid and (not receipt["terminal"] or (receipt["filled"] and not receipt["priceConfirmed"])):
            receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "aster",
                                          dict(receipt, requestedQty=sz, isBuy=is_buy)))
        S.rec_leg_ms("aster", el_ms)
        S.note("fill", f"Aster {sym} {el_ms:.0f}ms qty={receipt['filled']:g} 终态={receipt['terminal']}")
        return receipt

    async def order_aster_alo(self, sym: str, qty: float, is_buy: bool, leg2: str, dir_: str, va: str, vb: str, ob: float, pre_pos: float, entry_med: float = 0.0, ref_leg2: float | None = None, wait_sec_override: float | None = None, require_dual_track: bool = False, reduce_only: bool = False, target_px_override: float | None = None):
        """Dual-Track Passive Post-Only Maker (GTX, 0% fee) on ultra-fast Aster (~27ms post/cancel)
        supporting both opening traps (`target_px_override`) and zero-fee `reduce_only` exits."""
        t0 = time.perf_counter()
        sp = self.aster_spec.get(sym) or dict(symbol=SYM_MAP[sym]["aster"], tick="0.01", step="0.01")
        asym = sp["symbol"]
        b1, a1, _ = B.top(sym, "aster")
        if not (b1 and a1):
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=True, terminal=True, via="ALO")
        if not reduce_only and (target_px_override is None or not math.isfinite(float(target_px_override)) or target_px_override <= 0):
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="挂单开仓缺少有效硬限价")
        if target_px_override is not None and target_px_override > 0:
            raw_px = min(b1, float(target_px_override)) if is_buy else max(a1, float(target_px_override))
        else:
            raw_px = b1 if is_buy else a1
        px_str, _ = quantize_dec(raw_px, sp["tick"], up=not is_buy)
        px_f = float(px_str)
        qty_str, _ = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        side = "BUY" if is_buy else "SELL"
        tag = "[v5·0%平仓]" if reduce_only else ("[v5·0%埋伏]" if target_px_override else "[双轨制]")
        S.note("order", f"{tag} Aster {sym} {'买' if is_buy else '卖'} {qty_str} GTX 挂单 {px_str} (0%费" + (", 只减仓)" if reduce_only else ")"))
        if DRY_RUN:
            return fill_receipt(sz, sz, px_f, True, via="ALO")

        params = {
            "symbol": asym,
            "side": side,
            "type": "LIMIT",
            "timeInForce": "GTX",
            "quantity": qty_str,
            "price": px_str,
            "newOrderRespType": "RESULT",
        }
        if self.aster_dual_side:
            params["positionSide"] = ("LONG" if is_buy else "SHORT") if (not reduce_only) else ("SHORT" if is_buy else "LONG")
        elif reduce_only:
            params["reduceOnly"] = "true"
        # Capture Arcus 3rd-venue consensus reference for anti-sniper guard when hedging on slower Lighter
        arc_b0, arc_a0, _ = B.top(sym, "arcus")
        ref_leader = (arc_a0 if (not is_buy) else arc_b0) if (arc_b0 and arc_a0 and leg2 != "arcus") else None

        st_c, resp = await self._aster_req("POST", "/fapi/v3/order", params)
        post_ms = (time.perf_counter() - t0) * 1000.0
        if st_c != 200 or not isinstance(resp, dict):
            rl = str(resp).lower()
            is_po = any(k in rl for k in ("-5022", "post only", "gtx", "would immediately"))
            if is_po:
                S.note("sys", f"[双轨制] Aster {sym} GTX 未挂入 ({post_ms:.0f}ms): {str(resp)[:120]}")
            else:
                S.note("err", f"[双轨制] Aster {sym} GTX 拒单 ({post_ms:.0f}ms, HTTP {st_c}): {str(resp)[:180]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=is_po, reason=str(resp)[:120], uncertain=not (400 <= st_c < 500 and st_c not in (408, 429)), terminal=400 <= st_c < 500 and st_c not in (408, 429), via="ALO")

        oid = str(resp.get("orderId") or "")
        receipt = aster_receipt(resp, sz, oid)
        order = dict(requestedQty=sz, isBuy=is_buy, oid=oid)
        if receipt["terminal"]:
            if oid and receipt["filled"] and not receipt["priceConfirmed"]:
                receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "aster", order))
            S.rec_leg_ms("aster", post_ms)
            return dict(receipt, via="ALO")
        if not oid:
            return dict(receipt, via="ALO")

        wait_sec = max(0.6, min(8.0, float(wait_sec_override if wait_sec_override is not None else S.cfg.get("makerWaitSec", 2.8))))
        deadline = time.perf_counter() + wait_sec
        S.quoting = dict(sym=sym, venue="Aster", side=("买" if is_buy else "卖"), px=px_f, qty=sz, since=now_ms())
        last_yield_chk = 0.0
        last_poll_t = time.perf_counter()
        try:
            while time.perf_counter() < deadline:
                if S.mode != "live" or ((not reduce_only) and require_dual_track and float(S.cfg.get("dualTrack", 0.0)) < 0.5):
                    break
                stale_why = alo_quote_stale(
                    sym, "aster", px_f, is_buy, leg2, dir_, va, vb, ob, entry_med, ref_leg2,
                    strict=require_dual_track, reduce_only=reduce_only,
                    leader_vid=("arcus" if leg2 != "arcus" else None), ref_leader=ref_leader,
                    is_trap=bool(target_px_override),
                )
                if stale_why:
                    S.note("sys", f"{tag} Aster {sym} 防狙击秒撤 ({stale_why})")
                    break
                now_p = time.perf_counter()
                if (not reduce_only) and require_dual_track and now_p - last_yield_chk >= 0.14:
                    last_yield_chk = now_p
                    if should_yield_maker_quote(sym, now_ms()):
                        S.note("sys", f"[双轨制] {sym} 主动让路（主轨爆发信号或持仓触发出场），秒撤 Aster 挂单")
                        break
                if now_p - last_poll_t >= 0.35:
                    last_poll_t = now_p
                    receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "aster", order))
                    if receipt["terminal"] or receipt["filled"]:
                        break
                rem = max(0.01, min(0.03, deadline - time.perf_counter()))
                BOOK_WAKE.clear()
                try:
                    await asyncio.wait_for(BOOK_WAKE.wait(), timeout=rem)
                except asyncio.TimeoutError:
                    pass
        finally:
            S.quoting = None

        if not receipt["terminal"]:
            for attempt in range(3):
                try:
                    code, data = await self._aster_req("DELETE", "/fapi/v3/order", {"symbol": asym, "orderId": oid})
                    if code == 200 and isinstance(data, dict) and str(data.get("orderId")) == oid:
                        receipt = merge_order_receipt(receipt, aster_receipt(data, sz, oid))
                except Exception:
                    pass
                if not receipt["terminal"]:
                    receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "aster", order))
                if receipt["terminal"]:
                    break
                await asyncio.sleep(0.12)
        if receipt["terminal"] and receipt["filled"] and not receipt["priceConfirmed"]:
            receipt = merge_order_receipt(receipt, await self.close_order_status(sym, "aster", order))
        S.rec_leg_ms("aster", (time.perf_counter() - t0) * 1000.0)
        return dict(receipt, via="ALO")

    async def order_edgex(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None):
        t0 = time.perf_counter()
        if self.edgex is None or sym not in self.edgex_spec:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="EdgeX未就绪或无规格", terminal=True)
        from edgex_sdk.order.types import OrderSide, TimeInForce, OrderFillTransactionParams
        sp = self.edgex_spec[sym]
        worst = float(ref_px)
        if reduce_only:
            worst = worst * (1.0 + slip_bp / 1e4) if is_buy else worst * (1.0 - slip_bp / 1e4)
        px_str, _ = quantize_dec(worst, sp["tick"], up=is_buy if reduce_only else not is_buy)
        qty_str, _ = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        S.note("order", f"EdgeX {sym} {'买' if is_buy else '卖'} {qty_str} IOC 限价 {px_str}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz, sz, float(ref_px), True)
        try:
            resp = await self.edgex.create_limit_order(
                contract_id=sp["contract_id"],
                size=qty_str,
                price=px_str,
                side=OrderSide.BUY if is_buy else OrderSide.SELL,
                time_in_force=TimeInForce.IMMEDIATE_OR_CANCEL,
                reduce_only=reduce_only,
            )
        except Exception as err:
            el_ms = (time.perf_counter() - t0) * 1000.0
            S.note("err", f"EdgeX {sym} 下单异常 ({el_ms:.0f}ms): {str(err)[:160]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(err)[:120], uncertain=False, terminal=True)
        el_ms = (time.perf_counter() - t0) * 1000.0
        if not isinstance(resp, dict) or resp.get("code") != "SUCCESS":
            S.note("err", f"EdgeX {sym} 下单失败 ({el_ms:.0f}ms): {str(resp)[:180]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(resp)[:120], uncertain=False, terminal=True)
        oid = str(((resp.get("data") or {}).get("orderId")) or "")
        filled = 0.0
        avg_px = None
        if oid:
            await asyncio.sleep(0.08)
            try:
                fres = await self.edgex.get_order_fill_transactions(OrderFillTransactionParams(filter_order_id_list=[oid]))
                rows = ((fres or {}).get("data") or {}).get("dataList") or []
                tot_q = tot_not = 0.0
                for row in rows:
                    q = finite(row.get("fillSize")) or 0.0
                    px = finite(row.get("fillPrice")) or 0.0
                    if q > 0 and px > 0:
                        tot_q += q
                        tot_not += q * px
                if tot_q > 0:
                    filled = round(tot_q, sp["sz_dec"])
                    avg_px = tot_not / tot_q
            except Exception:
                pass
        S.rec_leg_ms("edgex", el_ms)
        S.note("fill", f"EdgeX {sym} {el_ms:.0f}ms qty={filled:g} 终态=True")
        return fill_receipt(sz, filled, avg_px, True, oid=oid)

    async def order_bp(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None):
        t0 = time.perf_counter()
        if self.bp_priv is None or sym not in self.bp_spec:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="Backpack未就绪或无规格", terminal=True)
        sp = self.bp_spec[sym]
        worst = float(ref_px)
        if reduce_only:
            worst = worst * (1.0 + slip_bp / 1e4) if is_buy else worst * (1.0 - slip_bp / 1e4)
        px_str, _ = quantize_dec(worst, sp["tick"], up=is_buy if reduce_only else not is_buy)
        qty_str, _ = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        S.note("order", f"Backpack {sym} {'买' if is_buy else '卖'} {qty_str} IOC 限价 {px_str}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz, sz, float(ref_px), True)
        body = {
            "orderType": "Limit",
            "price": px_str,
            "quantity": qty_str,
            "side": "Bid" if is_buy else "Ask",
            "symbol": sp["symbol"],
            "timeInForce": "IOC",
        }
        if reduce_only:
            body["reduceOnly"] = True
        try:
            code, resp = await self._bp_req("POST", "/api/v1/order", "orderExecute", body)
        except Exception as err:
            el_ms = (time.perf_counter() - t0) * 1000.0
            S.note("err", f"Backpack {sym} 下单异常 ({el_ms:.0f}ms): {str(err)[:160]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(err)[:120], uncertain=False, terminal=True)
        el_ms = (time.perf_counter() - t0) * 1000.0
        if code not in (200, 201, 202) or not isinstance(resp, dict):
            S.note("err", f"Backpack {sym} 下单失败 ({code}, {el_ms:.0f}ms): {str(resp)[:180]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(resp)[:120], uncertain=False, terminal=True)
        oid = str(resp.get("id") or "")
        filled = finite(resp.get("executedQuantity")) or 0.0
        exec_quote = finite(resp.get("executedQuoteQuantity")) or 0.0
        avg_px = (exec_quote / filled) if (filled > 0 and exec_quote > 0) else None
        S.rec_leg_ms("bp", el_ms)
        S.note("fill", f"Backpack {sym} {el_ms:.0f}ms qty={filled:g} 终态=True")
        return fill_receipt(sz, round(filled, sp["sz_dec"]), avg_px, True, oid=oid)

    async def order_ondo(self, sym: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None):
        t0 = time.perf_counter()
        if not ONDO_KEY_ID or not ONDO_API_SECRET or sym not in self.ondo_spec:
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="Ondo未就绪或无规格", terminal=True)
        sp = self.ondo_spec[sym]
        worst = float(ref_px)
        if reduce_only:
            worst = worst * (1.0 + slip_bp / 1e4) if is_buy else worst * (1.0 - slip_bp / 1e4)
        px_str, _ = quantize_dec(worst, sp["tick"], up=is_buy if reduce_only else not is_buy)
        qty_str, _ = quantize_dec(abs(qty), sp["step"], up=False)
        sz = float(qty_str)
        S.note("order", f"Ondo {sym} {'买' if is_buy else '卖'} {qty_str} IOC 限价 {px_str}" + (" 只减仓" if reduce_only else ""))
        if DRY_RUN:
            return fill_receipt(sz, sz, float(ref_px), True)
        body = {
            "market": sp["market"],
            "side": "buy" if is_buy else "sell",
            "type": "limit",
            "price": px_str,
            "size": qty_str,
            "timeInForce": "IOC",
            "reduceOnly": bool(reduce_only),
        }
        try:
            code, resp = await self._ondo_req("POST", "/v1/perps/orders", body)
        except Exception as err:
            el_ms = (time.perf_counter() - t0) * 1000.0
            S.note("err", f"Ondo {sym} 下单异常 ({el_ms:.0f}ms): {str(err)[:160]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(err)[:120], uncertain=False, terminal=True)
        el_ms = (time.perf_counter() - t0) * 1000.0
        if code not in (200, 201) or not isinstance(resp, dict) or not resp.get("success"):
            S.note("err", f"Ondo {sym} 下单失败 ({code}, {el_ms:.0f}ms): {str(resp)[:180]}")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason=str(resp)[:120], uncertain=False, terminal=True)
        res = resp.get("result") or {}
        oid = str(res.get("orderId") or "")
        filled = finite(res.get("filledSize")) or 0.0
        cost = finite(res.get("filledCost")) or 0.0
        avg_px = (cost / filled) if (filled > 0 and cost > 0) else None
        S.rec_leg_ms("ondo", el_ms)
        S.note("fill", f"Ondo {sym} {el_ms:.0f}ms qty={filled:g} 终态=True")
        return fill_receipt(sz, round(filled, sp["sz_dec"]), avg_px, True, oid=oid)

    async def order(self, sym: str, vid: str, qty: float, is_buy: bool, ref_px: float, slip_bp: float, reduce_only: bool, pre_pos: float | None = None, *, entry_limit=None, client_order_id=None):
        if vid == "io" and not reduce_only:
            S.note("err", f"v6.5 硬拦截：已永久禁用 Hyperliquid io ({vid}) 开仓")
            return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="已禁用HL-io开仓")
        if not reduce_only:
            if vid not in ("aster", "arcus", "lt", "xyz", "edgex", "bp", "ondo") or entry_limit is None or not math.isfinite(float(entry_limit)) or float(entry_limit) <= 0:
                return dict(ok=False, filled=0.0, avgPx=None, ioc_miss=False, reason="开仓缺少有效硬限价")
            ref_px, slip_bp = float(entry_limit), 0.0
        if vid == "arcus":
            return await self.order_arcus(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos)
        if vid in ("xyz", "io"):
            return await self.order_hl(sym, vid, qty, is_buy, ref_px, slip_bp, reduce_only)
        if vid == "aster":
            return await self.order_aster(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos)
        if vid == "edgex":
            return await self.order_edgex(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos)
        if vid == "bp":
            return await self.order_bp(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos)
        if vid == "ondo":
            return await self.order_ondo(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos)
        return await self.order_lt(sym, qty, is_buy, ref_px, slip_bp, reduce_only, pre_pos=pre_pos,
                                   client_order_id=client_order_id)


V = MultiClients()


def venue_fee_pct(vid: str, sym: str | None = None) -> float:
    if vid == "arcus":
        if sym:
            tp = (V.arc_spec.get(sym) or {}).get("taker_pct")
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeArcus", 0.0225))
    if vid == "xyz":
        if sym:
            coin = (SYM_MAP.get(sym) or {}).get("xyz")
            tp = (V.hl_spec.get(coin) or {}).get("taker_pct") if coin else None
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeXyz", 0.009))
    if vid == "io":
        return float(S.cfg.get("feeIo", 0.009))
    if vid == "aster":
        if sym:
            tp = (V.aster_spec.get(sym) or {}).get("taker_pct")
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeAster", 0.0125))
    if vid == "edgex":
        if sym:
            tp = (V.edgex_spec.get(sym) or {}).get("taker_pct")
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeEdgex", 0.0441))
    if vid == "bp":
        if sym:
            tp = (V.bp_spec.get(sym) or {}).get("taker_pct")
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeBp", 0.05))
    if vid == "ondo":
        if sym:
            tp = (V.ondo_spec.get(sym) or {}).get("taker_pct")
            if tp is not None:
                return float(tp)
        return float(S.cfg.get("feeOndo", 0.05))
    return float(S.cfg.get("feeLt", 0.0))


def pair_rt_fee_bp(a: str, b: str, sym: str | None = None) -> float:
    return round((venue_fee_pct(a, sym) + venue_fee_pct(b, sym)) * 200.0, 2)


# ------------------------- WebSocket Feeds & Connection Keep-Warm -------------------------

async def ws_arcus():
    """Single multiplexed Arcus WS: l2Orderbook + bbo + orders + RPC order entry."""
    while True:
        try:
            async with aiohttp.ClientSession() as s, s.ws_connect(ARCUS_WS, heartbeat=20) as ws:
                V.arcus_ws = ws
                B.ws_conn["arcus"] = True
                B.ws_msg_t["arcus"] = now_ms()
                for meta in SYMBOLS:
                    if meta.get("arcus"):
                        await ws.send_json({"type": "subscribe", "channel": "l2Orderbook", "id": meta["arcus"], "nLevels": 10})
                        await ws.send_json({"type": "subscribe", "channel": "bbo", "id": meta["arcus"]})
                if ARCUS_ADDR:
                    await ws.send_json({
                        "type": "subscribe", "channel": "orders",
                        "id": ARCUS_ADDR.lower(), "accountIndex": ARCUS_AI, "snapshot": False,
                    })
                async for m in ws:
                    t = now_ms()
                    B.ws_msg_t["arcus"] = t
                    if m.type != aiohttp.WSMsgType.TEXT:
                        continue
                    d = json.loads(m.data)
                    # 1. RPC response for WS placeOrder
                    if "id" in d and isinstance(d.get("id"), int) and d["id"] in ARCUS_RPC_FUTS:
                        fut = ARCUS_RPC_FUTS.get(d["id"])
                        if fut and not fut.done():
                            fut.set_result(d)
                        continue
                    ch = d.get("channel")
                    c = d.get("contents")
                    if not isinstance(c, dict):
                        continue
                    # 2. Real-time order lifecycle push
                    if ch == "orders":
                        record_arcus_order_ws(c)
                        continue
                    raw_id = d.get("id") or d.get("market") or c.get("market") or c.get("symbol") or ""
                    sym = ARCUS_SYM_TO_BASE.get(raw_id)
                    if not sym:
                        continue
                    # 3. Full L2 snapshot / update
                    if ch == "l2Orderbook":
                        bl = [(float(p), float(q)) for p, q in (c.get("bids") or [])[:12] if float(q) > 0]
                        al = [(float(p), float(q)) for p, q in (c.get("asks") or [])[:12] if float(q) > 0]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["arcus"] = dict(bids=bl, asks=al, t=t)
                            BOOK_WAKE.set()
                    elif ch == "bbo":
                        bb, ba = c.get("bestBid"), c.get("bestAsk")
                        if bb and ba:
                            bp, bs = float(bb["price"]), float(bb["size"])
                            ap, asz = float(ba["price"]), float(ba["size"])
                            if 0 < bp <= ap and bs > 0 and asz > 0:
                                prev = B.books[sym]["arcus"]
                                tb = [(p, q) for p, q in prev["bids"] if p < bp][:12]
                                ta = [(p, q) for p, q in prev["asks"] if p > ap][:12]
                                B.books[sym]["arcus"] = dict(bids=[(bp, bs)] + tb, asks=[(ap, asz)] + ta, t=t)
                                BOOK_WAKE.set()
        except Exception as e:
            log.warning("Arcus WS: %s", e)
        finally:
            V.arcus_ws = None
            B.ws_conn["arcus"] = False
        await asyncio.sleep(1.5)


async def poll_arcus_aux():
    """Light periodic Arcus market-bound sync + stale L2 backup (only if a symbol didn't tick for >3s)."""
    tick_n = 0
    while True:
        try:
            t = now_ms()
            s = V.session()
            stale = [m for m in SYMBOLS if m.get("arcus") and (t - B.books[m["sym"]]["arcus"]["t"] > 3000)]
            if stale:
                await asyncio.gather(*(V.refresh_one_book(m["sym"], "arcus") for m in stale))
            tick_n += 1
            if tick_n % 6 == 0:
                await V.refresh_arcus_markets()
        except Exception:
            pass
        await asyncio.sleep(2.5)


async def ws_hl():
    coins = list(HL_COIN_TO_TARGET.keys())
    while True:
        try:
            async with aiohttp.ClientSession() as s, s.ws_connect(HL_WS, heartbeat=25) as ws:
                B.ws_conn["hl"] = True
                B.ws_msg_t["hl"] = now_ms()
                for coin in coins:
                    await ws.send_json({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}})
                    await ws.send_json({"method": "subscribe", "subscription": {"type": "bbo", "coin": coin}})
                if HL_ADDR:
                    await ws.send_json({"method": "subscribe", "subscription": {"type": "orderUpdates", "user": HL_ADDR}})
                    await ws.send_json({"method": "subscribe", "subscription": {"type": "userFills", "user": HL_ADDR}})
                async for m in ws:
                    t = now_ms()
                    B.ws_msg_t["hl"] = t
                    if m.type != aiohttp.WSMsgType.TEXT:
                        continue
                    d = json.loads(m.data)
                    ch = d.get("channel")
                    data = d.get("data")
                    if ch == "orderUpdates":
                        record_hl_order_ws(data)
                        continue
                    if ch == "userFills":
                        record_hl_fills_ws(data)
                        continue
                    if not isinstance(data, dict):
                        continue
                    coin = data.get("coin")
                    if coin not in HL_COIN_TO_TARGET:
                        continue
                    sym, vid = HL_COIN_TO_TARGET[coin]
                    if ch == "l2Book":
                        b, a = data["levels"]
                        bl = [(float(x["px"]), float(x["sz"])) for x in b[:12]]
                        al = [(float(x["px"]), float(x["sz"])) for x in a[:12]]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym][vid] = dict(bids=bl, asks=al, t=t)
                            BOOK_WAKE.set()
                    elif ch == "bbo":
                        bbo = data.get("bbo") or []
                        if len(bbo) == 2 and bbo[0] and bbo[1]:
                            bp, bs = float(bbo[0]["px"]), float(bbo[0]["sz"])
                            ap, asz = float(bbo[1]["px"]), float(bbo[1]["sz"])
                            if 0 < bp <= ap and bs > 0 and asz > 0:
                                prev = B.books[sym][vid]
                                tb = [(p, q) for p, q in prev["bids"] if p < bp][:12]
                                ta = [(p, q) for p, q in prev["asks"] if p > ap][:12]
                                B.books[sym][vid] = dict(bids=[(bp, bs)] + tb, asks=[(ap, asz)] + ta, t=t)
                                BOOK_WAKE.set()
        except Exception as e:
            log.warning("HL WS: %s", e)
        finally:
            B.ws_conn["hl"] = False
        await asyncio.sleep(1.5)


async def poll_hl_stale():
    while True:
        try:
            t = now_ms()
            s = V.session()
            need = []
            held_syms = held_sym_set()
            for coin, (sym, vid) in HL_COIN_TO_TARGET.items():
                age = t - B.books[sym][vid]["t"]
                if age > 2200 or (sym in held_syms and age > 900):
                    need.append((coin, sym, vid))

            async def one(coin, sym, vid):
                req_t = now_ms()
                try:
                    async with s.post(HL_INFO, json={"type": "l2Book", "coin": coin}) as r:
                        if r.status == 200:
                            d = await r.json()
                            b, a = d["levels"]
                            bl = [(float(x["px"]), float(x["sz"])) for x in b[:12]]
                            al = [(float(x["px"]), float(x["sz"])) for x in a[:12]]
                            if bl and al and bl[0][0] <= al[0][0] and B.books[sym][vid]["t"] <= req_t:
                                B.books[sym][vid] = dict(bids=bl, asks=al, t=now_ms())
                except Exception:
                    pass

            if need:
                await asyncio.gather(*(one(c, sy, vi) for c, sy, vi in need))
        except Exception:
            pass
        await asyncio.sleep(1.0)


async def ws_lt():
    while True:
        try:
            async with aiohttp.ClientSession() as s, s.ws_connect(LT_WS, heartbeat=25) as ws:
                B.ws_conn["lt"] = True
                B.ws_msg_t["lt"] = now_ms()
                for meta in SYMBOLS:
                    mid = meta.get("lt_id")
                    if mid is not None:
                        await ws.send_json({"type": "subscribe", "channel": f"order_book/{mid}"})
                async for m in ws:
                    t = now_ms()
                    B.ws_msg_t["lt"] = t
                    if m.type != aiohttp.WSMsgType.TEXT:
                        continue
                    d = json.loads(m.data)
                    if d.get("type") == "ping":
                        await ws.send_json({"type": "pong"})
                        continue
                    ob = d.get("order_book")
                    if not ob:
                        continue
                    ch = str(d.get("channel", ""))
                    try:
                        mid = int(ch.replace(":", "/").split("/")[-1])
                    except Exception:
                        continue
                    sym = LT_ID_TO_BASE.get(mid)
                    if not sym:
                        continue
                    if str(d.get("type", "")).startswith("subscribed"):
                        B.lt_b[sym], B.lt_a[sym] = {}, {}
                    bm, am = B.lt_b[sym], B.lt_a[sym]
                    for x in ob.get("bids", []):
                        k, sz = str(x["price"]), float(x["size"])
                        if sz > 0:
                            bm[k] = sz
                        else:
                            bm.pop(k, None)
                    for x in ob.get("asks", []):
                        k, sz = str(x["price"]), float(x["size"])
                        if sz > 0:
                            am[k] = sz
                        else:
                            am.pop(k, None)
                    B.lt_t[sym] = t
                    BOOK_WAKE.set()
                    if bm and am and max(map(float, bm)) >= min(map(float, am)):
                        log.warning("Lighter %s (#%d) crossed book, reconnecting", sym, mid)
                        break
        except Exception as e:
            log.warning("Lighter WS: %s", e)
        finally:
            B.ws_conn["lt"] = False
        await asyncio.sleep(1.5)


async def ws_aster():
    """Single multiplexed Aster Futures WS: partial 10-level orderbook at 100ms for all 12 symbols."""
    streams = "/".join(f"{m['aster'].lower()}@depth10@100ms" for m in SYMBOLS if m.get("aster"))
    url = f"{ASTER_WS}/stream?streams={streams}"
    while True:
        try:
            async with aiohttp.ClientSession() as s, s.ws_connect(url, heartbeat=25) as ws:
                B.ws_conn["aster"] = True
                B.ws_msg_t["aster"] = now_ms()
                # Seed initial REST depth snapshots for quiet off-hours symbols so 12/12 light up immediately
                await asyncio.gather(*(V.refresh_one_book(m["sym"], "aster") for m in SYMBOLS if m.get("aster")), return_exceptions=True)
                async for m in ws:
                    t = now_ms()
                    B.ws_msg_t["aster"] = t
                    if m.type != aiohttp.WSMsgType.TEXT:
                        continue
                    d = json.loads(m.data)
                    dat = d.get("data") if isinstance(d, dict) and "data" in d else d
                    if not isinstance(dat, dict):
                        continue
                    asym = str(dat.get("s") or "").upper()
                    sym = ASTER_SYM_TO_BASE.get(asym)
                    if not sym:
                        continue
                    raw_b = dat.get("b") or dat.get("bids") or []
                    raw_a = dat.get("a") or dat.get("asks") or []
                    bl = sorted(((float(p), float(q)) for p, q in raw_b[:12] if float(q) > 0), key=lambda x: x[0], reverse=True)
                    al = sorted(((float(p), float(q)) for p, q in raw_a[:12] if float(q) > 0), key=lambda x: x[0])
                    if bl and al and bl[0][0] <= al[0][0]:
                        B.books[sym]["aster"] = dict(bids=bl, asks=al, t=t)
                        BOOK_WAKE.set()
        except Exception as e:
            log.warning("Aster WS: %s", e)
        finally:
            B.ws_conn["aster"] = False
        await asyncio.sleep(1.5)


async def ws_edgex():
    """Real-time EdgeX V2 WebSocket depth.15 stream across all enabled US stock perpetuals."""
    edgex_ws_url = ENV("EDGEX_WS_URL", "wss://edgex-quote-prod-v2.edgex.exchange/api/v1/public/ws")
    await asyncio.sleep(1.0)
    while True:
        try:
            if not V.edgex_spec:
                await asyncio.sleep(1.5)
                continue
            edgex_b = {}
            edgex_a = {}
            async with V.session().ws_connect(edgex_ws_url, heartbeat=20, timeout=10) as ws:
                B.ws_conn["edgex"] = True
                B.ws_msg_t["edgex"] = now_ms()
                for sym, sp in list(V.edgex_spec.items()):
                    edgex_b[sym] = {}
                    edgex_a[sym] = {}
                    await ws.send_json({"type": "subscribe", "channel": f"depth.{sp['contract_id']}.15"})
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        continue
                    t_now = now_ms()
                    B.ws_msg_t["edgex"] = t_now
                    data = json.loads(msg.data)
                    mtype = data.get("type")
                    if mtype == "ping":
                        await ws.send_json({"type": "pong", "time": data.get("time", str(t_now))})
                        continue
                    if mtype != "quote-event":
                        continue
                    ch = str(data.get("channel") or "")
                    if not ch.startswith("depth."):
                        continue
                    parts = ch.split(".")
                    sym = V.edgex_cid_to_sym.get(parts[1]) if len(parts) >= 2 else None
                    if not sym:
                        continue
                    rows = (data.get("content") or {}).get("data") or []
                    for bk in (rows if isinstance(rows, list) else [rows]):
                        if not isinstance(bk, dict):
                            continue
                        is_delta = str(bk.get("depthType") or "").upper() == "CHANGED"
                        if not is_delta:
                            edgex_b[sym] = {}
                            edgex_a[sym] = {}
                        for x in (bk.get("bids") or []):
                            px, sz = finite(x.get("price")), finite(x.get("size"))
                            if px is None or sz is None:
                                continue
                            if sz <= 0:
                                edgex_b[sym].pop(px, None)
                            else:
                                edgex_b[sym][px] = sz
                        for x in (bk.get("asks") or []):
                            px, sz = finite(x.get("price")), finite(x.get("size"))
                            if px is None or sz is None:
                                continue
                            if sz <= 0:
                                edgex_a[sym].pop(px, None)
                            else:
                                edgex_a[sym][px] = sz
                        bl = sorted(edgex_b[sym].items(), key=lambda kv: kv[0], reverse=True)[:12]
                        al = sorted(edgex_a[sym].items(), key=lambda kv: kv[0])[:12]
                        if bl and al and bl[0][0] <= al[0][0]:
                            B.books[sym]["edgex"] = dict(bids=bl, asks=al, t=t_now)
                            BOOK_WAKE.set()
        except Exception as e:
            log.warning("ws_edgex: %s", e)
        finally:
            B.ws_conn["edgex"] = False
        await asyncio.sleep(1.5)


async def ws_bp():
    """Real-time Backpack Exchange WebSocket depth.200ms stream with REST snapshot seed & anti-cross self-heal."""
    bp_ws_url = ENV("BACKPACK_WS_URL", "wss://ws.backpack.exchange")
    await asyncio.sleep(1.0)
    while True:
        try:
            if not V.bp_spec:
                await asyncio.sleep(1.5)
                continue
            bp_b = {s: {} for s in V.bp_spec}
            bp_a = {s: {} for s in V.bp_spec}
            last_reseed = {}

            async def seed_one(sym_s: str):
                sp = V.bp_spec.get(sym_s)
                if not sp:
                    return
                try:
                    async with V.session().get(f"{BP_REST}/api/v1/depth", params={"symbol": sp["symbol"], "limit": 20}) as r:
                        if r.status == 200:
                            d = await r.json()
                            bp_b[sym_s] = {float(p): float(q) for p, q in (d.get("bids") or []) if float(q) > 0}
                            bp_a[sym_s] = {float(p): float(q) for p, q in (d.get("asks") or []) if float(q) > 0}
                            bl = sorted(bp_b[sym_s].items(), key=lambda kv: kv[0], reverse=True)[:12]
                            al = sorted(bp_a[sym_s].items(), key=lambda kv: kv[0])[:12]
                            if bl and al and bl[0][0] <= al[0][0]:
                                B.books[sym_s]["bp"] = dict(bids=bl, asks=al, t=now_ms())
                                BOOK_WAKE.set()
                except Exception:
                    pass

            async with V.session().ws_connect(bp_ws_url, heartbeat=20, timeout=10) as ws:
                B.ws_conn["bp"] = True
                B.ws_msg_t["bp"] = now_ms()
                params = [f"depth.200ms.{sp['symbol']}" for sp in V.bp_spec.values()]
                await ws.send_json({"method": "SUBSCRIBE", "params": params})
                # Seed initial full snapshots right after subscribing
                await asyncio.gather(*(seed_one(s) for s in list(V.bp_spec)), return_exceptions=True)

                async def keep_quiet_fresh():
                    while True:
                        await asyncio.sleep(15.0)
                        t_c = now_ms()
                        stale = [s for s in list(V.bp_spec) if t_c - (B.books[s].get("bp") or {}).get("t", 0) > 18_000]
                        if stale:
                            await asyncio.gather(*(seed_one(s) for s in stale), return_exceptions=True)

                fresh_task = asyncio.create_task(keep_quiet_fresh())
                try:
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        t_now = now_ms()
                        B.ws_msg_t["bp"] = t_now
                        raw = json.loads(msg.data)
                        d = raw.get("data") or {}
                        if d.get("e") != "depth":
                            continue
                        sym = V.bp_sym_to_base.get(d.get("s"))
                        if not sym:
                            continue
                        for p_s, q_s in (d.get("b") or []):
                            px, sz = finite(p_s), finite(q_s)
                            if px is None or sz is None:
                                continue
                            if sz <= 0:
                                bp_b[sym].pop(px, None)
                            else:
                                bp_b[sym][px] = sz
                        for p_s, q_s in (d.get("a") or []):
                            px, sz = finite(p_s), finite(q_s)
                            if px is None or sz is None:
                                continue
                            if sz <= 0:
                                bp_a[sym].pop(px, None)
                            else:
                                bp_a[sym][px] = sz
                        bl = sorted(bp_b[sym].items(), key=lambda kv: kv[0], reverse=True)[:12]
                        al = sorted(bp_a[sym].items(), key=lambda kv: kv[0])[:12]
                        if bl and al:
                            if bl[0][0] <= al[0][0]:
                                B.books[sym]["bp"] = dict(bids=bl, asks=al, t=t_now)
                                BOOK_WAKE.set()
                            elif t_now - last_reseed.get(sym, 0) > 3000:
                                last_reseed[sym] = t_now
                                asyncio.create_task(seed_one(sym))
                finally:
                    fresh_task.cancel()
        except Exception as e:
            log.warning("ws_bp: %s", e)
        finally:
            B.ws_conn["bp"] = False
        await asyncio.sleep(1.5)


async def ws_ondo():
    """Real-time Ondo Perps WebSocket depthBooksPerps full-snapshot stream across all 20 US stock perpetuals."""
    ondo_ws_url = ENV("ONDO_WS_URL", "wss://api.ondoperps.xyz/ws")
    await asyncio.sleep(1.0)
    while True:
        try:
            if not V.ondo_spec:
                await asyncio.sleep(1.5)
                continue
            async with V.session().ws_connect(ondo_ws_url, headers={"User-Agent": "anth-bot/1.0"}, heartbeat=20, timeout=10) as ws:
                B.ws_conn["ondo"] = True
                B.ws_msg_t["ondo"] = now_ms()
                mkts = [sp["market"] for sp in V.ondo_spec.values()]
                await ws.send_json({"op": "subscribe", "channel": "depthBooksPerps", "markets": mkts, "limit": 12})

                async def ping_and_fresh():
                    while True:
                        await asyncio.sleep(15.0)
                        try:
                            await ws.send_json({"op": "ping"})
                        except Exception:
                            return
                        t_c = now_ms()
                        stale = [s for s in list(V.ondo_spec) if t_c - (B.books[s].get("ondo") or {}).get("t", 0) > 18_000]
                        if stale:
                            await asyncio.gather(*(V.refresh_one_book(s, "ondo") for s in stale), return_exceptions=True)

                pf_task = asyncio.create_task(ping_and_fresh())
                try:
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        t_now = now_ms()
                        B.ws_msg_t["ondo"] = t_now
                        raw = json.loads(msg.data)
                        if raw.get("type") != "update" or raw.get("channel") != "depthBooksPerps":
                            continue
                        rows = raw.get("data") or []
                        for bk in (rows if isinstance(rows, list) else [rows]):
                            if not isinstance(bk, dict):
                                continue
                            sym = V.ondo_mkt_to_base.get(bk.get("market"))
                            if not sym:
                                continue
                            bl = sorted(((float(p), float(q)) for p, q in (bk.get("bids") or []) if float(q) > 0), key=lambda x: x[0], reverse=True)[:12]
                            al = sorted(((float(p), float(q)) for p, q in (bk.get("asks") or []) if float(q) > 0), key=lambda x: x[0])[:12]
                            if bl and al and bl[0][0] <= al[0][0]:
                                B.books[sym]["ondo"] = dict(bids=bl, asks=al, t=t_now)
                                BOOK_WAKE.set()
                finally:
                    pf_task.cancel()
        except Exception as e:
            log.warning("ws_ondo: %s", e)
        finally:
            B.ws_conn["ondo"] = False
        await asyncio.sleep(1.5)


async def keep_connections_warm():
    """Keep TLS sockets hot on HL Exchange.session and Aster REST session every 8s."""
    await asyncio.sleep(1.5)
    while True:
        if not DRY_RUN:
            try:
                if V.hl is not None:
                    post_fn = getattr(V.hl, "post", None) or V.hl.info.post
                    await asyncio.to_thread(post_fn, "/info", {"type": "l2Book", "coin": "xyz:NVDA"})
            except Exception:
                pass
            try:
                async with V.session().get(f"{ASTER_REST}/fapi/v3/time") as r:
                    await r.read()
                t_w = now_ms()
                stale_ast = [m["sym"] for m in SYMBOLS if m.get("aster") and (t_w - B.get(m["sym"], "aster").get("t", 0) > 14_000)]
                if stale_ast:
                    await asyncio.gather(*(V.refresh_one_book(s, "aster") for s in stale_ast[:4]), return_exceptions=True)
            except Exception:
                pass
        await asyncio.sleep(8.0)


async def auto_settle_pending_bills():
    """Periodic 15s background sweep: drop 0-fill noise recoveries & retry any unsettled trade/recovery bills."""
    try:
        changed = False
        keep = []
        for rec in list(S.recoveries):
            if rec.get("phase") == "closed" and rec.get("flatVerified") is True:
                has_fill = any((finite(o.get("filled")) or 0.0) > 0 for o in (rec.get("opening") or []) + (rec.get("closing") or []))
                if not has_fill and finite(rec.get("u")) is None and not isinstance(rec.get("pnlVerifiedNano"), int):
                    changed = True
                    continue
                if not isinstance(rec.get("pnlVerifiedNano"), int) and rec.get("billSource") != "suspect":
                    if int(rec.get("_billTries", 0)) < 5:
                        rec["_billTries"] = int(rec.get("_billTries", 0)) + 1
                        asyncio.create_task(verify_recovery_bill_async(rec))
                        if _reconcile_recovery_row(rec):
                            changed = True
            keep.append(rec)
        if len(keep) != len(S.recoveries):
            S.recoveries = keep
            changed = True
        for row in S.trades[-30:]:
            if row.get("live") and not isinstance(row.get("pnlVerifiedNano"), int) and not row.get("pendingCloseBasis"):
                if int(row.get("_billTries", 0)) < 5:
                    row["_billTries"] = int(row.get("_billTries", 0)) + 1
                    asyncio.create_task(verify_trade_bill_async(row))
                    if _reconcile_trade_row(row):
                        changed = True
        if changed:
            S.save()
    except Exception:
        pass


async def refresh_positions_funding(force: bool = False):
    """Low-frequency (10m) real funding ledger sync for open positions."""
    if not S.positions:
        return
    now = now_ms()
    changed = False
    for p in list(S.positions):
        if not force and (now - int(p.get("fundingAt") or 0) < 600_000):
            continue
        sym, va, vb = p.get("sym"), p.get("a"), p.get("b")
        if not (sym and va and vb):
            continue
        try:
            fa, fb = await asyncio.gather(
                V.fetch_pos_funding(sym, va, int(p.get("t") or now)),
                V.fetch_pos_funding(sym, vb, int(p.get("t") or now)),
            )
            tot_f = round(float(fa) + float(fb), 6)
            p["fundingAU"] = round(float(fa), 6)
            p["fundingBU"] = round(float(fb), 6)
            p["fundingU"] = tot_f
            p["fundingAt"] = now
            changed = True
        except Exception:
            pass
    if changed:
        S.save_async()


async def poll_balances():
    breach_streak = 0
    last_recon_try = 0.0
    last_bill_sweep = 0.0
    last_fund_sync = 0.0
    while True:
        try:
            res = await V.read_all_accounts()
            if V.ready and not V.startup_reconciled and not S.busy and (time.time() - last_recon_try >= 8.0):
                last_recon_try = time.time()
                await V.reconcile_startup(res)
            if V.ready and (time.time() - last_bill_sweep >= 15.0):
                last_bill_sweep = time.time()
                await auto_settle_pending_bills()
            if V.ready and S.positions and (time.time() - last_fund_sync >= 600.0):
                last_fund_sync = time.time()
                asyncio.create_task(refresh_positions_funding())
            t = now_ms()
            eqs = {}
            all_ok = True
            for wid, r in zip(WALLETS, res):
                if not isinstance(r, tuple) or r[0] is None or not wallet_snapshot_fresh(wid):
                    if wid in ACTIVE_WALLETS:
                        all_ok = False
                else:
                    eqs[wid] = float(r[0])
            if all_ok:
                # v5.0: track ONLY active 3-venue equity (Arcus+Lighter+Aster) so moving/withdrawing HL funds NEVER trips the loss breaker!
                tot = sum(eqs[w] for w in ACTIVE_WALLETS)
                S.loss["last"] = dict(**eqs, total=tot, t=t)
                if not S.loss.get("baseline"):
                    S.loss["baseline"] = dict(**eqs, total=tot, t=t)
                base_tot = float(S.loss["baseline"]["total"])
                net_loss = max(0.0, base_tot - tot)
                S.loss["netLoss"] = net_loss
                S.loss["ready"] = True
                S.loss["anomaly"] = None
                if not S.loss.get("triggered"):
                    if (not S.busy) and (net_loss + 1e-9 >= float(S.loss["limitUsd"])):
                        breach_streak += 1
                        if breach_streak >= 3:
                            S.loss["triggered"] = True
                            S.loss["triggeredAt"] = t
                            S.loss["triggeredLoss"] = net_loss
                            S.alert = "五所合计净亏损已达上限，已停止新开仓；已有持仓仍按止损、回归和到时退出"
                            S.note("err", f"{S.alert} (连续3次核验实亏 {net_loss:.2f}U)")
                            S.save()
                    else:
                        breach_streak = 0
                elif not S.alert:
                    S.alert = "五所合计净亏损已达上限，已停止新开仓；已有持仓仍按止损、回归和到时退出"
            else:
                S.loss["ready"] = False
        except Exception as e:
            S.loss["ready"] = False
            log.warning("poll_balances err: %s", e)
        await asyncio.sleep(4.0)


# ------------------------- Per-Symbol Locks, Graded Backoff & Signal Engine -------------------------

SYM_LOCK = {
    s: dict(locked=False, peakBp=0.0, triggeredAt=0, belowSince=0)
    for s in SYM_ORDER
}
PAIR_COOL = {}
SYM_CLOSE_COOL = {}  # sym -> epoch_ms cooldown after closing that symbol
SYM_HEDGE_COOL = {s: dict(until=0, fails=0, lastAt=0) for s in SYM_ORDER}
SCAN_ROWS = {}
LIVE = {}
CONF = dict(sym=None, pk=None, dir=None, t0=0, n=0)


def mark_pair_backoff(sym: str, pk: str, kind: str, detail: str = "") -> int:
    t = now_ms()
    bkey = f"{sym}:{pk}"
    rec = PAIR_COOL.setdefault(bkey, dict(until=0, fails=0, misses=0, lastMissAt=0, reason=""))
    if kind == "maker_miss":
        rec["until"] = max(rec["until"], t + 12_000)
        rec["reason"] = "0%埋伏撤单轮换"
        return 12
    elif kind == "ioc_miss":
        if t - rec.get("lastMissAt", 0) <= 90_000:
            rec["misses"] = int(rec.get("misses", 0)) + 1
        else:
            rec["misses"] = 1
        rec["lastMissAt"] = t
        sec = [6, 18, 40][min(rec["misses"] - 1, 2)]
        rec["until"] = max(rec["until"], t + sec * 1000)
        rec["reason"] = f"IOC未匹配({rec['misses']})"
        return sec
    elif kind == "precheck":
        rec["until"] = max(rec["until"], t + 5_000)
        rec["reason"] = detail or "复核未过"
        return 5
    elif kind == "reject":
        rec["fails"] = int(rec.get("fails", 0)) + 1
        sec = [10, 30, 120][min(rec["fails"] - 1, 2)]
        rec["until"] = max(rec["until"], t + sec * 1000)
        rec["reason"] = detail or f"拒单退避({rec['fails']})"
        S.note("sys", f"{sym} {pk} 触发退避 {sec}s ({rec['reason']})")
        return sec
    elif kind == "hedge_fail":
        hc = SYM_HEDGE_COOL[sym]
        if t - hc.get("lastAt", 0) <= 1800_000:
            hc["fails"] = int(hc.get("fails", 0)) + 1
        else:
            hc["fails"] = 1
        hc["lastAt"] = t
        sec = 120 if hc["fails"] == 1 else 1200
        hc["until"] = t + sec * 1000
        S.note("err", f"🛡️ {sym} 对冲异常第 {hc['fails']} 次，独立冷却该币种 {sec//60} 分钟（其他币种不受影响）")
        return sec
    return 0


def clear_pair_backoff(sym: str, pk: str):
    bkey = f"{sym}:{pk}"
    if bkey in PAIR_COOL:
        PAIR_COOL[bkey]["fails"] = 0
        PAIR_COOL[bkey]["misses"] = 0
        PAIR_COOL[bkey]["until"] = 0


def pair_backoff_rem_ms(sym: str, pk: str, t: int) -> int:
    hc_rem = SYM_HEDGE_COOL[sym]["until"] - t
    pc_rem = PAIR_COOL.get(f"{sym}:{pk}", {}).get("until", 0) - t
    return max(0, hc_rem, pc_rem)


ASTER_BOUNDS: dict[str, dict] = {}


def record_aster_bound(sym: str, resp) -> tuple[str | None, float | None]:
    """Parse Aster off-hours price band errors (-4217 upper / -4218 lower) and cache for 5 min."""
    txt = str(resp or "")
    m_hi = re.search(r"higher than\s+([0-9]+(?:\.[0-9]+)?)", txt, re.I)
    if m_hi or "-4217" in txt:
        val = finite(m_hi.group(1)) if m_hi else None
        if val and val > 0:
            slot = ASTER_BOUNDS.setdefault(sym, {})
            slot["hi"] = float(val)
            slot["until"] = time.time() + 300.0
            return "hi", float(val)
    m_lo = re.search(r"lower than\s+([0-9]+(?:\.[0-9]+)?)", txt, re.I)
    if m_lo or "-4218" in txt:
        val = finite(m_lo.group(1)) if m_lo else None
        if val and val > 0:
            slot = ASTER_BOUNDS.setdefault(sym, {})
            slot["lo"] = float(val)
            slot["until"] = time.time() + 300.0
            return "lo", float(val)
    return None, None


def aster_bound_blocks(sym: str, sell_aster: bool, buf_bp: float = 5.0) -> bool:
    slot = ASTER_BOUNDS.get(sym)
    if not slot or time.time() > float(slot.get("until") or 0):
        return False
    bid, ask, _ = B.top(sym, "aster")
    if not (bid and ask):
        return False
    frac = max(0.0001, float(buf_bp) / 1e4)
    lo_b, hi_b = slot.get("lo"), slot.get("hi")
    if sell_aster and lo_b and bid <= lo_b * (1.0 + frac):
        return True
    if (not sell_aster) and hi_b and ask >= hi_b * (1.0 - frac):
        return True
    return False


def arcus_bound_blocks(sym: str, sell_arcus: bool, buf_bp: float = 20.0) -> bool:
    sp = V.arc_spec.get(sym)
    if not sp or not sp.get("outside_rth"):
        return False
    bid, ask, _ = B.top(sym, "arcus")
    if not (bid and ask):
        return False
    lo_b, hi_b = sp.get("lower_bound"), sp.get("upper_bound")
    frac = max(0.0005, float(buf_bp) / 1e4)
    if sell_arcus and lo_b and bid <= lo_b * (1.0 + frac):
        return True
    if (not sell_arcus) and hi_b and ask >= hi_b * (1.0 - frac):
        return True
    return False


def pair_entry_req_ob(sym: str, va: str, vb: str, base_ob: float) -> float:
    """v5.0 Pair-aware & ETF-scaled Track-1 IOC entry threshold (Hyperliquid excluded):
    - QQQ / SPY use 0.5x bp scaling.
    - Aster x Lighter (1.25bp IOC open + 0bp Maker exit): exact scaled base_ob.
    - Arcus x Lighter (2.25bp IOC open + 0bp Maker exit): scaled base_ob + 1.0bp.
    - Arcus x Aster (3.5bp+ IOC open + close): scaled base_ob + 2.5bp."""
    sc = sym_bp_scale(sym)
    ob_s = base_ob * sc
    pair_s = {va, vb}
    if pair_s == {"aster", "lt"}:
        return ob_s
    if pair_s == {"arcus", "lt"}:
        return ob_s + 1.0 * sc
    if pair_s == {"arcus", "aster"}:
        return ob_s + 2.5 * sc
    if pair_s == {"xyz", "lt"}:
        return ob_s + 2.0 * sc
    if pair_s == {"xyz", "aster"}:
        return ob_s + 3.0 * sc
    if pair_s == {"xyz", "arcus"}:
        return ob_s + 4.0 * sc
    if "edgex" in pair_s:
        return ob_s + 3.5 * sc
    if "bp" in pair_s:
        return ob_s + 4.0 * sc
    if "ondo" in pair_s:
        return ob_s + 4.0 * sc
    return ob_s + 10.0


_MED_CACHE = {}


def pair_median_with_n(bkey: str, t: int, fallback: float) -> tuple[float, int]:
    win_ms = int(float(S.cfg.get("medMin", 180.0)) * 60_000)
    bmap = S.buckets.get(bkey)
    if not bmap:
        return fallback, 0
    bkt = (t // BUCKET_MS) * BUCKET_MS
    n_raw = len(bmap)
    cached = _MED_CACHE.get(bkey)
    if n_raw >= 20 and cached is not None and cached[0] == bkt and cached[1] == win_ms and cached[2] == n_raw:
        return cached[3], cached[4]
    vals = [v for ts, v in bmap.items() if t - ts <= win_ms]
    n_vals = len(vals)
    if n_vals >= 3:
        med = float(statistics.median(vals))
        _MED_CACHE[bkey] = (bkt, win_ms, n_raw, med, n_vals)
        return med, n_vals
    return fallback, n_vals


def pair_median(bkey: str, t: int, fallback: float) -> float:
    m, _ = pair_median_with_n(bkey, t, fallback)
    return m


def eval_sym_pair(sym: str, va: str, vb: str, t: int, notional: float, strict_age_ms: int | None = None):
    pk = f"{va}_{vb}"
    bkey = f"{sym}:{pk}"
    if not (B.fresh(sym, va, t, strict_age_ms) and B.fresh(sym, vb, t, strict_age_ms)):
        return None
    ba_bid, ba_ask, _ = B.top(sym, va)
    bb_bid, bb_ask, _ = B.top(sym, vb)
    if not (ba_bid and ba_ask and bb_bid and bb_ask):
        return None

    ma = (ba_bid + ba_ask) / 2.0
    mb = (bb_bid + bb_ask) / 2.0
    mid_spr = (ma / mb - 1.0) * 1e4

    # 10-second rolling median sampling (up to 3h window)
    max_ob = float(S.cfg.get("maxOpenBp", 500.0))
    if abs(mid_spr) <= max_ob:
        bkt = (t // BUCKET_MS) * BUCKET_MS
        S.buckets.setdefault(bkey, {})[bkt] = mid_spr
    med, n_med = pair_median_with_n(bkey, t, mid_spr)

    a_sell_px, a_bid_dep, a_sell_marg = B.vwap_depth_marginal(sym, va, False, notional)
    a_buy_px, a_ask_dep, a_buy_marg = B.vwap_depth_marginal(sym, va, True, notional)
    b_sell_px, b_bid_dep, b_sell_marg = B.vwap_depth_marginal(sym, vb, False, notional)
    b_buy_px, b_ask_dep, b_buy_marg = B.vwap_depth_marginal(sym, vb, True, notional)

    min_dep = notional * 1.2
    if a_sell_px and b_buy_px and a_bid_dep >= min_dep and b_ask_dep >= min_dep:
        spr_s = (a_sell_px / b_buy_px - 1.0) * 1e4
        dev_s = spr_s - med
        dep_ok_s = True
    else:
        spr_s = (ba_bid / bb_ask - 1.0) * 1e4
        dev_s = spr_s - med
        dep_ok_s = False

    if a_buy_px and b_sell_px and a_ask_dep >= min_dep and b_bid_dep >= min_dep:
        spr_l = (a_buy_px / b_sell_px - 1.0) * 1e4
        dev_l = med - spr_l
        dep_ok_l = True
    else:
        spr_l = (ba_ask / bb_bid - 1.0) * 1e4
        dev_l = med - spr_l
        dep_ok_l = False

    fee_bp = pair_rt_fee_bp(va, vb, sym)
    raw_edge_s = spr_s
    raw_edge_l = -spr_l
    # v5.4 IRON LAW #1: NEVER sell the cheaper exchange and buy the more expensive exchange!
    # Require raw_edge >= 0.0 (sell_px >= buy_px) even when rolling basis median is warmed up!
    if n_med >= 18:
        edge_s = dev_s if raw_edge_s >= 0.0 else min(raw_edge_s, dev_s)
        edge_l = dev_l if raw_edge_l >= 0.0 else min(raw_edge_l, dev_l)
    else:
        edge_s = min(raw_edge_s, dev_s)
        edge_l = min(raw_edge_l, dev_l)

    best_dir = "S" if edge_s >= edge_l else "L"
    best_dev = edge_s if best_dir == "S" else edge_l
    best_raw = raw_edge_s if best_dir == "S" else raw_edge_l
    best_spr = spr_s if best_dir == "S" else spr_l
    dep_ok = dep_ok_s if best_dir == "S" else dep_ok_l
    net_dev = best_dev - fee_bp

    if best_dir == "S":
        vwap_a = a_sell_px or ba_bid
        vwap_b = b_buy_px or bb_ask
        marg_a = a_sell_marg or vwap_a
        marg_b = b_buy_marg or vwap_b
    else:
        vwap_a = a_buy_px or ba_ask
        vwap_b = b_sell_px or bb_bid
        marg_a = a_buy_marg or vwap_a
        marg_b = b_sell_marg or vwap_b

    bound_blocked = False
    if va == "arcus":
        bound_blocked = arcus_bound_blocks(sym, sell_arcus=(best_dir == "S"))
    elif vb == "arcus":
        bound_blocked = arcus_bound_blocks(sym, sell_arcus=(best_dir == "L"))
    if not bound_blocked:
        if va == "aster":
            bound_blocked = aster_bound_blocks(sym, sell_aster=(best_dir == "S"))
        elif vb == "aster":
            bound_blocked = aster_bound_blocks(sym, sell_aster=(best_dir == "L"))

    return dict(
        sym=sym, pk=pk, bkey=bkey, a=va, b=vb,
        pairLabel=f"{VENUE_SHORT[va]} × {VENUE_SHORT[vb]}",
        midSpr=mid_spr, med=med, dir=best_dir,
        dev=best_dev, rawEdge=best_raw, spr=best_spr, feeBp=fee_bp, netDev=net_dev,
        vwapA=vwap_a, vwapB=vwap_b, margA=marg_a, margB=marg_b,
        depOk=dep_ok, boundBlocked=bound_blocked,
        coolRemMs=pair_backoff_rem_ms(sym, pk, t),
        minDep=min(a_bid_dep, b_ask_dep) if best_dir == "S" else min(a_ask_dep, b_bid_dep),
    )


def update_sym_lock(sym: str, evals: list, t: int):
    lk = SYM_LOCK[sym]
    if not evals:
        return lk, 0.0
    max_ob = float(S.cfg.get("maxOpenBp", 500.0))
    unlock_ms = max(0.0, float(S.cfg.get("unlockSec", 10.0))) * 1000.0
    cur_max = max((max(abs(e["midSpr"]), abs(e["dev"])) for e in evals), default=0.0)
    if cur_max > max_ob:
        if not lk["locked"]:
            S.note("err", f"⚠️ {sym} 价差 {cur_max:.1f}bp 超过风控上限 {max_ob:g}bp，已锁定该币种等待回落")
            lk["triggeredAt"] = t
            lk["peakBp"] = cur_max
        else:
            lk["peakBp"] = max(lk["peakBp"], cur_max)
        lk["locked"] = True
        lk["belowSince"] = 0
    elif lk["locked"]:
        if lk["belowSince"] == 0:
            lk["belowSince"] = t
        elif t - lk["belowSince"] >= unlock_ms:
            S.note("sys", f"✅ {sym} 价差回落至 {cur_max:.1f}bp（≤{max_ob:g}bp 稳定 {unlock_ms/1000:g}s），风控锁解除")
            lk["locked"] = False
            lk["peakBp"] = 0.0
            lk["belowSince"] = 0
    return lk, cur_max


def loss_blocked():
    if getattr(S, "entryIntent", None):
        return True, "开仓回报尚待核对，暂不新开仓"
    if not V.startup_reconciled or any(p.get("closing") or p.get("reconcileRequired") for p in S.positions):
        return True, "仓位尚待核对，暂不新开仓"
    if not all(wallet_snapshot_fresh(w) for w in ACTIVE_WALLETS):
        return True, "等待有效账户快照，暂不新开仓"
    if S.loss.get("triggered"):
        return True, "三所合计净亏损已达上限，已停止新开仓"
    last = S.loss.get("last")
    if not S.loss.get("ready") or not last or now_ms() - last.get("t", 0) > EQUITY_MAX_AGE_MS:
        return True, "三所权益尚未刷新就绪，暂不新开仓"
    return False, None


def entry_price_limits(first_buy, first_price, hedge_marginal, hedge_reference, tick, edge_bp, slip_bp):
    """Freeze both wire limits before exposure. Prices are in the same quote currency."""
    inputs = (first_price, hedge_marginal, hedge_reference, tick, edge_bp, slip_bp)
    if any(v is None or not math.isfinite(float(v)) for v in inputs):
        return None
    first, marginal, reference, step, edge, slip = (Decimal(str(v)) for v in inputs)
    if min(first, marginal, reference, step) <= 0 or min(edge, slip) < 0:
        return None
    ratio = 1 + edge / 10000
    if first_buy:
        # Hedge is a sale. Its lowest permitted tick must exceed every possible first fill.
        raw = max(first * ratio, reference * (1 - slip / 10000))
        ticks = max((raw / step).to_integral_value(rounding=ROUND_UP), first // step + 1)
        hedge = ticks * step
        if marginal < hedge:
            return None
    else:
        # Hedge is a purchase. Never round its upper limit outwards to a dearer tick.
        raw = min(first / ratio, reference * (1 + slip / 10000))
        ticks = min((raw / step).to_integral_value(rounding=ROUND_DOWN),
                    (first / step).to_integral_value(rounding=ROUND_UP) - 1)
        hedge = ticks * step
        if hedge <= 0 or marginal > hedge:
            return None
    return first, hedge


def choose_leg1(sym: str, va: str, vb: str, t: int):
    if "lt" in (va, vb):
        return (vb if va == "lt" else va), "先锁定对侧盘口，再以限价对冲 Lighter"
    return ("arcus" if "arcus" in (va, vb) else va), "首腿限价成交后再对冲"


def choose_maker_leg(sym: str, va: str, vb: str, t: int):
    """v5.0 0% Maker Standing Trap Leg-1 selector (Hyperliquid excluded):
    1. Aster GTX (27ms, 0% Maker) x Lighter (0% Taker) -> 0.00bp 4-leg total fee!
    2. Arcus ALO (75ms, 0% Maker) x Lighter (0% Taker) -> 0.00bp 4-leg total fee!
    3. Arcus ALO (75ms, 0% Maker) x Aster (27ms 1.25bp IOC) -> fast 27ms hedge!"""
    pair_s = {va, vb}
    if pair_s == {"aster", "lt"}:
        return "aster", "Aster 27ms 0%挂单→LT零费对冲(4腿0费)"
    if pair_s == {"arcus", "lt"}:
        return "arcus", "Arcus 75ms 0%挂单→LT零费对冲(4腿0费)"
    if pair_s == {"arcus", "aster"}:
        return "arcus", "Arcus 75ms 0%埋伏→Aster 27ms秒锁"
    return None, "仅允许三所快轨挂单"


def choose_exit_leg1(sym: str, va: str, vb: str, urgent: bool = False):
    """v5.0 Exit Leg-1 selector:
    - Non-urgent take-profit on Lighter pairs: close FAST venue (Aster 27ms / Arcus 75ms) with 0% Maker Reduce-Only FIRST,
      then close Lighter at 0.00% Market -> 0.0000U exit fee & 10x faster anti-sniper cancel!
    - Urgent stop-loss / forced close: parallel close both legs."""
    if not urgent and "lt" in (va, vb):
        return vb if va == "lt" else va
    speed_rank = {"aster": 0, "arcus": 1, "lt": 2, "xyz": 3, "io": 3}
    if urgent:
        return va if speed_rank.get(va, 9) <= speed_rank.get(vb, 9) else vb
    return va if speed_rank.get(va, 0) >= speed_rank.get(vb, 0) else vb


def maker_eval_net_bp(ev: dict, maker_leg: str) -> float:
    """True 4-leg net edge for v5.0 Maker entries:
    - Aster x Lighter & Arcus x Lighter: 0% Maker open + 0% LT hedge + 0% Maker exit + 0% LT exit = 0.00bp total fee!
    - Arcus x Aster: 0% Arcus open + 1.25bp Aster hedge + Double-IOC exit = full 3-taker-leg cost."""
    pair_s = {ev["a"], ev["b"]}
    if pair_s in ({"aster", "lt"}, {"arcus", "lt"}):
        return round(float(ev["dev"]), 2)
    saved_entry_fee = venue_fee_pct(maker_leg, ev["sym"]) * 100.0
    eff_fee = max(0.0, float(ev["feeBp"]) - saved_entry_fee)
    return round(float(ev["dev"]) - eff_fee, 2)


def compute_live_trap_px(ev: dict, maker_leg: str, req_dev_bp: float) -> tuple[float | None, float]:
    """Compute exact passive Post-Only trap price on `maker_leg` guaranteeing >= `req_dev_bp` basis edge
    against live `leg2` VWAP. Returns `(trap_px_or_None, dist_from_bbo_bp)`.
    v5.1: Requires live `dev >= 0.0` (leaning in our favor!) and tight standoff (`<= 4.0bp`, QQQ/SPY `<= 2.5bp`)
    to avoid useless REST order churn on flat/negative-edge books."""
    sym, va, vb, dir_ = ev["sym"], ev["a"], ev["b"], ev["dir"]
    is_buy = (dir_ == "L") if maker_leg == va else (dir_ == "S")
    b1, a1, _ = B.top(sym, maker_leg)
    if not (b1 and a1 and b1 > 0 and a1 >= b1):
        return None, 999.0
    med = float(ev["med"])
    # Current live deviation already satisfies req_dev_bp -> post right at BBO ONLY if Buy-Low/Sell-High!
    if float(ev["dev"]) >= req_dev_bp:
        bbo_px = b1 if is_buy else a1
        ref_other = float(ev["vwapB"]) if maker_leg == va else float(ev["vwapA"])
        if (is_buy and bbo_px <= ref_other) or ((not is_buy) and bbo_px >= ref_other):
            return bbo_px, 0.0
    # Require positive leaning edge before resting proactive trap (no churning on flat/negative books!)
    if float(ev["dev"]) < 0.0:
        return None, 999.0
    max_dist = 2.5 if sym in ETF_HALF_SYMS else 4.0
    # Compute target price on maker_leg so (a / b - 1)*1e4 reaches med +/- req_dev_bp
    # v5.4 IRON LAW #1: trap price MUST ALSO satisfy Buy-Low / Sell-High (buy_px <= sell_px)!
    if maker_leg == va:
        px_b = float(ev["vwapB"])
        if dir_ == "L":
            # Buy va, Sell vb -> must have tgt <= px_b!
            tgt = min(px_b, px_b * (1.0 + (med - req_dev_bp) / 1e4))
            dist_bp = (b1 / tgt - 1.0) * 1e4 if tgt > 0 else 999.0
            if tgt <= b1 and tgt <= px_b and 0.0 <= dist_bp <= max_dist:
                return tgt, round(dist_bp, 2)
        else:
            # Sell va, Buy vb -> must have tgt >= px_b!
            tgt = max(px_b, px_b * (1.0 + (med + req_dev_bp) / 1e4))
            dist_bp = (tgt / a1 - 1.0) * 1e4 if a1 > 0 else 999.0
            if tgt >= a1 and tgt >= px_b and 0.0 <= dist_bp <= max_dist:
                return tgt, round(dist_bp, 2)
    else:
        px_a = float(ev["vwapA"])
        if dir_ == "S":
            # Buy vb, Sell va -> must have tgt <= px_a!
            tgt = min(px_a, px_a / (1.0 + (med + req_dev_bp) / 1e4))
            dist_bp = (b1 / tgt - 1.0) * 1e4 if tgt > 0 else 999.0
            if tgt <= b1 and tgt <= px_a and 0.0 <= dist_bp <= max_dist:
                return tgt, round(dist_bp, 2)
        else:
            # Sell vb, Buy va -> must have tgt >= px_a!
            tgt = max(px_a, px_a / (1.0 + (med - req_dev_bp) / 1e4))
            dist_bp = (tgt / a1 - 1.0) * 1e4 if a1 > 0 else 999.0
            if tgt >= a1 and tgt >= px_a and 0.0 <= dist_bp <= max_dist:
                return tgt, round(dist_bp, 2)
    return None, 999.0


def maker_slot_cap() -> int:
    """Reserve 1 VIP slot for Track-1 bursts when maxConcurrent >= 3; allow full capacity when <= 2."""
    mc = max_concurrent()
    return (mc - 1) if mc >= 3 else mc


def alo_quote_stale(sym: str, vid: str, px: float, is_buy: bool, leg2: str, dir_: str, va: str, vb: str, ob: float, entry_med: float, ref_leg2: float | None, strict: bool = True, reduce_only: bool = False, leader_vid: str | None = None, ref_leader: float | None = None, is_trap: bool = False) -> str | None:
    """v5.0 Real-Time Anti-Sniper Guard with 3rd-Venue Consensus Leader Protection:
    - Cancels in 27ms (Aster) / 75ms (Arcus) if hedge leg OR 3rd-venue leader moves adversely >= 1.5bp!
    - Supports both opening standing traps and zero-fee reduce-only exits."""
    b1, a1, _ = B.top(sym, vid)
    b2, a2, _ = B.top(sym, leg2)
    if not (b1 and a1 and b2 and a2 and px > 0):
        return None
    # 1. Own venue BBO moved far away from resting quote (traps allow wider standoff up to 8bp)
    drift_bp = ((b1 / px - 1.0) * 1e4) if is_buy else ((1.0 - a1 / px) * 1e4)
    max_drift = 8.0 if is_trap else (3.0 if reduce_only else (2.5 if strict else 4.0))
    if drift_bp > max_drift:
        return f"盘口偏离{drift_bp:.1f}bp"
    # 2. Opposite hedge venue jumped adversely against our future hedge direction
    buy2 = not is_buy
    h2 = a2 if buy2 else b2
    if ref_leg2 and ref_leg2 > 0:
        adv_bp = ((h2 / ref_leg2 - 1.0) * 1e4) if buy2 else ((1.0 - h2 / ref_leg2) * 1e4)
        if adv_bp >= (1.5 if (strict or reduce_only) else 3.0):
            return f"对冲腿{leg2}反向跳{adv_bp:.1f}bp"
    # 3. 3rd-venue leader (e.g. Aster 27ms when quoting Arcus, or Arcus when quoting Aster->Lighter) jumped adversely!
    if leader_vid and ref_leader and ref_leader > 0:
        lb, la, _ = B.top(sym, leader_vid)
        if lb and la:
            lpx = la if buy2 else lb
            l_adv = ((lpx / ref_leader - 1.0) * 1e4) if buy2 else ((1.0 - lpx / ref_leader) * 1e4)
            if l_adv >= 1.5:
                return f"领跑所{leader_vid}反向跳{l_adv:.1f}bp"
    if reduce_only:
        return None
    # 4. Median-adjusted effective edge at our exact resting price collapsed below threshold
    cur_a = px if vid == va else (a2 if dir_ == "L" else b2)
    cur_b = px if vid == vb else (b2 if dir_ == "L" else a2)
    cur_spr = (cur_a / cur_b - 1.0) * 1e4
    cur_eff = (cur_spr - entry_med) if dir_ == "S" else (entry_med - cur_spr)
    floor = ob - (1.0 if strict else 2.5)
    if cur_eff < floor:
        return f"净偏离缩至{cur_eff:.1f}bp<{floor:.1f}bp"
    return None


def should_yield_maker_quote(quoting_sym: str, t: int) -> bool:
    """Instant preemption (<150ms) so a resting Track-2 ALO/GTX quote NEVER delays:
    1) Any open position hitting stop-loss / take-profit / soft-profit exit, OR
    2) Any unheld symbol suddenly spiking >= openBp (Track-1 burst opportunity)."""
    max_hold_min = float(S.cfg.get("maxHoldMin", 0.0))
    max_hold_ms = max_hold_min * 60_000.0 if max_hold_min > 0 else 0.0
    for p in list(S.positions):
        held = t - p["t"]
        if max_hold_ms > 0 and held >= max_hold_ms:
            return True
        sym, va, vb, dir_ = p["sym"], p["a"], p["b"], p["dir"]
        if B.fresh(sym, va, t) and B.fresh(sym, vb, t):
            vw_a, _ = B.vwap_and_depth(sym, va, dir_ != "L", p["N"])
            vw_b, _ = B.vwap_and_depth(sym, vb, dir_ == "L", p["N"])
            if vw_a and vw_b:
                ex_spr = (vw_a / vw_b - 1.0) * 1e4
                sa = 1 if dir_ == "L" else -1
                gross_u = sa * p["qty"] * (vw_a - p["pxA"]) - sa * p["qty"] * (vw_b - p["pxB"])
                bp_net = (gross_u - p["N"] * p["feeBp"] / 1e4) / max(1.0, p["N"]) * 1e4
                sc = sym_bp_scale(sym)
                if bp_net <= -float(S.cfg.get("stopBp", 80.0)) * sc:
                    return True
                why, _ = evaluate_exit_stage(dict(p), ex_spr, bp_net, held, t)
                if why:
                    return True
    # Preempt immediately if any unheld enabled symbol hits Track-1 burst threshold
    ob = float(S.cfg.get("openBp", 8.0))
    min_net = float(S.cfg.get("minProfitBp", 3.5))
    max_ob = float(S.cfg.get("maxOpenBp", 500.0))
    N = plan_notional()
    held_sv = held_sym_venues()
    for sym in enabled_set():
        if SYM_LOCK[sym]["locked"] or SYM_CLOSE_COOL.get(sym, 0) > t:
            continue
        sc = sym_bp_scale(sym)
        for va, vb in sym_pairs(sym):
            if pair_conflicts_held(sym, va, vb, held_sv):
                continue
            ev = eval_sym_pair(sym, va, vb, t, N)
            req_ob_p = pair_entry_req_ob(sym, va, vb, ob)
            if (ev and ev["depOk"] and not ev["boundBlocked"] and ev["coolRemMs"] <= 0 and
                    ev["dev"] >= req_ob_p and ev["netDev"] >= min_net * sc and max(abs(ev["midSpr"]), abs(ev["dev"])) <= max_ob):
                return True
    return False


async def auto_flatten_stray_orphans(target_sym: str | None = None) -> bool:
    """v5.2 Anti-Bleeding Orphan Watchdog:
    If any active venue holds an untracked single-leg position NOT belonging to `S.positions`,
    re-verify via fresh account read and IMMEDIATELY reduce-only IOC flatten it to 0 instead of
    halting and letting a naked $80 directional position bleed for hours!
    Returns True if all stray orphans are cleared, False if manual intervention is required."""
    tracked = set()
    intent = getattr(S, "entryIntent", None)
    if intent:
        tracked.update((intent["sym"], v) for v in (intent["a"], intent["b"]))
    for p in S.positions:
        tracked.add((p["sym"], p["a"]))
        tracked.add((p["sym"], p["b"]))
    for sl in getattr(S, "single_legs", []):
        tracked.add((sl["sym"], sl["vid"]))
    cands = [
        (s, v, q) for s, v, q in any_open_positions()
        if (s, v) not in tracked and (target_sym is None or s == target_sym)
    ]
    if not cands:
        return True
    account_readers = {"arcus": V.read_arcus, "aster": V.read_aster, "lt": V.read_lt}
    all_cleared = True
    for s, v, _ in cands:
        try:
            await account_readers[v]()
            cur_q = cached_pos(s, v)
            if cur_q == 0:
                continue
            S.note("err", f"检测到未登记仓位 {s}/{v} qty={cur_q:g}，复核后只减仓")
            SYM_CLOSE_COOL[s] = max(SYM_CLOSE_COOL.get(s, 0), now_ms() + 60_000)
            for _ in range(2):
                if not B.fresh(s, v, now_ms(), EXEC_FRESH_MS):
                    await V.refresh_one_book(s, v)
                if not B.fresh(s, v, now_ms(), EXEC_FRESH_MS):
                    raise RuntimeError("缺少有效价格")
                bid, ask, _ = B.top(s, v)
                await V.order(s, v, abs(cur_q), cur_q < 0, ask if cur_q < 0 else bid,
                              35.0, True, pre_pos=cur_q)
                await asyncio.sleep(0.45)
                await account_readers[v]()
                cur_q = cached_pos(s, v)
                if cur_q == 0:
                    break
            if cur_q != 0:
                raise RuntimeError(f"残量 {cur_q:g}")
            S.note("sys", f"{s}/{v} 孤仓已核实归零")
        except Exception as err:
            all_cleared = False
            msg = f"{s}/{v} 未登记仓位尚待核实（{type(err).__name__}: {err}），下轮继续重试"
            log.warning("%s", msg)
            S.note("err", msg)
    S.save()
    return all_cleared


def entry_order_intent(intent, key, vid, qty, is_buy, via, *, persist: bool = True):
    rows = intent[key]
    order = dict(venue=vid, requestedQty=qty, isBuy=is_buy, via=via, terminal=False)
    if vid == "lt":
        order["clientOrderId"] = secrets.randbelow((1 << 40) - 1) + 1
    rows.append(order)
    S.entryIntent = intent
    if persist:
        S.save_wal()  # <0.3ms atomic WAL before the request can leave this process
    return order


def save_order_evidence(order, receipt, *, persist: bool = True):
    if not isinstance(receipt, dict):
        return
    for name in ("oid", "clientOrderId", "filled", "avgPx", "priceConfirmed", "terminal", "quantityConfirmed"):
        if receipt.get(name) is not None:
            order[name] = receipt[name]
    # No-send price-band, precision and rejection paths have a definite zero.
    if receipt.get("terminal") and receipt.get("filled") == 0:
        order["quantityConfirmed"] = True
    if not order.get("priceConfirmed"):
        order["avgPx"] = None
    if persist:
        S.save_wal()
        S.save_async()


def _infer_order_fee_pct(sym, order):
    fee = finite(order.get("feePct"))
    if fee is not None:
        return fee
    venue = order.get("venue")
    if order.get("via") == "ALO":
        if venue in ("arcus", "aster"):
            return close_maker_fee_pct(venue, sym)
        return 0.0
    return finite(venue_fee_pct(venue, sym)) or 0.0


def price_entry_recovery(record):
    # Every leg must be accounted for before assigning even an estimated PnL.
    qty_by_venue = {}
    cash = fees = 0.0
    sym = record.get("sym")
    for order in (record.get("opening") or []) + (record.get("closing") or []):
        if not order.get("terminal") or not order.get("quantityConfirmed"):
            return False
        qty = finite(order.get("filled"))
        if qty is None or qty < 0:
            return False
        if not qty:
            continue
        px = finite(order.get("avgPx"))
        if not order.get("priceConfirmed") or not px or px <= 0:
            return False
        venue = order["venue"]
        fee = _infer_order_fee_pct(sym, order)
        signed = Decimal(str(qty)) * (1 if order["isBuy"] else -1)
        qty_by_venue[venue] = qty_by_venue.get(venue, Decimal(0)) + signed
        cash -= float(signed) * px
        fees += qty * px * fee / 100
    if not any(qty_by_venue.values()):
        record.update(grossU=round(cash, 8), estimatedFees=round(fees, 8), u=round(cash - fees, 8),
                      pendingPnl=False)
        return True
    return False


def _reconcile_trade_row(row):
    if not isinstance(row, dict) or not row.get("live"):
        return False
    if row.get("pendingCloseBasis") or finite(row.get("u")) is None:
        return False
    changed = False
    k = (row.get("t"), row.get("sym"), row.get("pk"))
    if k in _VERIFIED_ROUND_NANOS:
        pnl_nano = _VERIFIED_ROUND_NANOS[k]
        src = "exchange_api"
    elif row.get("billSource") == "exchange_api" and isinstance(row.get("pnlVerifiedNano"), int) and not isinstance(row.get("pnlVerifiedNano"), bool):
        pnl_nano = row["pnlVerifiedNano"]
        src = "exchange_api"
    else:
        pnl_nano = int(round(float(row["u"]) * 1_000_000_000))
        src = row.get("billSource") or "receipt"
    if row.get("pnlVerifiedNano") != pnl_nano:
        row["pnlVerifiedNano"] = pnl_nano
        changed = True
    if row.get("billSource") != src:
        row["billSource"] = src
        changed = True
    if not row.get("ledgerLastVerifiedAt"):
        row["ledgerLastVerifiedAt"] = int(row.get("t") or now_ms())
        changed = True
    ubal = finite(row.get("uBal"))
    if ubal is not None:
        delta_nano = int(round(ubal * 1_000_000_000))
        gap_nano = delta_nano - pnl_nano
        status = "matched" if abs(gap_nano) <= 50_000_000 else "difference"
        rev = dict(status=status, count=1, deltaNano=delta_nano, ledgerNano=pnl_nano, gapNano=gap_nano)
    else:
        rev = dict(status="historical")
    if row.get("equityReview") != rev:
        row["equityReview"] = rev
        changed = True
    return changed


def _sum_order_notional_nano(orders):
    tot = 0.0
    for o in (orders or []):
        q = finite(o.get("filled"))
        px = finite(o.get("avgPx"))
        if q is not None and px is not None and q > 0 and px > 0:
            tot += q * px
    return int(round(tot * 1_000_000_000))


def _is_suspect_recovery_pnl(rec, u_val):
    # Never discard confirmed real fills based on % move; only reject non-finite or absurd >50% corrupted glitches.
    if u_val is None or not math.isfinite(u_val):
        return True
    open_not = _sum_order_notional_nano(rec.get("opening")) / 1e9
    close_not = _sum_order_notional_nano(rec.get("closing")) / 1e9
    base_not = max(open_not, close_not, 1.0)
    return abs(u_val) > max(base_not * 0.50, 50.0) and rec.get("billSource") != "exchange_api"


def _reconcile_recovery_row(rec):
    if not isinstance(rec, dict):
        return False
    if rec.get("flatVerified") is not True or rec.get("phase") != "closed":
        return False
    changed = False
    if finite(rec.get("u")) is None:
        if price_entry_recovery(rec):
            changed = True
    u_val = finite(rec.get("u"))
    if u_val is None:
        return changed
    opening_nano = _sum_order_notional_nano(rec.get("opening"))
    closing_nano = _sum_order_notional_nano(rec.get("closing"))
    fee_nano = int(round((finite(rec.get("estimatedFees")) or 0.0) * 1_000_000_000))
    prev_settle = rec.get("recoverySettlement") or {}
    verified_at = prev_settle.get("verifiedAt") or int(rec.get("resolvedAt") or rec.get("t") or now_ms())
    if _is_suspect_recovery_pnl(rec, u_val):
        if rec.get("billSource") != "suspect" or rec.get("pnlVerifiedNano") is not None:
            rec["billSource"] = "suspect"
            rec["pnlVerifiedNano"] = None
            rec["recoverySettlement"] = dict(openingNano=opening_nano, closingNano=closing_nano,
                                             feeNano=fee_nano, netNano=None, verifiedAt=verified_at, suspect=True)
            changed = True
        return changed
    net_nano = int(round(u_val * 1_000_000_000))
    src = rec.get("billSource") or "receipt"
    settle = dict(openingNano=opening_nano, closingNano=closing_nano, feeNano=fee_nano, netNano=net_nano, verifiedAt=verified_at)
    if rec.get("pnlVerifiedNano") != net_nano:
        rec["pnlVerifiedNano"] = net_nano
        changed = True
    if rec.get("billSource") != src:
        rec["billSource"] = src
        changed = True
    if rec.get("recoverySettlement") != settle:
        rec["recoverySettlement"] = settle
        changed = True
    return changed


async def verify_trade_bill_async(record):
    """Fast (<1.5s) real exchange fill/commission reconciliation for a closed trade."""
    try:
        sym = record.get("sym")
        orders = record.get("closeOrders") or []
        if not sym or not orders:
            return
        tasks = [V.fetch_order_bill(sym, o["venue"], o) for o in orders if o.get("venue")]
        bills = await asyncio.gather(*tasks, return_exceptions=True)
        real_fees = 0.0
        api_hits = 0
        for o, bill in zip([o for o in orders if o.get("venue")], bills):
            if isinstance(bill, dict) and bill.get("source") == "exchange_api":
                api_hits += 1
                if finite(bill.get("avgPx")) and bill["avgPx"] > 0:
                    o["avgPx"] = bill["avgPx"]
                    o["priceConfirmed"] = True
                if finite(bill.get("filled")) and bill["filled"] > 0:
                    o["filled"] = bill["filled"]
                    o["quantityConfirmed"] = True
                if finite(bill.get("feeUsd")) is not None:
                    o["realFeeUsd"] = bill["feeUsd"]
                    real_fees += float(bill["feeUsd"])
        if api_hits > 0:
            # Update fee with exact exchange commission for close legs + entry fee estimate
            entry_fee = max(0.0, float(record.get("fees") or 0.0) - real_fees) if real_fees > 0 else float(record.get("fees") or 0.0)
            if real_fees > 0 and record.get("fees") is not None:
                old_fee = float(record["fees"])
                # Close fee is roughly half of round-trip fee when entry wasn't 0% maker; use real close fee cleanly
                new_total_fee = round(real_fees + (0.0 if record.get("track") == "maker" else old_fee * 0.5), 6)
                diff = new_total_fee - old_fee
                if finite(record.get("u")) is not None:
                    record["u"] = round(float(record["u"]) - diff, 6)
                record["fees"] = new_total_fee
            record["billSource"] = "exchange_api"
            record["pnlVerifiedNano"] = int(round(float(record["u"]) * 1_000_000_000)) if finite(record.get("u")) is not None else record.get("pnlVerifiedNano")
            record["ledgerLastVerifiedAt"] = now_ms()
            _reconcile_trade_row(record)
            S.save()
    except Exception:
        pass


async def verify_recovery_bill_async(rec):
    """Fast (<1.5s) real exchange fill/commission reconciliation for a closed recovery."""
    try:
        sym = rec.get("sym")
        all_orders = (rec.get("opening") or []) + (rec.get("closing") or [])
        if not sym or not all_orders:
            return
        valid = [o for o in all_orders if o.get("venue") and (o.get("oid") or o.get("clientOrderId"))]
        if not valid:
            return
        bills = await asyncio.gather(*(V.fetch_order_bill(sym, o["venue"], o) for o in valid), return_exceptions=True)
        api_hits = 0
        cash = 0.0
        real_fees = 0.0
        qty_by_venue = {}
        for o, bill in zip(valid, bills):
            if isinstance(bill, dict) and bill.get("source") == "exchange_api":
                api_hits += 1
                o["filled"] = bill["filled"]
                o["avgPx"] = bill["avgPx"]
                o["quantityConfirmed"] = True
                o["priceConfirmed"] = True
                o["terminal"] = True
                o["realFeeUsd"] = bill.get("feeUsd", 0.0)
        if api_hits > 0:
            all_ok = True
            for o in all_orders:
                q = finite(o.get("filled")) or 0.0
                if q <= 0:
                    continue
                px = finite(o.get("avgPx"))
                if not px or px <= 0:
                    all_ok = False
                    break
                signed = Decimal(str(q)) * (1 if o.get("isBuy") else -1)
                v = o["venue"]
                qty_by_venue[v] = qty_by_venue.get(v, Decimal(0)) + signed
                cash -= float(signed) * px
                if finite(o.get("realFeeUsd")) is not None:
                    real_fees += float(o["realFeeUsd"])
                else:
                    real_fees += q * px * _infer_order_fee_pct(sym, o) / 100.0
            if all_ok and not any(abs(v) > Decimal("0.005") for v in qty_by_venue.values()):
                net = round(cash - real_fees, 8)
                rec.update(grossU=round(cash, 8), estimatedFees=round(real_fees, 8), u=net,
                           pendingPnl=False, billSource="exchange_api")
                rec["pnlVerifiedNano"] = int(round(net * 1_000_000_000))
                _reconcile_recovery_row(rec)
                S.save()
    except Exception:
        pass


def _reconcile_all_settled(trades, recoveries):
    changed = False
    for row in (trades or []):
        if _reconcile_trade_row(row):
            changed = True
    for rec in (recoveries or []):
        if _reconcile_recovery_row(rec):
            changed = True
    return changed


def entry_order_fee(sym, vid, maker):
    if not maker:
        return finite(venue_fee_pct(vid, sym))
    if vid not in ("arcus", "aster"):
        return None
    spec = (V.arc_spec if vid == "arcus" else V.aster_spec).get(sym) or {}
    return finite(spec.get("maker_pct"))


async def resolve_entry_intent():
    intent = S.entryIntent
    if not intent:
        return
    await recover_entry(intent["sym"], intent["pk"], intent["a"], intent["b"],
                        intent["preA"], intent["preB"], intent["buyA"], intent["qty"],
                        intent.get("reason") or "恢复中断的开仓")


async def _handoff_single_leg(sym, va, vb, vid, rem, intent, reason):
    if abs(rem) < 1e-4:
        return None
    buy = (rem > 0)
    qty_sl = round(abs(rem), 6)
    entry_px = 0.0
    for o in (intent or {}).get("opening", []):
        if o.get("venue") == vid:
            px_cand = finite(o.get("avgPx")) or finite(o.get("limitPx")) or finite(o.get("refPx"))
            if px_cand and px_cand > 0:
                entry_px = float(px_cand)
                break
    if entry_px <= 0:
        try:
            await V.refresh_one_book(sym, vid)
            top = B.top(sym, vid)
            if top and top[0] > 0 and top[1] > 0:
                entry_px = (float(top[0]) + float(top[1])) / 2.0
        except Exception:
            pass
    epx = round(entry_px, 6) if entry_px > 0 else 0.0
    sl_entry = {
        "id": (intent or {}).get("id") or f"sl-{int(time.time() * 1000)}",
        "sym": sym,
        "vid": vid,
        "buy": buy,
        "qty": qty_sl,
        "entry_px": epx,
        "opened_at": time.time(),
        "tp_bp": 4.0,
        "sl_bp": -15.0,
        "max_sec": 180,
        "retries": 0,
    }
    S.single_legs = [x for x in getattr(S, "single_legs", []) if not (x.get("sym") == sym and x.get("vid") == vid)]
    S.single_legs.append(sl_entry)
    side_cn = "多" if buy else "空"
    S.note("sys", f"🛡️{sym} 单腿止盈止损接管: {vid} {side_cn} {qty_sl:.4f} @ {epx:.4f} (TP +4bp / SL -15bp / 180s | {reason})")
    return sl_entry


def _finalize_single_leg_recovery(sl, sym, vid, close_buy=None, close_qty=None, res=None, ref_px=None):
    """Ensure S.recoveries record is always marked closed/flatVerified and settled via exchange API."""
    rec_match = next(
        (r for r in reversed(S.recoveries) if r.get("id") == sl.get("id") or (r.get("sym") == sym and r.get("phase") != "closed")),
        None,
    )
    if rec_match is None:
        return
    if close_buy is not None and close_qty is not None and close_qty > 0:
        px_val = finite((res or {}).get("avgPx")) or finite(ref_px)
        close_ord = dict(
            venue=vid, isBuy=close_buy, requestedQty=close_qty,
            filled=finite((res or {}).get("filled")) or close_qty,
            avgPx=px_val,
            quantityConfirmed=True, priceConfirmed=bool(px_val and px_val > 0),
            terminal=True, oid=(res or {}).get("oid"), clientOrderId=(res or {}).get("clientOrderId"),
            feePct=entry_order_fee(sym, vid, False),
        )
        rec_match.setdefault("closing", []).append(close_ord)
    elif not rec_match.get("closing") and sl.get("_last_close_ord"):
        rec_match.setdefault("closing", []).append(sl["_last_close_ord"])
    rec_match["flatVerified"] = True
    rec_match["phase"] = "closed"
    rec_match["resolvedAt"] = now_ms()
    price_entry_recovery(rec_match)
    _reconcile_recovery_row(rec_match)
    asyncio.create_task(verify_recovery_bill_async(rec_match))


_SL_GUARD_LOCK = asyncio.Lock()


async def manage_single_legs():
    sls = getattr(S, "single_legs", None)
    if not sls:
        return
    if _SL_GUARD_LOCK.locked():
        return
    async with _SL_GUARD_LOCK:
        await _manage_single_legs_inner()


async def _manage_single_legs_inner():
    sls = getattr(S, "single_legs", None)
    if not sls:
        return
    now = time.time()
    changed = False
    for sl in list(sls):
        sym = sl["sym"]
        vid = sl["vid"]
        if now - float(sl.get("_last_tick", 0.0)) < 0.20:
            continue
        sl["_last_tick"] = now
        # Fast WS price check every 200ms; only poll REST position every 1.5s or when exit triggers
        need_pos_sync = (now - float(sl.get("_last_chk", 0.0)) >= 1.5) or (sl.get("_cached_pos") is None)
        top = B.top(sym, vid)
        if (not top or top[0] <= 0 or top[1] <= 0) and need_pos_sync:
            try:
                await V.refresh_one_book(sym, vid)
                top = B.top(sym, vid)
            except Exception:
                top = None
        if need_pos_sync:
            sl["_last_chk"] = now
            try:
                actual_pos, _ = await V.read_pos_pair(sym, vid, vid)
                sl["_cached_pos"] = float(actual_pos)
            except Exception:
                if sl.get("_cached_pos") is None:
                    continue
        actual_pos = float(sl.get("_cached_pos") or 0.0)
        if abs(actual_pos) < 1e-4:
            if sl in S.single_legs:
                S.single_legs.remove(sl)
                changed = True
            _finalize_single_leg_recovery(sl, sym, vid)
            S.note("sys", f"{sym} 单腿已归零清理并回写账单")
            continue
        if not top or top[0] <= 0 or top[1] <= 0:
            continue
        actual_long = (actual_pos > 0)
        close_qty = round(abs(actual_pos), 4) if abs(actual_pos) >= 1e-4 else round(abs(actual_pos), 6)
        if close_qty <= 0:
            close_qty = round(abs(actual_pos), 6)
        bid, ask = float(top[0]), float(top[1])
        entry_px = float(sl.get("entry_px") or 0.0)
        if entry_px <= 0:
            entry_px = (bid + ask) / 2.0
            sl["entry_px"] = round(entry_px, 6)
            changed = True
        pnl_bp = ((bid - entry_px) / entry_px * 10000.0) if actual_long else ((entry_px - ask) / entry_px * 10000.0)
        f_rt_bp = venue_fee_pct(vid, sym) * 200.0
        arm_bp = f_rt_bp + 5.0
        be_bp = f_rt_bp + 2.0
        sl_bp = float(sl.get("sl_bp", -15.0))
        max_sec = float(sl.get("max_sec", 180))
        age = now - float(sl.get("opened_at") or now)
        armed = bool(sl.get("armed", False))
        peak_bp = float(sl.get("peak_bp", -999.0))
        if pnl_bp >= arm_bp:
            if not armed:
                armed = True
                sl["armed"] = True
                peak_bp = pnl_bp
                sl["peak_bp"] = round(peak_bp, 2)
                S.note("sys", f"🚀{sym} 单腿激活全仓追踪止盈 (+{pnl_bp:.1f}bp | 保本线+{be_bp:.1f}bp)")
                changed = True
            elif pnl_bp > peak_bp:
                peak_bp = pnl_bp
                sl["peak_bp"] = round(peak_bp, 2)
                changed = True
        trail_bp = max(be_bp, peak_bp - max(8.0, peak_bp * 0.25)) if armed else 9999.0
        trail_hit = armed and (pnl_bp <= trail_bp)
        sl_hit = (not armed) and (pnl_bp <= sl_bp)
        to_hit = (not armed) and (age >= max_sec)
        if not (trail_hit or sl_hit or to_hit):
            continue
        if now - float(sl.get("_last_try", 0.0)) < 2.0:
            continue
        sl["_last_try"] = now
        retries = int(sl.get("retries", 0))
        if trail_hit:
            slip = min(25.0 + retries * 15.0, 90.0)
            S.note("sys", f"🎯{sym} 单腿全仓追踪止盈触发 (+{pnl_bp:.1f}bp / 峰值+{peak_bp:.1f}bp)")
        elif sl_hit:
            slip = min(35.0 + retries * 15.0, 120.0)
            S.note("err", f"🛑{sym} 单腿止损触发 ({pnl_bp:.1f}bp)")
        else:
            slip = min(35.0 + retries * 15.0, 120.0)
            S.note("sys", f"⏱️{sym} 单腿超时平仓 ({pnl_bp:.1f}bp)")
        close_buy = not actual_long
        ref_px = ask if close_buy else bid
        try:
            res = await V.order(sym, vid, close_qty, close_buy, ref_px, slip, True, pre_pos=actual_pos)
            px_val = finite((res or {}).get("avgPx")) or finite(ref_px)
            sl["_last_close_ord"] = dict(
                venue=vid, isBuy=close_buy, requestedQty=close_qty,
                filled=finite((res or {}).get("filled")) or close_qty,
                avgPx=px_val, quantityConfirmed=True, priceConfirmed=bool(px_val and px_val > 0),
                terminal=True, oid=(res or {}).get("oid"), clientOrderId=(res or {}).get("clientOrderId"),
                feePct=entry_order_fee(sym, vid, False),
            )
            pa_after, _ = await V.read_pos_pair(sym, vid, vid)
            sl["_cached_pos"] = float(pa_after)
            sl["_last_chk"] = time.time()
            if abs(pa_after) < 1e-4:
                if sl in S.single_legs:
                    S.single_legs.remove(sl)
                _finalize_single_leg_recovery(sl, sym, vid, close_buy, close_qty, res, ref_px)
                S.note("sys", f"{sym} 单腿已归零清理并回写账单")
                changed = True
            else:
                sl["retries"] = retries + 1
                sl["qty"] = round(abs(pa_after), 6)
                changed = True
        except Exception as err:
            rcnt = retries + 1
            sl["retries"] = rcnt
            S.note("err", f"{sym} 单腿平仓重试#{rcnt}失败: {type(err).__name__}: {err}")
            changed = True
    if changed:
        S.save()


async def single_leg_guard_loop():
    """v8.9.4 Independent 200ms single-leg SL/TP guard (never starved by slow venue opens in engine())."""
    while True:
        try:
            if getattr(S, "single_legs", None):
                await manage_single_legs()
                await asyncio.sleep(0.20)
            else:
                await asyncio.sleep(0.35)
        except Exception as err:
            log.warning("single_leg_guard_loop warning: %s", err)
            await asyncio.sleep(0.50)


async def recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, reason):
    intent = S.entryIntent
    first_pass = intent.get("phase") != "recovery"
    intent.update(reason=reason, phase="recovery", pendingPnl=True)
    if first_pass:
        S.note("err", f"{sym} 对冲未完成: {reason}，冷却该币种并核对单腿")
        mark_pair_backoff(sym, pk, "hedge_fail")
    S.save()
    try:
        for delay in ((0.25, 0.75, 1.5, 2.0) if first_pass else (0,)):
            await asyncio.sleep(delay)
            for order in intent["opening"] + intent["closing"]:
                if (order.get("terminal") and order.get("quantityConfirmed")
                        and (not order.get("filled") or order.get("priceConfirmed"))):
                    continue
                observed = await V.close_order_status(sym, order["venue"], order)
                if observed:
                    save_order_evidence(order, merge_order_receipt(order, observed))
            pa, pb = await V.read_pos_pair(sym, va, vb)
            flat = (pa == pa0 and pb == pb0)
            complete = all(r.get("terminal") and r.get("quantityConfirmed")
                           for r in intent["opening"] + intent["closing"])
            balanced = True
            if flat and complete and balanced:
                break
            remaining_a = round(pa - pa0, 8)
            remaining_b = round(pb - pb0, 8)
            remaining = [(va, remaining_a), (vb, remaining_b)]
            exposed = [(vid, rem) for vid, rem in remaining if abs(rem) >= 1e-4]
            if len(exposed) == 1:
                vid, rem = exposed[0]
                await _handoff_single_leg(sym, va, vb, vid, rem, intent, reason)
                S.recoveries.append(dict(id=intent["id"], t=intent.get("t") or now_ms(), sym=sym, pk=pk, reason=reason,
                                         pnl_u=None, pendingPnl=True, flatVerified=False, phase="guarding",
                                         mode="single_leg_guard",
                                         opening=intent["opening"], closing=intent["closing"],
                                         lastPositions={va: pa, vb: pb}, resolvedAt=now_ms()))
                S.entryIntent = None
                S.save()
                return
            if len(exposed) == 2:
                for vid, rem in exposed:
                    await V.refresh_one_book(sym, vid)
                    top = B.top(sym, vid)
                    if not top:
                        continue
                    buy = (rem < 0)
                    ref = top[1] if buy else top[0]
                    close = entry_order_intent(intent, "closing", vid, abs(rem), buy, "IOC")
                    result = await V.order(sym, vid, abs(rem), buy, ref, 35.0, True,
                                           pre_pos=(pa if vid == va else pb))
                    save_order_evidence(close, result)
                pa, pb = await V.read_pos_pair(sym, va, vb)
                exposed2 = [(vid, rem) for vid, rem in ((va, round(pa - pa0, 8)), (vb, round(pb - pb0, 8))) if abs(rem) >= 1e-4]
                if exposed2:
                    for vid, rem in exposed2:
                        await _handoff_single_leg(sym, va, vb, vid, rem, intent, reason)
                    S.recoveries.append(dict(id=intent["id"], t=intent.get("t") or now_ms(), sym=sym, pk=pk, reason=reason,
                                             pnl_u=None, pendingPnl=True, flatVerified=False, phase="guarding",
                                             mode="single_leg_guard",
                                             opening=intent["opening"], closing=intent["closing"],
                                             lastPositions={va: pa, vb: pb}, resolvedAt=now_ms()))
                    S.entryIntent = None
                    S.save()
                    return
                flat = True
                complete = all(r.get("terminal") and r.get("quantityConfirmed")
                               for r in intent["opening"] + intent["closing"])
                if flat and complete:
                    break
        pa, pb = await V.read_pos_pair(sym, va, vb)
        intent.update(lastPositions={va: pa, vb: pb}, flatVerified=(abs(pa - pa0) < 1e-4 and abs(pb - pb0) < 1e-4))
        if abs(pa - pa0) < 1e-4 and abs(pb - pb0) < 1e-4:
            intent.update(lastPositions={va: pa, vb: pb}, flatVerified=True, resolvedAt=now_ms(), phase="closed")
            has_any_fill = any((finite(o.get("filled")) or 0.0) > 0 for o in (intent.get("opening") or []) + (intent.get("closing") or []))
            if has_any_fill:
                if complete and balanced:
                    price_entry_recovery(intent)
                _reconcile_recovery_row(intent)
                S.recoveries.append(intent)
                asyncio.create_task(verify_recovery_bill_async(intent))
                S.note("sys", f"{sym} 开仓回补已核对归零 ({reason})")
            else:
                S.note("sys", f"{sym} 开仓未成交已归零，不记入回补账单 ({reason})")
            S.entryIntent = None
            S.save()
        else:
            for vid, rem in ((va, round(pa - pa0, 8)), (vb, round(pb - pb0, 8))):
                if abs(rem) >= 1e-4:
                    await _handoff_single_leg(sym, va, vb, vid, rem, intent, reason)
            S.entryIntent = None
            S.save()
    except Exception as err:
        S.note("err", f"{sym} 开仓核对异常: {type(err).__name__}: {err}")
        S.save()

async def resume_after_flat_recovery(sym, stop_epoch):
    # All opening/closing receipts are terminal and balanced before this call.
    # Take an independent account snapshot before lifting our own temporary stop.
    owned_alert = S.alert
    accounts = await V.read_all_accounts()
    if not await V.reconcile_startup(accounts):
        return
    blocked, reason = loss_blocked()
    if S.mode != "stopped" or S.alert != owned_alert or getattr(S, "mode_epoch", 0) != stop_epoch:
        return
    if blocked:
        S.alert = f"{sym} 回补归零；{reason}"
        return
    total = sum(r[0] for w, r in zip(WALLETS, accounts, strict=True) if w in ACTIVE_WALLETS)
    baseline = finite((S.loss.get("baseline") or {}).get("total"))
    if baseline is None or baseline - total >= S.loss["limitUsd"]:
        S.alert = f"{sym} 回补归零；账户权益尚未通过亏损上限检查"
        return
    S.mode = "live"
    S.alert = None
    S.note("sys", f"{sym} 回补及三所仓位已核对；该标的冷却，恢复扫描")


def inverted_target_bp(p, cfg, scale, origin):
    """Set the initial normal target once for an inverted, paired entry."""
    a, b = finite(p.get("pxA")), finite(p.get("pxB"))
    qty, notional = finite(p.get("qty")), finite(p.get("N"))
    if not all(v is not None and v > 0 for v in (a, b, qty, notional)):
        return None
    direction = p.get("dir")
    if not ((direction == "L" and a > b) or (direction == "S" and b > a)):
        return None
    saved = finite(p.get("invertedTargetBp"))
    if saved is not None and saved > 0:
        return saved
    floor = (3.0 if "lt" in (p["a"], p["b"]) else 3.5) * scale
    deviation = finite(p.get("inDev")) or 0.0
    normal = max(round(floor, 2) + scale, float(cfg.get("quickTpBp", 6.0)) * scale,
                 deviation * 0.55 if deviation >= 15.0 * scale else 0.0)
    p["initialNormalTargetBp"] = normal
    # v7.3 Iron Law #2: any accidentally inverted (buy>=sell) position exits immediately once fees are recovered (+0.2bp net)!
    p["invertedTargetBp"] = 0.2
    p["invertedTargetSource"] = origin
    return p["invertedTargetBp"]


def inverted_exit_quote(p, books, venues, cfg, fee_pct, now, fresh_ms):
    """Project both reduce-only IOC prices using the full position quantity."""
    sym, va, vb = p["sym"], p["a"], p["b"]
    quantity, notional = finite(p.get("qty")), finite(p.get("N"))
    opening_fee = finite(p.get("feeBp"))
    if (p.get("dir") not in ("L", "S") or not quantity or quantity <= 0 or
            not notional or notional <= 0 or opening_fee is None or opening_fee < 0):
        return None
    # Per-leg allowance beyond the deepest consumed level; never exceed the configured cap.
    cap = finite(cfg.get("slipCapBp", 8.0))
    if cap is None or cap < 0:
        return None
    slip = min(0.5, cap)
    net = 0.0
    entry_fees = finite(p.get("entryFeesEstimateU"))
    exit_fees = 0.0
    reference = []
    for venue, buy, entry in ((va, p["dir"] == "S", p["pxA"]), (vb, p["dir"] == "L", p["pxB"])):
        v_fresh = max(fresh_ms, 5000) if venue in ("edgex", "bp", "ondo") else fresh_ms
        if not books.fresh(sym, venue, now, v_fresh):
            return None
        book = books.get(sym, venue)
        timestamp = finite(book.get("t"))
        if timestamp is None or not 0 <= now - timestamp <= v_fresh:
            return None
        remaining = Decimal(str(quantity))
        marginal = None
        previous = None
        for price, size in book["asks" if buy else "bids"]:
            price, size = finite(price), finite(size)
            if price is None or price <= 0 or size is None or size <= 0:
                return None
            if previous is not None and (price < previous if buy else price > previous):
                return None
            previous = price
            remaining -= Decimal(str(size))
            if remaining <= 0:
                marginal = price
                break
        if marginal is None:
            return None
        raw = marginal * (1.0 + slip / 1e4) if buy else marginal * (1.0 - slip / 1e4)
        if venue == "lt":
            digits = (venues.lt_spec.get(sym) or {}).get("px_dec")
            if type(digits) is not int or not 0 <= digits <= 18:
                return None
            factor = 10 ** digits
            worst = (math.ceil(raw * factor) if buy else math.floor(raw * factor)) / factor
        elif venue in ("aster", "arcus", "edgex", "bp", "ondo"):
            spec = {"aster": venues.aster_spec, "arcus": venues.arc_spec, "edgex": venues.edgex_spec, "bp": venues.bp_spec, "ondo": venues.ondo_spec}[venue].get(sym) or {}
            tick = finite(spec.get("tick"))
            if tick is None or tick <= 0:
                return None
            worst = float(quantize_dec(raw, spec["tick"], up=buy)[0])
        elif venue in ("xyz", "io"):
            spec = venues.hl_spec.get((SYM_MAP.get(sym) or {}).get(venue)) or {}
            digits = spec.get("sz_dec")
            if not isinstance(digits, int) or digits < 0:
                return None
            worst = hl_fmt_px(raw, digits, buy)
        else:
            return None
        if worst <= 0 or finite(entry) is None or entry <= 0:
            return None
        if entry_fees is not None:
            rate = finite(fee_pct(venue, sym))
            if rate is None or rate < 0 or entry_fees < 0:
                return None
            exit_fees += quantity * worst * rate / 100.0
        net += quantity * ((entry - worst) if buy else (worst - entry))
        reference.append(marginal)
    # Existing feeBp already includes both taker exits on pairs without Lighter.
    fees = opening_fee
    if entry_fees is not None:
        fees = (entry_fees + exit_fees) * 1e4 / notional
    elif "lt" in (va, vb):
        extra = finite(fee_pct(vb if va == "lt" else va, sym))
        if extra is None or extra < 0:
            return None
        fees += extra * 100.0
    funding_bp = (float(p.get("fundingU") or 0.0) * 1e4 / notional) if notional > 0 else 0.0
    return dict(netBp=net * 1e4 / notional - fees + funding_bp, refA=reference[0],
                refB=reference[1], slipBp=slip)


def age_exit_policy(p, cfg, now, scale):
    """Return the immediate profit-taking / staged-unwind target by holding age:
    - 1.5h..3h: +2.0bp*scale (长期持仓降档退出)
    - 3h..6h:   +1.0bp*scale (长期持仓降档退出)
    - 6h..12h:   0.0bp       (超时保本解套, covers fees + funding)
    - >=12h:    -6.0bp*scale (超长持仓微亏解套, frees locked capital on bounce)
    """
    half = inverted_target_bp(p, cfg, scale, "legacy-first-observation")
    opened = finite(p.get("t"))
    window = finite(cfg.get("softExitMin", 90.0))
    first_target = finite(cfg.get("softMinProfitBp", 2.0))
    if window is None or window < 0:
        window = 90.0
    if first_target is None or first_target <= 0:
        first_target = 2.0
    if opened is not None and now >= opened:
        elapsed_ms = now - opened
        if elapsed_ms >= 720 * 60_000:
            return "超长持仓微亏解套", round(-6.0 * scale, 2)
        if elapsed_ms >= 360 * 60_000:
            return "超时保本解套", 0.0
        if elapsed_ms >= window * 60_000:
            # A zero window has historically enabled the first tier immediately.
            second_at = 2 * window if window > 0 else 180.0
            target = first_target * scale
            if elapsed_ms >= second_at * 60_000:
                target *= 0.5
            normal_floor = (3.0 if "lt" in (p["a"], p["b"]) else 3.5) * scale
            deviation = finite(p.get("inDev")) or 0.0
            initial = max(normal_floor + scale, float(cfg.get("quickTpBp", 6)) * scale,
                          deviation * 0.55 if deviation >= 15 * scale else 0.0)
            return "长期持仓降档退出", min(target, half if half is not None else initial)
    return ("倒挂半目标退出", half) if half is not None else (None, None)


def inverted_reason(regular_reason, regular_floor, half, quote, profit_reason="倒挂半目标退出"):
    if half is None or regular_reason in ("止损", "一键全平", "到时强平", "强平距离保护"):
        return regular_reason, regular_floor
    if quote is not None and quote["netBp"] >= half:
        return profit_reason, half
    return None, None


async def open_pair_trade(ev: dict, track: str = "taker"):
    t_start = time.perf_counter()
    is_maker_track = (track == "maker")
    sym, pk, va, vb, dir_ = ev["sym"], ev["pk"], ev["a"], ev["b"], ev["dir"]
    if len(S.positions) >= max_concurrent() or pair_conflicts_held(sym, va, vb):
        return
    if is_maker_track and (float(S.cfg.get("dualTrack", 0.0)) < 0.5 or len(S.positions) >= maker_slot_cap()):
        return
    buy_a = (dir_ == "L")
    buy_b = not buy_a
    wa, wb = venue_wallet(va), venue_wallet(vb)

    lev = active_leverage()
    want_margin = float(S.cfg.get("margin", 40.0))
    allowed_m, why_m = pair_margin_room(wa, wb)
    use_m = min(want_margin, allowed_m)
    N = math.floor(use_m * lev)
    if N < 25:
        S.note("sys", f"{sym} {va}×{vb} 跳过：{why_m or '单所保证金占比余量不足'} (剩余可开 {N:.0f}U)")
        mark_pair_backoff(sym, pk, "precheck", why_m or "占比已满")
        return

    # 0ms Fast-Path: if leverages are cached, wallets were verified within 8s, target symbol is flat, and WS books <= 2.2s,
    # skip all pre-order REST round-trips and dispatch Leg 1 immediately!
    now0 = now_ms()
    lev_ready = (
        (va == "arcus" or V._lev_cache.get((sym, va)) == lev) and
        (vb == "arcus" or V._lev_cache.get((sym, vb)) == lev)
    )
    wal_fresh = (now0 - WAL[wa].get("t", 0) <= 8000) and (now0 - WAL[wb].get("t", 0) <= 8000)
    books_hot = B.fresh(sym, va, now0, FAST_PATH_BOOK_MS) and B.fresh(sym, vb, now0, FAST_PATH_BOOK_MS)

    if lev_ready and wal_fresh and books_hot and not any_open_positions_on_venues(sym, va, vb):
        pa0, pb0 = 0.0, 0.0
    else:
        ok_a, ok_b, (pa0, pb0), _ = await asyncio.gather(
            V.ensure_leverage(sym, va),
            V.ensure_leverage(sym, vb),
            V.read_pos_pair(sym, va, vb),
            V.refresh_pair_books(sym, va, vb),
        )
        if not (ok_a and ok_b):
            S.note("err", f"{sym} 杠杆预检失败 ({va}/{vb})，跳过")
            mark_pair_backoff(sym, pk, "reject", "杠杆预检失败")
            return
        # Re-check margin room after live wallet refresh
        allowed_m2, why_m2 = pair_margin_room(wa, wb)
        N = math.floor(min(want_margin, allowed_m2) * lev)
        if N < 25:
            S.note("sys", f"{sym} {va}×{vb} 刷新后占比余量不足 ({why_m2})，跳过")
            mark_pair_backoff(sym, pk, "precheck", why_m2 or "占比已满")
            return

    if abs(pa0) > 1e-4 or abs(pb0) > 1e-4 or any_open_positions_on_venues(sym, va, vb):
        await auto_flatten_stray_orphans(target_sym=sym)
        return

    t2 = now_ms()
    ev2 = eval_sym_pair(sym, va, vb, t2, N, strict_age_ms=EXEC_FRESH_MS)
    max_ob = float(S.cfg.get("maxOpenBp", 500.0))
    sc = sym_bp_scale(sym)
    trap_px_use = None
    if is_maker_track:
        req_ob = float(S.cfg.get("makerOpenBp", 4.5)) * sc
        req_net = float(S.cfg.get("makerMinNetBp", 3.5)) * sc
        first_vid, leg1_why = choose_maker_leg(sym, va, vb, t2)
        if not ev2 or ev2["dir"] != dir_ or not ev2["depOk"] or ev2["boundBlocked"] or max(abs(ev2["midSpr"]), abs(ev2["dev"])) > max_ob or first_vid not in ("arcus", "aster"):
            S.note("sys", f"[v5·0%埋伏] 挂单前复核放弃 {sym} {va}×{vb}")
            mark_pair_backoff(sym, pk, "precheck")
            return
        # Compute exact trap price guaranteeing >= req_ob (or BBO if live dev already >= req_ob!)
        pair_fee_m = 0.0 if ("lt" in (va, vb)) else max(0.0, float(ev2["feeBp"]) - venue_fee_pct(first_vid, sym) * 100.0)
        req_dev_trap = max(req_ob, req_net + pair_fee_m)
        trap_px_cand, trap_dist = compute_live_trap_px(ev2, first_vid, req_dev_trap)
        if trap_px_cand is None:
            S.note("sys", f"[v5·0%埋伏] 复核距盘口过远放弃 {sym} {va}×{vb}")
            mark_pair_backoff(sym, pk, "precheck")
            return
        trap_px_use = trap_px_cand
        ev2_net = max(maker_eval_net_bp(ev2, first_vid), round(req_dev_trap - pair_fee_m, 2))
    else:
        req_ob = pair_entry_req_ob(sym, va, vb, float(S.cfg["openBp"]))
        req_net = float(S.cfg["minProfitBp"]) * sc
        if (not ev2 or ev2["dir"] != dir_ or not ev2["depOk"] or ev2["boundBlocked"] or
                ev2["dev"] < req_ob or ev2["netDev"] < req_net or
                max(abs(ev2["midSpr"]), abs(ev2["dev"])) > max_ob):
            S.note("sys", f"下单前复核放弃 {sym} {va}×{vb}")
            mark_pair_backoff(sym, pk, "precheck")
            return
        first_vid, leg1_why = choose_leg1(sym, va, vb, t2)
        if "xyz" in (va, vb):
            first_vid, leg1_why = "xyz", "v7.5 HL-xyz先手(避800ms减速带单腿)"
        elif "ondo" in (va, vb):
            first_vid, leg1_why = "ondo", "v8.9 Ondo先手(避尾部1-2s抖动单腿)"
        elif "lt" in (va, vb):
            first_vid, leg1_why = "lt", "v8.9.4 Lighter先手(避500-1000ms慢腿单腿)"
        ev2_net = float(ev2["netDev"])

    ref_a = float(ev2["vwapA"])
    ref_b = float(ev2["vwapB"])
    marg_a = float(ev2["margA"])
    marg_b = float(ev2["margB"])
    mid_px = (ref_a + ref_b) / 2.0
    total_qty, min_q, q_dec = V.calc_qty(sym, va, vb, N, mid_px)
    if total_qty < min_q:
        S.note("sys", f"{sym} 计算数量 {total_qty} < 最小量 {min_q:.4f}，跳过")
        mark_pair_backoff(sym, pk, "precheck", "数量过小")
        return
    # v6.2 Iceberg Probe Slicing: split target notional into 3 slices (1/3 probe first to slash single-leg risk by 67%)
    want_slices = max(1, min(5, int(round(float(S.cfg.get("entrySlices", 3.0))))))
    slices = want_slices
    slice_N = N / slices
    qty, _, _ = V.calc_qty(sym, va, vb, slice_N, mid_px)
    while slices > 1 and (slice_N < 25.0 or qty < min_q):
        slices -= 1
        slice_N = N / slices
        qty, _, _ = V.calc_qty(sym, va, vb, slice_N, mid_px)
    if qty < min_q:
        qty = total_qty
        slices = 1
        slice_N = float(N)

    if first_vid == va:
        leg1, buy1, ref1, marg1, pre1 = va, buy_a, ref_a, marg_a, pa0
        leg2, buy2, ref2, pre2 = vb, buy_b, ref_b, pb0
    else:
        leg1, buy1, ref1, marg1, pre1 = vb, buy_b, ref_b, marg_b, pb0
        leg2, buy2, ref2, pre2 = va, buy_a, ref_a, pa0

    base_slip = float(S.cfg.get("slipCapBp", 8.0))
    if not all(v in ("aster", "arcus", "lt", "xyz", "edgex", "bp", "ondo") for v in (leg1, leg2)):
        return
    specs = {"aster": V.aster_spec, "arcus": V.arc_spec, "lt": V.lt_spec, "edgex": V.edgex_spec, "bp": V.bp_spec, "ondo": V.ondo_spec}
    for v in (leg1, leg2):
        if v == "xyz":
            if not (SYM_MAP[sym].get("xyz") and SYM_MAP[sym]["xyz"] in V.hl_spec):
                mark_pair_backoff(sym, pk, "precheck", "缺少HL-xyz精度")
                return
        elif sym not in specs[v]:
            mark_pair_backoff(sym, pk, "precheck", "缺少交易所价格精度")
            return
    if leg2 == "xyz":
        hedge_tick = Decimal("0.01")
    else:
        spec2 = specs[leg2][sym]
        hedge_tick = Decimal(1).scaleb(-int(spec2["px_dec"])) if leg2 == "lt" else spec2["tick"]
    hedge_marg = marg_b if leg2 == vb else marg_a
    first_quote = trap_px_use if is_maker_track else marg1
    # Keep the configured slippage cap on the taker first leg as well.
    if not is_maker_track and ((buy1 and marg1 > ref1 * (1 + base_slip / 1e4)) or
                               (not buy1 and marg1 < ref1 * (1 - base_slip / 1e4))):
        mark_pair_backoff(sym, pk, "precheck", "首腿深度超过滑点上限")
        return
    fee_budget = pair_fee_m if is_maker_track else float(ev2["feeBp"])
    limits = entry_price_limits(buy1, first_quote, hedge_marg, ref2, hedge_tick,
                                req_net + fee_budget, base_slip)
    if limits is None:
        mark_pair_backoff(sym, pk, "precheck", "两腿可执行限价未覆盖最低价差")
        return
    first_limit, hedge_limit = limits

    pre_tot = float((S.loss.get("last") or {}).get("total") or 0.0)
    prep_ms = (time.perf_counter() - t_start) * 1000.0
    tr_tag = "[双轨制·挂单]" if is_maker_track else "[主轨·吃单]"
    S.note("sig", f"{sym} 开仓硬限价 {leg1} {first_limit} / {leg2} {hedge_limit}")
    S.note(
        "sig",
        f"{tr_tag} 开仓 [{sym}] {ev2['pairLabel']} | {'买'+va+'/卖'+vb if dir_=='L' else '卖'+va+'/买'+vb} | "
        f"偏离 +{ev2['dev']:.1f}bp (净+{ev2_net:.1f}bp) | 首腿 {leg1}({leg1_why}/预检{prep_ms:.1f}ms) | {qty} (~{qty*mid_px:.0f}U)",
    )

    intent = dict(id=f"{sym}-{now_ms()}", sym=sym, pk=pk, a=va, b=vb, preA=pa0, preB=pb0,
                  buyA=buy_a, qty=qty, t=now_ms(), phase="opening", opening=[], closing=[],
                  pendingPnl=True, u=None)
    first = entry_order_intent(intent, "opening", leg1, qty, buy1, "ALO" if is_maker_track else "IOC", persist=False)
    first["feePct"] = entry_order_fee(sym, leg1, is_maker_track)
    q_cap = min(q_dec, 4)
    dust_tol = max(10 ** (-min(q_dec, 3)), 0.002)

    if (not is_maker_track) and ("xyz" not in (leg1, leg2)) and ("ondo" not in (leg1, leg2)) and ("lt" not in (leg1, leg2)):
        # v7.4 Ultra-Fast Parallel Dual-Leg IOC (for non-HL-xyz fast venues: Arcus/Aster/Lighter/EdgeX)
        second = entry_order_intent(intent, "opening", leg2, qty, buy2, "IOC", persist=False)
        second["feePct"] = entry_order_fee(sym, leg2, False)
        S.save_wal()
        t_l1 = time.perf_counter()
        extra1 = {"client_order_id": first["clientOrderId"]} if leg1 == "lt" else {}
        extra2 = {"client_order_id": second["clientOrderId"]} if leg2 == "lt" else {}
        res1, res2 = await asyncio.gather(
            V.order(sym, leg1, qty, buy1, ref1, 0.0, False, pre_pos=pre1, entry_limit=first_limit, **extra1),
            V.order(sym, leg2, qty, buy2, ref2, 0.0, False, pre_pos=pre2, entry_limit=hedge_limit, **extra2),
            return_exceptions=True,
        )
        par_ms = (time.perf_counter() - t_l1) * 1000.0
        leg1_ms = hedge_ms = par_ms
        tot_ms = (time.perf_counter() - t_start) * 1000.0
        if isinstance(res1, Exception) or isinstance(res2, Exception):
            if isinstance(res1, dict):
                save_order_evidence(first, res1, persist=False)
            if isinstance(res2, dict):
                save_order_evidence(second, res2, persist=False)
            S.save_wal()
            S.save_async()
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, "并发双腿回报异常")
            return
        r1, r2 = res1, res2
        save_order_evidence(first, r1, persist=False)
        save_order_evidence(second, r2, persist=True)
        f1 = finite((r1 or {}).get("filled"))
        f2 = finite((r2 or {}).get("filled"))
        if f1 == 0 and f2 == 0 and first.get("terminal") and second.get("terminal") and not r1.get("uncertain") and not r2.get("uncertain"):
            S.entryIntent = None
            S.save_wal()
            S.save_async()
            cool_s = mark_pair_backoff(sym, pk, "ioc_miss")
            S.note("sys", f"{tr_tag} 并发双腿 {sym} 零成交 ({par_ms:.0f}ms)，无敞口，轮换冷却 {cool_s}s")
            return
        px1 = finite((r1 or {}).get("avgPx"))
        px2 = finite((r2 or {}).get("avgPx"))
        q_filled = round(min(f1 or 0.0, f2 or 0.0), q_cap)
        iron_ok = (px1 is not None and px2 is not None and ((px1 < px2) if buy1 else (px2 < px1)))
        if (r1.get("uncertain") or r2.get("uncertain") or not first.get("terminal") or not second.get("terminal")
                or not first.get("priceConfirmed") or not second.get("priceConfirmed")
                or not first.get("quantityConfirmed") or not second.get("quantityConfirmed")
                or not r1.get("ok") or not r2.get("ok") or not f1 or not f2 or abs(f1 - f2) > dust_tol or q_filled <= 0 or not iron_ok):
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, "并发双腿未同时足额成交")
            return
    else:
        S.save_wal()
        t_l1 = time.perf_counter()
        try:
            entry_med_val = float(ev2["med"])
            if is_maker_track:
                m_wait = max(0.8, min(10.0, float(S.cfg.get("makerWaitSec", 5.5))))
                if leg1 == "aster":
                    r1 = await V.order_aster_alo(
                        sym, qty, buy1, leg2, dir_, va, vb, req_ob, pre1,
                        entry_med=entry_med_val, ref_leg2=ref2,
                        wait_sec_override=m_wait, require_dual_track=True,
                        target_px_override=first_limit,
                    )
                elif leg1 == "arcus":
                    r1 = await V.order_arcus_alo(
                        sym, qty, buy1, leg2, dir_, va, vb, req_ob, pre1,
                        entry_med=entry_med_val, ref_leg2=ref2,
                        wait_sec_override=m_wait, require_dual_track=True,
                        target_px_override=first_limit,
                    )
                else:
                    return
            else:
                # v7.5 Serial HL-xyz Leg 1 first (if 800ms speed bump misses -> 0 single leg, $0 loss!)
                extra1_s = {"client_order_id": first["clientOrderId"]} if leg1 == "lt" else {}
                r1 = await V.order(sym, leg1, qty, buy1, ref1, 0.0, False, pre_pos=pre1,
                                   entry_limit=first_limit, **extra1_s)
            save_order_evidence(first, r1, persist=False)
        except Exception as err:
            S.save_wal()
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, f"首腿回报异常 {type(err).__name__}")
            return

        leg1_ms = (time.perf_counter() - t_l1) * 1000.0
        first_filled = finite(r1.get("filled"))
        if (r1.get("uncertain") or not first.get("terminal") or not first.get("quantityConfirmed")
                or first_filled is None or first_filled < 0 or (first_filled > 0 and not r1.get("ok"))):
            S.save_wal()
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, "首腿成交量未确认")
            return
        if first_filled == 0:
            S.entryIntent = None
            S.save_wal()
            S.save_async()
            if r1.get("ioc_miss"):
                cool_s = mark_pair_backoff(sym, pk, "maker_miss")
                via_lbl = "ALO" if r1.get("via") == "ALO" else "IOC"
                S.note("sys", f"{tr_tag} 首腿 {sym}/{leg1} {via_lbl} 零成交 ({leg1_ms:.0f}ms)，未报告成交，轮换冷却 {cool_s}s")
            else:
                S.note("err", f"{tr_tag} 首腿 {sym}/{leg1} 拒单未成交 ({leg1_ms:.0f}ms)，按币退避")
                mark_pair_backoff(sym, pk, "reject", r1.get("reason") or "首腿拒单")
            return

        hedge_qty = round(first_filled, q_cap)
        q_filled = hedge_qty
        px1 = finite(r1.get("avgPx"))
        if (not first.get("priceConfirmed") or hedge_qty <= 0 or abs(first_filled - hedge_qty) > dust_tol or hedge_qty > qty + dust_tol or not px1 or px1 <= 0 or
                (Decimal(str(px1)) > first_limit if buy1 else Decimal(str(px1)) < first_limit)):
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, "首腿数量或价格无法安全对冲")
            return
        l2_bid, l2_ask, _ = B.top(sym, leg2)
        ref2_now = (l2_ask if buy2 else l2_bid) or ref2
        # v7.3 Iron Law #1: NEVER allow Buy-High / Sell-Low! Leg 2 cushion + retry are STRICTLY clamped so buy_px < sell_px always.
        h_lim_f = float(hedge_limit)
        tick2_f = float(hedge_tick)
        iron_bound = (float(px1) - tick2_f) if buy2 else (float(px1) + tick2_f)
        if buy2 and l2_ask and l2_ask > 0:
            exec_lim2 = min(max(h_lim_f, float(l2_ask) * 1.0004), iron_bound)
        elif (not buy2) and l2_bid and l2_bid > 0:
            exec_lim2 = max(min(h_lim_f, float(l2_bid) * 0.9996), iron_bound)
        else:
            exec_lim2 = min(h_lim_f, iron_bound) if buy2 else max(h_lim_f, iron_bound)
        exec_lim2_dec = Decimal(quantize_dec(exec_lim2, str(hedge_tick), up=not buy2)[0])
        second = entry_order_intent(intent, "opening", leg2, q_filled, buy2, "IOC", persist=False)
        second["feePct"] = entry_order_fee(sym, leg2, False)
        S.save_wal()
        t_l2 = time.perf_counter()
        try:
            extra = {"client_order_id": second["clientOrderId"]} if leg2 == "lt" else {}
            r2 = await V.order(sym, leg2, q_filled, buy2, ref2_now, 0.0, False, pre_pos=pre2,
                               entry_limit=exec_lim2_dec, **extra)
            save_order_evidence(second, r2)
        except Exception as err:
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, f"对冲回报异常 {type(err).__name__}")
            return
        # v7.3 Instant 150ms Hedge Retry: strictly clamped by Iron Law #1 (buy_px < sell_px) — never chase into Buy-High/Sell-Low!
        r2_filled_0 = finite((r2 or {}).get("filled")) or 0.0
        r2_reason = str((r2 or {}).get("reason") or "")
        if (r2_filled_0 < q_filled - dust_tol and "-4217" not in r2_reason and "-4218" not in r2_reason
                and not (r2 or {}).get("uncertain")):
            rem_h = round(q_filled - r2_filled_0, q_cap)
            if rem_h > 0:
                try:
                    await V.refresh_one_book(sym, leg2)
                    nb2, na2, _ = B.top(sym, leg2)
                    retry_ref = (na2 if buy2 else nb2) or ref2_now
                    can_iron_retry = (na2 is not None and na2 <= iron_bound) if buy2 else (nb2 is not None and nb2 >= iron_bound)
                    if can_iron_retry:
                        retry_lim_f = min(retry_ref * 1.0006, iron_bound) if buy2 else max(retry_ref * 0.9994, iron_bound)
                        retry_lim_dec = Decimal(quantize_dec(retry_lim_f, str(hedge_tick), up=not buy2)[0])
                        second_r = entry_order_intent(intent, "opening", leg2, rem_h, buy2, "IOC")
                        second_r["feePct"] = entry_order_fee(sym, leg2, False)
                        extra_r = {"client_order_id": second_r["clientOrderId"]} if leg2 == "lt" else {}
                        S.note("sys", f"🔒{sym} 对冲补锁重试(严守低买高卖): {leg2} {'买' if buy2 else '卖'} {rem_h} 限价 {retry_lim_dec}")
                        r2b = await V.order(sym, leg2, rem_h, buy2, retry_ref, 0.0, False,
                                            pre_pos=(pre2 + (r2_filled_0 if buy2 else -r2_filled_0)),
                                            entry_limit=retry_lim_dec, **extra_r)
                        save_order_evidence(second_r, r2b)
                        f2b = finite((r2b or {}).get("filled")) or 0.0
                        px2b = finite((r2b or {}).get("avgPx"))
                        if f2b > 0 and px2b and px2b > 0:
                            px2a = finite((r2 or {}).get("avgPx")) or px2b
                            tot_f2 = round(r2_filled_0 + f2b, q_cap)
                            avg_px2 = (r2_filled_0 * px2a + f2b * px2b) / tot_f2
                            r2 = dict(r2 or {}, ok=True, filled=tot_f2, avgPx=avg_px2, uncertain=False)
                            second["terminal"] = True
                            second["priceConfirmed"] = True
                            second["quantityConfirmed"] = True
                            exec_lim2_dec = max(exec_lim2_dec, retry_lim_dec) if buy2 else min(exec_lim2_dec, retry_lim_dec)
                except Exception:
                    pass
        hedge_ms = (time.perf_counter() - t_l2) * 1000.0
        tot_ms = (time.perf_counter() - t_start) * 1000.0

        px2 = finite(r2.get("avgPx"))
        r2_filled = finite(r2.get("filled"))
        if (r2.get("uncertain") or not second.get("terminal") or not second.get("priceConfirmed")
                or not second.get("quantityConfirmed") or not r2.get("ok") or r2_filled is None or r2_filled <= 0 or abs(r2_filled - hedge_qty) > dust_tol or not px2 or px2 <= 0 or
                (Decimal(str(px2)) > exec_lim2_dec * Decimal("1.0005") if buy2 else Decimal(str(px2)) < exec_lim2_dec * Decimal("0.9995"))):
            await recover_entry(sym, pk, va, vb, pa0, pb0, buy_a, qty, "对冲未足额成交或回报价越界")
            return

    clear_pair_backoff(sym, pk)
    px_a = float(r1["avgPx"]) if leg1 == va else float(r2["avgPx"])
    px_b = float(r2["avgPx"]) if leg2 == vb else float(r1["avgPx"])
    in_spr = (px_a / px_b - 1.0) * 1e4
    in_slip = (ev2["spr"] - in_spr) if dir_ == "S" else (in_spr - ev2["spr"])
    S.rec_open_perf(sym, pk, leg1_ms, hedge_ms, tot_ms, in_slip)

    is_conc = len(S.positions) > 0
    if is_conc:
        for existing_p in S.positions:
            existing_p["concurrent"] = True
    eff_fee_bp = float(ev2["feeBp"])
    entry_via = r1.get("via") or "IOC"
    if entry_via == "ALO":
        if "lt" in (va, vb):
            # 0% Maker open + 0% LT hedge + 0% Maker exit + 0% LT exit = 0.00bp target!
            eff_fee_bp = 0.0
        else:
            eff_fee_bp = max(0.0, round(eff_fee_bp - venue_fee_pct(leg1, sym) * 100.0, 2))
    elif "lt" in (va, vb):
        # IOC open on Aster/Arcus (1x taker) + 0% Maker exit target
        eff_fee_bp = round(venue_fee_pct(va, sym) * 100.0 + venue_fee_pct(vb, sym) * 100.0, 2)
    track_lbl = "v5·0%埋伏" if is_maker_track else "主轨·吃单"
    pos_note = (
        f"v5零费埋伏({VENUE_SHORT[leg1]} 0%Maker → {VENUE_SHORT[leg2]}对冲)"
        if is_maker_track
        else f"主轨吃单({VENUE_SHORT[leg1]} {entry_via} → {VENUE_SHORT[leg2]})"
    )
    opened_at = now_ms()
    first_fee = (float((specs[leg1][sym].get("maker_pct") or 0.0)) if entry_via == "ALO"
                 else venue_fee_pct(leg1, sym))
    entry_fees_u = q_filled * (px1 * first_fee + px2 * venue_fee_pct(leg2, sym)) / 100.0
    new_pos = dict(
        id=f"{sym}_{opened_at}",
        sym=sym, pk=ev2["pk"], bkey=ev2["bkey"], pairLabel=ev2["pairLabel"],
        a=va, b=vb, dir=dir_, t=opened_at,
        qty=q_filled, qDec=q_cap, N=round(q_filled * mid_px, 2),
        lev=active_leverage(), levA=V.actual_leverage(sym, va), levB=V.actual_leverage(sym, vb),
        buyLimit=float(first_limit if buy1 else hedge_limit),
        sellLimit=float(hedge_limit if buy1 else first_limit),
        pxA=px_a, pxB=px_b, inS=in_spr, sigS=ev2["spr"], inSlipBp=round(in_slip, 2),
        inDev=ev2["dev"], med=ev2["med"], peakBp=-999.0,
        openMs=round(tot_ms, 1), feeBp=eff_fee_bp, preTot=pre_tot,
        entryVia=entry_via, entryFeesEstimateU=entry_fees_u, track=("maker" if is_maker_track else "taker"),
        trackLabel=track_lbl, note=pos_note, concurrent=is_conc, live=True,
    )
    if (dir_ == "L" and px_a > px_b) or (dir_ == "S" and px_b > px_a):
        inverted_target_bp(new_pos, S.cfg, sym_bp_scale(sym), "entry")
    S.entryIntent = None
    S.positions.append(new_pos)
    S.save_wal()
    S.cool = now_ms() + 2500
    S.note(
        "fill",
        f"{tr_tag} 开仓成功 [{sym}] ({len(S.positions)}/{max_concurrent()}仓) {va}@{px_a:.3f} / {vb}@{px_b:.3f} | "
        f"信号 {ev2['spr']:+.1f}bp → 实成 {in_spr:+.1f}bp (滑点 {in_slip:+.1f}bp | 首腿{leg1_ms:.0f}ms/对冲{hedge_ms:.0f}ms | {new_pos['N']:.0f}U | 批1/{slices}) | {pos_note}",
    )
    S.save()

    # v6.2 Fast Iceberg Follow-up Slices (Slices 2..N within 1000ms budget, zero-sleep pipeline!)
    if slices > 1:
        t_ice = time.perf_counter()
        slices_done = 1
        for s_idx in range(2, slices + 1):
            elapsed_ms = (time.perf_counter() - t_ice) * 1000.0
            if elapsed_ms >= 1000.0:
                S.note("sys", f"🧊{sym} 冰山切片达到1000ms预算 ({elapsed_ms:.0f}ms)，保留已建安全仓位 ({slices_done}/{slices}批 · {new_pos['N']:.0f}U)")
                break
            ev_s = eval_sym_pair(sym, va, vb, now_ms(), slice_N, strict_age_ms=EXEC_FRESH_MS)
            if (not ev_s or ev_s["dir"] != dir_ or not ev_s["depOk"] or ev_s["boundBlocked"]
                    or float(ev_s["netDev"]) < req_net or max(abs(ev_s["midSpr"]), abs(ev_s["dev"])) > max_ob):
                S.note("sys", f"🧊{sym} 第{s_idx}/{slices}批价差已收窄，停止续打，保留已建安全仓位 ({slices_done}/{slices}批 · {new_pos['N']:.0f}U)")
                break
            if not is_maker_track and float(ev_s["dev"]) < req_ob:
                S.note("sys", f"🧊{sym} 第{s_idx}/{slices}批偏离回落，停止续打 ({slices_done}/{slices}批 · {new_pos['N']:.0f}U)")
                break
            s_ref_a, s_ref_b = float(ev_s["vwapA"]), float(ev_s["vwapB"])
            s_marg_a, s_marg_b = float(ev_s["margA"]), float(ev_s["margB"])
            s_mid = (s_ref_a + s_ref_b) / 2.0
            s_qty, s_min_q, s_q_dec = V.calc_qty(sym, va, vb, slice_N, s_mid)
            if s_qty < s_min_q:
                break
            s_ref1, s_marg1 = (s_ref_a, s_marg_a) if leg1 == va else (s_ref_b, s_marg_b)
            s_ref2, s_marg2 = (s_ref_b, s_marg_b) if leg2 == vb else (s_ref_a, s_marg_a)
            s_limits = entry_price_limits(buy1, s_marg1, s_marg2, s_ref2, hedge_tick,
                                          req_net + float(ev_s["feeBp"]), base_slip)
            if s_limits is None:
                break
            s_l1_lim, s_l2_lim = s_limits
            cur_a = new_pos["qty"] if dir_ == "L" else -new_pos["qty"]
            cur_b = -cur_a
            s_pre1 = cur_a if leg1 == va else cur_b
            s_pre2 = cur_b if leg2 == vb else cur_a
            if "xyz" in (leg1, leg2):
                # v7.5 Serial HL-xyz first on Iceberg follow-up slice too
                try:
                    sr1 = await V.order(sym, leg1, s_qty, buy1, s_ref1, 0.0, False, pre_pos=s_pre1, entry_limit=s_l1_lim)
                except Exception:
                    sr1 = {"ok": False, "filled": 0.0}
                sf1_pre = finite((sr1 or {}).get("filled")) if isinstance(sr1, dict) else 0.0
                if not sf1_pre or sf1_pre <= 0:
                    S.note("sys", f"🧊{sym} 第{s_idx}批 HL-xyz 减速带未成，零敞口停止续打 ({slices_done}/{slices}批)")
                    break
                try:
                    sr2 = await V.order(sym, leg2, round(sf1_pre, min(s_q_dec, 4)), buy2, s_ref2, 0.0, False, pre_pos=s_pre2, entry_limit=s_l2_lim)
                except Exception as err:
                    sr2 = {"ok": False, "filled": 0.0, "reason": str(err)}
            else:
                # v7.4 Parallel Iceberg Follow-up Slice: fire both legs simultaneously (cuts Slice 2 latency in half!)
                sr1, sr2 = await asyncio.gather(
                    V.order(sym, leg1, s_qty, buy1, s_ref1, 0.0, False, pre_pos=s_pre1, entry_limit=s_l1_lim),
                    V.order(sym, leg2, s_qty, buy2, s_ref2, 0.0, False, pre_pos=s_pre2, entry_limit=s_l2_lim),
                    return_exceptions=True,
                )
            sf1 = finite(sr1.get("filled")) if isinstance(sr1, dict) else 0.0
            sf2 = finite(sr2.get("filled")) if isinstance(sr2, dict) else 0.0
            s_px1 = finite(sr1.get("avgPx")) if isinstance(sr1, dict) else None
            s_px2 = finite(sr2.get("avgPx")) if isinstance(sr2, dict) else None
            sf1, sf2 = sf1 or 0.0, sf2 or 0.0
            sq_cap = min(s_q_dec, 4)
            s_dust = max(10 ** (-min(s_q_dec, 3)), 0.002)
            if sf1 <= 0 and sf2 <= 0:
                S.note("sys", f"🧊{sym} 第{s_idx}批并发双腿未成交，停止续打，保留已建仓位 ({slices_done}/{slices}批)")
                break
            if abs(sf1 - sf2) > s_dust or not s_px1 or not s_px2 or sf1 <= 0 or sf2 <= 0:
                # Only the small unhedged difference goes to Single-Leg TP/SL guard; Slice 1 remains safely hedged!
                if sf1 > sf2 + s_dust:
                    diff_q = round(sf1 - sf2, sq_cap)
                    await _handoff_single_leg(sym, va, vb, leg1, diff_q if buy1 else -diff_q,
                                              {"id": f"{sym}-sl{s_idx}-{now_ms()}", "opening": [{"venue": leg1, "avgPx": s_px1}]},
                                              f"冰山第{s_idx}批并发单腿")
                elif sf2 > sf1 + s_dust:
                    diff_q = round(sf2 - sf1, sq_cap)
                    await _handoff_single_leg(sym, va, vb, leg2, diff_q if buy2 else -diff_q,
                                              {"id": f"{sym}-sl{s_idx}-{now_ms()}", "opening": [{"venue": leg2, "avgPx": s_px2}]},
                                              f"冰山第{s_idx}批并发单腿")
                S.note("err", f"🧊{sym} 第{s_idx}批并发未完全配平({sf1}/{sf2})，小额差量已移交单腿守护，已建仓位不受影响")
                break
            s_hq = round(min(sf1, sf2), sq_cap)
            # Merge successful slice into new_pos with weighted averages
            s_px_a = float(s_px1) if leg1 == va else float(s_px2)
            s_px_b = float(s_px2) if leg2 == vb else float(s_px1)
            old_q = float(new_pos["qty"])
            tot_q = round(old_q + s_hq, q_cap)
            new_pos["pxA"] = (float(new_pos["pxA"]) * old_q + s_px_a * s_hq) / tot_q
            new_pos["pxB"] = (float(new_pos["pxB"]) * old_q + s_px_b * s_hq) / tot_q
            new_pos["qty"] = tot_q
            new_pos["N"] = round(tot_q * ((new_pos["pxA"] + new_pos["pxB"]) / 2.0), 2)
            new_pos["inS"] = (new_pos["pxA"] / new_pos["pxB"] - 1.0) * 1e4
            s_fee_u = s_hq * (s_px1 * venue_fee_pct(leg1, sym) + s_px2 * venue_fee_pct(leg2, sym)) / 100.0
            new_pos["entryFeesEstimateU"] = float(new_pos.get("entryFeesEstimateU") or 0.0) + s_fee_u
            slices_done += 1
            ice_ms = (time.perf_counter() - t_ice) * 1000.0
            new_pos["openMs"] = round(tot_ms + ice_ms, 1)
            S.note("fill", f"🧊{sym} 冰山第{s_idx}/{slices}批极速补齐 ({ice_ms:.0f}ms) | 合并 {tot_q} (~{new_pos['N']:.0f}U) 均价 {va}@{new_pos['pxA']:.3f}/{vb}@{new_pos['pxB']:.3f}")
            S.save()
    # Immediately refresh involved wallets so next concurrent slot sees exact remaining available margin!
    try:
        await V.read_pos_pair(sym, va, vb)
    except Exception:
        pass


CLOSE_WARN_CACHE = {}


async def read_pos_pair_with_retry(sym: str, va: str, vb: str, retries: int = 2, delay: float = 1.0):
    last_err = None
    for attempt in range(retries + 1):
        try:
            pa, pb = await V.read_pos_pair(sym, va, vb)
            if finite(pa) is None or finite(pb) is None:
                raise ValueError("unknown position")
            return pa, pb
        except Exception as err:
            last_err = err
            if attempt < retries:
                await asyncio.sleep(delay)
    raise last_err


def pause_close(p, message, cooldown_sec: float = 6.0):
    msg = f"{p['sym']} 平仓对账：{message}"
    now_s = time.time()
    p["closeRetryAfter"] = max(float(p.get("closeRetryAfter") or 0), now_s + cooldown_sec)
    pid = p.get("id") or p.get("sym")
    prev_msg, prev_ts = CLOSE_WARN_CACHE.get(pid, (None, 0.0))
    if msg != prev_msg or (now_s - prev_ts) >= 30.0:
        CLOSE_WARN_CACHE[pid] = (msg, now_s)
        log.warning("%s", msg)
        S.note("err", msg)
    S.save()


def apply_close_receipt(attempt, receipt):
    if not isinstance(receipt, dict):
        return
    for k in ("oid", "clientOrderId"):
        if receipt.get(k) is not None:
            attempt[k] = receipt[k]
    qty = finite(receipt.get("filled"))
    known_zero = qty == 0 and receipt.get("terminal") is True and not receipt.get("uncertain")
    if (not known_zero and receipt.get("quantityConfirmed") is not True) or qty is None or qty < 0 or qty > attempt["requestedQty"]:
        return
    # Status lookups return cumulative fills for THIS order. Never sum snapshots.
    if qty < attempt["filled"]:
        return
    price = finite(receipt.get("avgPx"))
    if receipt.get("priceConfirmed") is not True or price is None or price <= 0:
        price = None
    if qty > attempt["filled"] or price is not None:
        attempt["avgPx"] = price
    attempt["filled"] = qty
    attempt["quantityConfirmed"] = True
    if receipt.get("terminal") is True:
        attempt["terminal"] = True


async def submit_close_leg(p, journal, venue, position, qty, price, slip, maker=None):
    attempt = dict(venue=venue, requestedQty=qty, prePos=position, isBuy=position < 0,
                   via="ALO" if maker else "IOC", sentAt=now_ms(), filled=0.0,
                   avgPx=None, terminal=False)
    if venue == "lt":
        attempt["clientOrderId"] = secrets.randbelow((1 << 40) - 1) + 1
    journal["orders"].append(attempt)
    journal["retryAt"] = now_ms() + 3000
    S.save_wal()  # <0.3ms atomic WAL before giving control to a venue.
    try:
        if maker:
            receipt = await maker()
        else:
            kwargs = dict(pre_pos=position)
            if venue == "lt":
                kwargs["client_order_id"] = attempt["clientOrderId"]
            receipt = await V.order(p["sym"], venue, qty, position < 0, price, slip,
                                    True, **kwargs)
        apply_close_receipt(attempt, receipt)
    except Exception as err:
        attempt["error"] = type(err).__name__
    S.save_wal()
    S.save_async()
    if not attempt["terminal"]:
        pause_close(p, "订单终态待核实，已暂停新开仓")
    return attempt


async def refresh_close_receipts(p, journal):
    for attempt in journal["orders"]:
        if attempt["terminal"] and (not attempt["filled"] or attempt["avgPx"] is not None):
            continue
        if not (attempt.get("oid") or attempt.get("clientOrderId")):
            continue
        try:
            receipt = await V.close_order_status(p["sym"], attempt["venue"], attempt)
        except Exception:
            continue
        if receipt:
            apply_close_receipt(attempt, receipt)
    S.save()


def close_leg_total(journal, venue):
    orders = [order for order in journal["orders"] if order["venue"] == venue and order["filled"] > 0]
    quantity = sum(order["filled"] for order in orders)
    if not quantity or any(order["avgPx"] is None for order in orders):
        return quantity, None
    return quantity, sum(order["filled"] * order["avgPx"] for order in orders) / quantity


def close_maker_fee_pct(venue, sym):
    specs = V.arc_spec if venue == "arcus" else V.aster_spec if venue == "aster" else {}
    return finite((specs.get(sym) or {}).get("maker_pct")) or 0.0


def priced_close(p, journal):
    sym, va, vb = p["sym"], p["a"], p["b"]
    qty, notional = p["qty"], p["N"]
    qa, ex_a = close_leg_total(journal, va)
    qb, ex_b = close_leg_total(journal, vb)
    known = (math.isclose(qa, qty, abs_tol=1e-12, rel_tol=1e-10)
             and math.isclose(qb, qty, abs_tol=1e-12, rel_tol=1e-10)
             and ex_a is not None and ex_b is not None)
    fees = net = bp = spread = slip = None
    if known:
        signed = 1 if p["dir"] == "L" else -1
        gross = signed * qty * ((ex_a - p["pxA"]) - (ex_b - p["pxB"]))
        entry_fees = finite(p.get("entryFeesEstimateU"))
        fees = entry_fees if entry_fees is not None else notional * p["feeBp"] / 10000
        if entry_fees is not None:
            for order in journal["orders"]:
                if order["filled"]:
                    v = order["venue"]
                    rate = venue_fee_pct(v, sym) if order["via"] == "IOC" else close_maker_fee_pct(v, sym)
                    fees += order["filled"] * order["avgPx"] * rate / 100
        elif "lt" in (va, vb):
            for order in journal["orders"]:
                if order["via"] == "IOC" and order["venue"] != "lt" and order["filled"]:
                    fees += order["filled"] * order["avgPx"] * venue_fee_pct(order["venue"], sym) / 100
        net = gross - fees
        bp = net * 10000 / notional
        spread = (ex_a / ex_b - 1) * 10000
        signal = journal.get("signal")
        if signal is not None:
            slip = float(p.get("inSlipBp") or 0) + signed * (signal - spread)
    return dict(outS=round(spread, 2) if spread is not None else None,
                slipBp=round(slip, 2) if slip is not None else None,
                bp=round(bp, 2) if bp is not None else None, u=round(net, 4) if net is not None else None,
                fees=round(fees, 4) if fees is not None else None, accountingStatus="estimatedFees" if known else "pending")


async def review_close_prices():
    candidates = [r for r in S.trades if r.get("pendingCloseBasis") and r.get("checkPriceAt", 0) <= now_ms()]
    if not candidates:
        return
    rec = min(candidates, key=lambda r: r.get("checkPriceAt", 0))
    rec["checkPriceAt"] = now_ms() + 60000
    basis = rec["pendingCloseBasis"]
    journal = dict(orders=rec["closeOrders"], signal=basis.get("signal"))
    await refresh_close_receipts(basis, journal)
    fields = priced_close(basis, journal)
    if fields["u"] is not None:
        rec.update(fields)
        rec.pop("pendingCloseBasis")
        rec.pop("checkPriceAt")
        _reconcile_trade_row(rec)
        asyncio.create_task(verify_trade_bill_async(rec))
        S.save()


async def finish_close(p, journal):
    sym, va, vb = p["sym"], p["a"], p["b"]
    qty, notional = p["qty"], p["N"]
    fields = priced_close(p, journal)
    # v7.6 Real Funding Settlement: query real funding paid/received during hold and include in final net PnL
    fund_u = float(p.get("fundingU") or 0.0)
    try:
        fa_c, fb_c = await asyncio.wait_for(
            asyncio.gather(
                V.fetch_pos_funding(sym, va, int(p.get("t") or now_ms()), now_ms()),
                V.fetch_pos_funding(sym, vb, int(p.get("t") or now_ms()), now_ms()),
            ),
            timeout=2.5,
        )
        fund_u = round(float(fa_c) + float(fb_c), 6)
    except Exception:
        pass
    fields["fundingU"] = round(fund_u, 6)
    if fields.get("u") is not None and abs(fund_u) > 1e-8:
        fields["u"] = round(float(fields["u"]) + fund_u, 4)
        if notional and notional > 0:
            fields["bp"] = round(float(fields["u"]) * 1e4 / notional, 2)
    net = fields["u"]
    balance = None
    if len(S.positions) == 1 and not p.get("concurrent") and finite(p.get("preTot")) is not None and p["preTot"] > 0:
        try:
            results = await V.read_all_accounts()
            equities = [finite(result[0]) for wallet, result in zip(WALLETS, results, strict=True)
                        if wallet in ACTIVE_WALLETS]
            if len(equities) == len(ACTIVE_WALLETS) and all(x is not None for x in equities):
                balance = round(sum(equities) - p["preTot"], 4)
        except Exception:
            pass
    record = dict(id=p["id"], t=now_ms(), sym=sym, pk=p["pk"], pair=f"{sym} {p['pairLabel']}",
                  dir=("买" + va + "/卖" + vb if p["dir"] == "L" else "卖" + va + "/买" + vb),
                  qty=qty, N=notional, lev=p.get("lev"), levA=p.get("levA"), levB=p.get("levB"), vol=round(notional * 4, 2), hold=now_ms() - p["t"],
                  sigS=p.get("sigS", p["inS"]), inS=p["inS"], openMs=p.get("openMs"),
                  uBal=balance,
                  reason=journal["reason"], entryVia=p.get("entryVia") or "IOC", live=True,
                  track=p.get("track") or "taker", trackLabel=p.get("trackLabel") or "主轨·吃单",
                  note=p.get("note") or "", closeOrders=journal["orders"], **fields)
    if net is None and any(o["filled"] and o["avgPx"] is None and (o.get("oid") or o.get("clientOrderId")) for o in journal["orders"]):
        basis = {k: p[k] for k in ("sym", "dir", "qty", "N", "a", "b", "pxA", "pxB", "feeBp", "entryFeesEstimateU", "inSlipBp") if k in p}
        record["pendingCloseBasis"] = dict(basis, signal=journal.get("signal"))
    _reconcile_trade_row(record)
    if not any(tr.get("id") == p["id"] for tr in S.trades):
        S.trades.append(record)
    asyncio.create_task(verify_trade_bill_async(record))
    S.positions = [x for x in S.positions if x.get("id") != p["id"]]
    cooldown = float(S.cfg.get("cooldownSec", 10.0))
    if net is not None and net >= 0:
        SYM_HEDGE_COOL[sym]["fails"] = 0
        if net > 0:
            cooldown = min(cooldown, 3.0)
    SYM_CLOSE_COOL[sym] = now_ms() + int(cooldown * 1000)
    CLOSE_WARN_CACHE.pop(p.get("id") or sym, None)
    if isinstance(S.alert, str) and S.alert.startswith(f"{sym} 平仓对账："):
        S.alert = None
    label = f"按成交均价及估算费用 {net:+.4f}U" if net is not None else "成交明细待对账"
    S.note("fill", f"{sym} 两所仓位已核实归零，{label}")
    S.save()


async def close_pair_trade(p: dict, reason: str, est_bp_net: float = 0.0, min_req_bp: float | None = None):
    if not p:
        return
    sym, va, vb = p["sym"], p["a"], p["b"]
    if reason != "一键全平" and time.time() < float(p.get("closeRetryAfter") or 0):
        return
    journal = p.get("closing")
    urgent_reasons = ("止损", "一键全平", "到时强平", "强平距离保护")
    if journal:
        if reason in urgent_reasons:
            journal["urgent"] = True
            journal["reason"] = reason
        else:
            reason = journal["reason"]
        if reason != "一键全平" and now_ms() < journal.get("retryAt", 0):
            return
        journal["retryAt"] = now_ms() + 3000
        await refresh_close_receipts(p, journal)
    urgent = reason in urgent_reasons or bool(journal and journal.get("urgent"))
    try:
        pa, pb = await read_pos_pair_with_retry(sym, va, vb, retries=2, delay=1.0)
        p.pop("closeRetryAfter", None)
    except Exception as err:
        pause_close(p, f"仓位读取失败({type(err).__name__}: {err})，保留本地记录等待核实", cooldown_sec=6.0)
        return
    if not journal:
        journal = dict(reason=reason, floor=min_req_bp, signal=p.get("liveSpr"), urgent=urgent,
                       orders=[], retryAt=0)
    expected = p["qty"] if p["dir"] == "L" else -p["qty"]
    if any(cur * orig < 0 or abs(cur) > abs(orig) + 1e-12 for cur, orig in ((pa, expected), (pb, -expected))):
        pause_close(p, "当前仓位与本笔归属冲突，需要核实")
        return
    if pa == 0 and pb == 0:
        for order in journal["orders"]:
            if not order.get("terminal"):
                req_q = float(order.get("requestedQty") or 0.0)
                age_ms = now_ms() - int(order.get("sentAt") or 0)
                if req_q < 1e-4 or (not order.get("oid") and age_ms > 60_000):
                    order["terminal"] = True
        if any(not order["terminal"] for order in journal["orders"]):
            p["closing"] = journal
            journal["retryAt"] = now_ms() + 10000
            pause_close(p, "两所仓位为零，仍有未确认终态的平仓订单")
            return
        await finish_close(p, journal)
        return

    # Never issue another reduction against a stale account view of a confirmed fill.
    # Each new observation must reflect all committed quantities for that venue.
    for venue, position in ((va, pa), (vb, pb)):
        booked, _ = close_leg_total(journal, venue)
        if abs(position) + booked > p["qty"] + 1e-10:
            return
    balanced = abs(abs(pa) - abs(pb)) <= 1e-4
    if not balanced and "closing" not in p and not urgent:
        p["closing"] = journal
        journal["retryAt"] = now_ms() + 1000
        pause_close(p, "实仓数量偏离原配对，已转入单腿核验", cooldown_sec=2.0)
        return
    if not balanced:
        venue, pos = (va, pa) if abs(pa) > abs(pb) else (vb, pb)
        outstanding = [o for o in journal["orders"] if o["venue"] == venue and not o["terminal"]]
        if outstanding and ((pa != 0 and pb != 0) or len(outstanding) >= 2 or any(o.get("safetyRetry") for o in journal["orders"]
                if o["venue"] == venue and o["sentAt"] >= outstanding[0]["sentAt"])):
            pause_close(p, "单腿减仓已发，等待交易所确认后继续")
            return
        # Read twice before a rescue. Only reduce the unmatched exposure. Both
        # an original timeout and a late rescue are reduce-only on the same side.
        await asyncio.sleep(0.35)
        try:
            confirmed = await read_pos_pair_with_retry(sym, va, vb, retries=2, delay=1.0)
        except Exception as err:
            pause_close(p, f"单腿复核失败({type(err).__name__}: {err})", cooldown_sec=6.0)
            return
        if tuple(confirmed) != (pa, pb):
            return
        bid, ask, _ = B.top(sym, venue)
        price = ask if pos < 0 else bid
        if not price:
            await V.refresh_one_book(sym, venue)
            bid, ask, _ = B.top(sym, venue)
            price = ask if pos < 0 else bid
        if not price:
            pause_close(p, "单腿减仓缺少盘口")
            return
        p["closing"] = journal
        if outstanding:
            # Reserve the retry before sending so a crash cannot create another.
            outstanding[0]["safetyRetry"] = True
        unmatched = abs(abs(Decimal(str(pa))) - abs(Decimal(str(pb))))
        await submit_close_leg(p, journal, venue, pos, float(unmatched), price, 35.0)
        return

    if any(not order["terminal"] for order in journal["orders"]):
        pause_close(p, "当前仓量已配对，等待既有平仓委托终态")
        return
    qty = min(abs(pa), abs(pb))
    view = dict(p, qty=qty, N=p["N"] * qty / p["qty"])
    if p.get("entryFeesEstimateU") is not None:
        view["entryFeesEstimateU"] = p["entryFeesEstimateU"] * qty / p["qty"]
    reason_from_age, age_floor = age_exit_policy(p, S.cfg, now_ms(), sym_bp_scale(sym))
    strict = reason in ("倒挂半目标退出", "长期持仓降档退出", "超时保本解套", "超长持仓微亏解套")
    floor = min_req_bp if min_req_bp is not None else journal.get("floor")
    if not urgent and reason_from_age is not None:
        strict = True
        reason, floor = reason_from_age, age_floor
    if strict and not urgent and (reason_from_age is None or floor is None or (reason in ("倒挂半目标退出", "长期持仓降档退出") and floor <= 0)):
        return
    quote = None
    allow_maker = False
    if not urgent:
        # Use actual remaining units, full depth, executable prices and taker fees.
        # The conservative quote also protects ordinary profitable IOC exits.
        quote = inverted_exit_quote(view, B, V, S.cfg, venue_fee_pct, now_ms(), EXEC_FRESH_MS)
        if not quote:
            return
        if "closing" in p:
            why, _ = evaluate_exit_stage(p, p.get("liveSpr") or 0, quote["netBp"], now_ms() - p["t"], now_ms())
            if why == "止损":
                urgent, reason = True, why
                journal.update(reason=why, urgent=True)
        if not urgent:
            if floor is None:
                floor = (3.0 if "lt" in (va, vb) else 3.5) * sym_bp_scale(sym)
            first = choose_exit_leg1(sym, va, vb, urgent=False)
            if not strict and "lt" in (va, vb) and first in ("aster", "arcus"):
                # Use the actual remaining notional to convert the maker fee saving to bp.
                ref = quote["refA" if first == va else "refB"]
                saving = (venue_fee_pct(first, sym) - close_maker_fee_pct(first, sym)) * 100 * qty * ref / view["N"]
                allow_maker = quote["netBp"] + saving >= floor and (int(p.get("_exitMiss", 0)) < 8 or quote["netBp"] < floor)
            if quote["netBp"] < floor and not allow_maker:
                return
            arc_pos = pa if va == "arcus" else pb
            if "arcus" in (va, vb) and arcus_bound_blocks(sym, sell_arcus=arc_pos > 0, buf_bp=20.0):
                return

    first = choose_exit_leg1(sym, va, vb, urgent=urgent)
    second = vb if first == va else va
    positions = {va: pa, vb: pb}
    references = {}
    for venue, position in positions.items():
        bid, ask, _ = B.top(sym, venue)
        references[venue] = (ask if position < 0 else bid) if urgent else quote["refA" if venue == va else "refB"]
        if not references[venue]:
            return
    slip = 35.0 if urgent else quote["slipBp"]
    p["closing"] = journal
    journal.update(reason=reason, floor=floor, urgent=urgent)
    if urgent and not ("arcus" in positions and V.arc_spec.get(sym, {}).get("outside_rth")):
        await asyncio.gather(*(submit_close_leg(p, journal, venue, position, abs(position),
                                                references[venue], slip) for venue, position in positions.items()))
    else:
        maker = None
        if allow_maker and not urgent:
            method = V.order_aster_alo if first == "aster" else V.order_arcus_alo
            def maker():
                return method(sym, qty, positions[first] < 0, second, p["dir"], va, vb, 0.0, positions[first],
                              entry_med=float(p.get("med") or 0), ref_leg2=references[second],
                              wait_sec_override=min(4.0, max(1.0, float(S.cfg.get("aloWaitSec", 2.4)))),
                              require_dual_track=False, reduce_only=True)
        first_attempt = await submit_close_leg(p, journal, first, positions[first], qty, references[first], slip, maker)
        first_qty = first_attempt["filled"]
        if first_qty == 0 and first_attempt["terminal"]:
            p["_exitMiss"] = int(p.get("_exitMiss", 0)) + 1
            if not any(o["filled"] or not o["terminal"] for o in journal["orders"]):
                p.pop("closing", None)
                S.save()
                return
        if first_qty:
            # v8.9.2 Naked Close Leg-2 Protection: refresh live BBO, use >=18bp IOC protection so Leg 2 fills on shot 1,
            # and retry in 200ms (not 3000ms) if still partially unfilled.
            b2_now, a2_now, _ = B.top(sym, second)
            ref2_live = (a2_now if positions[second] < 0 else b2_now) or references[second]
            leg2_slip = max(float(slip), 18.0)
            want2 = min(first_qty, qty)
            sec_att = await submit_close_leg(p, journal, second, positions[second], want2, ref2_live, leg2_slip)
            rem2 = round(want2 - float(sec_att.get("filled") or 0.0), 8)
            if rem2 > 1e-4 and sec_att.get("terminal"):
                await asyncio.sleep(0.20)
                b2_r, a2_r, _ = B.top(sym, second)
                ref2_r = (a2_r if positions[second] < 0 else b2_r) or ref2_live
                rem_pos2 = (positions[second] + float(sec_att.get("filled") or 0.0)) if positions[second] < 0 else (positions[second] - float(sec_att.get("filled") or 0.0))
                await submit_close_leg(p, journal, second, rem_pos2, rem2, ref2_r, 35.0)
                journal["retryAt"] = now_ms() + 300

    await asyncio.sleep(0.35)
    try:
        after = await read_pos_pair_with_retry(sym, va, vb, retries=2, delay=1.0)
    except Exception as err:
        pause_close(p, f"成交后读仓失败({type(err).__name__}: {err})，保留全部订单待复核", cooldown_sec=6.0)
        return
    if tuple(after) == (0.0, 0.0) and all(o["terminal"] for o in journal["orders"]):
        await refresh_close_receipts(p, journal)
        await finish_close(p, journal)
    else:
        journal["retryAt"] = now_ms() + (300 if abs(abs(after[0]) - abs(after[1])) > 1e-4 else 1000)
        S.save()


# ------------------------- 3-Stage Exit Evaluator & Main Tick Loop -------------------------

def evaluate_exit_stage(p: dict, ex_spr: float, bp_net: float, held_ms: int, t: int):
    """v5.0 Ironclad Profit-Locked Exit Evaluator (ZERO loss-making timeouts or dynamic-anchor cuts!):
    1. Wide catastrophic depeg stop (`stopBp = 80bp`, QQQ/SPY 40bp) with 5s continuous confirmation.
    2. Trailing profit lock: arms at `quickTpBp * scale` (+6.0bp, QQQ/SPY +3.0bp), dynamic pullback
       `max(trailBp * scale, peak * 25%)`, STRICT profit floor (`>= +3.0bp` on 0%-fee LT pairs,
       `>= +3.5bp` on Aster x Arcus; QQQ/SPY 0.5x).
    3. 90-minute soft profit-locked timeout: lowers target to `>= softMinProfitBp * scale` (+2.0bp,
       QQQ/SPY +1.0bp) — NEVER closes at a loss!"""
    sym = p["sym"]
    sc = sym_bp_scale(sym)
    min_hold_ms = float(S.cfg.get("minHoldSec", 5.0)) * 1000.0
    stop_bp = max(10.0, float(S.cfg.get("stopBp", 80.0)) * sc)
    stop_confirm_ms = max(0.0, float(S.cfg.get("stopConfirmSec", 5.0))) * 1000.0

    # 1. Wide Catastrophic Depeg Stop-Loss (5s continuous confirmation)
    if bp_net <= -stop_bp:
        since = int(p.get("_stopSince") or 0)
        if since <= 0:
            p["_stopSince"] = t
            since = t
        req_ms = 500.0 if bp_net <= -max(stop_bp * 1.5, 120.0 * sc) else stop_confirm_ms
        if t - since >= req_ms:
            return "止损", None
        return None, None
    if p.get("_stopSince"):
        p["_stopSince"] = 0
    if held_ms < min_hold_ms:
        return None, None

    p["peakBp"] = max(float(p.get("peakBp", -999.0)), bp_net)
    peak_bp = p["peakBp"]

    has_lt = ("lt" in (p.get("a"), p.get("b")))
    exit_min_net = round((3.0 if has_lt else 3.5) * sc, 2)
    in_dev = float(p.get("inDev") or 0.0)
    # v5.3 Big-Wave Profit Scaling: calm trades arm at +6bp (ETF +3bp), while huge volatility spikes
    # (>= 15bp entry) automatically scale trail_arm to 55% of entry dislocation so big waves earn 3x-5x more!
    big_wave_arm = (in_dev * 0.55) if (in_dev >= 15.0 * sc) else 0.0
    trail_arm = max(exit_min_net + 1.0 * sc, float(S.cfg.get("quickTpBp", 6.0)) * sc, big_wave_arm)
    trail_pull = max(float(S.cfg.get("trailBp", 2.5)) * sc, peak_bp * 0.25)

    # 2. Trailing Spread Profit Harvest — STRICTLY PROFIT-LOCKED!
    if peak_bp >= trail_arm:
        eff_trail = round(max(exit_min_net, peak_bp - trail_pull), 2)
        if bp_net < exit_min_net:
            # Phantom blip snapped back below profit floor -> reset peak if <= 0, NEVER close at a loss!
            if bp_net <= 0.0:
                p["peakBp"] = max(0.0, bp_net)
            return None, None
        if bp_net <= eff_trail:
            return "移动止盈", exit_min_net
        return None, None

    # 3. Soft Profit-Locked Timeout (>= softExitMin, default 90m): unwind ONLY when truly net-profitable!
    soft_ms = float(S.cfg.get("softExitMin", 90.0)) * 60_000.0
    soft_min_bp = max(1.0 * sc, float(S.cfg.get("softMinProfitBp", 2.0)) * sc)
    if held_ms >= soft_ms and bp_net >= soft_min_bp:
        return "超时锁利出场", soft_min_bp

    return None, None


LAST_ORPHAN_CHK = 0


async def tick(t: int):
    global LAST_ORPHAN_CHK
    if S.busy:
        return
    S.busy = True
    try:
        intent = S.entryIntent
        if intent and t >= intent.get("nextRetryAt", 0):
            await resolve_entry_intent()
            t = now_ms()
        # manage_single_legs() runs in independent single_leg_guard_loop() (200ms, never starved by slow opens)
        # v5.2 Periodic Orphan Watchdog (every 5s): neutralizes any freak stray single-leg fill within seconds!
        if S.mode == "live" and V.ready and (t - LAST_ORPHAN_CHK >= 5000):
            LAST_ORPHAN_CHK = t
            if any_open_positions():
                tracked = {(p["sym"], p["a"]) for p in S.positions} | {(p["sym"], p["b"]) for p in S.positions} | {(sl["sym"], sl["vid"]) for sl in getattr(S, "single_legs", [])}
                if any((s, v) not in tracked for s, v, _ in any_open_positions()):
                    await auto_flatten_stray_orphans()
        N = plan_notional()
        en = enabled_set()
        ob = float(S.cfg.get("openBp", 12.0))
        max_ob = float(S.cfg.get("maxOpenBp", 500.0))
        min_net = float(S.cfg.get("minProfitBp", 2.0))
        dual_on = float(S.cfg.get("dualTrack", 0.0)) >= 0.5
        m_ob = float(S.cfg.get("makerOpenBp", 9.5))
        m_min_net = float(S.cfg.get("makerMinNetBp", 5.0))
        unlock_ms = max(0.0, float(S.cfg.get("unlockSec", 10.0))) * 1000.0
        wknd_pause = float(S.cfg.get("weekendPause", 1.0)) >= 0.5 and is_us_weekend(t)

        held_syms = held_sym_set()
        held_sv = held_sym_venues()
        lev = active_leverage()
        all_evals = []
        valid_cands = []
        maker_cands = []
        for sym in SYM_ORDER:
            sym_evals = []
            for va, vb in sym_pairs(sym):
                ev = eval_sym_pair(sym, va, vb, t, N)
                if ev:
                    sym_evals.append(ev)
                    all_evals.append(ev)
            lk, _ = update_sym_lock(sym, sym_evals, t)
            is_en = sym in en
            tradable_s = [e for e in sym_evals if e["coolRemMs"] <= 0 and not e["boundBlocked"]]
            top_s = max(tradable_s or sym_evals, key=lambda x: x["netDev"]) if sym_evals else None
            hc_rem = max(0, SYM_HEDGE_COOL[sym]["until"] - t)
            sc_rem = max(0, SYM_CLOSE_COOL.get(sym, 0) - t)

            sc = sym_bp_scale(sym)
            req_m_ob = m_ob * sc
            req_m_net = m_min_net * sc
            sym_maker_ready = False
            if dual_on and is_en and sc_rem <= 0 and not lk["locked"] and not wknd_pause:
                for ev in sym_evals:
                    if pair_conflicts_held(sym, ev["a"], ev["b"], held_sv):
                        continue
                    if (ev["depOk"] and float(ev.get("minDep") or 0.0) >= N * 2.0 and
                            not ev["boundBlocked"] and ev["coolRemMs"] <= 0):
                        ml, _ = choose_maker_leg(sym, ev["a"], ev["b"], t)
                        if ml in ("arcus", "aster"):
                            pair_fee_m = 0.0 if ("lt" in (ev["a"], ev["b"])) else max(0.0, float(ev["feeBp"]) - venue_fee_pct(ml, sym) * 100.0)
                            req_dev_trap = max(req_m_ob, req_m_net + pair_fee_m)
                            trap_px, trap_dist = compute_live_trap_px(ev, ml, req_dev_trap)
                            if trap_px is not None:
                                rm, _ = pair_margin_room(venue_wallet(ev["a"]), venue_wallet(ev["b"]))
                                if rm * lev >= 25.0:
                                    sym_maker_ready = True
                                    m_net = max(maker_eval_net_bp(ev, ml), round(req_dev_trap - pair_fee_m, 2))
                                    ev_m = dict(ev, makerLeg=ml, makerNetDev=m_net, trapPx=trap_px, trapDistBp=trap_dist)
                                    maker_cands.append(ev_m)

            if not sym_evals:
                st = "等待行情"
            elif not is_en:
                st = "已禁用"
            elif sym in held_syms:
                st = "持仓中"
            elif lk["locked"]:
                if lk["belowSince"] > 0:
                    rem_s = max(0.0, (unlock_ms - (t - lk["belowSince"])) / 1000.0)
                    st = f"回落观察 {rem_s:.0f}s"
                else:
                    st = f"风控锁(>{max_ob:g}bp)"
            elif hc_rem > 0:
                st = f"对冲冷却 {math.ceil(hc_rem/1000)}s"
            elif sc_rem > 0:
                st = f"平仓冷却 {math.ceil(sc_rem/1000)}s"
            elif top_s and top_s["coolRemMs"] > 0:
                st = f"退避 {math.ceil(top_s['coolRemMs']/1000)}s"
            elif top_s and top_s["boundBlocked"] and top_s["dev"] >= (min(ob * sc, req_m_ob) if dual_on else ob * sc):
                st = "盘外限价带"
            elif wknd_pause:
                st = "周末暂停"
            elif top_s and top_s["depOk"] and not top_s["boundBlocked"] and top_s["dev"] >= pair_entry_req_ob(sym, top_s["a"], top_s["b"], ob) and top_s["netDev"] >= min_net * sc:
                rm, _ = pair_margin_room(venue_wallet(top_s["a"]), venue_wallet(top_s["b"]))
                st = "达到开仓" if rm * lev >= 25.0 else "占比已满"
            elif sym_maker_ready:
                st = "0%埋伏就绪"
            elif top_s and not top_s["depOk"] and top_s["dev"] >= (min(ob * sc, req_m_ob) if dual_on else ob * sc):
                st = "深度不足"
            else:
                st = "观望"

            v_trade = sym_trade_venues(sym)
            v_online = [v for v in v_trade if B.fresh(sym, v, t)]
            SCAN_ROWS[sym] = dict(
                sym=sym,
                enabled=is_en,
                venuesTotal=len(v_trade),
                venuesOnline=len(v_online),
                venuesList=v_trade,
                locked=lk["locked"],
                peakBp=round(lk["peakBp"], 1) if lk["locked"] else None,
                status=st,
                bestPair=top_s["pairLabel"] if top_s else "—",
                bestPk=top_s["pk"] if top_s else None,
                dir=(("买" + top_s["a"] + "/卖" + top_s["b"]) if top_s["dir"] == "L" else ("卖" + top_s["a"] + "/买" + top_s["b"])) if top_s else "—",
                midSpr=round(top_s["midSpr"], 2) if top_s else None,
                med=round(top_s["med"], 2) if top_s else None,
                dev=round(top_s["dev"], 2) if top_s else None,
                feeBp=top_s["feeBp"] if top_s else None,
                netDev=round(top_s["netDev"], 2) if top_s else None,
                depOk=top_s["depOk"] if top_s else False,
                minDep=round(top_s["minDep"], 0) if top_s else 0,
            )
            if is_en and sc_rem <= 0 and not lk["locked"] and not wknd_pause:
                for ev in sym_evals:
                    if pair_conflicts_held(sym, ev["a"], ev["b"], held_sv):
                        continue
                    req_ob_e = pair_entry_req_ob(sym, ev["a"], ev["b"], ob)
                    if (ev["depOk"] and not ev["boundBlocked"] and ev["coolRemMs"] <= 0 and
                            ev["dev"] >= req_ob_e and ev["netDev"] >= min_net * sc):
                        rm, _ = pair_margin_room(venue_wallet(ev["a"]), venue_wallet(ev["b"]))
                        if rm * lev >= 25.0:
                            valid_cands.append(ev)

        active_evals = [e for e in all_evals if e["sym"] in en and not SYM_LOCK[e["sym"]]["locked"] and not e["boundBlocked"]]
        top_disp = max(active_evals or all_evals, key=lambda x: x["netDev"]) if (active_evals or all_evals) else None
        if top_disp:
            LIVE.update(
                stale=False, sym=top_disp["sym"], pk=top_disp["pk"],
                pair=f"{top_disp['sym']} · {top_disp['pairLabel']}",
                spread=top_disp["spr"], med=top_disp["med"],
                dev=top_disp["dev"], netDev=top_disp["netDev"],
                dir=top_disp["dir"], feeBp=top_disp["feeBp"],
                lockedCnt=sum(1 for s in SYM_ORDER if SYM_LOCK[s]["locked"]),
                weekendPaused=wknd_pause,
            )
        else:
            LIVE.update(stale=True, signal="等待行情", lockedCnt=sum(1 for s in SYM_ORDER if SYM_LOCK[s]["locked"]), weekendPaused=wknd_pause)

        # 1. Manage ALL active concurrent positions via v5.0 Profit-Locked Exit
        tot_pos_u = 0.0
        max_hold_min = float(S.cfg.get("maxHoldMin", 0.0))
        for p in list(S.positions):
            if p.get("reconcileRequired") and not p.get("closing"):
                p.update(stage="仓位待核对", exitCheckReason=None, exitCheckNetBp=None)
                continue
            sym, va, vb, dir_ = p["sym"], p["a"], p["b"], p["dir"]
            held = t - p["t"]
            if p.get("closing"):
                hard_timeout = max_hold_min > 0 and held >= max_hold_min * 60_000
                await close_pair_trade(p, "到时强平" if hard_timeout else p["closing"]["reason"])
                continue
            if max_hold_min > 0 and held >= max_hold_min * 60_000:
                await close_pair_trade(p, "到时强平")
                continue
            sc_p = sym_bp_scale(sym)
            saved_half = p.get("invertedTargetBp")
            profit_reason, target = age_exit_policy(p, S.cfg, t, sc_p)
            if p.get("invertedTargetBp") != saved_half:
                S.save()
            p["exitCheckReason"] = profit_reason
            p["exitCheckNetBp"] = None
            quote = None
            if target is not None:
                p.update(tpBp=target, tpU=p["N"] * target / 1e4, stage=profit_reason)
                quote = inverted_exit_quote(p, B, V, S.cfg, venue_fee_pct, now_ms(), EXEC_FRESH_MS)
                p["exitCheckNetBp"] = quote["netBp"] if quote else None
            ba_bid, ba_ask, _ = B.top(sym, va)
            bb_bid, bb_ask, _ = B.top(sym, vb)
            both_fresh = B.fresh(sym, va, t) and B.fresh(sym, vb, t)
            vw_a, _ = B.vwap_and_depth(sym, va, dir_ != "L", p["N"])
            vw_b, _ = B.vwap_and_depth(sym, vb, dir_ == "L", p["N"])
            ex_a = vw_a or (ba_bid if dir_ == "L" else ba_ask)
            ex_b = vw_b or (bb_ask if dir_ == "L" else bb_bid)
            if ex_a and ex_b:
                ex_spr = (ex_a / ex_b - 1.0) * 1e4
                sa = 1 if dir_ == "L" else -1
                leg_a_u = sa * p["qty"] * (ex_a - p["pxA"])
                leg_b_u = -sa * p["qty"] * (ex_b - p["pxB"])
                gross_u = leg_a_u + leg_b_u
                fees_est = p["N"] * p["feeBp"] / 1e4
                fund_u = float(p.get("fundingU") or 0.0)
                net_u = gross_u - fees_est + fund_u
                bp_net = net_u / max(1.0, p["N"]) * 1e4

                has_lt_p = ("lt" in (va, vb))
                ex_min_p = round((3.0 if has_lt_p else 3.5) * sc_p, 2)
                in_dev_p = float(p.get("inDev") or 0.0)
                big_arm_p = (in_dev_p * 0.55) if (in_dev_p >= 15.0 * sc_p) else 0.0
                tr_arm_p = max(ex_min_p + 1.0 * sc_p, float(S.cfg.get("quickTpBp", 6.0)) * sc_p, big_arm_p)
                pk_now = max(float(p.get("peakBp", -999.0)), bp_net)
                if target is not None:
                    tp_bp_p, stage_lbl = target, profit_reason
                elif pk_now >= tr_arm_p:
                    tr_pull_p = max(float(S.cfg.get("trailBp", 2.5)) * sc_p, pk_now * 0.25)
                    tp_bp_p = round(max(ex_min_p, pk_now - tr_pull_p), 2)
                    stage_lbl = "追踪锁利中"
                else:
                    tp_bp_p = round(tr_arm_p, 2)
                    stage_lbl = "等待止盈"

                p["curPxA"] = round(float(ex_a), 4)
                p["curPxB"] = round(float(ex_b), 4)
                p["legAU"] = round(leg_a_u, 4)
                p["legBU"] = round(leg_b_u, 4)
                p["tpBp"] = tp_bp_p
                p["tpU"] = round(p["N"] * tp_bp_p / 1e4, 4)
                p["liveU"] = round(net_u, 4)
                p["liveBp"] = round(bp_net, 2)
                p["liveSpr"] = round(ex_spr, 2)
                p["stage"] = stage_lbl
                tot_pos_u += net_u

                if both_fresh and ((vw_a and vw_b) or quote is not None):
                    why, req_bp = evaluate_exit_stage(p, ex_spr, bp_net, held, t)
                    why, req_bp = inverted_reason(why, req_bp, target, quote, profit_reason)
                    if why:
                        await close_pair_trade(p, why, est_bp_net=bp_net, min_req_bp=req_bp)

        max_c = max_concurrent()
        if S.positions:
            p0 = S.positions[0]
            LIVE.update(
                posU=round(tot_pos_u, 4),
                posBp=p0.get("liveBp"),
                exitSpr=p0.get("liveSpr"),
            )
            if len(S.positions) >= max_c:
                syms_lbl = "+".join(x["sym"] for x in S.positions)
                LIVE["signal"] = f"满仓 {len(S.positions)}/{max_c} ({syms_lbl})"
                CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
                return
        else:
            LIVE.update(posU=0.0, posBp=None, exitSpr=None)

        # 2. Has free slot (< maxConcurrent): pick best valid opportunity on any unheld symbol within maxUtilPct
        pos_prefix = f"持仓{len(S.positions)}/{max_c} · " if S.positions else ""
        if any(p.get("closing") for p in S.positions):
            LIVE["signal"] = pos_prefix + "平仓对账中"
            return
        if S.mode != "live" or S.entryIntent:
            LIVE["signal"] = pos_prefix + "已停止新开仓"
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            return
        if not V.ready:
            LIVE["signal"] = "客户端未就绪"
            return
        blocked, _ = loss_blocked()
        if blocked:
            LIVE["signal"] = "风控拦截"
            return
        if wknd_pause:
            LIVE["signal"] = pos_prefix + "周末休市暂停"
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            return
        bell_msg = us_bell_guard(t)
        if bell_msg:
            LIVE["signal"] = pos_prefix + bell_msg
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            return
        if t < S.cool:
            LIVE["signal"] = pos_prefix + f"建仓间隔 {(S.cool - t)/1000:.1f}s"
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            return
        if not valid_cands:
            if dual_on and maker_cands and len(S.positions) < maker_slot_cap():
                def maker_score(x: dict) -> float:
                    # Prefer 0%-fee Lighter pairs and traps closest to BBO (trapDistBp == 0 hits immediately!)
                    hedge_leg = x["b"] if x["makerLeg"] == x["a"] else x["a"]
                    zero_fee_bonus = 6.0 if hedge_leg == "lt" else 0.0
                    dist_pen = float(x.get("trapDistBp") or 0.0) * 1.5
                    return zero_fee_bonus + float(x["makerNetDev"]) - dist_pen
                top_m = max(maker_cands, key=maker_score)
                td_lbl = f" 距{top_m['trapDistBp']:.1f}bp" if float(top_m.get("trapDistBp") or 0.0) > 0.05 else " BBO"
                LIVE["signal"] = pos_prefix + f"0%埋伏 {top_m['sym']} ({VENUE_SHORT[top_m['makerLeg']]}{td_lbl})"
                CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
                await open_pair_trade(top_m, track="maker")
                return
            if dual_on and len(S.positions) >= maker_slot_cap():
                LIVE["signal"] = pos_prefix + f"双轨已留1仓给主轨爆发"
            else:
                LIVE["signal"] = pos_prefix + (f"双轨扫描 {len(en)} 币" if dual_on else f"扫描 {len(en)} 币种观望")
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            return

        def cand_score(x: dict) -> float:
            no_hl_bonus = 2.5 if ("xyz" not in x["pk"] and "io" not in x["pk"]) else 0.0
            miss_pen = 1.5 * int((PAIR_COOL.get(x["bkey"]) or {}).get("misses") or 0)
            return float(x["netDev"]) + no_hl_bonus - miss_pen

        top_c = max(valid_cands, key=cand_score)
        if CONF["sym"] != top_c["sym"] or CONF["pk"] != top_c["pk"] or CONF["dir"] != top_c["dir"]:
            CONF.update(sym=top_c["sym"], pk=top_c["pk"], dir=top_c["dir"], t0=t, n=1)
        else:
            CONF["n"] += 1
        el = (t - CONF["t0"]) / 1000.0
        need = float(S.cfg.get("confirmSec", 0.0))
        LIVE["signal"] = f"确认 {top_c['sym']} {top_c['pk']} {el:.1f}/{need:g}s"
        n_need = max(2, int(round(need / TICK_SEC))) if need > 0 else 1
        if need <= 0 or (el >= need and CONF["n"] >= n_need):
            CONF.update(sym=None, pk=None, dir=None, t0=0, n=0)
            await open_pair_trade(top_c, track="taker")
    except Exception:
        log.error(traceback.format_exc())
    finally:
        S.busy = False


async def engine():
    last_save = 0
    while True:
        try:
            await asyncio.wait_for(BOOK_WAKE.wait(), timeout=TICK_SEC)
        except asyncio.TimeoutError:
            pass
        BOOK_WAKE.clear()
        await asyncio.sleep(0.012)
        t = now_ms()
        if V.ready and V.startup_snapshot_ready:
            await tick(t)
        if t - last_save > 25_000:
            if V.ready and V.startup_snapshot_ready and not S.busy:
                try:
                    await review_close_prices()
                except Exception as err:
                    log.warning("Deferred close-price reconciliation: %s", type(err).__name__)
            S.save()
            last_save = t


# ------------------------- HTTP API & Telemetry Summary -------------------------

def auth(req):
    if CONTROL_TOKEN and req.headers.get("X-Token") != CONTROL_TOKEN:
        raise web.HTTPUnauthorized(text='{"ok":false,"err":"unauthorized"}', content_type="application/json")


def perf_view():
    opens = S.perf.get("opens") or []
    slips_trade = [float(r["slipBp"]) for r in S.trades if r.get("live") and r.get("slipBp") is not None]
    slips_open = [float(x["slipBp"]) for x in opens if x.get("slipBp") is not None]
    return dict(
        leg1Ms=pct_bundle([float(x["leg1Ms"]) for x in opens if x.get("leg1Ms") is not None]),
        hedgeMs=pct_bundle([float(x["hedgeMs"]) for x in opens if x.get("hedgeMs") is not None]),
        openMs=pct_bundle([float(x["openMs"]) for x in opens if x.get("openMs") is not None]),
        slipBp=pct_bundle(slips_trade or slips_open),
        venues={v: pct_bundle(S.perf["legs"].get(v) or []) for v in ALL_VENUES},
    )


def wallets_view():
    t = now_ms()
    out = []
    for wid in WALLETS:
        w = WAL[wid]
        if wid == "arcus":
            on = sum(1 for m in SYMBOLS if m.get("arcus") and B.fresh(m["sym"], "arcus", t))
            tot = sum(1 for m in SYMBOLS if m.get("arcus"))
            fee = "ANT 0.0112% | 美股 0.0225% | WS下单"
            ws_ok = B.ws_healthy("arcus", t)
        elif wid == "hl":
            hl_pairs = list(HL_COIN_TO_TARGET.values())
            on = sum(1 for s, v in hl_pairs if B.fresh(s, v, t))
            tot = len(hl_pairs)
            fee = f"Maker 0% | Taker {venue_fee_pct('xyz')}% | 18美股已启用"
            ws_ok = B.ws_healthy("xyz", t)
        elif wid == "aster":
            on = sum(1 for s in SYM_ORDER if B.fresh(s, "aster", t))
            tot = len(SYM_ORDER)
            fee = f"Maker 0% | Taker {venue_fee_pct('aster')}% | 27ms直连"
            ws_ok = B.ws_healthy("aster", t)
        elif wid == "edgex":
            es = [s for s in SYM_ORDER if s in V.edgex_spec]
            on = sum(1 for s in es if B.fresh(s, "edgex", t))
            tot = len(es) or 17
            fee = f"Maker 0.0392% | Taker {venue_fee_pct('edgex'):.4f}% | WS实时推流"
            ws_ok = B.ws_healthy("edgex", t)
        elif wid == "bp":
            bs = [s for s in SYM_ORDER if s in V.bp_spec]
            on = sum(1 for s in bs if B.fresh(s, "bp", t))
            tot = len(bs) or 16
            fee = f"Maker {V.bp_maker_pct:.2f}% | Taker {V.bp_taker_pct:.2f}% | WS实时推流"
            ws_ok = B.ws_healthy("bp", t)
        elif wid == "ondo":
            os_l = [s for s in SYM_ORDER if s in V.ondo_spec]
            on = sum(1 for s in os_l if B.fresh(s, "ondo", t))
            tot = len(os_l) or 20
            fee = f"Maker {V.ondo_maker_pct:.2f}% | Taker {V.ondo_taker_pct:.2f}% | WS实时推流"
            ws_ok = B.ws_healthy("ondo", t)
        else:
            on = sum(1 for s in SYM_ORDER if B.fresh(s, "lt", t))
            tot = len(SYM_ORDER)
            fee = f"Taker {venue_fee_pct('lt')}%"
            ws_ok = B.ws_healthy("lt", t)
        pos_cnt = len(w.get("pos") or {})
        out.append(dict(
            id=wid, label=WALLET_LABELS[wid],
            equity=w.get("equity"), avail=w.get("avail"),
            utilPct=wallet_util_pct(wid),
            maxUtilPct=round(max_util_frac() * 100.0, 1),
            keyOk=bool(w.get("keyOk")), online=ws_ok and on > 0,
            wsConnected=ws_ok,
            feedsOnline=on, feedsTotal=tot,
            posCount=pos_cnt, feeNote=fee,
        ))
    return out


def loss_view():
    last = S.loss.get("last") or {}
    base = S.loss.get("baseline") or {}
    return dict(
        limitUsd=S.loss.get("limitUsd", 5.0),
        triggered=bool(S.loss.get("triggered")),
        ready=bool(S.loss.get("ready")),
        stale=not last or (now_ms() - last.get("t", 0) > EQUITY_MAX_AGE_MS),
        anomaly=S.loss.get("anomaly"),
        netLoss=S.loss.get("netLoss", 0.0),
        baselineTotal=base.get("total"),
        equityTotal=last.get("total"),
        equityArcus=last.get("arcus"),
        equityHl=last.get("hl"),
        equityLt=last.get("lt"),
        equityAster=last.get("aster"),
        equityEdgex=last.get("edgex"),
        equityBp=last.get("bp"),
        equityOndo=last.get("ondo"),
        resetAt=S.loss.get("resetAt"),
    )


async def h_index(req):
    return web.Response(
        text=CONTROL_HTML.read_text(encoding="utf-8"),
        content_type="text/html",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0", "Pragma": "no-cache"},
    )



# Dashboard-only, exchange-reconciled closed rounds. Values are integer nano-U.
# Exact close timestamp + symbol + venue pair prevent accidental reattribution.
_VERIFIED_ROUND_NANOS = {
    (1796102909674, "GOOGL", "lt_aster"): 12532570,
    (1796214608730, "META", "arcus_lt"): 18677329,
    (1796221804817, "AMZN", "arcus_lt"): -62128903,
    (1796234430776, "TSLA", "arcus_lt"): -5943246,
    (1796299379773, "NVDA", "arcus_lt"): -133548186,
    (1796309120706, "QQQ", "arcus_lt"): -49441437,
    (1796310995545, "AMZN", "lt_aster"): 37755950,
    (1796336990845, "NVDA", "arcus_lt"): 52674855,
    (1796351972517, "QQQ", "lt_aster"): 4566450,
    (1796358299559, "SPY", "lt_aster"): 18327060,
    (1796363741687, "TSLA", "arcus_lt"): 21681931,
}


def dashboard_trade_rows(trades):
    """Add verified settlement to a copy for the authenticated API, never to bot state."""
    def key(row):
        return row.get("t"), row.get("sym"), row.get("pk")

    counts = {}
    for row in trades:
        if row.get("live"):
            k = key(row)
            counts[k] = counts.get(k, 0) + 1
    result = []
    for row in trades[-200:]:
        copy_row = dict(row)
        k = key(copy_row)
        if copy_row.get("live") and counts.get(k) == 1 and k in _VERIFIED_ROUND_NANOS:
            copy_row["pnlVerifiedNano"] = _VERIFIED_ROUND_NANOS[k]
        _reconcile_trade_row(copy_row)
        result.append(copy_row)
    return result


def _serialize_state_payload(payload: dict) -> str:
    return json.dumps(redact_tree(payload), ensure_ascii=False)


async def h_state(req):
    auth(req)
    lo = now_ms() - 3 * 3600_000
    if S.pos:
        ckey = f"{S.pos['sym']}:{S.pos['pk']}"
    elif LIVE.get("sym") and LIVE.get("pk"):
        ckey = f"{LIVE['sym']}:{LIVE['pk']}"
    else:
        ckey = "NVDA:lt_aster"
    # Downsample chart to <=360 points if needed so browser canvas stays snappy at 10s bucket resolution
    bmap = S.buckets.get(ckey) or {}
    raw_ser = [[k, v] for k, v in sorted(bmap.items()) if k >= lo]
    if len(raw_ser) > 360:
        stride = math.ceil(len(raw_ser) / 360)
        series = raw_ser[::stride]
        if series[-1] != raw_ser[-1]:
            series.append(raw_ser[-1])
    else:
        series = raw_ser

    held_syms = held_sym_set()
    rows = [dict(SCAN_ROWS.get(s, dict(sym=s, enabled=s in enabled_set(), status="初始化"))) for s in SYM_ORDER]
    rows.sort(key=lambda r: (
        0 if (r["sym"] in held_syms) else (1 if r.get("enabled") else 2),
        -(r["netDev"] if r.get("netDev") is not None else -9999),
    ))
    open_pos = [dict(sym=s, vid=v, qty=round(q, 5)) for s, v, q in any_open_positions()]
    payload = dict(
        engine="equity-multi-v8.9.5-disjoint-sym-pairs",
        mode=S.mode,
        cfg=dict(S.cfg),
        pos=dict(S.pos) if isinstance(S.pos, dict) else S.pos,
        positions=[dict(p) for p in list(S.positions)],
        maxConcurrent=max_concurrent(),
        maxUtilPct=round(max_util_frac() * 100.0, 1),
        dualTrack=float(S.cfg.get("dualTrack", 0.0)) >= 0.5,
        quoting=dict(S.quoting) if isinstance(S.quoting, dict) else S.quoting,
        openPositions=open_pos,
        entryReconciliationPending=bool(S.entryIntent),
        recoveries=list(S.recoveries[-80:]),
        trades=dashboard_trade_rows(list(S.trades)),
        olog=list(S.olog[-150:]),
        live=dict(LIVE),
        perf=perf_view(),
        alert=S.alert,
        venuesReady=V.ready,
        venuesErr=V.err,
        series=series,
        seriesPair=ckey,
        wallets=wallets_view(),
        scan=rows,
        symbols=SYM_ORDER,
        loss=loss_view(),
        venue=dict(lev=active_leverage(), symbol=f"实盘 v8.9 极速异步 ({len(enabled_set())}/{len(SYM_ORDER)} 币 · 六所活跃 · HL禁用 · 最多{max_concurrent()}仓)"),
    )
    raw = await asyncio.to_thread(_serialize_state_payload, payload)
    return web.Response(text=raw, content_type="application/json")


async def h_cfg(req):
    auth(req)
    d = await req.json()
    toggle_only = isinstance(d, dict) and set(d.keys()).issubset({"dualTrack", "weekendPause", "hlAloFirst"})
    if S.busy and not (S.quoting and toggle_only):
        return web.json_response(dict(ok=False, err="执行中不可改参数"), status=409)
    for k in NUMERIC_CFG_KEYS:
        if k in d and finite(d[k]) is not None:
            S.cfg[k] = float(d[k])
    S.cfg["maxConcurrent"] = float(max_concurrent())
    S.cfg["maxUtilPct"] = round(max_util_frac() * 100.0, 1)
    if "enabledSymbols" in d and isinstance(d["enabledSymbols"], list):
        S.cfg["enabledSymbols"] = [s for s in d["enabledSymbols"] if s in SYM_MAP]
    S.cfg["knownSymbols"] = list(SYM_ORDER)
    if "lev" in d:
        V._lev_cache.clear()
        asyncio.create_task(V.warm_all_leverages())
    S.cfg["maxNotional"] = round(float(S.cfg["margin"]) * active_leverage(), 2)
    dt_lbl = f"开(≥{S.cfg.get('makerOpenBp', 9.5):g}bp)" if float(S.cfg.get("dualTrack", 0.0)) >= 0.5 else "关"
    S.note(
        "sys",
        f"参数更新：单边 {S.cfg['margin']:g}U×{active_leverage()}x={plan_notional():g}U | "
        f"并发 {max_concurrent()}仓 / 占比≤{S.cfg['maxUtilPct']:g}% | 开仓 {S.cfg['openBp']:g}bp | 双轨制:{dt_lbl} | 启用 {len(enabled_set())} 币",
    )
    S.save()
    return web.json_response(dict(ok=True, notional=plan_notional(), lev=active_leverage(), enabled=len(enabled_set()), dualTrack=float(S.cfg.get("dualTrack", 0.0)) >= 0.5))


async def h_mode(req):
    auth(req)
    m = (await req.json()).get("mode")
    if m not in ("live", "stopped"):
        return web.json_response(dict(ok=False, err="仅支持 live 或 stopped"), status=400)
    if m == "live":
        if not LIVE_ENABLED:
            return web.json_response(dict(ok=False, err="LIVE_ENABLED 未开启"))
        if S.busy:
            return web.json_response(dict(ok=False, err="执行中，请稍后核对"), status=409)
        epoch = getattr(S, "mode_epoch", 0)
        S.busy = True
        try:
            if not V.ready:
                await V.init()
            if V.ready and getattr(S, "entryIntent", None):
                await resolve_entry_intent()
            if not V.ready or not await V.reconcile_startup():
                return web.json_response(dict(ok=False, err=V.err or "账户尚待核对"), status=409)
            if any(p.get("closing") for p in S.positions):
                return web.json_response(dict(ok=False, err="正在完成平仓核对"), status=409)
            if getattr(S, "mode_epoch", 0) != epoch:
                return web.json_response(dict(ok=False, err="核对期间收到停止指令"), status=409)
            last_recovery = S.recoveries[-1] if S.recoveries else {}
            if (last_recovery.get("flatVerified") and last_recovery.get("phase") == "closed"
                    and S.alert == f"{last_recovery['sym']} 开仓回补已核对归零，已暂停新开仓"):
                S.alert = None
        finally:
            S.busy = False
    else:
        S.mode_epoch = getattr(S, "mode_epoch", 0) + 1
    S.mode = m
    S.note("sys", f"切换模式 → {m}")
    S.save()
    return web.json_response(dict(ok=True))


async def h_kill(req):
    auth(req)
    S.mode_epoch = getattr(S, "mode_epoch", 0) + 1
    S.mode = "stopped"
    S.note("sys", "触发一键全平并停止")
    S.save()
    while S.busy:
        await asyncio.sleep(0.1)
    S.busy = True
    try:
        async def verified_accounts():
            results = await V.read_all_accounts()
            for wallet, result in zip(WALLETS, results, strict=True):
                if wallet in ACTIVE_WALLETS and (isinstance(result, Exception)
                        or result[0] is None or not wallet_snapshot_fresh(wallet)):
                    raise RuntimeError("account snapshot unavailable")

        if S.entryIntent:
            await resolve_entry_intent()
        for p in list(S.positions):
            await close_pair_trade(p, "一键全平")
        await verified_accounts()
        await auto_flatten_stray_orphans()
        await verified_accounts()
        ok = not S.positions and not any_open_positions() and not S.entryIntent
        if not ok:
            S.alert = "全平尚未确认：仍有仓位或待核实的订单"
            S.note("err", S.alert)
            S.save()
    except Exception as err:
        ok = False
        S.alert = f"全平对账未完成（{type(err).__name__}），保持停止"
        S.note("err", S.alert)
        S.save()
    finally:
        S.busy = False
    return web.json_response(dict(ok=ok, alert=S.alert), status=200 if ok else 409)


async def h_loss_limit(req):
    auth(req)
    d = await req.json()
    val = finite(d.get("limitUsd"))
    if val is None or val <= 0 or val > 100000:
        return web.json_response(dict(ok=False, err="止损上限无效"))
    S.loss["limitUsd"] = float(val)
    S.save()
    return web.json_response(dict(ok=True, loss=loss_view()))


async def h_loss_reset(req):
    auth(req)
    d = await req.json()
    if d.get("confirm") is not True:
        return web.json_response(dict(ok=False, err="需要确认重置基线"))
    last = S.loss.get("last")
    if not last or now_ms() - last.get("t", 0) > EQUITY_MAX_AGE_MS:
        return web.json_response(dict(ok=False, err="三所权益未就绪，请稍后重试"))
    S.loss["baseline"] = dict(last)
    S.loss["triggered"] = False
    S.loss["triggeredAt"] = None
    S.loss["triggeredLoss"] = None
    S.loss["netLoss"] = 0.0
    S.loss["resetAt"] = now_ms()
    if isinstance(S.alert, str) and "净亏损已达上限" in S.alert:
        S.alert = None
    S.save()
    S.note("sys", f"已重置三所亏损基线 → {last['total']:.2f} U")
    return web.json_response(dict(ok=True, loss=loss_view()))


async def buckets_save_loop():
    while True:
        await asyncio.sleep(60)
        try:
            await S.save_buckets_async()
        except Exception as err:
            log.warning("buckets_save_loop warning: %s", err)


async def main():
    if _reconcile_all_settled(S.trades, S.recoveries):
        S.save()
    await V.init()
    app = web.Application()
    app.add_routes([
        web.get("/", h_index),
        web.get("/api/state", h_state),
        web.post("/api/cfg", h_cfg),
        web.post("/api/mode", h_mode),
        web.post("/api/kill", h_kill),
        web.post("/api/loss-limit", h_loss_limit),
        web.post("/api/loss-baseline/reset", h_loss_reset),
    ])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, BIND, PORT).start()
    log.info("美股多标的跨所套利引擎 v3 已启动 http://%s:%d mode=%s LIVE=%s DRY=%s", BIND, PORT, S.mode, LIVE_ENABLED, DRY_RUN)
    asyncio.create_task(V.warm_all_leverages())
    await asyncio.gather(
        ws_arcus(), poll_arcus_aux(),
        ws_hl(), poll_hl_stale(),
        ws_lt(),
        ws_aster(),
        ws_edgex(),
        ws_bp(),
        ws_ondo(),
        keep_connections_warm(),
        poll_balances(),
        buckets_save_loop(),
        single_leg_guard_loop(),
        engine(),
    )


if __name__ == "__main__":
    asyncio.run(main())
