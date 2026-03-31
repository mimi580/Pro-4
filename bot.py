"""
QUANTUM ENDS-IN-OUT BOT  — Python Edition
==========================================
Symbol  : R_10  (Volatility 10 Index)
Contract: EXPIRYRANGE (Ends In) / EXPIRYMISS (Ends Out)
Duration: 2 minutes
Barriers: ±1.0

Signal models layered over the original XML EMA-crossover strategy:

  LAYER 0 — Original XML signal (preserved exactly)
    · EMA(7) crosses below EMA(14)  [bearish crossover just occurred]
    · Current 1-min candle is bearish (close < open)

  LAYER 1 — ATR Regime Filter  (NEW)
    · ATR(20) / ATR(100) ratio classifies market as LOW / MEDIUM / HIGH vol
    · LOW  → Ends In   (price likely to stay within ±1.0)
    · HIGH → Ends Out  (price likely to break ±1.0)
    · MEDIUM → EMA crossover required (original logic)

  LAYER 2 — Bollinger Band Width  (NEW)
    · BB_Width = (BB_upper - BB_lower) / SMA(20)
    · Narrow width → consolidation → Ends In confirmed
    · Wide width   → expansion    → Ends Out confirmed

  LAYER 3 — RSI(14) mean-reversion gate  (NEW)
    · Ends In  fires only if RSI between 35–65 (not at extremes)
    · Ends Out fires only if RSI < 30 or RSI > 70 (extended)

  LAYER 4 — Price distance from EMA midpoint  (NEW)
    · EMA_mid = (EMA7 + EMA14) / 2
    · Normalised_dist = |price - EMA_mid| / ATR(20)
    · Ends In  if dist < 1.0  (price near centre — will stay in range)
    · Ends Out if dist > 2.0  (price far from mean — likely to extend)

  LAYER 5 — Candle body strength filter  (NEW)
    · body_ratio = |close - open| / (high - low)
    · Ends In  if body_ratio < 0.45 (small body = indecision/consolidation)
    · Ends Out if body_ratio > 0.60 (full body = momentum)

  LAYER 6 — Tick streak counter  (NEW, synthetic-index specific)
    · Counts directional run in last 10 ticks
    · |streak| < 3  → oscillation → Ends In edge
    · |streak| > 6  → momentum   → Ends Out edge

  CONSENSUS VOTE
    · Each layer casts ENDS_IN / ENDS_OUT / ABSTAIN
    · Final contract = majority of non-abstaining votes
    · Minimum 3 agreeing votes required to trade

Martingale (fixed from XML):
  Original: 3.1x factor — $1 → $3.10 → $9.61 → $29.79 (blows $25 stop on loss 4)
  Fixed   : 1.5x factor — $0.35 → $0.53 → $0.79 → $1.19 → $1.78 (safe within limits)
"""

import asyncio
import json
import math
import os
import sys
import time
from collections import deque
from datetime import datetime

try:
    import websockets
    from websockets.exceptions import (
        ConnectionClosed, ConnectionClosedError, ConnectionClosedOK,
    )
except ImportError:
    sys.exit("websockets not installed.  Run: pip install websockets")


# ============================================================================
# CONFIGURATION — all overridable via environment variables for Railway
# ============================================================================

def _env(key: str, default):
    val = os.environ.get(key)
    if val is None:
        return default
    if isinstance(default, bool):
        return val.lower() in ("1", "true", "yes")
    if isinstance(default, float):
        return float(val)
    if isinstance(default, int):
        return int(val)
    return val


CONFIG = {
    # --- Deriv ---
    "api_token":        _env("DERIV_API_TOKEN", "REPLACE_WITH_YOUR_TOKEN"),
    "app_id":           _env("DERIV_APP_ID", 1089),
    "symbol":           _env("SYMBOL", "R_10"),

    # --- Contract ---
    "duration":         _env("DURATION", 2),          # minutes
    "duration_unit":    "m",
    "barrier":          _env("BARRIER", 1.0),         # ±1.0
    "currency":         "USD",

    # --- Indicators ---
    "ema_fast":         7,
    "ema_slow":         14,
    "atr_short":        20,
    "atr_long":         100,
    "bb_period":        20,
    "bb_stddev":        2.0,
    "rsi_period":       14,
    "streak_window":    10,
    "candle_interval":  60,   # seconds per candle

    # --- Regime thresholds ---
    "regime_low_ratio":   _env("REGIME_LOW",   0.80),
    "regime_high_ratio":  _env("REGIME_HIGH",  1.30),
    "bb_narrow_thresh":   _env("BB_NARROW",    0.015),  # BB_width / price
    "bb_wide_thresh":     _env("BB_WIDE",      0.030),
    "rsi_low":            _env("RSI_LOW",       30.0),
    "rsi_high":           _env("RSI_HIGH",      70.0),
    "rsi_mid_low":        _env("RSI_MID_LOW",   35.0),
    "rsi_mid_high":       _env("RSI_MID_HIGH",  65.0),
    "ema_dist_in":        _env("EMA_DIST_IN",   1.0),   # normalised dist threshold
    "ema_dist_out":       _env("EMA_DIST_OUT",  2.0),
    "body_ratio_in":      _env("BODY_IN",       0.45),
    "body_ratio_out":     _env("BODY_OUT",      0.60),
    "streak_in":          _env("STREAK_IN",     3),
    "streak_out":         _env("STREAK_OUT",    6),
    "min_votes":          _env("MIN_VOTES",     3),     # min agreeing votes to trade

    # --- Warmup ---
    "min_ticks":        _env("MIN_TICKS", 120),        # need enough for ATR(100)

    # --- Martingale (fixed from XML) ---
    "initial_stake":    _env("INITIAL_STAKE",    0.35),
    "martingale_mul":   _env("MARTINGALE_MUL",   1.5),
    "max_losses":       _env("MAX_LOSSES",        5),
    "target_profit":    _env("TARGET_PROFIT",     5.0),
    "stop_loss":        _env("STOP_LOSS",        15.0),  # absolute loss limit

    # --- Resilience ---
    "lock_timeout":         _env("LOCK_TIMEOUT",      120),
    "buy_recv_retries":     _env("BUY_RETRIES",          8),
    "reconnect_delay_min":  _env("RECONNECT_MIN",         2),
    "reconnect_delay_max":  _env("RECONNECT_MAX",        60),
    "ws_ping_interval":     _env("WS_PING",              30),
    "orphan_poll_attempts": _env("ORPHAN_ATTEMPTS",       4),
    "orphan_poll_interval": _env("ORPHAN_INTERVAL",       3),
}


# ============================================================================
# HELPERS
# ============================================================================

def _ts() -> str:
    return datetime.now().strftime("%H:%M:%S")

def _log(tag: str, msg: str):
    print(f"[{_ts()}] [{tag}] {msg}", flush=True)


# ============================================================================
# TECHNICAL INDICATOR LIBRARY
# ============================================================================

def calc_ema_series(prices: list, period: int) -> list:
    """Full EMA series. Returns list same length as prices (NaN-padded start)."""
    if len(prices) < period:
        return [None] * len(prices)
    alpha  = 2 / (period + 1)
    result = [None] * len(prices)
    # Seed with SMA of first `period` values
    result[period - 1] = sum(prices[:period]) / period
    for i in range(period, len(prices)):
        result[i] = alpha * prices[i] + (1 - alpha) * result[i - 1]
    return result

def ema_current(prices: list, period: int) -> float | None:
    """Single current EMA value from a tick buffer."""
    if len(prices) < period:
        return None
    alpha = 2 / (period + 1)
    val   = sum(prices[:period]) / period
    for p in prices[period:]:
        val = alpha * p + (1 - alpha) * val
    return val

def calc_atr(prices: list, window: int) -> float:
    """Mean absolute tick-to-tick move over `window` ticks."""
    if len(prices) < 2:
        return 0.0
    moves = [abs(prices[i] - prices[i-1]) for i in range(max(1, len(prices)-window), len(prices))]
    return sum(moves) / len(moves) if moves else 0.0

def calc_sma(prices: list, period: int) -> float | None:
    if len(prices) < period:
        return None
    return sum(prices[-period:]) / period

def calc_stddev(prices: list, period: int) -> float | None:
    if len(prices) < period:
        return None
    window = prices[-period:]
    mean   = sum(window) / period
    variance = sum((x - mean) ** 2 for x in window) / period
    return math.sqrt(variance)

def calc_bb_width(prices: list, period: int, num_std: float) -> float | None:
    """Bollinger Band width normalised by SMA: (upper-lower)/sma."""
    sma = calc_sma(prices, period)
    std = calc_stddev(prices, period)
    if sma is None or std is None or sma == 0:
        return None
    return (2 * num_std * std) / sma

def calc_rsi(prices: list, period: int) -> float | None:
    """RSI from a list of closing/tick prices."""
    if len(prices) < period + 1:
        return None
    gains, losses = [], []
    for i in range(len(prices) - period, len(prices)):
        diff = prices[i] - prices[i-1]
        gains.append(max(diff, 0))
        losses.append(max(-diff, 0))
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def calc_tick_streak(prices: list, window: int) -> int:
    """
    Net directional score over last `window` ticks.
    +1 for each up-tick, -1 for each down-tick.
    Returns value in range [-window+1, window-1].
    """
    if len(prices) < window + 1:
        return 0
    recent = prices[-(window+1):]
    score  = 0
    for i in range(1, len(recent)):
        if recent[i] > recent[i-1]:
            score += 1
        elif recent[i] < recent[i-1]:
            score -= 1
    return score


# ============================================================================
# CANDLE BUILDER  (aggregates ticks into OHLC candles)
# ============================================================================

class CandleBuilder:
    """Builds 1-minute OHLC candles from tick stream."""

    def __init__(self, interval_seconds: int = 60):
        self.interval  = interval_seconds
        self.candles: list[dict] = []   # completed candles, newest last
        self._current: dict | None = None
        self._bucket_start: float | None = None

    def add_tick(self, price: float, epoch: float | None = None) -> bool:
        """Returns True when a new candle is completed."""
        now = epoch or time.time()
        bucket = int(now // self.interval) * self.interval

        if self._bucket_start is None:
            self._bucket_start = bucket
            self._current = {"open": price, "high": price,
                             "low": price, "close": price, "t": bucket}
            return False

        if bucket == self._bucket_start:
            c = self._current
            c["high"]  = max(c["high"], price)
            c["low"]   = min(c["low"],  price)
            c["close"] = price
            return False

        # New bucket — seal the old candle
        self.candles.append(dict(self._current))
        if len(self.candles) > 200:
            self.candles.pop(0)
        self._bucket_start = bucket
        self._current = {"open": price, "high": price,
                         "low": price, "close": price, "t": bucket}
        return True

    def last_completed(self, n: int = 1) -> dict | None:
        """Return the nth-most-recent completed candle (1 = most recent)."""
        if len(self.candles) < n:
            return None
        return self.candles[-n]

    def is_black(self, candle: dict) -> bool:
        """True if candle is bearish (close < open)."""
        return candle["close"] < candle["open"]

    def body_ratio(self, candle: dict) -> float:
        """|close - open| / (high - low). 0 if range is zero."""
        rng = candle["high"] - candle["low"]
        if rng == 0:
            return 0.0
        return abs(candle["close"] - candle["open"]) / rng


# ============================================================================
# SIGNAL ENGINE  — multi-layer vote system
# ============================================================================

ENDS_IN  = "EXPIRYRANGE"
ENDS_OUT = "EXPIRYMISS"
ABSTAIN  = None

class SignalEngine:
    """
    Computes a consensus trade signal from 6 independent indicator layers.
    Each layer votes ENDS_IN, ENDS_OUT, or ABSTAIN.
    Final decision requires >= min_votes aligned votes.
    """

    def __init__(self, cfg: dict):
        self.cfg      = cfg
        self.prices   = deque(maxlen=500)   # tick prices
        self.candles  = CandleBuilder(cfg["candle_interval"])
        self.tick_count = 0

    def add_tick(self, price: float, epoch: float | None = None):
        self.prices.append(price)
        self.tick_count += 1
        self.candles.add_tick(price, epoch)

    def is_ready(self) -> bool:
        return self.tick_count >= self.cfg["min_ticks"]

    # ------------------------------------------------------------------
    # Individual layer votes
    # ------------------------------------------------------------------

    def _vote_ema_crossover(self) -> str | None:
        """
        LAYER 0 — Original XML logic preserved exactly.
        Bearish EMA crossover (EMA7 just crossed below EMA14) + black candle.
        Votes ENDS_IN on bearish cross (mean-reversion context).
        Votes ENDS_OUT on bullish cross (breakout context — activates dead branch).
        """
        cfg = self.cfg
        prices = list(self.prices)
        if len(prices) < cfg["ema_slow"] + 2:
            return ABSTAIN

        # Compute EMA series to get current and previous values
        ema7_series  = calc_ema_series(prices, cfg["ema_fast"])
        ema14_series = calc_ema_series(prices, cfg["ema_slow"])

        ema7_now  = ema7_series[-1]
        ema7_prev = ema7_series[-2]
        ema14_now  = ema14_series[-1]
        ema14_prev = ema14_series[-2]

        if any(v is None for v in (ema7_now, ema7_prev, ema14_now, ema14_prev)):
            return ABSTAIN

        candle = self.candles.last_completed(1)

        # Bearish crossover: EMA7 just crossed below EMA14
        bearish_cross = (ema7_now < ema14_now) and (ema7_prev > ema14_prev)
        # Bullish crossover: EMA7 just crossed above EMA14
        bullish_cross = (ema7_now > ema14_now) and (ema7_prev < ema14_prev)

        if bearish_cross:
            # Original XML: black candle required for Ends In
            if candle and self.candles.is_black(candle):
                return ENDS_IN
            return ABSTAIN

        if bullish_cross:
            # Bullish cross + white candle → Ends Out (fixed dead branch)
            if candle and not self.candles.is_black(candle):
                return ENDS_OUT
            return ABSTAIN

        return ABSTAIN

    def _vote_atr_regime(self) -> str | None:
        """
        LAYER 1 — ATR volatility regime.
        LOW  → ENDS_IN   HIGH → ENDS_OUT   MEDIUM → ABSTAIN
        """
        cfg    = self.cfg
        prices = list(self.prices)
        atr_s  = calc_atr(prices, cfg["atr_short"])
        atr_l  = calc_atr(prices, cfg["atr_long"])
        if atr_l == 0:
            return ABSTAIN
        ratio = atr_s / atr_l
        if ratio < cfg["regime_low_ratio"]:
            return ENDS_IN
        if ratio > cfg["regime_high_ratio"]:
            return ENDS_OUT
        return ABSTAIN

    def _vote_bb_width(self) -> str | None:
        """
        LAYER 2 — Bollinger Band width.
        Narrow (consolidating) → ENDS_IN   Wide (expanding) → ENDS_OUT
        """
        cfg   = self.cfg
        prices = list(self.prices)
        bw    = calc_bb_width(prices, cfg["bb_period"], cfg["bb_stddev"])
        if bw is None:
            return ABSTAIN
        if bw < cfg["bb_narrow_thresh"]:
            return ENDS_IN
        if bw > cfg["bb_wide_thresh"]:
            return ENDS_OUT
        return ABSTAIN

    def _vote_rsi(self) -> str | None:
        """
        LAYER 3 — RSI mean-reversion gate.
        Mid-range RSI → ENDS_IN (not at extremes, will stay in range)
        Extreme RSI   → ENDS_OUT (extended, likely to keep running)
        """
        cfg    = self.cfg
        prices = list(self.prices)
        rsi    = calc_rsi(prices, cfg["rsi_period"])
        if rsi is None:
            return ABSTAIN
        if cfg["rsi_mid_low"] <= rsi <= cfg["rsi_mid_high"]:
            return ENDS_IN
        if rsi < cfg["rsi_low"] or rsi > cfg["rsi_high"]:
            return ENDS_OUT
        return ABSTAIN

    def _vote_ema_distance(self) -> str | None:
        """
        LAYER 4 — Price distance from EMA midpoint, normalised by ATR.
        Close to centre → ENDS_IN    Far from centre → ENDS_OUT
        """
        cfg    = self.cfg
        prices = list(self.prices)
        ema7   = ema_current(prices, cfg["ema_fast"])
        ema14  = ema_current(prices, cfg["ema_slow"])
        atr    = calc_atr(prices, cfg["atr_short"])
        if ema7 is None or ema14 is None or atr == 0:
            return ABSTAIN
        ema_mid = (ema7 + ema14) / 2
        dist    = abs(prices[-1] - ema_mid) / atr
        if dist < cfg["ema_dist_in"]:
            return ENDS_IN
        if dist > cfg["ema_dist_out"]:
            return ENDS_OUT
        return ABSTAIN

    def _vote_candle_body(self) -> str | None:
        """
        LAYER 5 — Candle body strength.
        Small body (indecision) → ENDS_IN
        Full body  (momentum)   → ENDS_OUT
        """
        cfg    = self.cfg
        candle = self.candles.last_completed(1)
        if candle is None:
            return ABSTAIN
        br = self.candles.body_ratio(candle)
        if br < cfg["body_ratio_in"]:
            return ENDS_IN
        if br > cfg["body_ratio_out"]:
            return ENDS_OUT
        return ABSTAIN

    def _vote_tick_streak(self) -> str | None:
        """
        LAYER 6 — Tick-level directional streak.
        Oscillating → ENDS_IN    Trending → ENDS_OUT
        """
        cfg    = self.cfg
        prices = list(self.prices)
        streak = calc_tick_streak(prices, cfg["streak_window"])
        abs_s  = abs(streak)
        if abs_s <= cfg["streak_in"]:
            return ENDS_IN
        if abs_s >= cfg["streak_out"]:
            return ENDS_OUT
        return ABSTAIN

    # ------------------------------------------------------------------
    # Consensus
    # ------------------------------------------------------------------

    def compute(self) -> dict:
        """
        Run all layers, tally votes, return signal dict.
        Keys: contract, votes_in, votes_out, total_votes, layers, reason
        """
        layers = {
            "ema_crossover": self._vote_ema_crossover(),
            "atr_regime":    self._vote_atr_regime(),
            "bb_width":      self._vote_bb_width(),
            "rsi":           self._vote_rsi(),
            "ema_distance":  self._vote_ema_distance(),
            "candle_body":   self._vote_candle_body(),
            "tick_streak":   self._vote_tick_streak(),
        }

        votes_in  = sum(1 for v in layers.values() if v == ENDS_IN)
        votes_out = sum(1 for v in layers.values() if v == ENDS_OUT)
        total     = votes_in + votes_out
        min_v     = self.cfg["min_votes"]

        # Determine contract
        if votes_in >= min_v and votes_in > votes_out:
            contract = ENDS_IN
            reason   = f"ENDS_IN  ({votes_in}/{total} votes)"
        elif votes_out >= min_v and votes_out > votes_in:
            contract = ENDS_OUT
            reason   = f"ENDS_OUT ({votes_out}/{total} votes)"
        else:
            contract = None
            reason   = f"No consensus (IN={votes_in} OUT={votes_out} min={min_v})"

        return dict(contract=contract, votes_in=votes_in, votes_out=votes_out,
                    total_votes=total, layers=layers, reason=reason)


# ============================================================================
# MARTINGALE MANAGER  (fixed multiplier)
# ============================================================================

class MartingaleManager:
    def __init__(self, cfg: dict):
        self.initial_stake = cfg["initial_stake"]
        self.current_stake = cfg["initial_stake"]
        self.mul           = cfg["martingale_mul"]
        self.max_losses    = cfg["max_losses"]
        self.target_profit = cfg["target_profit"]
        self.stop_loss     = cfg["stop_loss"]
        self.loss_streak   = 0
        self.total_profit  = 0.0
        self.wins          = 0
        self.losses        = 0

    def get_stake(self) -> float:
        return round(self.current_stake, 2)

    def record_win(self, profit: float):
        self.wins         += 1
        self.total_profit += profit
        self.loss_streak   = 0
        self.current_stake = self.initial_stake
        _log("WIN", f"+${profit:.2f} | stake reset → ${self.initial_stake:.2f}")
        self._stats()

    def record_loss(self, loss: float):
        self.losses       += 1
        self.total_profit += loss   # loss is negative
        self.loss_streak  += 1
        _log("LOSS", f"-${abs(loss):.2f} | streak={self.loss_streak}")
        if self.loss_streak >= self.max_losses:
            _log("MARTI", f"{self.max_losses} losses → reset to ${self.initial_stake:.2f}")
            self.current_stake = self.initial_stake
            self.loss_streak   = 0
        else:
            self.current_stake = round(self.current_stake * self.mul, 2)
            _log("MARTI", f"L{self.loss_streak} next stake ${self.current_stake:.2f}")
        self._stats()

    def can_trade(self) -> bool:
        if self.total_profit >= self.target_profit:
            _log("RISK", f"Target profit reached (${self.total_profit:.2f})")
            return False
        if self.total_profit <= -self.stop_loss:
            _log("RISK", f"Stop-loss hit (${self.total_profit:.2f})")
            return False
        return True

    def _stats(self):
        total = self.wins + self.losses
        wr    = (self.wins / total * 100) if total > 0 else 0.0
        print(f"\n{'='*58}")
        print(f"  {total} trades | W:{self.wins} L:{self.losses} | WR:{wr:.1f}%")
        print(f"  P&L ${self.total_profit:+.2f} | next stake ${self.current_stake:.2f}")
        print(f"{'='*58}\n")


# ============================================================================
# DERIV CLIENT  v2  (send queue · filtered receive · orphan recovery)
# ============================================================================

class DerivClient:
    def __init__(self, cfg: dict):
        self.api_token = cfg["api_token"]
        self.app_id    = cfg["app_id"]
        self.symbol    = cfg["symbol"]
        self.cfg       = cfg
        self.endpoint  = f"wss://ws.derivws.com/websockets/v3?app_id={self.app_id}"
        self.ws        = None
        self._send_queue: asyncio.Queue | None = None
        self._inbox:      asyncio.Queue | None = None
        self._send_task:  asyncio.Task  | None = None
        self._recv_task:  asyncio.Task  | None = None

    async def connect(self) -> bool:
        _log("WS", f"Connecting → {self.symbol}")
        self.ws = await websockets.connect(
            self.endpoint,
            ping_interval=self.cfg["ws_ping_interval"],
            ping_timeout=20,
            close_timeout=10,
        )
        self._send_queue = asyncio.Queue()
        self._inbox      = asyncio.Queue()
        self._start_io_tasks()
        await self.send({"authorize": self.api_token})
        resp = await self.receive_filtered("authorize", timeout=15)
        if resp is None or "error" in resp:
            _log("AUTH", f"Failed: {(resp or {}).get('error',{}).get('message','timeout')}")
            return False
        auth = resp.get("authorize", {})
        _log("AUTH", f"OK | Balance: ${auth.get('balance',0):.2f} {auth.get('currency','')}")
        return True

    def _start_io_tasks(self):
        for t in (self._send_task, self._recv_task):
            if t and not t.done():
                t.cancel()
        self._send_task = asyncio.create_task(self._send_pump(), name="send_pump")
        self._recv_task = asyncio.create_task(self._recv_pump(), name="recv_pump")

    async def _send_pump(self):
        while True:
            data, fut = await self._send_queue.get()
            try:
                await self.ws.send(json.dumps(data))
                if fut and not fut.done():
                    fut.set_result(True)
            except Exception as exc:
                if fut and not fut.done():
                    fut.set_exception(exc)
            finally:
                self._send_queue.task_done()

    async def _recv_pump(self):
        try:
            async for raw in self.ws:
                try:
                    await self._inbox.put(json.loads(raw))
                except json.JSONDecodeError:
                    pass
        except (ConnectionClosed, ConnectionClosedError, ConnectionClosedOK):
            await self._inbox.put({"__disconnect__": True})
        except Exception as exc:
            _log("RECV", f"Error: {exc}")
            await self._inbox.put({"__disconnect__": True})

    async def close(self):
        for t in (self._send_task, self._recv_task):
            if t and not t.done():
                t.cancel()
        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass

    async def send(self, data: dict):
        loop = asyncio.get_event_loop()
        fut  = loop.create_future()
        await self._send_queue.put((data, fut))
        await fut

    async def receive(self, timeout: float = 10) -> dict:
        try:
            return await asyncio.wait_for(self._inbox.get(), timeout=timeout)
        except asyncio.TimeoutError:
            return {}

    async def receive_filtered(self, msg_type: str, timeout: float = 10) -> dict | None:
        deadline = asyncio.get_event_loop().time() + timeout
        while True:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                return None
            try:
                msg = await asyncio.wait_for(self._inbox.get(), timeout=remaining)
            except asyncio.TimeoutError:
                return None
            if "__disconnect__" in msg:
                await self._inbox.put(msg)
                return None
            if msg_type in msg or "error" in msg:
                return msg
            await self._inbox.put(msg)

    async def subscribe_ticks(self) -> bool:
        await self.send({"ticks": self.symbol, "subscribe": 1})
        resp = await self.receive_filtered("tick", timeout=10)
        if resp is None or "error" in resp:
            _log("TICK", f"Subscribe failed: {(resp or {}).get('error',{}).get('message','timeout')}")
            return False
        _log("TICK", f"Subscribed to {self.symbol}")
        return True

    async def place_trade(self, contract_type: str, stake: float,
                          barrier: float, duration: int,
                          duration_unit: str) -> str | None:
        """
        Request proposal → buy → return contract_id.
        contract_type: EXPIRYRANGE (Ends In) or EXPIRYMISS (Ends Out)
        Barriers are ±barrier symmetrically.
        """
        proposal_req = {
            "proposal":                  1,
            "amount":                    stake,
            "basis":                     "stake",
            "contract_type":             contract_type,
            "currency":                  self.cfg["currency"],
            "duration":                  duration,
            "duration_unit":             duration_unit,
            "symbol":                    self.symbol,
            "barrier":                   f"+{barrier:.2f}",
            "barrier2":                  f"-{barrier:.2f}",
        }

        await self.send(proposal_req)
        proposal = await self.receive_filtered("proposal", timeout=12)
        if proposal is None or "error" in proposal:
            _log("PROPOSAL", f"Error: {(proposal or {}).get('error',{}).get('message','timeout')}")
            return None
        proposal_id = proposal.get("proposal", {}).get("id")
        if not proposal_id:
            _log("PROPOSAL", "No proposal ID")
            return None

        buy_time    = time.time()
        contract_id = None
        await self.send({"buy": proposal_id, "price": stake})

        for attempt in range(self.cfg["buy_recv_retries"]):
            resp = await self.receive_filtered("buy", timeout=8)
            if resp is None:
                _log("BUY", f"No response (attempt {attempt+1})")
                continue
            if "error" in resp:
                _log("BUY", f"Error: {resp['error'].get('message','')}")
                return None
            contract_id = resp.get("buy", {}).get("contract_id")
            if contract_id:
                break

        if not contract_id:
            _log("BUY", "No contract_id — querying profit_table (orphan recovery)")
            contract_id = await self._recover_orphan(stake, buy_time)
            if contract_id:
                _log("BUY", f"Orphan recovered → {contract_id}")
            else:
                _log("BUY", "Orphan recovery failed — bot remains unlocked")
                return None

        _log("TRADE", f"{contract_type}  ${stake:.2f}  ±{barrier}  "
                      f"{duration}{duration_unit}  contract={contract_id}")

        try:
            await self.send({"proposal_open_contract": 1,
                             "contract_id": contract_id, "subscribe": 1})
        except Exception as exc:
            _log("TRADE", f"Could not subscribe to updates: {exc}")

        return contract_id

    async def _recover_orphan(self, stake: float, buy_time: float) -> str | None:
        for attempt in range(self.cfg["orphan_poll_attempts"]):
            await asyncio.sleep(self.cfg["orphan_poll_interval"])
            try:
                await self.send({"profit_table": 1, "description": 1,
                                 "sort": "DESC", "limit": 5})
                resp = await self.receive_filtered("profit_table", timeout=10)
                if not resp or "error" in resp:
                    continue
                for tx in resp.get("profit_table", {}).get("transactions", []):
                    if (abs(float(tx.get("buy_price", 0)) - stake) < 0.01 and
                            float(tx.get("purchase_time", 0)) >= buy_time - 5):
                        return str(tx.get("contract_id"))
            except Exception as exc:
                _log("ORPHAN", f"Poll {attempt+1} error: {exc}")
        return None

    async def poll_contract_result(self, contract_id: str) -> dict | None:
        try:
            await self.send({"proposal_open_contract": 1,
                             "contract_id": contract_id})
            resp = await self.receive_filtered("proposal_open_contract", timeout=10)
            if resp and "proposal_open_contract" in resp:
                return resp["proposal_open_contract"]
        except Exception as exc:
            _log("POLL", f"Error: {exc}")
        return None


# ============================================================================
# MAIN BOT
# ============================================================================

class QuantumEndsBot:
    def __init__(self, cfg: dict = CONFIG):
        self.cfg    = cfg
        self.client = DerivClient(cfg)
        self.signal = SignalEngine(cfg)
        self.risk   = MartingaleManager(cfg)

        self.tick_count     = 0
        self.last_eval_tick = 0

        self.current_contract:   dict | None  = None
        self.waiting_for_result: bool         = False
        self.lock_since:         float | None = None

        self._stop = False

    # ------------------------------------------------------------------
    # Lock helpers
    # ------------------------------------------------------------------

    def _unlock(self, reason: str = "manual"):
        if self.waiting_for_result:
            cid = (self.current_contract or {}).get("id", "?")
            _log("UNLOCK", f"Contract {cid} unlocked ({reason})")
        self.waiting_for_result = False
        self.current_contract   = None
        self.lock_since         = None

    def _check_lock_timeout(self):
        if not self.waiting_for_result or self.lock_since is None:
            return
        elapsed = time.monotonic() - self.lock_since
        timeout = self.cfg["lock_timeout"]
        if elapsed >= timeout:
            _log("TIMEOUT", f"Locked {elapsed:.0f}s > {timeout}s — auto-unlocking")
            self._unlock("timeout")

    # ------------------------------------------------------------------
    # Console listener
    # ------------------------------------------------------------------

    async def _console_listener(self):
        loop = asyncio.get_event_loop()
        _log("CMD", "Commands: [u]nlock  [s]tats  [q]uit")
        while not self._stop:
            try:
                cmd = (await loop.run_in_executor(None, input)).strip().lower()
                if cmd == "u":
                    self._unlock("user command")
                    print("  >> Lock released")
                elif cmd == "s":
                    self.risk._stats()
                    print(f"  >> Ticks: {self.tick_count}  "
                          f"Ready: {self.signal.is_ready()}")
                elif cmd in ("q", "quit", "exit"):
                    _log("CMD", "Quit requested")
                    self._stop = True
                    break
            except (EOFError, KeyboardInterrupt):
                break

    # ------------------------------------------------------------------
    # Tick handler
    # ------------------------------------------------------------------

    async def on_tick(self, tick_data: dict):
        quote = tick_data.get("quote")
        if quote is None:
            return

        price = float(quote)
        epoch = float(tick_data.get("epoch", time.time()))

        self.tick_count += 1
        self.signal.add_tick(price, epoch)
        self._check_lock_timeout()

        if self.tick_count % 10 == 0:
            status = "WAITING" if self.waiting_for_result else "READY"
            warmup = "" if self.signal.is_ready() else f" [warmup {self.tick_count}/{self.cfg['min_ticks']}]"
            print(f"\r  #{self.tick_count}  p={price:.4f}  {status}{warmup}  {_ts()}",
                  end="", flush=True)

        # Evaluate every tick when not locked (don't wait N ticks
        # for a 2-min contract — we want to catch the crossover promptly)
        if not self.waiting_for_result and self.signal.is_ready():
            # Throttle: at most one evaluation per candle close
            # We use tick_count as a proxy — evaluate every 5 ticks
            if (self.tick_count - self.last_eval_tick) >= 5:
                self.last_eval_tick = self.tick_count
                print()
                await self.evaluate_and_trade()

    # ------------------------------------------------------------------
    # Evaluate and trade
    # ------------------------------------------------------------------

    async def evaluate_and_trade(self):
        if self.waiting_for_result:
            return

        result = self.signal.compute()

        # Print signal summary
        print(f"\n{'='*58}")
        print(f"SIGNAL  #{self.tick_count}")
        for layer, vote in result["layers"].items():
            vote_str = vote if vote else "ABSTAIN"
            marker   = "→" if vote else " "
            print(f"  {marker} {layer:<18} {vote_str}")
        print(f"  {'─'*40}")
        print(f"  IN={result['votes_in']}  OUT={result['votes_out']}  "
              f"min={self.cfg['min_votes']}")
        print(f"  Decision: {result['reason']}")
        print(f"{'='*58}")

        if result["contract"] is None:
            return

        if not self.risk.can_trade():
            return

        contract_type = result["contract"]
        stake         = self.risk.get_stake()
        barrier       = self.cfg["barrier"]
        duration      = self.cfg["duration"]
        duration_unit = self.cfg["duration_unit"]

        contract_id = await self.client.place_trade(
            contract_type, stake, barrier, duration, duration_unit)

        if contract_id:
            self.current_contract   = {
                "id":       contract_id,
                "stake":    stake,
                "type":     contract_type,
                "barrier":  barrier,
                "time":     datetime.now(),
            }
            self.waiting_for_result = True
            self.lock_since         = time.monotonic()
            _log("LOCK", f"Waiting for result on {contract_id}")
        else:
            _log("TRADE", "Placement failed — bot remains READY")

    # ------------------------------------------------------------------
    # Settlement
    # ------------------------------------------------------------------

    def _is_settled(self, data: dict) -> bool:
        if data.get("is_settled"):
            return True
        for key in ("status", "contract_status"):
            if data.get(key, "").lower() in ("sold", "won", "lost"):
                return True
        return False

    async def handle_settlement(self, contract_data: dict):
        cid = contract_data.get("contract_id")
        if not self.current_contract or cid != self.current_contract["id"]:
            return None
        if not self._is_settled(contract_data):
            return None

        profit = float(contract_data.get("profit", 0))
        status = contract_data.get("status", "unknown")
        ctype  = self.current_contract["type"]

        print(f"\n{'='*58}")
        print(f"RESULT  contract={cid}  type={ctype}")
        print(f"        status={status}  profit=${profit:.2f}")
        print(f"{'='*58}")

        if profit > 0:
            self.risk.record_win(profit)
        else:
            self.risk.record_loss(profit)

        self._unlock("settlement")
        return self.risk.can_trade()

    # ------------------------------------------------------------------
    # Reconnect
    # ------------------------------------------------------------------

    async def _reconnect(self) -> bool:
        delay, max_d, attempt = (self.cfg["reconnect_delay_min"],
                                 self.cfg["reconnect_delay_max"], 0)
        while not self._stop:
            attempt += 1
            _log("RECONNECT", f"Attempt {attempt} in {delay}s...")
            await asyncio.sleep(delay)
            delay = min(delay * 2, max_d)
            await self.client.close()
            self.client = DerivClient(self.cfg)
            try:
                if not await self.client.connect():
                    continue
                if not await self.client.subscribe_ticks():
                    continue
                if self.waiting_for_result and self.current_contract:
                    cid = self.current_contract["id"]
                    _log("RECONNECT", f"Re-attaching to {cid}")
                    data = await self.client.poll_contract_result(cid)
                    if data:
                        await self.handle_settlement(data)
                    await self.client.send({"proposal_open_contract": 1,
                                            "contract_id": cid, "subscribe": 1})
                _log("RECONNECT", "Reconnected OK")
                return True
            except Exception as exc:
                _log("RECONNECT", f"Error: {exc}")
        return False

    # ------------------------------------------------------------------
    # Main run loop
    # ------------------------------------------------------------------

    async def run(self):
        cfg = self.cfg
        print("\n" + "="*58)
        print("  QUANTUM ENDS-IN/OUT BOT  — Python Edition")
        print("="*58)
        print(f"  Symbol      : {cfg['symbol']}")
        print(f"  Contract    : EXPIRYRANGE / EXPIRYMISS")
        print(f"  Duration    : {cfg['duration']}{cfg['duration_unit']}")
        print(f"  Barriers    : ±{cfg['barrier']}")
        print(f"  Stake       : ${cfg['initial_stake']} "
              f"(x{cfg['martingale_mul']} mart, reset @{cfg['max_losses']} losses)")
        print(f"  Target      : +${cfg['target_profit']}  "
              f"Stop: -${cfg['stop_loss']}")
        print(f"  Min votes   : {cfg['min_votes']}/7 layers")
        print(f"  Warmup      : {cfg['min_ticks']} ticks")
        print("="*58)
        print("  Layers:")
        print("    0 EMA(7/14) crossover + candle colour")
        print("    1 ATR regime (LOW→In / HIGH→Out)")
        print("    2 Bollinger Band width")
        print("    3 RSI(14) mean-reversion gate")
        print("    4 Price distance from EMA midpoint")
        print("    5 Candle body strength")
        print("    6 Tick streak (synthetic-index momentum)")
        print("="*58 + "\n")

        if cfg["api_token"] in ("REPLACE_WITH_YOUR_TOKEN", ""):
            _log("ERROR", "Set DERIV_API_TOKEN environment variable before running")
            return

        if not await self.client.connect():
            return
        if not await self.client.subscribe_ticks():
            return

        _log("BOT", f"Running — warming up ({cfg['min_ticks']} ticks needed)...")

        console_task = asyncio.create_task(
            self._console_listener(), name="console")

        try:
            while not self._stop:
                response = await self.client.receive(timeout=60)

                if "__disconnect__" in response:
                    _log("WS", "Disconnected — reconnecting")
                    if not await self._reconnect():
                        break
                    continue

                if not response:
                    try:
                        await self.client.ws.ping()
                    except Exception:
                        _log("WS", "Ping failed — reconnecting")
                        if not await self._reconnect():
                            break
                    continue

                if "tick" in response:
                    await self.on_tick(response["tick"])

                if "proposal_open_contract" in response:
                    result = await self.handle_settlement(
                        response["proposal_open_contract"])
                    if result is False:
                        break

                if "buy" in response:
                    result = await self.handle_settlement(response["buy"])
                    if result is False:
                        break

                if "transaction" in response:
                    trans = response["transaction"]
                    if "contract_id" in trans:
                        result = await self.handle_settlement({
                            "contract_id": trans.get("contract_id"),
                            "profit":      trans.get("profit", 0),
                            "status":      trans.get("action", ""),
                            "is_settled":  True,
                        })
                        if result is False:
                            break

                if "profit_table" in response and self.current_contract:
                    for tx in response["profit_table"].get("transactions", []):
                        if tx.get("contract_id") == self.current_contract["id"]:
                            result = await self.handle_settlement({
                                "contract_id": tx["contract_id"],
                                "profit":      (float(tx.get("sell_price", 0))
                                                - float(tx.get("buy_price", 0))),
                                "status":      "sold",
                                "is_settled":  True,
                            })
                            if result is False:
                                break

        except KeyboardInterrupt:
            print("\n\nInterrupted")
        except Exception as exc:
            print(f"\nUnhandled error: {exc}")
            import traceback
            traceback.print_exc()
        finally:
            console_task.cancel()
            await self.client.close()
            print("\nFINAL STATS")
            self.risk._stats()
            print(f"  Ticks: {self.tick_count}")
            print("Goodbye")


# ============================================================================
# ENTRY POINT
# ============================================================================

async def main():
    bot = QuantumEndsBot(CONFIG)
    await bot.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nExiting...")
