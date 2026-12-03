"""
================================================================================
TREND FOLLOWING STRATEGY — EMA Crossover + MACD + ATR-Based Risk Management
================================================================================

Generates directional trade signals when the regime detector classifies the
market as "trending" (regime_score > 0.7).

ENTRY LOGIC:
    LONG:  EMA-12 crosses ABOVE EMA-26 AND MACD histogram > 0
    SHORT: EMA-12 crosses BELOW EMA-26 AND MACD histogram < 0

EXIT LOGIC:
    - Stop-loss: entry_price ± (ATR × atr_multiplier)
    - Trailing stop: follows price at distance (ATR × trailing_multiplier)
    - Signal reversal: opposite entry conditions trigger an exit + reverse

POSITION SIZING:
    position_size = capital × risk_per_trade_pct / (stop_distance_in_pct × price)
    This is a volatility-adjusted Kelly-style sizing — we risk a fixed % of
    capital per trade, scaled by how far away the stop is.

DECOUPLING NOTE:
    This module NEVER imports from execution/ or core/. It produces
    StrategySignal objects consumed by main.py.
================================================================================
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from strategy.signal import SignalAction, SignalBuilder, StrategySignal


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class TrendDirection(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"
    FLAT = "FLAT"


class TrendSignalType(str, Enum):
    ENTRY = "ENTRY"
    EXIT = "EXIT"
    REVERSE = "REVERSE"  # Exit current + enter opposite
    ADJUST_STOP = "ADJUST_STOP"


# ---------------------------------------------------------------------------
# Data Classes
# ---------------------------------------------------------------------------

@dataclass
class TrendState:
    """
    Current state of the trend-following strategy for one symbol.

    Tracks the active position (if any) and the parameters that define
    when to enter, exit, and adjust stops.
    """

    symbol: str
    direction: TrendDirection = TrendDirection.FLAT
    entry_price: float = 0.0
    position_size: float = 0.0
    stop_loss_price: float = 0.0
    trailing_stop_price: float = 0.0
    entry_time: Optional[str] = None
    last_signal: Optional[str] = None

    # Cached indicator values at entry (for audit trail)
    entry_ema_fast: float = 0.0
    entry_ema_slow: float = 0.0
    entry_macd_hist: float = 0.0
    entry_atr: float = 0.0
    highest_price: float = 0.0  # Peak favorable price since entry (LONG Chandelier stop)
    lowest_price: float = 0.0   # Trough favorable price since entry (SHORT Chandelier stop)
    last_stop_loss_time: Optional[str] = None  # ISO timestamp of last hard stop-loss exit (cooldown)
    last_trailing_exit_time: Optional[str] = None  # ISO timestamp of last trailing-stop exit
    last_trailing_exit_direction: Optional[str] = None  # Direction ("LONG"/"SHORT") of last trailing exit

    @property
    def is_active(self) -> bool:
        return self.direction != TrendDirection.FLAT

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "direction": self.direction.value,
            "entry_price": self.entry_price,
            "position_size": self.position_size,
            "stop_loss_price": self.stop_loss_price,
            "trailing_stop_price": self.trailing_stop_price,
            "entry_time": self.entry_time,
            "entry_ema_fast": self.entry_ema_fast,
            "entry_ema_slow": self.entry_ema_slow,
            "entry_macd_hist": self.entry_macd_hist,
            "entry_atr": self.entry_atr,
            "highest_price": self.highest_price,
            "lowest_price": self.lowest_price,
            "last_stop_loss_time": self.last_stop_loss_time,
            "last_trailing_exit_time": self.last_trailing_exit_time,
            "last_trailing_exit_direction": self.last_trailing_exit_direction,
        }

    @classmethod
    def flat(
        cls,
        symbol: str,
        last_stop_loss_time: Optional[str] = None,
        last_trailing_exit_time: Optional[str] = None,
        last_trailing_exit_direction: Optional[str] = None,
    ) -> TrendState:
        """Create a flat (no position) state for a symbol, optionally preserving cooldowns."""
        return cls(
            symbol=symbol,
            direction=TrendDirection.FLAT,
            last_stop_loss_time=last_stop_loss_time,
            last_trailing_exit_time=last_trailing_exit_time,
            last_trailing_exit_direction=last_trailing_exit_direction,
        )


# ---------------------------------------------------------------------------
# TrendStrategy — The Trend Engine
# ---------------------------------------------------------------------------

def _clip01(value: float) -> float:
    return 0.0 if value <= 0.0 else (1.0 if value >= 1.0 else value)


def _parse_iso_utc(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


class TrendStrategy:
    """
    Compute trend-following entry/exit signals with adaptive S3 Chandelier
    trailing stops, ContMF4 multi-factor entry conviction sizing, and
    stop-loss cooldown protection.
    """

    def __init__(
        self,
        ema_fast: int = 12,
        ema_slow: int = 26,
        macd_signal_period: int = 9,
        atr_period: int = 14,
        atr_multiplier: float = 2.5,
        trailing_stop_atr_multiplier: float = 3.5,
        risk_per_trade_pct: float = 1.5,
        min_risk_reward_ratio: float = 1.5,
        strategy_id: str = "trend_v2",
        allow_short: bool = False,
        min_adx: float = 20.0,
        require_macd_confirm: bool = True,
        exit_on_ema_cross: bool = False,
        trailing_stop_taper_steps: Optional[List[Tuple[float, float]]] = None,
        use_multifactor_entry: bool = True,
        mf_min_score: float = 0.30,
        mf_full_score: float = 0.75,
        mf_min_size_mult: float = 0.50,
        mf_max_size_mult: float = 1.20,
        stop_loss_cooldown_hours: float = 6.0,
        trailing_stop_cooldown_hours: float = 2.0,
    ):
        self.ema_fast = ema_fast
        self.ema_slow = ema_slow
        self.macd_signal_period = macd_signal_period
        self.atr_period = atr_period
        self.atr_multiplier = atr_multiplier
        self.trailing_stop_atr_multiplier = trailing_stop_atr_multiplier
        self.risk_per_trade_pct = risk_per_trade_pct
        self.min_risk_reward_ratio = min_risk_reward_ratio
        self.strategy_id = strategy_id
        self.allow_short = allow_short
        self.min_adx = min_adx
        self.require_macd_confirm = require_macd_confirm
        self.exit_on_ema_cross = exit_on_ema_cross
        # Adaptive stepped Chandelier taper: list of (mfe_atr_threshold, tightened_trail_mult)
        # Default S3 validated across 5 multi-regime Futures datasets (~305k bars):
        #   MFE < 2.5x ATR -> 4.0x ATR (wide breathing room)
        #   MFE >= 2.5x ATR -> 3.2x ATR (cuts worst loss by 72%, smooth path to breakeven)
        #   MFE >= 5.0x ATR -> 2.5x ATR (locks big wave profits while keeping 100% size)
        if trailing_stop_taper_steps is None:
            raw_steps: List[Tuple[float, float]] = [(2.5, 3.2), (5.0, 2.5)]
        else:
            raw_steps = [(float(th), float(mult)) for th, mult in trailing_stop_taper_steps]
        self.trailing_stop_taper_steps: List[Tuple[float, float]] = sorted(
            raw_steps, key=lambda pair: pair[0]
        )
        # ContMF4 continuous multi-factor entry conviction sizing (validated across
        # 18 asset-years IS + temporal OOS + unseen coins XRP/LINK + 305k 5m bars):
        self.use_multifactor_entry = use_multifactor_entry
        self.mf_min_score = mf_min_score
        self.mf_full_score = mf_full_score
        self.mf_min_size_mult = mf_min_size_mult
        self.mf_max_size_mult = mf_max_size_mult
        self.stop_loss_cooldown_hours = stop_loss_cooldown_hours
        self.trailing_stop_cooldown_hours = trailing_stop_cooldown_hours

    def compute_entry_conviction(
        self,
        direction: TrendDirection,
        plus_di: float,
        minus_di: float,
        adx_slope: float,
        rel_vol_blend: float,
        choppiness: float,
    ) -> Tuple[bool, float, float, Dict[str, float]]:
        """
        Evaluate the 4 equal-weighted orthogonal entry factors (ContMF4):
          1. Directional Dominance: dir * (+DI - -DI) / (+DI + -DI)  (hard gate: > 0)
          2. Trend Expansion Slope: ADX_t - ADX_{t-3}
          3. Volume Participation:  0.5*(Vol/SMA24) + 0.5*(SMA3/SMA24)
          4. Structural Anti-Chop:  100 - ChoppinessIndex(14)

        Returns:
            (passed, composite_score, size_multiplier, factor_scores)
        """
        di_sum = plus_di + minus_di
        di_net = (plus_di - minus_di) / di_sum if di_sum > 0.0 else 0.0
        di_dir = di_net if direction == TrendDirection.LONG else -di_net

        s_di = _clip01((di_dir - 0.05) / 0.50)
        s_slope = _clip01((adx_slope + 1.0) / 5.0)
        s_vol = _clip01((rel_vol_blend - 0.70) / 1.10)
        s_chop = _clip01(((100.0 - choppiness) - 35.0) / 30.0)
        composite = 0.25 * (s_di + s_slope + s_vol + s_chop)

        breakdown = {
            "di_dir": round(di_dir, 4),
            "s_di": round(s_di, 4),
            "s_adx_slope": round(s_slope, 4),
            "s_volume": round(s_vol, 4),
            "s_anti_chop": round(s_chop, 4),
        }

        if di_dir <= 0.0 or composite < self.mf_min_score:
            return False, composite, 0.0, breakdown

        span = max(self.mf_full_score - self.mf_min_score, 1e-6)
        ramp = _clip01((composite - self.mf_min_score) / span)
        size_mult = self.mf_min_size_mult + (self.mf_max_size_mult - self.mf_min_size_mult) * ramp
        return True, composite, size_mult, breakdown

    def _is_in_sl_cooldown(
        self, last_stop_loss_time: Optional[str], current_time: Optional[str]
    ) -> bool:
        if self.stop_loss_cooldown_hours <= 0.0 or not last_stop_loss_time:
            return False
        try:
            sl_dt = _parse_iso_utc(last_stop_loss_time)
            now_dt = _parse_iso_utc(current_time) if current_time else datetime.now(timezone.utc)
        except ValueError:
            return False
        elapsed = (now_dt - sl_dt).total_seconds()
        return 0.0 <= elapsed < (self.stop_loss_cooldown_hours * 3600.0)

    def _is_in_trailing_cooldown(
        self,
        state: TrendState,
        target_direction: TrendDirection,
        current_time: Optional[str],
    ) -> bool:
        """
        Block same-direction re-entry shortly after a trailing-stop exit so the
        5m loop does not immediately chase back into a post-crash V-reversal
        before fresh 1h candles settle. Opposite-direction reversals remain allowed.
        """
        if (
            self.trailing_stop_cooldown_hours <= 0.0
            or not state.last_trailing_exit_time
            or state.last_trailing_exit_direction != target_direction.value
        ):
            return False
        try:
            tr_dt = _parse_iso_utc(state.last_trailing_exit_time)
            now_dt = _parse_iso_utc(current_time) if current_time else datetime.now(timezone.utc)
        except ValueError:
            return False
        elapsed = (now_dt - tr_dt).total_seconds()
        return 0.0 <= elapsed < (self.trailing_stop_cooldown_hours * 3600.0)

    def _effective_trail_multiplier(
        self, state: TrendState, favorable_extreme: float, current_atr: float
    ) -> Tuple[float, float]:
        """
        Compute the adaptive Chandelier trailing stop multiplier based on
        maximum favorable excursion (MFE) in entry-ATR units.

        Returns:
            (effective_multiplier, mfe_in_atr)
        """
        base_mult = self.trailing_stop_atr_multiplier
        ref_atr = state.entry_atr if state.entry_atr > 0 else current_atr
        if ref_atr <= 0 or state.entry_price <= 0:
            return base_mult, 0.0

        if state.direction == TrendDirection.LONG:
            mfe_atr = max(0.0, (favorable_extreme - state.entry_price) / ref_atr)
        elif state.direction == TrendDirection.SHORT:
            mfe_atr = max(0.0, (state.entry_price - favorable_extreme) / ref_atr)
        else:
            return base_mult, 0.0

        eff_mult = base_mult
        for mfe_thresh, step_mult in self.trailing_stop_taper_steps:
            if mfe_atr >= mfe_thresh and step_mult < eff_mult:
                eff_mult = step_mult
        return eff_mult, mfe_atr

    # ------------------------------------------------------------------
    # Core Signal Evaluation
    # ------------------------------------------------------------------

    def evaluate(
        self,
        symbol: str,
        current_price: float,
        ema_fast_val: float,
        ema_slow_val: float,
        macd_hist: float,
        atr: float,
        current_state: TrendState,
        capital: float = 10000.0,
        adx: Optional[float] = None,
        macro_bullish: Optional[bool] = None,
        macro_bearish: Optional[bool] = None,
        plus_di: Optional[float] = None,
        minus_di: Optional[float] = None,
        adx_slope: Optional[float] = None,
        rel_vol_blend: Optional[float] = None,
        choppiness: Optional[float] = None,
        current_time: Optional[str] = None,
    ) -> Optional[StrategySignal]:
        """
        Evaluate whether to enter, exit, or adjust a trend position.
        """
        if atr <= 0 or current_price <= 0:
            return None

        ema_bullish = ema_fast_val > ema_slow_val
        macd_bullish = macd_hist > 0

        ema_pct_diff = abs(ema_fast_val - ema_slow_val) / current_price * 100 if current_price > 0 else 0
        macd_negligible = abs(macd_hist) < atr * 0.01
        is_flat = ema_pct_diff < 0.05 and macd_negligible

        if self.require_macd_confirm:
            strong_bullish = ema_bullish and macd_bullish and not is_flat
            strong_bearish = (not ema_bullish) and (not macd_bullish) and not is_flat
        else:
            strong_bullish = ema_bullish and not is_flat
            strong_bearish = (not ema_bullish) and not is_flat

        _entry_score = 0.85 if (ema_bullish == macd_bullish) else 0.70

        if not current_state.is_active:
            # Post-stop-loss cooldown gate (hard SL: blocks both directions)
            if self._is_in_sl_cooldown(current_state.last_stop_loss_time, current_time):
                return None
            # Post-trailing-stop cooldown gate (same direction only; prevents 5m V-reversal chase)
            if strong_bullish and self._is_in_trailing_cooldown(
                current_state, TrendDirection.LONG, current_time
            ):
                return None
            if strong_bearish and self._is_in_trailing_cooldown(
                current_state, TrendDirection.SHORT, current_time
            ):
                return None
            # Quality gates for new entries
            if adx is not None and adx < self.min_adx:
                return None
            if strong_bullish and macro_bullish is False:
                return None
            if strong_bearish and macro_bearish is False:
                return None
            return self._evaluate_entry(
                symbol, current_price, atr, strong_bullish, strong_bearish,
                ema_fast_val, ema_slow_val, macd_hist, capital, _entry_score,
                plus_di=plus_di,
                minus_di=minus_di,
                adx_slope=adx_slope,
                rel_vol_blend=rel_vol_blend,
                choppiness=choppiness,
            )
        else:
            return self._evaluate_exit_or_adjust(
                symbol, current_price, atr, strong_bullish, strong_bearish,
                current_state, ema_fast_val, ema_slow_val, macd_hist, capital,
                macro_bullish=macro_bullish,
            )

    def _evaluate_entry(
        self,
        symbol: str,
        price: float,
        atr: float,
        strong_bullish: bool,
        strong_bearish: bool,
        ema_fast_val: float,
        ema_slow_val: float,
        macd_hist: float,
        capital: float,
        entry_score: float = 0.70,
        plus_di: Optional[float] = None,
        minus_di: Optional[float] = None,
        adx_slope: Optional[float] = None,
        rel_vol_blend: Optional[float] = None,
        choppiness: Optional[float] = None,
    ) -> Optional[StrategySignal]:
        if strong_bullish:
            direction = TrendDirection.LONG
            stop_loss = price - self.atr_multiplier * atr
            trailing_stop = price - self.trailing_stop_atr_multiplier * atr
        elif strong_bearish and self.allow_short:
            direction = TrendDirection.SHORT
            stop_loss = price + self.atr_multiplier * atr
            trailing_stop = price + self.trailing_stop_atr_multiplier * atr
        else:
            return None

        stop_distance_pct = abs(price - stop_loss) / price * 100
        if stop_distance_pct < 0.1:
            return None

        # ContMF4 continuous multi-factor conviction gate & position sizing
        size_mult = 1.0
        mf_score: Optional[float] = None
        mf_factors: Optional[Dict[str, float]] = None
        if self.use_multifactor_entry and plus_di is not None and minus_di is not None:
            passed, composite, size_mult, mf_factors = self.compute_entry_conviction(
                direction=direction,
                plus_di=plus_di,
                minus_di=minus_di,
                adx_slope=0.0 if adx_slope is None else adx_slope,
                rel_vol_blend=1.0 if rel_vol_blend is None else rel_vol_blend,
                choppiness=50.0 if choppiness is None else choppiness,
            )
            if not passed:
                return None
            mf_score = composite
            entry_score = round(max(0.01, min(1.0, composite)), 4)

        risk_amount = capital * (self.risk_per_trade_pct / 100.0)
        raw_qty = risk_amount / abs(price - stop_loss) if abs(price - stop_loss) > 0 else 0.0
        max_bucket_qty = capital / price if price > 0 else 0.0
        if size_mult < 1.0:
            # Scale down the effective (capped) position so low-conviction entries truly probe lighter
            position_size = min(raw_qty, max_bucket_qty) * size_mult
        else:
            # Allow high-conviction boost up to the trend capital ceiling
            position_size = min(raw_qty * size_mult, max_bucket_qty)

        if position_size <= 0:
            return None

        builder = (
            SignalBuilder(SignalAction.START_TREND, symbol, entry_score)
            .with_metadata("direction", direction.value)
            .with_metadata("entry_price", round(price, 8))
            .with_metadata("position_size", round(position_size, 8))
            .with_metadata("stop_loss", round(stop_loss, 8))
            .with_metadata("trailing_stop", round(trailing_stop, 8))
            .with_metadata("atr", round(atr, 8))
            .with_metadata("ema_fast", round(ema_fast_val, 8))
            .with_metadata("ema_slow", round(ema_slow_val, 8))
            .with_metadata("macd_hist", round(macd_hist, 8))
            .with_metadata("risk_per_trade_pct", self.risk_per_trade_pct)
            .with_metadata("mf_size_mult", round(size_mult, 4))
            .with_metadata("entry_reason", "ema_cross + macd_confirmation + cont_mf4" if mf_score is not None else "ema_cross + macd_confirmation")
            .with_strategy(self.strategy_id)
            .with_ttl(30.0)
        )
        if mf_score is not None:
            builder = builder.with_metadata("mf_score", round(mf_score, 4))
        if mf_factors is not None:
            builder = builder.with_metadata("mf_factors", mf_factors)
        return builder.build()

    def _evaluate_exit_or_adjust(
        self,
        symbol: str,
        price: float,
        atr: float,
        strong_bullish: bool,
        strong_bearish: bool,
        state: TrendState,
        ema_fast_val: float,
        ema_slow_val: float,
        macd_hist: float,
        capital: float,
        macro_bullish: Optional[bool] = None,
    ) -> Optional[StrategySignal]:
        """
        Check exit/adjust conditions when a position is active.

        EXIT priority:
            1. Stop-loss or Chandelier trailing stop hit -> immediate exit
            2. Chandelier trailing stop ratchet (based on highest favorable price) -> MODIFY_POSITION
            3. Optional EMA reversal exit (only if exit_on_ema_cross=True or macro turned bearish)
        """
        if state.direction == TrendDirection.LONG:
            effective_stop = max(state.stop_loss_price, state.trailing_stop_price)
            if effective_stop > 0 and price <= effective_stop:
                reason = "trailing_stop_hit" if state.trailing_stop_price > state.stop_loss_price else "stop_loss_hit"
                return self._generate_exit_signal(symbol, state, price, reason)

            # Adaptive Chandelier trailing stop anchored to highest price since entry (0.1% min ratchet step)
            peak = max(state.highest_price or state.entry_price, price)
            eff_mult, mfe_atr = self._effective_trail_multiplier(state, peak, atr)
            new_trail = peak - eff_mult * atr
            min_improve = state.trailing_stop_price * 1.001 if state.trailing_stop_price > 0 else 0.0
            if new_trail > min_improve and new_trail > state.stop_loss_price:
                if new_trail >= price:
                    return self._generate_exit_signal(symbol, state, price, "trailing_stop_hit")
                return self._generate_adjust_stop_signal(
                    symbol, state, price, new_trail, atr,
                    highest_price=peak, trail_multiplier=eff_mult, mfe_atr=mfe_atr,
                )

        elif state.direction == TrendDirection.SHORT:
            candidates = [p for p in (state.stop_loss_price, state.trailing_stop_price) if p > 0]
            effective_stop = min(candidates) if candidates else 0.0
            if effective_stop > 0 and price >= effective_stop:
                reason = "trailing_stop_hit" if (
                    state.trailing_stop_price > 0 and state.trailing_stop_price < state.stop_loss_price
                ) else "stop_loss_hit"
                return self._generate_exit_signal(symbol, state, price, reason)

            # Adaptive Chandelier trailing stop anchored to lowest price since entry (0.1% min ratchet step)
            trough = min(state.lowest_price or state.entry_price, price)
            eff_mult, mfe_atr = self._effective_trail_multiplier(state, trough, atr)
            new_trail = trough + eff_mult * atr
            improves = (
                state.trailing_stop_price <= 0
                or new_trail < state.trailing_stop_price * 0.999
            )
            if improves and (state.stop_loss_price <= 0 or new_trail < state.stop_loss_price):
                if new_trail <= price:
                    return self._generate_exit_signal(symbol, state, price, "trailing_stop_hit")
                return self._generate_adjust_stop_signal(
                    symbol, state, price, new_trail, atr,
                    lowest_price=trough, trail_multiplier=eff_mult, mfe_atr=mfe_atr,
                )

        # Only exit on EMA cross if explicitly enabled (lets Chandelier stop ride big bull trends)
        if self.exit_on_ema_cross:
            if state.direction == TrendDirection.LONG and strong_bearish:
                if self.allow_short:
                    return self._generate_reverse_signal(
                        symbol, state, price, atr, TrendDirection.SHORT,
                        ema_fast_val, ema_slow_val, macd_hist, capital,
                    )
                return self._generate_exit_signal(symbol, state, price, "trend_reversal")
            elif state.direction == TrendDirection.SHORT and strong_bullish:
                return self._generate_reverse_signal(
                    symbol, state, price, atr, TrendDirection.LONG,
                    ema_fast_val, ema_slow_val, macd_hist, capital,
                )

        return None

    # ------------------------------------------------------------------
    # Signal Factory Methods
    # ------------------------------------------------------------------

    def _generate_exit_signal(
        self, symbol: str, state: TrendState, price: float, reason: str
    ) -> StrategySignal:
        """Generate a STOP_TREND signal to close the position."""
        pnl_pct = 0.0
        if state.entry_price > 0:
            if state.direction == TrendDirection.LONG:
                pnl_pct = (price - state.entry_price) / state.entry_price * 100
            else:
                pnl_pct = (state.entry_price - price) / state.entry_price * 100

        return (
            SignalBuilder(SignalAction.STOP_TREND, symbol, 1.0)
            .with_metadata("direction", state.direction.value)
            .with_metadata("position_size", round(state.position_size, 8))
            .with_metadata("exit_price", round(price, 8))
            .with_metadata("exit_reason", reason)
            .with_metadata("pnl_pct", round(pnl_pct, 4))
            .with_strategy(self.strategy_id)
            .with_ttl(15.0)
            .build()
        )

    def _generate_reverse_signal(
        self,
        symbol: str,
        state: TrendState,
        price: float,
        atr: float,
        new_direction: TrendDirection,
        ema_fast_val: float,
        ema_slow_val: float,
        macd_hist: float,
        capital: float,
    ) -> StrategySignal:
        """
        Generate a signal that exits the current position AND enters the
        opposite direction.
        """
        pnl_pct = 0.0
        if state.entry_price > 0:
            if state.direction == TrendDirection.LONG:
                pnl_pct = (price - state.entry_price) / state.entry_price * 100
            else:
                pnl_pct = (state.entry_price - price) / state.entry_price * 100

        if new_direction == TrendDirection.LONG:
            stop_loss = price - self.atr_multiplier * atr
            trailing_stop = price - self.trailing_stop_atr_multiplier * atr
        else:
            stop_loss = price + self.atr_multiplier * atr
            trailing_stop = price + self.trailing_stop_atr_multiplier * atr

        risk_amount = capital * (self.risk_per_trade_pct / 100.0)
        new_size = risk_amount / abs(price - stop_loss) if abs(price - stop_loss) > 0 else 0.0

        return (
            SignalBuilder(SignalAction.START_TREND, symbol, 0.90)
            .with_metadata("direction", new_direction.value)
            .with_metadata("entry_price", round(price, 8))
            .with_metadata("position_size", round(new_size, 8))
            .with_metadata("stop_loss", round(stop_loss, 8))
            .with_metadata("trailing_stop", round(trailing_stop, 8))
            .with_metadata("atr", round(atr, 8))
            .with_metadata("exit_previous_pnl_pct", round(pnl_pct, 4))
            .with_metadata("entry_reason", "trend_reversal")
            .with_strategy(self.strategy_id)
            .with_ttl(30.0)
            .build()
        )

    def _generate_adjust_stop_signal(
        self,
        symbol: str,
        state: TrendState,
        price: float,
        new_trailing_stop: float,
        atr: float,
        highest_price: float = 0.0,
        lowest_price: float = 0.0,
        trail_multiplier: Optional[float] = None,
        mfe_atr: float = 0.0,
    ) -> StrategySignal:
        """Generate a signal to update the trailing stop."""
        low_val = min(p for p in (lowest_price, price) if p > 0)
        eff_mult = (
            trail_multiplier
            if trail_multiplier is not None
            else self.trailing_stop_atr_multiplier
        )
        return (
            SignalBuilder(SignalAction.MODIFY_POSITION, symbol, 0.9)
            .with_metadata("action_type", "update_trailing_stop")
            .with_metadata("direction", state.direction.value)
            .with_metadata("position_size", round(state.position_size, 8))
            .with_metadata("old_trailing_stop", round(state.trailing_stop_price, 8))
            .with_metadata("new_trailing_stop", round(new_trailing_stop, 8))
            .with_metadata("highest_price", round(max(highest_price, price), 8))
            .with_metadata("lowest_price", round(low_val, 8))
            .with_metadata("current_price", round(price, 8))
            .with_metadata("atr", round(atr, 8))
            .with_metadata("trail_multiplier", round(eff_mult, 4))
            .with_metadata("mfe_atr", round(mfe_atr, 4))
            .with_strategy(self.strategy_id)
            .with_ttl(15.0)
            .build()
        )

    # ------------------------------------------------------------------
    # State Management
    # ------------------------------------------------------------------

    def update_state(
        self,
        old_state: TrendState,
        signal: StrategySignal,
        fill_price: float,
        fill_time: Optional[str] = None,
    ) -> TrendState:
        if fill_time is None:
            fill_time = datetime.now(timezone.utc).isoformat()

        if signal.action == SignalAction.START_TREND:
            meta = signal.metadata
            direction = TrendDirection(meta["direction"])

            return TrendState(
                symbol=old_state.symbol,
                direction=direction,
                entry_price=fill_price,
                position_size=meta.get("position_size", 0.0),
                stop_loss_price=meta.get("stop_loss", 0.0),
                trailing_stop_price=meta.get("trailing_stop", 0.0),
                entry_time=fill_time,
                last_signal=signal.signal_id,
                entry_ema_fast=meta.get("ema_fast", 0.0),
                entry_ema_slow=meta.get("ema_slow", 0.0),
                entry_macd_hist=meta.get("macd_hist", 0.0),
                entry_atr=meta.get("atr", 0.0),
                highest_price=fill_price,
                lowest_price=fill_price,
            )

        elif signal.action in (SignalAction.STOP_TREND, SignalAction.CLOSE_ALL):
            exit_reason = signal.metadata.get("exit_reason", "")
            sl_ts = (
                fill_time
                if exit_reason == "stop_loss_hit"
                else old_state.last_stop_loss_time
            )
            tr_ts = (
                fill_time
                if exit_reason == "trailing_stop_hit"
                else old_state.last_trailing_exit_time
            )
            tr_dir = (
                old_state.direction.value
                if exit_reason == "trailing_stop_hit" and old_state.is_active
                else old_state.last_trailing_exit_direction
            )
            return TrendState.flat(
                old_state.symbol,
                last_stop_loss_time=sl_ts,
                last_trailing_exit_time=tr_ts,
                last_trailing_exit_direction=tr_dir,
            )

        elif signal.action == SignalAction.MODIFY_POSITION:
            if signal.metadata.get("action_type") == "update_trailing_stop":
                new_high = max(
                    old_state.highest_price,
                    signal.metadata.get("highest_price", 0.0),
                    fill_price,
                )
                low_candidates = [
                    v for v in (
                        old_state.lowest_price,
                        signal.metadata.get("lowest_price", 0.0),
                        fill_price,
                    ) if v > 0
                ]
                new_low = min(low_candidates) if low_candidates else fill_price
                return TrendState(
                    symbol=old_state.symbol,
                    direction=old_state.direction,
                    entry_price=old_state.entry_price,
                    position_size=old_state.position_size,
                    stop_loss_price=old_state.stop_loss_price,
                    trailing_stop_price=signal.metadata["new_trailing_stop"],
                    entry_time=old_state.entry_time,
                    last_signal=signal.signal_id,
                    entry_ema_fast=old_state.entry_ema_fast,
                    entry_ema_slow=old_state.entry_ema_slow,
                    entry_macd_hist=old_state.entry_macd_hist,
                    entry_atr=old_state.entry_atr,
                    highest_price=new_high,
                    lowest_price=new_low,
                    last_stop_loss_time=old_state.last_stop_loss_time,
                    last_trailing_exit_time=old_state.last_trailing_exit_time,
                    last_trailing_exit_direction=old_state.last_trailing_exit_direction,
                )

        return old_state

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def compute_position_size(
        self,
        capital: float,
        entry_price: float,
        stop_price: float,
    ) -> float:
        """
        Compute volatility-adjusted position size.

        Risk-based sizing: we want to lose at most risk_per_trade_pct of
        capital if the stop is hit.

        Formula:
            risk_amount = capital * risk_per_trade_pct
            position_size = risk_amount / |entry - stop|

        Args:
            capital: Total available capital.
            entry_price: Planned entry price.
            stop_price: Stop-loss price.

        Returns:
            Position size in base currency units.
        """
        risk_amount = capital * (self.risk_per_trade_pct / 100.0)
        stop_distance = abs(entry_price - stop_price)

        if stop_distance <= 0:
            return 0.0

        return risk_amount / stop_distance

    def __repr__(self) -> str:
        return (
            f"TrendStrategy(EMA={self.ema_fast}/{self.ema_slow}, "
            f"ATR_stop={self.atr_multiplier}×, trail={self.trailing_stop_atr_multiplier}×, "
            f"risk={self.risk_per_trade_pct}%/trade)"
        )
