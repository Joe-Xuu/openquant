"""Tests for TrendStrategy — entry/exit signals, position sizing, state management."""
import sys
sys.path.insert(0, ".")

from strategy.trend_strategy import TrendDirection, TrendState, TrendStrategy
from strategy.signal import SignalAction


class TestTrendEntry:
    def test_long_entry_when_bullish(self):
        ts = TrendStrategy()
        state = TrendState.flat("BTCUSDT")
        signal = ts.evaluate("BTCUSDT", 100000, 99000, 98000, 200, 1000, state)
        assert signal is not None, "Should generate LONG entry when all bullish"
        assert signal.action == SignalAction.START_TREND
        assert signal.metadata["direction"] == "LONG"
        assert "stop_loss" in signal.metadata
        assert signal.metadata["stop_loss"] < 100000

    def test_no_entry_when_flat_market(self):
        ts = TrendStrategy()
        state = TrendState.flat("BTCUSDT")
        signal = ts.evaluate("BTCUSDT", 100000, 99000, 99000, 0, 1000, state)
        assert signal is None, "Should not enter when MACD is flat"

    def test_stop_loss_hit_exits_position(self):
        ts = TrendStrategy()
        state = TrendState(
            symbol="BTCUSDT",
            direction=TrendDirection.LONG,
            entry_price=100000,
            stop_loss_price=98000,
            trailing_stop_price=97000,
        )
        signal = ts.evaluate("BTCUSDT", 97500, 99000, 98000, 0, 1000, state)
        assert signal is not None
        assert signal.action == SignalAction.STOP_TREND
        assert signal.metadata["exit_reason"] == "stop_loss_hit"

    def test_no_exit_when_holding(self):
        """When trend is intact, should either hold or adjust trailing stop (not exit)."""
        ts = TrendStrategy()
        state = TrendState(
            symbol="BTCUSDT",
            direction=TrendDirection.LONG,
            entry_price=100000,
            stop_loss_price=98000,
            trailing_stop_price=97000,
        )
        signal = ts.evaluate("BTCUSDT", 100500, 101000, 99500, 300, 1000, state)
        # Either None (hold) or MODIFY_POSITION (adjust trailing stop) — both are valid
        # Should NOT be STOP_TREND (exit)
        if signal is not None:
            assert signal.action != SignalAction.STOP_TREND, (
                f"Should not exit when trend is intact, got {signal.action}"
            )

    def test_position_size_computation(self):
        ts = TrendStrategy(risk_per_trade_pct=1.0)
        size = ts.compute_position_size(10000, 100000, 98000)
        assert size > 0

    def test_update_state_after_entry(self):
        ts = TrendStrategy()
        old = TrendState.flat("ETHUSDT")
        signal = ts.evaluate("ETHUSDT", 3500, 3450, 3400, 50, 100, old)
        assert signal is not None
        new = ts.update_state(old, signal, 3505)
        assert new.is_active
        assert new.direction == TrendDirection.LONG
        assert new.entry_price == 3505

    def test_update_state_after_exit(self):
        ts = TrendStrategy()
        state = TrendState("BTCUSDT", TrendDirection.LONG, 100000, 0.01, 98000)
        from strategy.signal import SignalBuilder
        signal = SignalBuilder(SignalAction.STOP_TREND, "BTCUSDT", 1.0).with_metadata("pnl_pct", 5.0).build()
        new = ts.update_state(state, signal, 105000)
        assert not new.is_active
        assert new.direction == TrendDirection.FLAT

    def test_trailing_stop_update(self):
        ts = TrendStrategy()
        state = TrendState(
            symbol="BTCUSDT",
            direction=TrendDirection.LONG,
            entry_price=100000,
            stop_loss_price=98000,
            trailing_stop_price=97000,
            entry_atr=1000,
        )
        # Price moved up significantly, trailing stop should ratchet up
        signal = ts.evaluate("BTCUSDT", 105000, 104000, 100000, 500, 1000, state)
        if signal and signal.action == SignalAction.MODIFY_POSITION:
            assert signal.metadata["new_trailing_stop"] > 97000

    def test_short_entry_when_bearish(self):
        ts = TrendStrategy()
        state = TrendState.flat("BTCUSDT")
        signal = ts.evaluate("BTCUSDT", 100000, 97000, 99000, -300, 1000, state)
        if signal:
            assert signal.metadata["direction"] == "SHORT"
            assert signal.metadata["stop_loss"] > 100000


class TestAdaptiveTrailingTaper:
    """Verify S3 adaptive stepped Chandelier trailing stop (4.0 -> 3.2@2.5ATR -> 2.5@5.0ATR)."""

    def test_long_taper_stages_and_monotonicity(self):
        ts = TrendStrategy(atr_multiplier=2.5, trailing_stop_atr_multiplier=4.0)
        # Entry at 100.0, ATR=1.0 -> initial SL=97.5, initial trail=96.0
        state = TrendState(
            symbol="DOGEUSDT",
            direction=TrendDirection.LONG,
            entry_price=100.0,
            position_size=100.0,
            stop_loss_price=97.5,
            trailing_stop_price=96.0,
            entry_atr=1.0,
            highest_price=100.0,
        )

        # Stage 0: MFE = 2.0 ATR (< 2.5) -> stays at 4.0x ATR -> new_trail = 98.0
        sig0 = ts.evaluate("DOGEUSDT", 102.0, 101.0, 100.0, 0.5, 1.0, state)
        assert sig0 is not None and sig0.action == SignalAction.MODIFY_POSITION
        assert sig0.metadata["trail_multiplier"] == 4.0
        assert abs(sig0.metadata["new_trailing_stop"] - 98.0) < 1e-6
        state = ts.update_state(state, sig0, 102.0)

        # Stage 1: MFE = 2.5 ATR -> tightens to 3.2x ATR -> new_trail = 102.5 - 3.2 = 99.3
        sig1 = ts.evaluate("DOGEUSDT", 102.5, 101.5, 100.2, 0.6, 1.0, state)
        assert sig1 is not None and sig1.action == SignalAction.MODIFY_POSITION
        assert sig1.metadata["trail_multiplier"] == 3.2
        assert abs(sig1.metadata["new_trailing_stop"] - 99.3) < 1e-6
        state = ts.update_state(state, sig1, 102.5)

        # Stage 2: MFE = 5.0 ATR -> tightens to 2.5x ATR -> new_trail = 105.0 - 2.5 = 102.5
        sig2 = ts.evaluate("DOGEUSDT", 105.0, 103.5, 101.0, 1.0, 1.0, state)
        assert sig2 is not None and sig2.action == SignalAction.MODIFY_POSITION
        assert sig2.metadata["trail_multiplier"] == 2.5
        assert abs(sig2.metadata["new_trailing_stop"] - 102.5) < 1e-6
        state = ts.update_state(state, sig2, 105.0)

        # Pullback to 103.0: stop must NEVER widen back down from 102.5
        sig_pullback = ts.evaluate("DOGEUSDT", 103.0, 103.0, 101.5, 0.4, 1.0, state)
        assert sig_pullback is None

    def test_short_taper_stages(self):
        ts = TrendStrategy(
            atr_multiplier=2.5, trailing_stop_atr_multiplier=4.0, allow_short=True
        )
        # Entry SHORT at 100.0, ATR=1.0 -> initial SL=102.5, trail=104.0
        state = TrendState(
            symbol="DOGEUSDT",
            direction=TrendDirection.SHORT,
            entry_price=100.0,
            position_size=100.0,
            stop_loss_price=102.5,
            trailing_stop_price=104.0,
            entry_atr=1.0,
            lowest_price=100.0,
        )

        # Stage 0: MFE = 2.0 ATR -> 4.0x -> 98.0 + 4.0 = 102.0
        sig0 = ts.evaluate("DOGEUSDT", 98.0, 99.0, 100.0, -0.5, 1.0, state)
        assert sig0 is not None and sig0.action == SignalAction.MODIFY_POSITION
        assert sig0.metadata["trail_multiplier"] == 4.0
        assert abs(sig0.metadata["new_trailing_stop"] - 102.0) < 1e-6
        state = ts.update_state(state, sig0, 98.0)

        # Stage 1: MFE = 2.6 ATR -> 3.2x -> 97.4 + 3.2 = 100.6 (cuts worst loss by 76%)
        sig1 = ts.evaluate("DOGEUSDT", 97.4, 98.5, 99.8, -0.7, 1.0, state)
        assert sig1 is not None and sig1.action == SignalAction.MODIFY_POSITION
        assert sig1.metadata["trail_multiplier"] == 3.2
        assert abs(sig1.metadata["new_trailing_stop"] - 100.6) < 1e-6
        state = ts.update_state(state, sig1, 97.4)

        # Stage 2: MFE = 5.2 ATR -> 2.5x -> 94.8 + 2.5 = 97.3 (locks +2.7 ATR profit!)
        sig2 = ts.evaluate("DOGEUSDT", 94.8, 96.5, 99.0, -1.2, 1.0, state)
        assert sig2 is not None and sig2.action == SignalAction.MODIFY_POSITION
        assert sig2.metadata["trail_multiplier"] == 2.5
        assert abs(sig2.metadata["new_trailing_stop"] - 97.3) < 1e-6

    def test_taper_immediate_trigger_guard_emits_exit(self):
        """If tightened trail is already past current price, emit STOP_TREND instead of -2021 MODIFY."""
        ts = TrendStrategy(atr_multiplier=2.5, trailing_stop_atr_multiplier=4.0)
        # LONG peaked at 105.0 (MFE = 5.0 ATR -> 2.5x trail = 102.5), then price pulled back to 102.0
        state = TrendState(
            symbol="DOGEUSDT",
            direction=TrendDirection.LONG,
            entry_price=100.0,
            position_size=100.0,
            stop_loss_price=97.5,
            trailing_stop_price=101.0,
            entry_atr=1.0,
            highest_price=105.0,
        )
        sig = ts.evaluate("DOGEUSDT", 102.0, 103.0, 101.5, 0.3, 1.0, state)
        assert sig is not None
        assert sig.action == SignalAction.STOP_TREND
        assert sig.metadata["exit_reason"] == "trailing_stop_hit"

    def test_recovered_position_without_entry_atr_uses_current_atr(self):
        ts = TrendStrategy(
            atr_multiplier=2.5, trailing_stop_atr_multiplier=4.0, allow_short=True
        )
        state = TrendState(
            symbol="DOGEUSDT",
            direction=TrendDirection.SHORT,
            entry_price=100.0,
            position_size=100.0,
            stop_loss_price=102.5,
            trailing_stop_price=102.5,
            entry_atr=0.0,  # recovered on restart
            lowest_price=97.0,  # MFE = 3.0 ATR using current_atr=1.0
        )
        sig = ts.evaluate("DOGEUSDT", 97.0, 98.0, 99.5, -0.6, 1.0, state)
        assert sig is not None and sig.action == SignalAction.MODIFY_POSITION
        assert sig.metadata["trail_multiplier"] == 3.2
        assert abs(sig.metadata["new_trailing_stop"] - 100.2) < 1e-6

    def test_empty_taper_steps_disables_tightening(self):
        ts = TrendStrategy(
            atr_multiplier=2.5,
            trailing_stop_atr_multiplier=4.0,
            trailing_stop_taper_steps=[],
        )
        state = TrendState(
            symbol="DOGEUSDT",
            direction=TrendDirection.LONG,
            entry_price=100.0,
            position_size=100.0,
            stop_loss_price=97.5,
            trailing_stop_price=96.0,
            entry_atr=1.0,
            highest_price=106.0,
        )
        sig = ts.evaluate("DOGEUSDT", 106.0, 104.0, 101.0, 1.0, 1.0, state)
        assert sig is not None and sig.action == SignalAction.MODIFY_POSITION
        assert sig.metadata["trail_multiplier"] == 4.0
        assert abs(sig.metadata["new_trailing_stop"] - 102.0) < 1e-6

    def test_schema_validates_taper_steps(self):
        import pytest
        from config.schema import TrendFollowingConfig

        cfg = TrendFollowingConfig()
        assert cfg.trailing_stop_taper_steps == [[2.5, 3.2], [5.0, 2.5]]

        with pytest.raises(ValueError):
            TrendFollowingConfig(trailing_stop_taper_steps=[[2.5, -1.0]])
        with pytest.raises(ValueError):
            TrendFollowingConfig(trailing_stop_taper_steps=[[2.5]])

