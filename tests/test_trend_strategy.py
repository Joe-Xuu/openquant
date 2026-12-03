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


class TestContMF4EntryAndCooldown:
    """Verify ContMF4 4-factor conviction sizing, hard DI guard, and 6h SL cooldown."""

    def test_blocks_contradictory_di_direction_long_and_short(self):
        ts = TrendStrategy(allow_short=True, min_adx=20.0)
        state = TrendState.flat("DOGEUSDT")

        # LONG signal when -DI >= +DI must be rejected even if other 3 factors are maximal
        sig_long = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, state,
            capital=2500.0, adx=25.0, plus_di=18.0, minus_di=28.0,
            adx_slope=5.0, rel_vol_blend=2.5, choppiness=30.0,
        )
        assert sig_long is None

        # SHORT signal when +DI >= -DI must be rejected
        sig_short = ts.evaluate(
            "DOGEUSDT", 1.0, 0.98, 1.00, -0.01, 0.02, state,
            capital=2500.0, adx=25.0, plus_di=30.0, minus_di=20.0,
            adx_slope=5.0, rel_vol_blend=2.5, choppiness=30.0,
        )
        assert sig_short is None

    def test_blocks_low_composite_noise_below_floor(self):
        ts = TrendStrategy(allow_short=True, min_adx=20.0)
        state = TrendState.flat("DOGEUSDT")

        # Barely positive DI, falling ADX, dead volume, choppy structure -> mf4 < 0.30 -> blocked
        sig = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, state,
            capital=2500.0, adx=22.0, plus_di=21.0, minus_di=19.0,
            adx_slope=-2.0, rel_vol_blend=0.5, choppiness=70.0,
        )
        assert sig is None

    def test_continuous_conviction_sizing_ramp_and_bucket_cap(self):
        # High-ATR case where raw risk qty < max_bucket_qty (so 1.2x boost is visible)
        # capital=1000, risk=2.5% ($25), stop_dist = 2.5 * 0.02 = 0.05 -> raw_qty = 500 (notional $500 < $1000)
        ts = TrendStrategy(
            atr_multiplier=2.5, risk_per_trade_pct=2.5, allow_short=True, min_adx=20.0
        )
        state = TrendState.flat("DOGEUSDT")

        # Weak-passing signal (composite just above 0.30) -> size_mult near 0.50x
        sig_low = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, state,
            capital=1000.0, adx=22.0, plus_di=26.0, minus_di=14.0,  # di_dir=0.30 -> s_di=0.5
            adx_slope=0.5,   # s_slope=0.30
            rel_vol_blend=0.92,  # s_vol=0.20
            choppiness=59.0,  # anti_chop=41 -> s_chop=0.20 => mf4 = 0.30
        )
        assert sig_low is not None
        assert abs(sig_low.metadata["mf_score"] - 0.30) < 0.01
        assert abs(sig_low.metadata["mf_size_mult"] - 0.50) < 0.02
        assert abs(sig_low.metadata["position_size"] - 250.0) < 10.0

        # Strong 4-factor resonance (composite >= 0.75) -> size_mult = 1.20x -> qty = 600
        sig_high = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, state,
            capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,  # di_dir=0.60 -> s_di=1.0
            adx_slope=4.5,   # s_slope=1.0
            rel_vol_blend=2.0,  # s_vol=1.0
            choppiness=32.0,  # anti_chop=68 -> s_chop=1.0 => mf4 = 1.0
        )
        assert sig_high is not None
        assert sig_high.metadata["mf_score"] == 1.0
        assert sig_high.metadata["mf_size_mult"] == 1.2
        assert abs(sig_high.metadata["position_size"] - 600.0) < 1e-6
        assert "mf_factors" in sig_high.metadata
        assert sig_high.metadata["mf_factors"]["s_adx_slope"] == 1.0

        # Low-ATR case where raw risk qty > max_bucket_qty:
        # ATR=0.005 -> stop_dist=0.0125 -> raw_qty=2000 > max_bucket_qty=1000
        # Low-conviction (0.5x) MUST truly scale down capped bucket to ~500,
        # High-conviction (1.2x) MUST stay capped at 1000 (never exceed trend capital!).
        sig_low_tight = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.005, state,
            capital=1000.0, adx=22.0, plus_di=26.0, minus_di=14.0,
            adx_slope=0.5, rel_vol_blend=0.92, choppiness=59.0,
        )
        assert sig_low_tight is not None
        assert abs(sig_low_tight.metadata["position_size"] - 500.0) < 15.0

        sig_high_tight = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.005, state,
            capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,
            adx_slope=4.5, rel_vol_blend=2.0, choppiness=32.0,
        )
        assert sig_high_tight is not None
        assert sig_high_tight.metadata["position_size"] <= 1000.0 + 1e-6

    def test_short_conviction_uses_minus_di_dominance(self):
        ts = TrendStrategy(allow_short=True, min_adx=20.0)
        state = TrendState.flat("DOGEUSDT")
        sig = ts.evaluate(
            "DOGEUSDT", 1.0, 0.98, 1.00, -0.01, 0.02, state,
            capital=1000.0, adx=24.0, plus_di=10.0, minus_di=40.0,
            adx_slope=3.5, rel_vol_blend=1.9, choppiness=35.0,
        )
        assert sig is not None
        assert sig.metadata["direction"] == "SHORT"
        assert sig.metadata["mf_score"] >= 0.95
        assert sig.metadata["mf_size_mult"] == 1.2

    def test_can_disable_multifactor_entry(self):
        ts = TrendStrategy(use_multifactor_entry=False, min_adx=20.0)
        state = TrendState.flat("DOGEUSDT")
        # Even with terrible factors (contradictory DI), disabled mode allows entry at 1.0x
        sig = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, state,
            capital=1000.0, adx=22.0, plus_di=10.0, minus_di=40.0,
            adx_slope=-3.0, rel_vol_blend=0.3, choppiness=80.0,
        )
        assert sig is not None
        assert sig.metadata["mf_size_mult"] == 1.0
        assert "mf_score" not in sig.metadata

    def test_hard_stop_loss_arms_6h_cooldown_while_trailing_stop_does_not(self):
        from strategy.signal import SignalBuilder

        ts = TrendStrategy(stop_loss_cooldown_hours=6.0, min_adx=20.0)
        active = TrendState(
            symbol="DOGEUSDT", direction=TrendDirection.LONG,
            entry_price=1.0, position_size=100.0, stop_loss_price=0.95, trailing_stop_price=0.92,
        )

        # 1) Hard stop_loss_hit at 10:00 UTC arms 6h cooldown
        sl_sig = (
            SignalBuilder(SignalAction.STOP_TREND, "DOGEUSDT", 1.0)
            .with_metadata("exit_reason", "stop_loss_hit")
            .build()
        )
        flat_after_sl = ts.update_state(active, sl_sig, 0.95, fill_time="2026-06-01T10:00:00+00:00")
        assert flat_after_sl.last_stop_loss_time == "2026-06-01T10:00:00+00:00"

        # Blocked at 12:00 and 15:59
        for check_ts in ("2026-06-01T12:00:00+00:00", "2026-06-01T15:59:00+00:00"):
            sig = ts.evaluate(
                "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, flat_after_sl,
                capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,
                adx_slope=4.0, rel_vol_blend=2.0, choppiness=35.0,
                current_time=check_ts,
            )
            assert sig is None, f"Should be blocked during 6h SL cooldown at {check_ts}"

        # Allowed at exactly 16:00 (6h elapsed)
        sig_ok = ts.evaluate(
            "DOGEUSDT", 1.0, 1.02, 1.00, 0.01, 0.02, flat_after_sl,
            capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,
            adx_slope=4.0, rel_vol_blend=2.0, choppiness=35.0,
            current_time="2026-06-01T16:00:00+00:00",
        )
        assert sig_ok is not None and sig_ok.action == SignalAction.START_TREND

        # 2) Trailing stop hit at 10:00 UTC does NOT arm hard SL cooldown,
        #    but DOES arm 2h same-direction trailing cooldown (opposite direction allowed!)
        ts_short_ok = TrendStrategy(
            stop_loss_cooldown_hours=6.0,
            trailing_stop_cooldown_hours=2.0,
            min_adx=20.0,
            allow_short=True,
        )
        tr_sig = (
            SignalBuilder(SignalAction.STOP_TREND, "DOGEUSDT", 1.0)
            .with_metadata("exit_reason", "trailing_stop_hit")
            .build()
        )
        flat_after_tr = ts_short_ok.update_state(active, tr_sig, 1.08, fill_time="2026-06-01T10:00:00+00:00")
        assert flat_after_tr.last_stop_loss_time is None
        assert flat_after_tr.last_trailing_exit_time == "2026-06-01T10:00:00+00:00"
        assert flat_after_tr.last_trailing_exit_direction == "LONG"

        # Same direction (LONG) 5m later is BLOCKED (prevents V-reversal floor/top chase)
        sig_same_5m = ts_short_ok.evaluate(
            "DOGEUSDT", 1.08, 1.10, 1.05, 0.02, 0.02, flat_after_tr,
            capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,
            adx_slope=4.0, rel_vol_blend=2.0, choppiness=35.0,
            current_time="2026-06-01T10:05:00+00:00",
        )
        assert sig_same_5m is None

        # Opposite direction (SHORT) 5m later IS allowed immediately
        sig_opp_5m = ts_short_ok.evaluate(
            "DOGEUSDT", 1.08, 1.05, 1.10, -0.02, 0.02, flat_after_tr,
            capital=1000.0, adx=25.0, plus_di=10.0, minus_di=40.0,
            adx_slope=4.0, rel_vol_blend=2.0, choppiness=35.0,
            current_time="2026-06-01T10:05:00+00:00",
        )
        assert sig_opp_5m is not None and sig_opp_5m.metadata["direction"] == "SHORT"

        # Same direction (LONG) after 2h elapsed IS allowed again
        sig_same_2h = ts_short_ok.evaluate(
            "DOGEUSDT", 1.08, 1.10, 1.05, 0.02, 0.02, flat_after_tr,
            capital=1000.0, adx=25.0, plus_di=40.0, minus_di=10.0,
            adx_slope=4.0, rel_vol_blend=2.0, choppiness=35.0,
            current_time="2026-06-01T12:00:00+00:00",
        )
        assert sig_same_2h is not None and sig_same_2h.action == SignalAction.START_TREND

    def test_schema_validates_cont_mf4_settings(self):
        import pytest
        from config.schema import TrendFollowingConfig, load_app_config

        app_cfg = load_app_config("config/settings.json")
        tf = app_cfg.strategy.trend_following
        assert tf.use_multifactor_entry is True
        assert tf.mf_min_score == 0.30
        assert tf.mf_full_score == 0.75
        assert tf.mf_min_size_mult == 0.50
        assert tf.mf_max_size_mult == 1.20
        assert tf.stop_loss_cooldown_hours == 6.0
        assert tf.trailing_stop_cooldown_hours == 2.0

        with pytest.raises(ValueError):
            TrendFollowingConfig(mf_min_score=0.80, mf_full_score=0.75)
        with pytest.raises(ValueError):
            TrendFollowingConfig(mf_min_size_mult=0.90, mf_max_size_mult=0.80)



