"""
================================================================================
QUANTITATIVE TRADING SYSTEM — Main Entry Point & Event Bus
================================================================================

Regime-Switching Model: Dynamically routes between Arithmetic/Geometric Grid
Trading (ranging markets) and Trend Following (trending markets).

ARCHITECTURE (Strict Decoupling):
    data/       → Market data ingestion & indicators (Sensors)
    strategy/   → Multi-factor scoring & signal generation (Brain)
    core/       → State machine & local double-entry ledger (Memory)
    risk/       → Independent risk guard (Immune System)
    execution/  → Exchange API routing & concurrency (Hands)

DATA FLOW:
    1. data/       → OHLCV candles streamed via WebSocket
    2. data/       → Compute indicators (EMA, MACD, ADX, ATR, etc.)
    3. strategy/   → RegimeDetector scores market (0=ranging, 1=trending)
    4. strategy/   → GridStrategy OR TrendStrategy generates signal
    5. core/       → StateMachine validates transition is allowed
    6. risk/       → RiskGuard checks drawdown/exposure/position limits
    7. execution/  → OrderManager dispatches to exchange
    8. core/       → LedgerEngine records everything (double-entry)

The Brain NEVER calls the Hands. main.py is the event bus.
================================================================================
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

# Load environment variables from .env
from dotenv import load_dotenv
load_dotenv()

# --- Config ---
from config.schema import AppConfig, load_app_config

# --- Core ---
from core.local_ledger import LedgerEngine, get_ledger
from core.notifier import WeChatNotifier
from core.state_machine import StateTransition, SystemState, TradingStateMachine

# --- Monitor ---
from monitor.web_server import MonitorWebServer, TokenRedactFilter, redact_tokens

# --- Data ---
from data.indicators import compute_all, ema as compute_ema, IndicatorBundle
from data.market_data import MarketDataEngine

# --- Strategy ---
from strategy.signal import SignalAction, StrategySignal
from strategy.grid_strategy import GridConfig, GridStatus, GridStrategy
from strategy.trend_strategy import TrendDirection, TrendState, TrendStrategy
from strategy.regime_detector import (
    MacroTrend,
    MarketRegime,
    RegimeDetector,
    RegimeResult,
    classify_macro_trend,
)

# --- Risk ---
from risk.risk_guard import RiskGuard, RiskVerdict, Verdict

# --- Execution ---
from execution.exchange_client import ExchangeClient, OrderRequest
from execution.order_manager import OrderManager, GRID_BUY_PREFIXES

# ---------------------------------------------------------------------------
# Logging Setup
# ---------------------------------------------------------------------------

Path("logs").mkdir(exist_ok=True)

# Rotating log files: new file every hour, keep 72 backups (3 days)
from logging.handlers import TimedRotatingFileHandler

RECENT_LOGS: deque[str] = deque(maxlen=60)


class _MemoryLogHandler(logging.Handler):
    """Lightweight ring buffer capturing recent log lines for the Web UI."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            RECENT_LOGS.append(redact_tokens(self.format(record)))
        except Exception:
            pass


_log_formatter = logging.Formatter("%(asctime)s [%(levelname)-7s] %(name)s: %(message)s")
_token_filter = TokenRedactFilter()

_stdout_handler = logging.StreamHandler(sys.stdout)
_stdout_handler.addFilter(_token_filter)

file_handler = TimedRotatingFileHandler(
    filename="logs/trading_system.log",
    when="H",          # rotate hourly
    interval=1,        # every 1 hour
    backupCount=72,    # keep last 72 hours (3 days)
    encoding="utf-8",
)
file_handler.setFormatter(_log_formatter)
file_handler.addFilter(_token_filter)

memory_handler = _MemoryLogHandler()
memory_handler.setFormatter(_log_formatter)
memory_handler.addFilter(_token_filter)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-7s] %(name)s: %(message)s",
    handlers=[
        _stdout_handler,
        file_handler,
        memory_handler,
    ],
)
logger = logging.getLogger("main")


# ---------------------------------------------------------------------------
# Configuration Loader
# ---------------------------------------------------------------------------

def load_config(config_path: str = "config/settings.json") -> dict:
    """Load and validate system configuration (Pydantic schema → dict)."""
    app_cfg = load_app_config(config_path)
    return app_cfg.model_dump()


# ---------------------------------------------------------------------------
# Trading System Orchestrator
# ---------------------------------------------------------------------------

class TradingSystem:
    """
    Top-level orchestrator for the entire trading system.

    Wires together all components and runs the main event loop:
        data → indicators → regime → strategy → state → risk → execution → ledger
    """

    def __init__(self, config: dict):
        self.app_config: AppConfig = (
            config if isinstance(config, AppConfig) else AppConfig.model_validate(config)
        )
        self.config = self.app_config.model_dump()
        self.running = False

        # --- Initialize Core ---
        self.ledger: LedgerEngine = get_ledger()
        self.state_machine = TradingStateMachine()

        # --- Initialize Data ---
        data_cfg = self.app_config.data
        exchange_cfg = self.app_config.exchange
        use_testnet = exchange_cfg.testnet
        use_futures = exchange_cfg.market == "futures"

        # MarketDataEngine uses mainnet public endpoints (matches mainnet WS; avoids testnet 202/empty history).
        # Binance USD-M Futures 2026 WS migration routes klines exclusively through /market.
        if use_futures:
            data_rest_url = "https://fapi.binance.com"
            ws_url = "wss://fstream.binance.com/market/ws"
        else:
            data_rest_url = "https://api.binance.com"
            ws_url = "wss://stream.binance.com:9443/ws"

        self.primary_interval = data_cfg.primary_interval
        self.trend_interval = data_cfg.trend_interval
        self.grid_capital_pct = self.app_config.trading.grid_capital_pct
        self.trend_capital_pct = self.app_config.trading.trend_capital_pct

        self.data_engine = MarketDataEngine(
            symbols=self.app_config.trading.symbols,
            intervals=data_cfg.kline_intervals,
            primary_interval=self.primary_interval,
            max_klines_per_request=data_cfg.max_klines_per_request,
            ws_reconnect_delay=data_cfg.ws_reconnect_delay_seconds,
            testnet=use_testnet,
            rest_base_url=data_rest_url,
            ws_base_url=ws_url,
        )

        # --- Initialize Strategy ---
        grid_cfg = self.app_config.strategy.grid_trading
        trend_cfg = self.app_config.strategy.trend_following
        regime_cfg = self.app_config.strategy.regime_detection
        mf_cfg = self.app_config.strategy.multi_factor

        # Placeholder capital; dynamically updated from live exchange equity at startup & every tick
        fallback_eq = self.app_config.trading.fallback_equity
        self._cached_live_equity: float = fallback_eq

        self.macro_cfg = self.app_config.strategy.macro_filter

        self.grid_strategy = GridStrategy(
            grid_type=grid_cfg.type,
            upper_bound_pct=grid_cfg.upper_bound_pct,
            lower_bound_pct=grid_cfg.lower_bound_pct,
            grid_levels=grid_cfg.grid_levels,
            profit_per_grid_pct=grid_cfg.profit_per_grid_pct,
            total_capital=fallback_eq * self.grid_capital_pct,
            rebalance_threshold_pct=grid_cfg.rebalance_threshold_pct,
            spot_mode=(grid_cfg.spot_mode and not use_futures),
        )
        self.grid_strategy.grid_stop_loss_pct = grid_cfg.stop_loss_pct

        self.trend_strategy = TrendStrategy(
            ema_fast=trend_cfg.ema_fast,
            ema_slow=trend_cfg.ema_slow,
            macd_signal_period=trend_cfg.macd_signal,
            atr_period=trend_cfg.atr_period,
            atr_multiplier=trend_cfg.atr_multiplier,
            trailing_stop_atr_multiplier=trend_cfg.trailing_stop_atr_multiplier,
            trailing_stop_taper_steps=[
                (s[0], s[1]) for s in trend_cfg.trailing_stop_taper_steps
            ],
            use_multifactor_entry=trend_cfg.use_multifactor_entry,
            mf_min_score=trend_cfg.mf_min_score,
            mf_full_score=trend_cfg.mf_full_score,
            mf_min_size_mult=trend_cfg.mf_min_size_mult,
            mf_max_size_mult=trend_cfg.mf_max_size_mult,
            stop_loss_cooldown_hours=trend_cfg.stop_loss_cooldown_hours,
            trailing_stop_cooldown_hours=trend_cfg.trailing_stop_cooldown_hours,
            risk_per_trade_pct=trend_cfg.risk_per_trade_pct,
            min_adx=trend_cfg.min_adx,
            require_macd_confirm=trend_cfg.require_macd_confirm,
            exit_on_ema_cross=trend_cfg.exit_on_ema_cross,
            allow_short=trend_cfg.allow_short,
        )

        self.regime_detector = RegimeDetector(
            weights=mf_cfg.weights,
            adx_threshold=regime_cfg.adx_threshold,
            volatility_window=regime_cfg.volatility_window,
            volatility_percentile_low=regime_cfg.volatility_percentile_low,
            volatility_percentile_high=regime_cfg.volatility_percentile_high,
            lookback_periods=regime_cfg.lookback_periods,
        )

        # --- Initialize Risk ---
        self.risk_guard = RiskGuard(
            config=self.app_config.risk.model_dump(),
            equity_provider=self._get_equity,
            positions_provider=self._get_positions,
            trade_history_provider=self._get_trade_history,
        )

        # --- Initialize Execution ---
        if use_futures:
            if use_testnet:
                api_key = os.getenv("BINANCE_FUTURES_API_KEY", "") or os.getenv("BINANCE_TESTNET_API_KEY", "")
                api_secret = os.getenv("BINANCE_FUTURES_API_SECRET", "") or os.getenv("BINANCE_TESTNET_API_SECRET", "")
            else:
                api_key = (
                    os.getenv("BINANCE_API_KEY", "")
                    or os.getenv("BINANCE_FUTURES_LIVE_API_KEY", "")
                    or os.getenv("BINANCE_FUTURES_API_KEY", "")
                    or exchange_cfg.api_key
                )
                api_secret = (
                    os.getenv("BINANCE_API_SECRET", "")
                    or os.getenv("BINANCE_FUTURES_LIVE_API_SECRET", "")
                    or os.getenv("BINANCE_FUTURES_API_SECRET", "")
                    or exchange_cfg.api_secret
                )
        else:
            api_key = os.getenv(
                "BINANCE_TESTNET_API_KEY" if use_testnet else "BINANCE_API_KEY", ""
            ) or (exchange_cfg.testnet_api_key if use_testnet else exchange_cfg.api_key)
            api_secret = os.getenv(
                "BINANCE_TESTNET_API_SECRET" if use_testnet else "BINANCE_API_SECRET", ""
            ) or (exchange_cfg.testnet_api_secret if use_testnet else exchange_cfg.api_secret)

        if not api_key or api_key.startswith("your_") or api_key.startswith("YOUR_"):
            logger.warning("  API keys not configured! Set them in .env file")
            logger.warning("  cp .env.example .env  →  edit .env with your keys")

        market_type = exchange_cfg.market
        logger.info(
            f"  Market: {market_type} | Testnet: {use_testnet} | "
            f"Grid={self.primary_interval} ({self.grid_capital_pct*100:.0f}%) | "
            f"Trend={self.trend_interval} ({self.trend_capital_pct*100:.0f}%)"
        )
        logger.info(
            f"  Trend Engine: ContMF4={'ON' if trend_cfg.use_multifactor_entry else 'OFF'} "
            f"(floor={trend_cfg.mf_min_score:.2f}, size={trend_cfg.mf_min_size_mult:.2f}x..{trend_cfg.mf_max_size_mult:.2f}x) | "
            f"SL_cooldown={trend_cfg.stop_loss_cooldown_hours:.1f}h | "
            f"Trail_cooldown={trend_cfg.trailing_stop_cooldown_hours:.1f}h | "
            f"S3_taper={trend_cfg.trailing_stop_taper_steps}"
        )

        self.exchange_client = ExchangeClient(
            api_key=api_key,
            api_secret=api_secret,
            testnet=use_testnet,
            market=market_type,
            recv_window=exchange_cfg.recv_window,
            rate_limit_rps=exchange_cfg.rate_limit_rps,
        )

        self.order_manager = OrderManager(
            exchange_client=self.exchange_client,
            ledger_record_order=self._ledger_record_order,
            ledger_order_open=self._ledger_order_open,
            ledger_update_fill=self._ledger_update_fill,
            ledger_record_trade_open=self._ledger_record_trade_open,
            ledger_record_trade_close=self._ledger_record_trade_close,
            ledger_register_grid=self._ledger_register_grid,
            reconcile_interval=60.0,  # 60s REST fallback; primary fills come via User Data Stream WS
            grid_profit_pct=grid_cfg.profit_per_grid_pct,
            enable_user_stream=True,
            symbols=self.app_config.trading.symbols,
            # Grid fill persistence callbacks
            ledger_grid_buy_fill=self._ledger_grid_buy_fill,
            ledger_grid_sell_placed=self._ledger_grid_sell_placed,
            ledger_grid_sell_filled=self._ledger_grid_sell_filled,
            ledger_grid_reset_sell_placed=self._ledger_grid_reset_sell_placed,
            ledger_get_pending_tp_fills=self._ledger_get_pending_tp_fills,
            ledger_get_tp_attempted_tags=self._ledger_get_tp_attempted_tags,
            ledger_get_grid_fill_by_sell_order=self._ledger_get_grid_fill_by_sell_order,
            ledger_get_order_id_by_exchange=self._ledger_get_order_id_by_exchange,
            on_trend_stop_filled=self._on_trend_stop_filled,
        )

        # --- Per-Symbol State ---
        self._trend_states: Dict[str, TrendState] = {}
        self._grid_configs: Dict[str, GridConfig] = {}
        self._current_regime: Dict[str, MarketRegime] = {}
        self._trend_paused_grid: Dict[str, bool] = {}
        self._macro_trend: Dict[str, MacroTrend] = {}
        self._macro_paused_grid: Dict[str, bool] = {}
        self._macro_liquidated: Dict[str, bool] = {}
        self._short_macro_bearish: Dict[str, bool] = {}
        self._last_prices: Dict[str, float] = {}
        self._cached_futures_positions: List[Dict[str, Any]] = []
        self._futures_positions_synced: bool = False

        # --- Notifications & Live Web Monitor ---
        self._manual_paused: bool = False
        self._open_orders_cache: List[Dict[str, Any]] = []
        self._open_orders_cache_ts: float = 0.0
        self._trades_cache: List[Dict[str, Any]] = []
        self._trades_cache_ts: float = 0.0
        self._klines_cache: Dict[tuple, tuple] = {}
        self.notifier = WeChatNotifier()
        self._monitor_enabled = os.getenv("MONITOR_ENABLED", "true").lower() == "true"
        self.monitor_server: Optional[MonitorWebServer] = (
            MonitorWebServer(
                status_provider=self._build_monitor_snapshot,
                control_handler=self._handle_web_control,
                params_handler=self._handle_web_params,
                orders_provider=self._fetch_open_orders,
                cancel_order_handler=self._handle_web_cancel_order,
                klines_provider=self._fetch_live_klines,
                trades_provider=self._fetch_recent_trades,
            )
            if self._monitor_enabled
            else None
        )

        # --- Statistics ---
        self._tick_count = 0
        self._signal_count = 0
        self._start_time: Optional[float] = None

    # ------------------------------------------------------------------
    # Ledger Callbacks (bridge between execution and core)
    # ------------------------------------------------------------------

    async def _get_equity_async(self) -> float:
        """Return live trading equity (Futures: USDT + unrealized PnL; Spot: USDT + configured base assets)."""
        try:
            balances = await self.exchange_client.get_balances()
            usdt_total = sum(b.total for b in balances if b.asset == "USDT")

            if self.app_config.exchange.market == "futures":
                unrealized = 0.0
                try:
                    positions = await self.exchange_client.get_futures_positions()
                    configured = {s.upper() for s in self.app_config.trading.symbols}
                    live_pos: List[Dict[str, Any]] = []
                    for p in positions:
                        sym_u = str(p.get("symbol", "")).upper()
                        if sym_u not in configured:
                            continue
                        upnl = float(p.get("unRealizedProfit", 0.0) or 0.0)
                        unrealized += upnl
                        amt = float(p.get("positionAmt", 0.0) or 0.0)
                        if abs(amt) > 1e-12:
                            entry_px = float(p.get("entryPrice", 0.0) or 0.0)
                            mark_px = float(p.get("markPrice", 0.0) or entry_px)
                            live_pos.append({
                                "symbol": sym_u,
                                "quantity": amt,
                                "avg_entry_price": entry_px,
                                "current_price": mark_px,
                                "unrealized_pnl": upnl,
                            })
                    self._cached_futures_positions = live_pos
                    self._futures_positions_synced = True
                    await self._reconcile_futures_ghost_positions(live_pos)
                except Exception:
                    pass
                equity = usdt_total + unrealized
            else:
                equity = usdt_total
                for sym in self.app_config.trading.symbols:
                    base = self.exchange_client.get_symbol_info(sym).base_asset
                    qty = sum(b.total for b in balances if b.asset == base)
                    if qty > 0:
                        try:
                            px = await self.exchange_client.get_ticker_price(sym)
                            equity += qty * px
                        except Exception:
                            pass

            if equity > 0:
                self._cached_live_equity = equity
                return equity
            return self._cached_live_equity or self.ledger.get_total_equity()
        except Exception:
            return self._cached_live_equity or self.ledger.get_total_equity()

    def _get_equity(self) -> float:
        """Sync wrapper for RiskGuard: returns latest live equity cache (or ledger fallback)."""
        if self._cached_live_equity > 0:
            return self._cached_live_equity
        return self.ledger.get_total_equity()

    def _on_trend_stop_filled(self, symbol: str, fill_price: float, fill_qty: float) -> None:
        """Called by OrderManager when an exchange-side trend_sl_* order executes."""
        old_state = self._trend_states.get(symbol)
        pnl_pct = 0.0
        is_hard_sl = False
        if old_state and old_state.is_active and old_state.entry_price > 0:
            if old_state.direction.value == "SHORT":
                pnl_pct = (old_state.entry_price - fill_price) / old_state.entry_price * 100.0
                is_hard_sl = (
                    old_state.trailing_stop_price <= 0
                    or old_state.trailing_stop_price >= old_state.stop_loss_price
                )
            else:
                pnl_pct = (fill_price - old_state.entry_price) / old_state.entry_price * 100.0
                is_hard_sl = old_state.trailing_stop_price <= old_state.stop_loss_price
            self.risk_guard.register_trade_result(pnl_pct)
        now_iso = datetime.now(timezone.utc).isoformat()
        is_trailing_exit = bool(old_state and old_state.is_active and not is_hard_sl)
        sl_ts = (
            now_iso
            if is_hard_sl
            else (old_state.last_stop_loss_time if old_state else None)
        )
        tr_ts = (
            now_iso
            if is_trailing_exit
            else (old_state.last_trailing_exit_time if old_state else None)
        )
        tr_dir = (
            old_state.direction.value
            if is_trailing_exit and old_state is not None
            else (old_state.last_trailing_exit_direction if old_state else None)
        )
        self._trend_states[symbol] = TrendState.flat(
            symbol,
            last_stop_loss_time=sl_ts,
            last_trailing_exit_time=tr_ts,
            last_trailing_exit_direction=tr_dir,
        )
        cd_note = ""
        if is_hard_sl and self.trend_strategy.stop_loss_cooldown_hours > 0:
            cd_note = f" (SL cooldown armed: {self.trend_strategy.stop_loss_cooldown_hours:.1f}h)"
        elif is_trailing_exit and self.trend_strategy.trailing_stop_cooldown_hours > 0:
            cd_note = (
                f" (trailing same-dir cooldown armed: "
                f"{self.trend_strategy.trailing_stop_cooldown_hours:.1f}h {tr_dir})"
            )
        logger.info(
            f"Trend state reset to FLAT for {symbol} after exchange stop-loss @ {fill_price}{cd_note}"
        )
        self.notifier.send_background(
            title=f"趋势止损成交 · {symbol}",
            body=(
                f"- 成交价: `{fill_price:.5f}`\n"
                f"- 数量: `{fill_qty}`\n"
                f"- 估算盈亏: `{pnl_pct:+.2f}%`\n"
                f"- 当前净值: `${self._cached_live_equity:.2f}`"
            ),
            level="SUCCESS" if pnl_pct >= 0 else "WARN",
        )

    async def _reconcile_futures_ghost_positions(
        self, live_pos: List[Dict[str, Any]]
    ) -> None:
        """
        Self-heal local Futures TrendState against authoritative exchange positions.

        Handles two real-world mainnet cases:
          1. Exchange-side Algo STOP_MARKET filled (or user closed manually on Binance App)
             without a matching WS `trend_sl_` clientOrderId event -> reset to FLAT,
             cancel any stale `trend_sl_` orders, arm SL cooldown if hard stop, unfreeze Grid.
          2. User partially closed externally on Binance App -> shrink local `position_size`
             to match the true remaining exchange quantity.
        """
        if self.app_config.exchange.market != "futures":
            return
        pos_by_sym = {p["symbol"]: p for p in live_pos}
        now_dt = datetime.now(timezone.utc)

        for sym in self.app_config.trading.symbols:
            p = pos_by_sym.get(sym.upper())
            amt = float(p["quantity"]) if p else 0.0

            # Self-heal any phantom pending grid_fills whenever exchange holds NO open LONG (flat or SHORT)
            if amt <= 1e-12:
                try:
                    await self.order_manager.reconcile_futures_stale_grid_fills(
                        sym, open_long_qty=0.0, mark_price=self._last_prices.get(sym, 0.0)
                    )
                except Exception:
                    pass

            ts = self._trend_states.get(sym)
            if ts is None or not ts.is_active:
                continue

            # Grace period (30s) for brand-new entries before REST positionRisk reflects them
            if ts.entry_time:
                try:
                    entry_dt = datetime.fromisoformat(ts.entry_time)
                    if entry_dt.tzinfo is None:
                        entry_dt = entry_dt.replace(tzinfo=timezone.utc)
                    if (now_dt - entry_dt).total_seconds() < 30.0:
                        continue
                except ValueError:
                    pass

            is_short = ts.direction == TrendDirection.SHORT
            gone = (amt >= -1e-12) if is_short else (amt <= 1e-12)

            if gone:
                est_px = (
                    self._last_prices.get(sym, 0.0)
                    or (ts.trailing_stop_price if ts.trailing_stop_price > 0 else ts.stop_loss_price)
                    or ts.entry_price
                )
                logger.warning(
                    f"Self-healing ghost Futures {ts.direction.value} for {sym}: "
                    f"local qty={ts.position_size:.2f} but exchange positionAmt={amt:.4f}. "
                    f"Resetting to FLAT and cancelling stale trend_sl_ orders."
                )
                try:
                    await self.order_manager._cancel_orders_by_prefix(sym, ("trend_sl_",))
                except Exception as e:
                    logger.warning(f"Ghost cleanup cancel trend_sl_ failed for {sym}: {e}")
                self._on_trend_stop_filled(sym, est_px, ts.position_size)
                self._open_orders_cache_ts = 0.0
            else:
                live_abs = abs(amt)
                if ts.position_size > 0 and live_abs < ts.position_size * 0.99:
                    logger.warning(
                        f"External partial reduction detected for {sym} {ts.direction.value}: "
                        f"syncing local trend qty {ts.position_size:.2f} -> {live_abs:.2f}"
                    )
                    ts.position_size = live_abs

    def _build_monitor_snapshot(self) -> Dict:
        """Build a JSON-serializable live status snapshot for MonitorWebServer."""
        eq = self._cached_live_equity or self.ledger.get_total_equity()
        init_eq = getattr(self, "_initial_equity", eq) or eq
        pnl_usd = eq - init_eq
        pnl_pct = (pnl_usd / init_eq * 100.0) if init_eq > 0 else 0.0
        uptime = (time.time() - self._start_time) if self._start_time else 0.0

        pos_by_sym = {
            str(p.get("symbol", "")).upper(): p
            for p in getattr(self, "_cached_futures_positions", [])
        }
        is_futures = self.app_config.exchange.market == "futures"
        total_upnl_usd = 0.0
        total_pos_cost = 0.0

        sym_rows = []
        for sym in self.app_config.trading.symbols:
            ts = self._trend_states.get(sym, TrendState.flat(sym))
            eff_stop = 0.0
            if ts.is_active:
                if ts.direction.value == "LONG":
                    eff_stop = max(ts.stop_loss_price, ts.trailing_stop_price)
                else:
                    cands = [p for p in (ts.stop_loss_price, ts.trailing_stop_price) if p > 0]
                    eff_stop = min(cands) if cands else 0.0
            ws_px = self.data_engine.get_latest_price_sync(sym)
            if ws_px > 0 and self.data_engine.get_data_age(sym) < 15.0:
                live_px = ws_px
            else:
                live_px = self._last_prices.get(sym, 0.0) or ws_px

            # Pending grid inventory unrealized PnL (Spot lots or Futures grid longs)
            grid_qty = 0.0
            grid_cost = 0.0
            grid_upnl = 0.0
            try:
                pending_fills = self._ledger_get_pending_tp_fills(sym)
                for f in pending_fills:
                    bq = float(f.get("buy_qty", 0.0) or 0.0)
                    bp = float(f.get("buy_price", 0.0) or 0.0)
                    if bq > 0 and bp > 0:
                        grid_qty += bq
                        grid_cost += bq * bp
                if grid_qty > 0 and live_px > 0:
                    grid_upnl = grid_qty * live_px - grid_cost
            except Exception:
                pass

            # Total symbol unrealized PnL (Futures live exchange pos; Spot grid + trend lots)
            upnl_usd = 0.0
            pos_cost = 0.0
            if is_futures:
                fpos = pos_by_sym.get(sym.upper())
                if fpos is not None:
                    amt = float(fpos.get("quantity", 0.0) or 0.0)
                    ep = float(fpos.get("avg_entry_price", 0.0) or 0.0)
                    if abs(amt) > 1e-12 and ep > 0:
                        pos_cost = abs(amt) * ep
                        if live_px > 0:
                            upnl_usd = (live_px - ep) * amt
                        else:
                            upnl_usd = float(fpos.get("unrealized_pnl", 0.0) or 0.0)
                elif ts.is_active and ts.entry_price > 0 and ts.position_size > 0 and live_px > 0:
                    pos_cost = ts.entry_price * ts.position_size
                    sign = 1.0 if ts.direction.value == "LONG" else -1.0
                    upnl_usd = (live_px - ts.entry_price) * ts.position_size * sign
            else:
                upnl_usd = grid_upnl
                pos_cost = grid_cost
                if ts.is_active and ts.entry_price > 0 and ts.position_size > 0 and live_px > 0:
                    t_cost = ts.entry_price * ts.position_size
                    sign = 1.0 if ts.direction.value == "LONG" else -1.0
                    upnl_usd += (live_px - ts.entry_price) * ts.position_size * sign
                    pos_cost += t_cost

            upnl_pct = (upnl_usd / pos_cost * 100.0) if pos_cost > 0 else 0.0
            total_upnl_usd += upnl_usd
            total_pos_cost += pos_cost

            sym_rows.append({
                "symbol": sym,
                "price": live_px,
                "regime": self._current_regime.get(sym, MarketRegime.RANGING).value,
                "macro_1h": self._macro_trend.get(sym, MacroTrend.NEUTRAL).value,
                "short_macro_bear": self._short_macro_bearish.get(sym, False),
                "trend_direction": ts.direction.value,
                "trend_entry": ts.entry_price,
                "trend_stop": eff_stop,
                "trend_qty": ts.position_size,
                "grid_qty": round(grid_qty, 6),
                "grid_unrealized_pnl_usd": round(grid_upnl, 4),
                "unrealized_pnl_usd": round(upnl_usd, 4),
                "unrealized_pnl_pct": round(upnl_pct, 3),
                "grid_active": sym in self._grid_configs,
                "grid_paused": (
                    self._manual_paused
                    or (ts.is_active and ts.direction.value == "SHORT")
                    or self._macro_paused_grid.get(sym, False)
                    or self._trend_paused_grid.get(sym, False)
                ),
            })

        total_upnl_pct = (total_upnl_usd / total_pos_cost * 100.0) if total_pos_cost > 0 else 0.0
        wallet_balance = eq - total_upnl_usd if is_futures else eq

        recent_trades = []
        try:
            for t in self.ledger.get_trade_history(limit=25):
                recent_trades.append({
                    "entry_time": str(t.entry_time or ""),
                    "symbol": t.symbol,
                    "side": t.side,
                    "entry_price": float(t.entry_price or 0.0),
                    "exit_price": float(t.exit_price or 0.0),
                    "quantity": float(t.quantity or 0.0),
                    "pnl_realized": float(t.pnl_realized or 0.0),
                    "status": t.status,
                })
        except Exception:
            pass

        eq_history = []
        try:
            snaps = self.ledger.get_equity_curve(limit=120)
            eq_history = [
                {"ts": str(s.get("timestamp", "")), "equity": float(s.get("total_equity", eq))}
                for s in snaps
            ]
        except Exception:
            pass

        return {
            "running": self.running,
            "paused": self._manual_paused,
            "state": self.state_machine.state.value,
            "market": self.app_config.exchange.market,
            "testnet": self.app_config.exchange.testnet,
            "leverage": self.app_config.trading.leverage,
            "equity": round(eq, 4),
            "wallet_balance": round(wallet_balance, 4),
            "unrealized_pnl_usd": round(total_upnl_usd, 4),
            "unrealized_pnl_pct": round(total_upnl_pct, 3),
            "initial_equity": round(init_eq, 4),
            "pnl_usd": round(pnl_usd, 4),
            "pnl_pct": round(pnl_pct, 3),
            "uptime_sec": int(uptime),
            "tick_count": self._tick_count,
            "signal_count": self._signal_count,
            "wechat_enabled": self.notifier.enabled,
            "server_time": datetime.now(timezone.utc).isoformat(),
            "risk": self.risk_guard.get_risk_summary(),
            "params": self._get_tunable_params(),
            "symbols": sym_rows,
            "recent_trades": recent_trades,
            "equity_history": eq_history,
            "recent_logs": list(RECENT_LOGS)[-50:],
        }

    def _get_tunable_params(self) -> Dict[str, Any]:
        """Return current values of Web-UI hot-reloadable parameters."""
        return {
            "grid_capital_pct": round(float(self.grid_capital_pct), 4),
            "trend_capital_pct": round(float(self.trend_capital_pct), 4),
            "max_drawdown_pct": round(float(self.risk_guard.max_drawdown_pct), 2),
            "max_daily_loss_pct": round(float(self.risk_guard.max_daily_loss_pct), 2),
            "risk_per_trade_pct": round(float(self.trend_strategy.risk_per_trade_pct), 2),
            "profit_per_grid_pct": round(float(self.grid_strategy.profit_per_grid_pct), 2),
            "bear_exit_depth_pct": round(float(self.macro_cfg.bear_exit_depth_pct), 2),
            "allow_short": bool(self.trend_strategy.allow_short),
        }

    async def _handle_web_control(self, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Execute validated remote control actions from the Web UI."""
        if action == "pause":
            self._manual_paused = True
            self.state_machine.pause(reason="web_ui_manual_pause")
            logger.warning("WEB CONTROL [AUDIT]: System PAUSED by user (new entries halted; stops/TPs active)")
            self.notifier.send_background(
                title="Web 远程操作：已暂停开新仓",
                body=f"- 状态: `PAUSED`（已有持仓止损与网格 TP 仍受守护）\n- 当前净值: `${self._cached_live_equity:.2f}`",
                level="WARN",
            )
            return {"ok": True, "paused": True, "message": "已暂停开新仓（已有持仓止损与 TP 仍在守护中）"}

        if action == "resume":
            self._manual_paused = False
            self.state_machine.resume()
            logger.info("WEB CONTROL [AUDIT]: System RESUMED by user")
            self.notifier.send_background(
                title="Web 远程操作：已恢复自动开仓",
                body=f"- 状态: `ACTIVE`\n- 当前净值: `${self._cached_live_equity:.2f}`",
                level="SUCCESS",
            )
            return {"ok": True, "paused": False, "message": "已恢复自动开仓"}

        if action == "reset_risk":
            eq = await self._get_equity_async()
            self._initial_equity = eq
            self.risk_guard.reset_risk_state(eq)
            logger.warning(f"WEB CONTROL [AUDIT]: RiskGuard reset to live equity ${eq:.2f}")
            self.notifier.send_background(
                title="Web 远程操作：风控基准已重置",
                body=f"- 新基准净值: `${eq:.2f}`\n- 熔断器状态: `已解除`",
                level="WARN",
            )
            return {"ok": True, "equity": round(eq, 4), "message": f"风控高点与熔断已重置至当前净值 ${eq:.2f}"}

        if action == "emergency_stop":
            if str(payload.get("confirm", "")).strip() != "STOP":
                raise ValueError("Confirmation 'STOP' required for emergency_stop")
            self._manual_paused = True
            logger.error("WEB CONTROL [AUDIT]: EMERGENCY STOP triggered! Cancelling orders & liquidating positions...")
            for sym in self.app_config.trading.symbols:
                # 1. Close active trend position if any
                ts = self._trend_states.get(sym)
                if ts is not None and ts.is_active:
                    try:
                        stop_sig = StrategySignal(
                            action=SignalAction.STOP_TREND,
                            symbol=sym,
                            score=1.0,
                            metadata={
                                "direction": ts.direction.value,
                                "position_size": ts.position_size,
                                "entry_price": ts.entry_price,
                                "exit_reason": "web_emergency_stop",
                                "pnl_pct": 0.0,
                            },
                            strategy_id="WebControl",
                        )
                        await self.order_manager.dispatch_signal(stop_sig)
                        self._trend_states[sym] = TrendState.flat(sym)
                    except Exception as e:
                        logger.error(f"Emergency trend close failed for {sym}: {e}")

                # 2. Stop & liquidate grid inventory
                try:
                    grid_sig = StrategySignal(
                        action=SignalAction.STOP_GRID,
                        symbol=sym,
                        score=1.0,
                        metadata={
                            "grid_id": self._grid_configs[sym].grid_id if sym in self._grid_configs else "",
                            "reason": "web_emergency_stop",
                            "liquidate_inventory": True,
                        },
                        strategy_id="WebControl",
                    )
                    await self.order_manager.dispatch_signal(grid_sig)
                    self._grid_configs.pop(sym, None)
                except Exception as e:
                    logger.error(f"Emergency grid liquidate failed for {sym}: {e}")

                # 3. Cancel any remaining open orders on exchange
                try:
                    await self.exchange_client.cancel_all_orders(sym)
                except Exception as e:
                    logger.error(f"Emergency cancel_all_orders failed for {sym}: {e}")

            self.state_machine.pause(reason="web_emergency_stop")
            await self.notifier.send(
                title="⚠️ Web 远程紧急全平停机已执行",
                body=(
                    f"- 标的: `{', '.join(self.app_config.trading.symbols)}`\n"
                    f"- 已撤销全部挂单、市价平仓并进入 `PAUSED` 状态\n"
                    f"- 当前净值: `${self._cached_live_equity:.2f}`"
                ),
                level="ERROR",
            )
            return {"ok": True, "paused": True, "message": "已执行紧急撤单全平，系统进入暂停状态"}

        if action == "close_position":
            return await self._handle_manual_close_position(payload)

        raise ValueError(f"Unknown control action: {action}")

    async def _handle_manual_close_position(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        Manually close a percentage (1..100%) of a symbol's live position from the Web UI.

        Futures safety guarantees:
          - Queries live exchange position directly (never relies on stale cache).
          - Uses `reduce_only=True` market order with `trend_manual_*` clientOrderId.
          - Promotes to 100% full close if remaining quantity would fall below exchange minNotional.
          - On partial close: immediately cancels old `trend_sl_*` and re-arms a fresh
            `trend_sl_*` algo stop-loss for the exact remaining quantity.
          - On full close: cancels `trend_sl_*` and resets TrendState to FLAT so Grid can resume.
        """
        sym = str(payload.get("symbol", "")).upper().strip()
        allowed_syms = {s.upper() for s in self.app_config.trading.symbols}
        if not sym or sym not in allowed_syms:
            raise ValueError(f"无效或未配置的币种: {sym}")

        try:
            pct = float(payload.get("pct", 100.0))
        except (TypeError, ValueError):
            raise ValueError("平仓比例 pct 必须是有效数字 (1 ~ 100)")
        if pct <= 0.0 or pct > 100.0:
            raise ValueError(f"平仓比例必须在 (0, 100] 之间，收到: {pct}")

        sym_info = self.exchange_client.get_symbol_info(sym)
        live_px = self._last_prices.get(sym, 0.0)
        if live_px <= 0:
            try:
                live_px = await self.exchange_client.get_ticker_price(sym)
            except Exception:
                live_px = 0.0

        ts = self._trend_states.get(sym, TrendState.flat(sym))

        if self.app_config.exchange.market == "futures":
            positions = await self.exchange_client.get_futures_positions(sym)
            pos_row = next(
                (p for p in positions if str(p.get("symbol", "")).upper() == sym),
                None,
            )
            amt = float(pos_row.get("positionAmt", 0.0) or 0.0) if pos_row else 0.0
            if abs(amt) <= 1e-12:
                raise ValueError(f"{sym} 当前交易所无实盘持仓可平")

            direction = "LONG" if amt > 0 else "SHORT"
            close_side = "SELL" if amt > 0 else "BUY"
            total_qty = abs(amt)
            entry_px = float(pos_row.get("entryPrice", 0.0) or 0.0) or ts.entry_price
            mark_px = float(pos_row.get("markPrice", 0.0) or 0.0) or live_px or entry_px

            is_full = pct >= 99.9
            close_qty = sym_info.floor_qty(total_qty if is_full else total_qty * (pct / 100.0))
            rem_qty = sym_info.floor_qty(max(0.0, total_qty - close_qty))

            # Dust protection: if leftover would be below exchange minNotional, promote to 100% full close
            if not is_full and (rem_qty <= 0 or (mark_px > 0 and not sym_info.is_valid_order(mark_px, rem_qty))):
                is_full = True
                close_qty = sym_info.floor_qty(total_qty)
                rem_qty = 0.0

            if close_qty <= 0 or (
                not is_full and mark_px > 0 and not sym_info.is_valid_order(mark_px, close_qty)
            ):
                raise ValueError(
                    f"本次平仓数量 {close_qty} 金额低于交易所最小下单额 "
                    f"(${float(sym_info.min_notional):.2f})，请提高平仓比例或选择 100% 全平"
                )

            # 1. Cancel existing trend_sl_* (and tp_* on full close) before closing to avoid stale-qty conflicts
            try:
                prefixes = ("trend_sl_", "tp_") if is_full else ("trend_sl_",)
                await self.order_manager._cancel_orders_by_prefix(sym, prefixes)
            except Exception as e:
                logger.warning(f"Manual close: could not cancel old orders for {sym}: {e}")

            # 2. Execute reduceOnly market close
            cid = f"trend_manual_{uuid.uuid4().hex[:10]}"
            resp = await self.exchange_client.place_order(
                OrderRequest(
                    symbol=sym,
                    side=close_side,
                    order_type="MARKET",
                    quantity=close_qty,
                    client_order_id=cid,
                    reduce_only=True,
                )
            )
            exec_qty = resp.executed_qty if resp.executed_qty > 0 else close_qty
            avg_px = float((resp.raw_response or {}).get("avgPrice") or 0.0)
            if avg_px <= 0 and resp.executed_qty > 0 and resp.cummulative_quote_qty > 0:
                avg_px = resp.cummulative_quote_qty / resp.executed_qty
            fill_px = avg_px if avg_px > 0 else (resp.price if resp.price > 0 else mark_px)
            actual_rem = sym_info.floor_qty(max(0.0, total_qty - exec_qty))

            if entry_px > 0 and fill_px > 0:
                est_pnl = (
                    (entry_px - fill_px) * exec_qty
                    if direction == "SHORT"
                    else (fill_px - entry_px) * exec_qty
                )
                est_pnl_pct = (
                    (entry_px - fill_px) / entry_px * 100.0
                    if direction == "SHORT"
                    else (fill_px - entry_px) / entry_px * 100.0
                )
            else:
                est_pnl, est_pnl_pct = 0.0, 0.0

            new_sl_px = 0.0
            if actual_rem <= 0 or (mark_px > 0 and not sym_info.is_valid_order(mark_px, actual_rem)):
                # Full close
                actual_rem = 0.0
                self._trend_states[sym] = TrendState.flat(
                    sym, last_stop_loss_time=ts.last_stop_loss_time
                )
                if direction == "LONG":
                    await self.order_manager.reconcile_futures_stale_grid_fills(
                        sym, open_long_qty=0.0, mark_price=fill_px
                    )
            else:
                # Partial close -> update local qty & re-arm trend_sl_ for exact remaining qty
                if ts.is_active:
                    ts.position_size = actual_rem
                    if direction == "SHORT":
                        cands = [p for p in (ts.stop_loss_price, ts.trailing_stop_price) if p > 0]
                        eff_sl = min(cands) if cands else 0.0
                        if eff_sl <= fill_px:
                            eff_sl = round(fill_px * 1.03, 8)
                    else:
                        eff_sl = max(ts.stop_loss_price, ts.trailing_stop_price)
                        if eff_sl <= 0 or eff_sl >= fill_px:
                            eff_sl = round(fill_px * 0.97, 8)
                    new_sl_px = eff_sl
                    try:
                        await self.order_manager._place_trend_stop_order(
                            symbol=sym,
                            direction=direction,
                            stop_price=new_sl_px,
                            quantity=actual_rem,
                            trade_id=getattr(self.order_manager, "_active_trend_trade_id", {}).get(sym, ""),
                        )
                    except Exception as e:
                        logger.error(f"Manual partial close re-arm trend_sl_ failed for {sym}: {e}")
                        new_sl_px = 0.0

            self._open_orders_cache_ts = 0.0
            try:
                await self._get_equity_async()
            except Exception:
                pass

            action_label = "全平" if actual_rem <= 0 else f"减仓 {pct:.0f}%"
            sl_msg = f"\n- 剩余止损单已更新: `{actual_rem:.2f} @ {new_sl_px:.5f}`" if new_sl_px > 0 else ""
            logger.warning(
                f"WEB CONTROL [AUDIT]: Manual close {sym} {direction} ({action_label}): "
                f"closed={exec_qty:.2f} @ {fill_px:.5f}, estPnL=${est_pnl:+.2f} ({est_pnl_pct:+.2f}%), "
                f"remaining={actual_rem:.2f}, new_sl={new_sl_px:.5f}"
            )
            self.notifier.send_background(
                title=f"Web 手动{action_label} · {sym} {direction}",
                body=(
                    f"- 平仓数量: `{exec_qty:.2f}` @ `{fill_px:.5f}`\n"
                    f"- 估算盈亏: `{est_pnl:+.2f} USDT ({est_pnl_pct:+.2f}%)`\n"
                    f"- 剩余持仓: `{actual_rem:.2f}`{sl_msg}\n"
                    f"- 当前净值: `${self._cached_live_equity:.2f}`"
                ),
                level="SUCCESS" if est_pnl >= 0 else "WARN",
            )
            return {
                "ok": True,
                "symbol": sym,
                "direction": direction,
                "closed_qty": exec_qty,
                "fill_price": fill_px,
                "est_pnl_usd": round(est_pnl, 4),
                "remaining_qty": actual_rem,
                "new_stop_loss": new_sl_px,
                "message": (
                    f"已手动{action_label} {sym} {direction}：{exec_qty:.2f} @ {fill_px:.5f}"
                    f"（估算 {est_pnl:+.2f} USDT），剩余 {actual_rem:.2f}"
                    + (f"，止损单已同步为 {actual_rem:.2f}@{new_sl_px:.5f}" if new_sl_px > 0 else "（已空仓）")
                ),
            }

        # --- Spot mode manual sell ---
        balances = await self.exchange_client.get_balances()
        base_bal = next((b for b in balances if b.asset == sym_info.base_asset), None)
        total_avail = base_bal.total if base_bal else 0.0
        if total_avail <= 0:
            raise ValueError(f"{sym} 当前现货账户无可用 {sym_info.base_asset} 持仓可平")

        is_full = pct >= 99.9
        close_qty = sym_info.floor_qty(total_avail if is_full else total_avail * (pct / 100.0))
        if close_qty <= 0 or (live_px > 0 and not sym_info.is_valid_order(live_px, close_qty)):
            raise ValueError(f"卖出数量 {close_qty} 低于交易所最小下单额")

        try:
            prefixes = ("trend_sl_", "tp_") if is_full else ("trend_sl_",)
            await self.order_manager._cancel_orders_by_prefix(sym, prefixes)
        except Exception as e:
            logger.warning(f"Manual spot close cancel orders failed: {e}")

        cid = f"trend_manual_{uuid.uuid4().hex[:10]}"
        resp = await self.exchange_client.place_order(
            OrderRequest(
                symbol=sym,
                side="SELL",
                order_type="MARKET",
                quantity=close_qty,
                client_order_id=cid,
            )
        )
        exec_qty = resp.executed_qty if resp.executed_qty > 0 else close_qty
        avg_px = float((resp.raw_response or {}).get("avgPrice") or 0.0)
        if avg_px <= 0 and resp.executed_qty > 0 and resp.cummulative_quote_qty > 0:
            avg_px = resp.cummulative_quote_qty / resp.executed_qty
        fill_px = avg_px if avg_px > 0 else (resp.price if resp.price > 0 else live_px)
        rem_qty = sym_info.floor_qty(max(0.0, total_avail - exec_qty))

        if ts.is_active:
            if is_full or rem_qty <= 0:
                self._trend_states[sym] = TrendState.flat(
                    sym, last_stop_loss_time=ts.last_stop_loss_time
                )
            else:
                ts.position_size = min(ts.position_size, rem_qty)
                eff_sl = max(ts.stop_loss_price, ts.trailing_stop_price)
                if eff_sl > 0 and eff_sl < fill_px and ts.position_size > 0:
                    try:
                        await self.order_manager._place_trend_stop_order(
                            symbol=sym, direction="LONG", stop_price=eff_sl, quantity=ts.position_size
                        )
                    except Exception:
                        pass

        self._open_orders_cache_ts = 0.0
        logger.warning(f"WEB CONTROL [AUDIT]: Manual Spot SELL {sym} qty={exec_qty:.2f} @ {fill_px:.5f}")
        return {
            "ok": True,
            "symbol": sym,
            "direction": "LONG",
            "closed_qty": exec_qty,
            "fill_price": fill_px,
            "remaining_qty": rem_qty,
            "message": f"已手动卖出 {sym} {exec_qty:.2f} @ {fill_px:.5f}，剩余 {rem_qty:.2f}",
        }

    async def _handle_web_params(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        """Validate and hot-apply safe strategy/risk parameters from the Web UI."""
        if not isinstance(updates, dict) or not updates:
            raise ValueError("Empty parameter payload")

        bounds = {
            "grid_capital_pct": (0.10, 0.75),
            "trend_capital_pct": (0.10, 0.75),
            "max_drawdown_pct": (5.0, 35.0),
            "max_daily_loss_pct": (2.0, 15.0),
            "risk_per_trade_pct": (0.5, 5.0),
            "profit_per_grid_pct": (0.8, 3.0),
            "bear_exit_depth_pct": (0.0, 15.0),
        }

        validated: Dict[str, Any] = {}
        for key, (lo, hi) in bounds.items():
            if key in updates and updates[key] is not None:
                try:
                    val = float(updates[key])
                except (TypeError, ValueError):
                    raise ValueError(f"Invalid numeric value for {key}")
                if val < lo or val > hi:
                    raise ValueError(f"{key} must be between {lo} and {hi} (got {val})")
                validated[key] = val

        new_grid_pct = validated.get("grid_capital_pct", self.grid_capital_pct)
        new_trend_pct = validated.get("trend_capital_pct", self.trend_capital_pct)
        if new_grid_pct + new_trend_pct > 0.95 + 1e-9:
            raise ValueError(
                f"grid_capital_pct + trend_capital_pct must be <= 0.95 (got {new_grid_pct + new_trend_pct:.2f})"
            )

        if "allow_short" in updates and updates["allow_short"] is not None:
            allow_short = bool(updates["allow_short"])
            if allow_short and self.app_config.exchange.market == "spot":
                raise ValueError("Spot mode does not allow shorting")
            validated["allow_short"] = allow_short

        if not validated:
            raise ValueError("No recognized tunable parameters provided")

        # Apply hot-reload changes
        changes = []
        if "grid_capital_pct" in validated:
            self.grid_capital_pct = validated["grid_capital_pct"]
            changes.append(f"grid_capital_pct={self.grid_capital_pct:.2f}")
        if "trend_capital_pct" in validated:
            self.trend_capital_pct = validated["trend_capital_pct"]
            changes.append(f"trend_capital_pct={self.trend_capital_pct:.2f}")
        if "max_drawdown_pct" in validated:
            self.risk_guard.max_drawdown_pct = validated["max_drawdown_pct"]
            self._equity_stop_pct = validated["max_drawdown_pct"]
            changes.append(f"max_drawdown_pct={self.risk_guard.max_drawdown_pct:.1f}%")
        if "max_daily_loss_pct" in validated:
            self.risk_guard.max_daily_loss_pct = validated["max_daily_loss_pct"]
            changes.append(f"max_daily_loss_pct={self.risk_guard.max_daily_loss_pct:.1f}%")
        if "risk_per_trade_pct" in validated:
            self.trend_strategy.risk_per_trade_pct = validated["risk_per_trade_pct"]
            changes.append(f"risk_per_trade_pct={self.trend_strategy.risk_per_trade_pct:.2f}%")
        if "profit_per_grid_pct" in validated:
            self.grid_strategy.profit_per_grid_pct = validated["profit_per_grid_pct"]
            self.order_manager.grid_profit_pct = validated["profit_per_grid_pct"]
            changes.append(f"profit_per_grid_pct={self.grid_strategy.profit_per_grid_pct:.2f}%")
        if "bear_exit_depth_pct" in validated:
            self.macro_cfg.bear_exit_depth_pct = validated["bear_exit_depth_pct"]
            changes.append(f"bear_exit_depth_pct={self.macro_cfg.bear_exit_depth_pct:.1f}%")
        if "allow_short" in validated:
            self.trend_strategy.allow_short = validated["allow_short"]
            changes.append(f"allow_short={self.trend_strategy.allow_short}")

        summary = ", ".join(changes)
        logger.warning(f"WEB PARAMS [AUDIT]: Hot-reloaded parameters: {summary}")
        self.notifier.send_background(
            title="Web 远程操作：策略参数已热更新",
            body="\n".join(f"- `{c}`" for c in changes),
            level="INFO",
        )
        return {
            "ok": True,
            "message": f"参数已热生效（{len(changes)} 项）",
            "params": self._get_tunable_params(),
        }

    @staticmethod
    def _classify_order_tag(client_order_id: str) -> str:
        cid = (client_order_id or "").lower()
        if cid.startswith("trend_sl_"):
            return "趋势止损SL"
        if cid.startswith("trend_"):
            return "趋势单"
        if cid.startswith("tp_"):
            return "网格止盈TP"
        if cid.startswith(("grid_", "co_", "rebuy_")):
            return "网格买单"
        return "手动/其他"

    async def _fetch_open_orders(self, force: bool = False) -> List[Dict[str, Any]]:
        """Fetch live open orders from exchange (4s TTL cache to protect API rate limits)."""
        now = time.time()
        if not force and (now - self._open_orders_cache_ts) < 4.0:
            return self._open_orders_cache

        rows: List[Dict[str, Any]] = []
        for sym in self.app_config.trading.symbols:
            try:
                raw_orders = await self.exchange_client.get_open_orders(sym)
            except Exception as e:
                logger.debug(f"Failed to fetch open orders for {sym}: {e}")
                continue
            for o in raw_orders:
                px = float(o.get("price") or 0.0)
                if px <= 0:
                    px = float(o.get("stopPrice") or 0.0)
                ts_ms = o.get("time") or o.get("updateTime") or 0
                try:
                    t_str = (
                        datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=timezone.utc).isoformat()
                        if ts_ms
                        else ""
                    )
                except Exception:
                    t_str = ""
                cid = str(o.get("clientOrderId", ""))
                rows.append({
                    "symbol": str(o.get("symbol", sym)),
                    "order_id": str(o.get("orderId", "")),
                    "client_order_id": cid,
                    "tag": self._classify_order_tag(cid),
                    "side": str(o.get("side", "")),
                    "type": str(o.get("type", "")),
                    "price": px,
                    "orig_qty": float(o.get("origQty", 0.0)),
                    "executed_qty": float(o.get("executedQty", 0.0)),
                    "reduce_only": bool(o.get("reduceOnly", False)),
                    "time": t_str,
                })

        # Sort like an order book: SELL descending (high->low), then BUY descending
        rows.sort(key=lambda r: (r["symbol"], 0 if r["side"] == "SELL" else 1, -r["price"]))
        self._open_orders_cache = rows
        self._open_orders_cache_ts = now
        return rows

    async def _handle_web_cancel_order(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Cancel a single open order or all open orders from the Web UI."""
        allowed_syms = {s.upper() for s in self.app_config.trading.symbols}
        if payload.get("cancel_all"):
            req_sym = str(payload.get("symbol", "ALL")).upper().strip()
            targets = list(self.app_config.trading.symbols) if req_sym == "ALL" else [req_sym]
            for s in targets:
                if s.upper() not in allowed_syms:
                    raise ValueError(f"Symbol {s} is not configured in this bot")
            for s in targets:
                await self.exchange_client.cancel_all_orders(s)
            self._open_orders_cache_ts = 0.0
            logger.warning(f"WEB ORDER [AUDIT]: Cancelled ALL open orders for {targets}")
            self.notifier.send_background(
                title="Web 远程操作：一键撤销全部挂单",
                body=f"- 标的: `{', '.join(targets)}`\n- 说明: 仅撤单，未平仓",
                level="WARN",
            )
            return {"ok": True, "message": f"已撤销 {', '.join(targets)} 全部挂单"}

        sym = str(payload.get("symbol", "")).upper().strip()
        order_id = str(payload.get("order_id", "")).strip() or None
        client_order_id = str(payload.get("client_order_id", "")).strip() or None
        if not sym or sym not in allowed_syms:
            raise ValueError(f"Invalid or unconfigured symbol: {sym}")
        if not order_id and not client_order_id:
            raise ValueError("order_id or client_order_id is required")

        await self.exchange_client.cancel_order(
            symbol=sym,
            order_id=order_id,
            client_order_id=client_order_id,
        )
        self._open_orders_cache_ts = 0.0
        logger.warning(f"WEB ORDER [AUDIT]: Cancelled order {sym} order_id={order_id} cid={client_order_id}")
        self.notifier.send_background(
            title=f"Web 远程操作：已撤单 · {sym}",
            body=f"- 订单号: `{order_id or client_order_id}`",
            level="INFO",
        )
        return {"ok": True, "message": f"已撤销 {sym} 挂单 #{order_id or client_order_id}"}

    async def _fetch_live_klines(
        self, symbol: str = "", interval: str = "5m", limit: int = 100
    ) -> Dict[str, Any]:
        """Fetch fresh OHLCV klines and live price directly from Binance REST (3s TTL cache)."""
        sym = symbol or self.app_config.trading.symbols[0]
        allowed_syms = {s.upper() for s in self.app_config.trading.symbols}
        if sym.upper() not in allowed_syms:
            raise ValueError(f"Unconfigured symbol: {sym}")
        if interval not in ("1m", "5m", "15m", "1h", "4h"):
            raise ValueError(f"Unsupported interval: {interval}")

        cache_key = (sym, interval, limit)
        now = time.time()
        cached = self._klines_cache.get(cache_key)
        if cached and (now - cached[0]) < 3.0:
            return cached[1]

        bars = await self.data_engine.fetch_recent(sym, interval, limit=limit)
        if not bars:
            bars = (await self.data_engine.get_ohlcv(sym, interval=interval))[-limit:]

        live_price = 0.0
        try:
            live_price = await self.exchange_client.get_ticker_price(sym)
        except Exception:
            pass
        if live_price <= 0 and bars:
            live_price = float(bars[-1].get("close", 0.0))
        if live_price > 0:
            self._last_prices[sym] = live_price

        payload = {
            "symbol": sym,
            "interval": interval,
            "price": live_price,
            "klines": [
                {
                    "t": str(b.get("timestamp", "")),
                    "o": float(b.get("open", 0.0)),
                    "h": float(b.get("high", 0.0)),
                    "l": float(b.get("low", 0.0)),
                    "c": float(b.get("close", 0.0)),
                    "v": float(b.get("volume", 0.0)),
                }
                for b in bars
            ],
        }
        self._klines_cache[cache_key] = (now, payload)
        return payload

    async def _fetch_recent_trades(self, limit: int = 30) -> List[Dict[str, Any]]:
        """Fetch recent real fills directly from Binance (Futures userTrades / Spot myTrades)."""
        limit = max(1, min(200, int(limit)))
        now = time.time()
        if limit <= 30 and (now - self._trades_cache_ts) < 5.0 and len(self._trades_cache) >= 0 and self._trades_cache_ts > 0:
            return self._trades_cache[:limit]

        rows: List[Dict[str, Any]] = []
        for sym in self.app_config.trading.symbols:
            try:
                raw = await self.exchange_client.get_my_trades(sym, limit=limit)
            except Exception as e:
                logger.debug(f"Failed to fetch my_trades for {sym}: {e}")
                continue
            for t in raw:
                ts_ms = int(t.get("time") or 0)
                t_str = (
                    datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).isoformat()
                    if ts_ms
                    else ""
                )
                side = str(t.get("side") or ("BUY" if t.get("isBuyer") or t.get("buyer") else "SELL")).upper()
                px = float(t.get("price") or 0.0)
                qty = float(t.get("qty") or 0.0)
                quote_qty = float(t.get("quoteQty") or (px * qty))
                rows.append({
                    "time_ms": ts_ms,
                    "time": t_str,
                    "symbol": str(t.get("symbol", sym)),
                    "side": side,
                    "price": px,
                    "qty": qty,
                    "quote_qty": quote_qty,
                    "realized_pnl": float(t.get("realizedPnl") or 0.0),
                    "commission": float(t.get("commission") or 0.0),
                    "commission_asset": str(t.get("commissionAsset") or ""),
                })

        rows.sort(key=lambda r: r["time_ms"], reverse=True)
        if limit <= 30:
            self._trades_cache = rows[:30]
            self._trades_cache_ts = now
        return rows[:limit]

    def _get_positions(self) -> List[Dict]:
        """Return open positions (live Futures exchange positions when synced, else ledger)."""
        if self.app_config.exchange.market == "futures" and self._futures_positions_synced:
            return list(self._cached_futures_positions)
        positions = self.ledger.get_all_positions()
        return [
            {
                "symbol": p.symbol,
                "quantity": p.quantity,
                "avg_entry_price": p.avg_entry_price,
                "current_price": p.current_mark_price or p.avg_entry_price,
                "unrealized_pnl": p.unrealized_pnl or 0.0,
            }
            for p in positions
        ]

    def _get_trade_history(self, symbol: str) -> List[Dict]:
        """Return recent trades for risk calculations."""
        trades = self.ledger.get_trade_history(symbol=symbol, limit=50)
        return [
            {
                "trade_id": t.trade_id,
                "symbol": t.symbol,
                "pnl_realized": t.pnl_realized or 0.0,
                "status": t.status,
                "entry_time": t.entry_time,
            }
            for t in trades
        ]

    def _ledger_record_order(self, trade_id, symbol, side, order_type, quantity, price=None, client_order_id=None, **kw):
        """Record an order in the ledger (before API dispatch)."""
        return self.ledger.record_order(
            trade_id=trade_id,
            symbol=symbol,
            side=side,
            order_type=order_type,
            quantity=quantity,
            price=price,
            client_order_id=client_order_id,
        )

    def _ledger_order_open(self, order_id, exchange_order_id):
        """Update order status to OPEN after exchange confirms placement."""
        self.ledger.update_order_open(order_id, exchange_order_id)

    def _ledger_update_fill(self, order_id, exchange_order_id, filled_quantity, fill_price, fee=0.0):
        """Update order fill in the ledger."""
        self.ledger.update_order_fill(
            order_id=order_id,
            exchange_order_id=exchange_order_id,
            filled_quantity=filled_quantity,
            fill_price=fill_price,
            fee=fee,
        )

    def _ledger_register_grid(self, trade_id, symbol):
        """Register a grid as a trade container (no journal entries)."""
        return self.ledger.register_grid_trade(trade_id, symbol)

    # ----- Grid fill persistence callbacks (DB-backed, survive restarts) -----

    def _ledger_grid_buy_fill(self, trade_id, symbol, exchange_order_id, buy_price, buy_qty, buy_time, profit_pct):
        """Persist a BUY fill to the grid_fills table."""
        return self.ledger.record_grid_fill(
            trade_id=trade_id, symbol=symbol, exchange_order_id=exchange_order_id,
            buy_price=buy_price, buy_qty=buy_qty, buy_time=buy_time,
            profit_pct=profit_pct,
        )

    def _ledger_grid_sell_placed(self, trade_id, sell_order_id, sell_client_order_id):
        """Mark sell (TP) as placed in grid_fills."""
        self.ledger.grid_fill_set_sell_placed(trade_id, sell_order_id, sell_client_order_id)

    def _ledger_grid_sell_filled(self, trade_id, sell_fill_price, sell_fill_time):
        """Mark sell (TP) as filled in grid_fills."""
        self.ledger.grid_fill_set_sell_filled(trade_id, sell_fill_price, sell_fill_time)

    def _ledger_grid_reset_sell_placed(self, trade_id):
        """Reset sell_placed to FALSE (TP order gone from exchange)."""
        self.ledger.grid_fill_reset_sell_placed(trade_id)

    def _ledger_get_pending_tp_fills(self, symbol=None):
        """Query fills where sell_filled=FALSE."""
        return self.ledger.get_pending_tp_fills(symbol)

    def _ledger_get_tp_attempted_tags(self, symbol=None):
        """Get all TP tags for seeding cache."""
        return self.ledger.get_tp_attempted_tags(symbol)

    def _ledger_get_grid_fill_by_sell_order(self, sell_order_id):
        """Find a grid fill record by its sell order ID."""
        return self.ledger.get_grid_fill_by_sell_order(sell_order_id)

    def _ledger_get_order_id_by_exchange(self, exchange_order_id):
        """Look up order_id by exchange_order_id."""
        return self.ledger.get_order_id_by_exchange_id(exchange_order_id)

    def _ledger_record_trade_open(self, trade_id, symbol, side, quantity, price, fee=0.0, slippage=0.0):
        """Record trade open in the ledger."""
        self.ledger.record_trade_open(
            trade_id=trade_id,
            symbol=symbol,
            side=side,
            quantity=quantity,
            price=price,
            fee=fee,
            slippage=slippage,
        )

    def _ledger_record_trade_close(self, trade_id, exit_price, fee=0.0, slippage=0.0):
        """Record trade close in the ledger."""
        return self.ledger.record_trade_close(
            trade_id=trade_id,
            exit_price=exit_price,
            fee=fee,
            slippage=slippage,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def _sync_futures_positions_on_startup(self) -> None:
        """
        Reconcile existing Binance Futures open positions on startup:
          - Recovers open SHORT (or Trend LONG) positions into self._trend_states so
            a restart NEVER loses track of an active position or double-opens on top of it.
          - When exchange holds no LONG position (flat or net SHORT), settles any stale
            pending grid_fills whose reduceOnly TP sells expired on flip/close.
        """
        if self.app_config.exchange.market != "futures":
            return

        try:
            positions = await self.exchange_client.get_futures_positions()
        except Exception as e:
            logger.warning(f"  Futures startup position sync failed: {e}")
            return

        configured = {s.upper() for s in self.app_config.trading.symbols}
        pos_by_sym: Dict[str, Dict[str, float]] = {}
        live_pos_cache: List[Dict[str, Any]] = []

        for p in positions:
            sym_u = str(p.get("symbol", "")).upper()
            if sym_u not in configured:
                continue
            amt = float(p.get("positionAmt", 0.0) or 0.0)
            entry_px = float(p.get("entryPrice", 0.0) or 0.0)
            mark_px = float(p.get("markPrice", 0.0) or entry_px)
            upnl = float(p.get("unRealizedProfit", 0.0) or 0.0)
            prev = pos_by_sym.get(sym_u)
            if prev is None:
                pos_by_sym[sym_u] = {
                    "amt": amt,
                    "entry_px": entry_px,
                    "mark_px": mark_px,
                    "upnl": upnl,
                }
            else:
                prev["amt"] += amt
                prev["upnl"] += upnl
                if mark_px > 0:
                    prev["mark_px"] = mark_px
                if entry_px > 0 and prev["entry_px"] <= 0:
                    prev["entry_px"] = entry_px
            if abs(amt) > 1e-12:
                live_pos_cache.append({
                    "symbol": sym_u,
                    "quantity": amt,
                    "avg_entry_price": entry_px,
                    "current_price": mark_px,
                    "unrealized_pnl": upnl,
                })

        self._cached_futures_positions = live_pos_cache
        self._futures_positions_synced = True

        fallback_sl_pct = max(float(self.app_config.risk.stop_loss_pct), 3.0)
        now_iso = datetime.now(timezone.utc).isoformat()

        for sym in self.app_config.trading.symbols:
            sym_u = sym.upper()
            info = pos_by_sym.get(sym_u, {"amt": 0.0, "entry_px": 0.0, "mark_px": 0.0, "upnl": 0.0})
            pos_amt = info["amt"]
            entry_px = info["entry_px"]
            mark_px = info["mark_px"] or entry_px

            # Inspect open orders for any surviving trend_sl_* conditional stop
            sl_price = 0.0
            sl_qty = 0.0
            sl_side = ""
            try:
                open_orders = await self.exchange_client.get_open_orders(sym)
                for o in open_orders:
                    cid = str(o.get("clientOrderId", ""))
                    if cid.startswith("trend_sl_"):
                        cand_px = float(o.get("stopPrice") or o.get("price") or 0.0)
                        if cand_px > 0:
                            sl_price = cand_px
                            sl_qty = float(o.get("origQty") or 0.0)
                            sl_side = str(o.get("side", "")).upper()
                            break
            except Exception as e:
                logger.debug(f"  Could not inspect open trend_sl_ orders for {sym}: {e}")

            if pos_amt <= 0:
                # No open LONG inventory on exchange -> clear any ghost grid_fills
                await self.order_manager.reconcile_futures_stale_grid_fills(
                    sym, open_long_qty=0.0, mark_price=mark_px
                )

            if pos_amt < -1e-12 and entry_px > 0:
                short_qty = abs(pos_amt)
                ref_high = max(entry_px, mark_px) if mark_px > 0 else entry_px
                ref_low = min(entry_px, mark_px) if mark_px > 0 else entry_px
                recovered_sl = (
                    sl_price
                    if (sl_price > 0 and sl_side in ("BUY", ""))
                    else round(ref_high * (1.0 + fallback_sl_pct / 100.0), 8)
                )
                self._trend_states[sym] = TrendState(
                    symbol=sym,
                    direction=TrendDirection.SHORT,
                    entry_price=entry_px,
                    position_size=short_qty,
                    stop_loss_price=recovered_sl,
                    trailing_stop_price=recovered_sl,
                    entry_time=now_iso,
                    highest_price=ref_high,
                    lowest_price=ref_low,
                )
                sl_note = (
                    f"exchange trend_sl={recovered_sl:.5f}"
                    if (sl_price > 0 and sl_side in ("BUY", ""))
                    else f"NO exchange trend_sl found — armed fallback stop={recovered_sl:.5f}"
                )
                logger.warning(
                    f"  ♻ Recovered open Futures SHORT for {sym}: "
                    f"qty={short_qty:.2f} @ {entry_px:.5f} (uPnL={info['upnl']:+.2f}, {sl_note}). "
                    f"Grid LONG stays frozen until SHORT closes."
                )
            elif pos_amt > 1e-12 and entry_px > 0:
                sym_info = self.exchange_client.get_symbol_info(sym)
                pending_grid = self._ledger_get_pending_tp_fills(sym)
                pending_grid_qty = sum(float(f.get("buy_qty", 0.0)) for f in pending_grid)
                has_long_sl = sl_price > 0 and sl_side in ("SELL", "")
                notional = pos_amt * (mark_px or entry_px)
                if has_long_sl or (pending_grid_qty <= 0 and notional >= float(sym_info.min_notional)):
                    trend_qty = sl_qty if (has_long_sl and 0 < sl_qty <= pos_amt) else pos_amt
                    ref_high = max(entry_px, mark_px) if mark_px > 0 else entry_px
                    ref_low = min(entry_px, mark_px) if mark_px > 0 else entry_px
                    recovered_sl = (
                        sl_price
                        if has_long_sl
                        else round(ref_low * (1.0 - fallback_sl_pct / 100.0), 8)
                    )
                    self._trend_states[sym] = TrendState(
                        symbol=sym,
                        direction=TrendDirection.LONG,
                        entry_price=entry_px,
                        position_size=trend_qty,
                        stop_loss_price=recovered_sl,
                        trailing_stop_price=recovered_sl,
                        entry_time=now_iso,
                        highest_price=ref_high,
                        lowest_price=ref_low,
                    )
                    logger.warning(
                        f"  ♻ Recovered open Futures LONG for {sym}: "
                        f"qty={trend_qty:.2f} @ {entry_px:.5f} (stop={recovered_sl:.5f})"
                    )

    async def start(self):
        """Start all components and enter the main event loop."""
        market_label = "Binance Futures" if self.app_config.exchange.market == "futures" else "Binance Spot"
        logger.info("=" * 60)
        logger.info(f" OPENQUANT v2.0 — Parallel Dual-Engine ({market_label})")
        logger.info("=" * 60)
        self._start_time = time.time()

        symbols = self.app_config.trading.symbols

        # 1. Start exchange client & cache real symbol filters (tick/lot/minNotional)
        await self.exchange_client.start()
        await self.exchange_client.load_symbol_info(symbols)
        for sym in symbols:
            self.ledger.ensure_symbol_accounts(sym)
            if self.app_config.exchange.market == "futures":
                try:
                    await self.exchange_client.set_margin_type(
                        sym, self.app_config.trading.margin_type
                    )
                    import math
                    await self.exchange_client.set_leverage(
                        sym, max(1, math.ceil(self.app_config.trading.leverage))
                    )
                    logger.info(
                        f"  Futures configured for {sym}: "
                        f"{self.app_config.trading.margin_type} "
                        f"{self.app_config.trading.leverage:.1f}x"
                    )
                except Exception as e:
                    logger.warning(f"  Futures margin/leverage setup warning for {sym}: {e}")

        # 2. Non-destructive startup sync: align ledger equity via adjustment entry
        try:
            balances = await self.exchange_client.get_balances()
            usdt_bal = sum(b.total for b in balances if b.asset == "USDT")
            total_equity = usdt_bal

            if self.app_config.exchange.market == "futures":
                unrealized = 0.0
                try:
                    positions = await self.exchange_client.get_futures_positions()
                    configured = {s.upper() for s in symbols}
                    for p in positions:
                        sym_u = str(p.get("symbol", "")).upper()
                        if sym_u not in configured:
                            continue
                        amt = float(p.get("positionAmt", 0.0) or 0.0)
                        upnl = float(p.get("unRealizedProfit", 0.0) or 0.0)
                        unrealized += upnl
                        if abs(amt) > 1e-12:
                            entry_px = float(p.get("entryPrice", 0.0) or 0.0)
                            side_lbl = "LONG" if amt > 0 else "SHORT"
                            logger.info(
                                f"  Futures pos: {sym_u} {side_lbl} {abs(amt):.4f} "
                                f"@ ${entry_px:.5f} (uPnL={upnl:+.2f})"
                            )
                except Exception as e:
                    logger.warning(f"  Could not fetch Futures positions for startup equity: {e}")
                total_equity = usdt_bal + unrealized
                logger.info(
                    f"  Exchange: ${usdt_bal:.2f} USDT (uPnL={unrealized:+.2f}) | "
                    f"Total equity: ${total_equity:.2f}"
                )
            else:
                for sym in symbols:
                    base = self.exchange_client.get_symbol_info(sym).base_asset
                    try:
                        px = await self.exchange_client.get_ticker_price(sym)
                    except Exception:
                        px = 0.0
                    qty = sum(b.total for b in balances if b.asset == base)
                    total_equity += qty * px
                    logger.info(f"  Exchange: {qty:.4f} {base} @ ${px:.5f} = ${qty*px:.2f}")

                logger.info(f"  Exchange: ${usdt_bal:.2f} USDT | Total equity: ${total_equity:.2f}")

            if total_equity > 0:
                self._cached_live_equity = total_equity
                self.ledger.reconcile_equity(total_equity)
                self.grid_strategy.total_capital = total_equity * self.grid_capital_pct
                logger.info(
                    f"  Ledger reconciled (history preserved): ${total_equity:.2f} "
                    f"(grid budget=${self.grid_strategy.total_capital:.2f})"
                )
        except Exception as e:
            logger.warning(f"  Could not sync with exchange: {e}. Using ledger/fallback.")
            total_equity = self.ledger.get_total_equity()
            if total_equity <= 0:
                total_equity = self.app_config.trading.fallback_equity
                self.ledger.reconcile_equity(total_equity)
            self._cached_live_equity = total_equity
            self.grid_strategy.total_capital = total_equity * self.grid_capital_pct

        # 3. Sync RiskGuard baseline AFTER live equity is known
        self._initial_equity = self._cached_live_equity
        self._equity_stop_pct = self.app_config.risk.max_drawdown_pct
        self.risk_guard.sync_baseline(self._initial_equity)
        logger.info(
            f"  Equity stop-loss: ${self._initial_equity:.2f} × "
            f"(1 - {self._equity_stop_pct}%) = "
            f"${self._initial_equity * (1 - self._equity_stop_pct/100):.2f}"
        )

        # 4. Startup cleanup: cancel ONLY stale grid buy orders (grid_/co_/rebuy_)
        logger.info("Running startup cleanup...")
        for symbol in symbols:
            try:
                cancelled, preserved = await self.order_manager._cancel_orders_by_prefix(
                    symbol, GRID_BUY_PREFIXES
                )
                logger.info(
                    f"  Cleaned {symbol}: cancelled {cancelled} grid orders, "
                    f"preserved {preserved} (TP + trend + manual)"
                )
            except Exception as e:
                logger.debug(f"  No old orders to clear for {symbol}: {e}")
        logger.info("Startup cleanup complete")

        # 4b. Futures startup position sync (recover open trend positions & clear ghost grid_fills)
        await self._sync_futures_positions_on_startup()

        # 5. Sync TP status FIRST, then start OrderManager (seeds fresh cache + WS),
        #    then recover any pending TP fills.
        logger.info("Syncing TP order status with exchange...")
        try:
            corrected = await self.order_manager.sync_tp_orders()
            if corrected:
                logger.info(f"  Corrected {corrected} stale TP flags")
        except Exception as e:
            logger.error(f"TP sync failed: {e}")

        await self.order_manager.start()

        logger.info("Recovering pending TP fills...")
        try:
            recovered = await self.order_manager.recover_pending_tp_fills()
            if recovered:
                logger.info(f"  Recovered {recovered} TP orders from previous session")
        except Exception as e:
            logger.error(f"TP recovery failed: {e}")

        # 6. Start data engine (fetches historical + opens WebSocket)
        self.state_machine.transition(StateTransition.DATA_READY)
        if any(ts.is_active for ts in self._trend_states.values()):
            self.state_machine.activate_trend()
        await self.data_engine.start()

        # 7. Start WeChat notifier & live web monitor dashboard
        await self.notifier.start()
        if self.monitor_server is not None:
            try:
                await self.monitor_server.start()
            except Exception as e:
                logger.warning(f"MonitorWebServer failed to start (non-fatal): {e}")

        logger.info("Warming up indicators...")
        await asyncio.sleep(5)

        self.running = True
        logger.info("Trading system started. Entering main loop.")
        await self.notifier.send(
            title="系统启动成功",
            body=(
                f"- 市场: `{self.app_config.exchange.market.upper()} {self.app_config.trading.leverage:.1f}x` "
                f"({'Testnet 模拟' if self.app_config.exchange.testnet else 'Mainnet 实盘'})\n"
                f"- 标的: `{', '.join(symbols)}`\n"
                f"- 初始净值: `${self._initial_equity:.2f}`\n"
                f"- 回撤止损线: `-{self._equity_stop_pct}%`"
            ),
            level="SUCCESS",
        )

        # --- Main Event Loop ---
        await self._main_loop()

    async def stop(self):
        """Gracefully shut down all components."""
        logger.info("Shutting down...")
        self.running = False
        self.state_machine.shutdown()

        # Save shutdown timestamp for next startup reconciliation
        self.ledger.set_metadata("last_shutdown", datetime.now(timezone.utc).isoformat())
        # NOTE: We do NOT cancel open orders — they survive restarts.
        # The next startup will reconcile fills and resume grid state.

        await self.notifier.send(
            title="系统已安全停止",
            body=f"- 当前净值: `${self._cached_live_equity:.2f}`\n- Ticks: `{self._tick_count}` | 信号: `{self._signal_count}`",
            level="WARN",
        )
        if self.monitor_server is not None:
            await self.monitor_server.stop()
        await self.notifier.stop()

        await self.order_manager.stop()
        await self.data_engine.stop()

        # Final snapshot
        self.ledger.take_snapshot()

        # Summary
        elapsed = time.time() - self._start_time if self._start_time else 0
        logger.info(f"Session summary: {self._tick_count} ticks, "
                     f"{self._signal_count} signals, {elapsed:.0f}s runtime")
        stats = self.ledger.get_trade_statistics()
        logger.info(f"Trade stats: {stats}")
        await self.exchange_client.close()
        self.ledger.close()
        logger.info("Trading system stopped.")

    # ------------------------------------------------------------------
    # Main Event Loop
    # ------------------------------------------------------------------

    async def _main_loop(self):
        """
        Core tick loop — the central nervous system.

        Each tick for each symbol:
            1. Get latest OHLCV data
            2. Compute indicators
            3. Score regime
            4. Generate strategy signal
            5. Validate state machine transition
            6. Validate risk
            7. Dispatch to execution
            8. Record in ledger
        """
        symbols = self.app_config.trading.symbols
        tick_interval = self._get_tick_interval_seconds()
        self._last_tick_time = time.time()

        # Watchdog: independent task warns if main loop stalls
        watchdog_task = asyncio.create_task(self._watchdog(tick_interval))

        while self.running:
            try:
                for symbol in symbols:
                    try:
                        await asyncio.wait_for(
                            self._process_symbol_tick(symbol),
                            timeout=30.0,
                        )
                    except asyncio.TimeoutError:
                        logger.error(f"Tick timed out for {symbol} after 30s — skipping")
                    except Exception as e:
                        logger.exception(f"Error in tick for {symbol}: {e}")

                self._tick_count += 1
                self._last_tick_time = time.time()

                # Minutely order summary: clean table every 60s
                now = time.time()
                if not hasattr(self, '_last_summary_time'):
                    self._last_summary_time = 0.0
                if now - self._last_summary_time >= 60:
                    self._last_summary_time = now
                    await self._print_order_summary()

                # Log every tick for full visibility
                await self._log_status_async()

                if self._tick_count % 60 == 0:
                    await asyncio.to_thread(self.ledger.take_snapshot)
                    self.risk_guard.update_peak_equity()

                # Split sleep into 1-second chunks (Windows event-loop stability)
                remaining = tick_interval
                while remaining > 0 and self.running:
                    await asyncio.sleep(1.0)
                    remaining -= 1.0

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.exception(f"Error in main loop: {e}")
                remaining = tick_interval
                while remaining > 0 and self.running:
                    await asyncio.sleep(1.0)
                    remaining -= 1.0

    async def _process_symbol_tick(self, symbol: str):
        """
        Process one tick for one symbol: data → indicators → regime → signal.
        """
        live_eq = await self._get_equity_async()
        # Dynamically scale grid budget to live equity (flexible for $100 or $100k)
        if live_eq > 0:
            self.grid_strategy.total_capital = live_eq * self.grid_capital_pct

        # ---- HARD EQUITY STOP-LOSS ----
        if hasattr(self, '_initial_equity') and self._initial_equity > 0:
            stop_line = self._initial_equity * (1 - self._equity_stop_pct / 100)
            if live_eq > 0 and live_eq <= stop_line:
                logger.error(
                    f"🛑 EQUITY STOP-LOSS TRIGGERED! "
                    f"${live_eq:.2f} <= ${stop_line:.2f} "
                    f"(-{(1 - live_eq/self._initial_equity)*100:.1f}%)"
                )
                await self.notifier.send(
                    title=f"触发账户总回撤硬止损 · {symbol}",
                    body=(
                        f"- 当前净值: `${live_eq:.2f}` <= 止损线 `${stop_line:.2f}`\n"
                        f"- 已撤单并紧急停机，请人工检查！"
                    ),
                    level="ERROR",
                )
                try:
                    await self.exchange_client.cancel_all_orders(symbol)
                except Exception:
                    pass
                self.state_machine.emergency(reason="equity_stop_loss")
                self.running = False
                return

        # 0. Data freshness — if WebSocket data is stale, auto-refresh via REST fallback
        data_age = self.data_engine.get_data_age(symbol)
        max_stale = self._get_tick_interval_seconds() * 3
        grace_period = 60.0
        runtime = time.time() - self._start_time if self._start_time else 0
        if runtime > grace_period and data_age > max_stale:
            age_str = f"{data_age:.0f}s" if data_age != float("inf") else "never"
            logger.warning(
                f"WebSocket data stale for {symbol}: {age_str} (limit={max_stale:.0f}s). "
                f"Refreshing klines via REST fallback..."
            )
            for iv in {self.primary_interval, self.trend_interval, self.macro_cfg.interval, self.macro_cfg.short_interval}:
                if iv in self.data_engine.buffers.get(symbol, {}):
                    await self.data_engine._fetch_historical(symbol, iv)

        # 1. Get latest OHLCV data (primary interval for grid + regime)
        ohlcv = await self.data_engine.get_ohlcv(symbol, interval=self.primary_interval)
        if len(ohlcv) < 30:
            return

        # 2. Compute indicators
        indicators = compute_all(symbol, ohlcv)
        if indicators.atr <= 0 or indicators.close <= 0:
            return
        self._last_prices[symbol] = indicators.close

        # 3. Score regime
        regime_result = self.regime_detector.detect(
            ohlcv=ohlcv,
            current_regime=self._current_regime.get(symbol, MarketRegime.RANGING),
            adx=indicators.adx,
            plus_di=indicators.plus_di,
            minus_di=indicators.minus_di,
            ema_fast=indicators.ema_fast,
            ema_slow=indicators.ema_slow,
            macd_hist=indicators.macd_hist,
            atr=indicators.atr,
            volume=indicators.volume,
        )
        self._current_regime[symbol] = regime_result.regime

        # 3b. Macro trend filter (1h EMA50/200 for LONG/grid; 4h EMA50/200 for SHORT)
        macro_trend = MacroTrend.NEUTRAL
        macro_ema_slow_val = 0.0
        macro_ema200_rising = True
        macro_ema200_falling = True
        short_macro_bearish = False
        if self.macro_cfg.enabled:
            try:
                macro_ohlcv = await self.data_engine.get_ohlcv(
                    symbol, interval=self.macro_cfg.interval
                )
                if len(macro_ohlcv) >= self.macro_cfg.ema_slow:
                    m_closes = [c["close"] for c in macro_ohlcv]
                    m_fast_series = compute_ema(m_closes, self.macro_cfg.ema_fast)
                    m_slow_series = compute_ema(m_closes, self.macro_cfg.ema_slow)
                    macro_ema_slow_val = m_slow_series[-1]
                    if len(m_slow_series) > 24:
                        macro_ema200_rising = m_slow_series[-1] > m_slow_series[-25]
                        macro_ema200_falling = m_slow_series[-1] < m_slow_series[-25]
                    macro_trend = classify_macro_trend(
                        m_closes[-1], m_fast_series[-1], macro_ema_slow_val
                    )

                short_iv = self.macro_cfg.short_interval
                if short_iv == self.macro_cfg.interval:
                    short_macro_bearish = (
                        macro_trend == MacroTrend.BEAR
                        and (
                            not self.app_config.strategy.trend_following.require_ema200_rising
                            or macro_ema200_falling
                        )
                    )
                else:
                    sm_ohlcv = await self.data_engine.get_ohlcv(symbol, interval=short_iv)
                    if len(sm_ohlcv) >= self.macro_cfg.ema_slow:
                        sm_closes = [c["close"] for c in sm_ohlcv]
                        sm_fast = compute_ema(sm_closes, self.macro_cfg.ema_fast)
                        sm_slow = compute_ema(sm_closes, self.macro_cfg.ema_slow)
                        sm_trend = classify_macro_trend(sm_closes[-1], sm_fast[-1], sm_slow[-1])
                        sm_falling = (sm_slow[-1] < sm_slow[-7]) if len(sm_slow) > 6 else True
                        short_macro_bearish = (
                            sm_trend == MacroTrend.BEAR
                            and (
                                not self.app_config.strategy.trend_following.require_ema200_rising
                                or sm_falling
                            )
                        )
            except Exception as e:
                logger.debug(f"Macro filter fallback to NEUTRAL for {symbol}: {e}")
        self._macro_trend[symbol] = macro_trend
        self._short_macro_bearish[symbol] = short_macro_bearish

        # 4. Generate strategy signals — grid ALWAYS, trend INDEPENDENTLY
        grid_signal: Optional[StrategySignal] = None
        trend_signal: Optional[StrategySignal] = None
        is_ranging = regime_result.is_ranging
        sym_info = self.exchange_client.get_symbol_info(symbol)
        min_notional = float(sym_info.min_notional)

        # Dynamically scale available grid budget (total grid allocation minus held grid inventory)
        if live_eq > 0:
            try:
                pending_grid = self._ledger_get_pending_tp_fills(symbol)
                grid_inv_val = sum(
                    float(f.get("buy_qty", 0.0)) * indicators.close for f in pending_grid
                )
            except Exception:
                grid_inv_val = 0.0
            self.grid_strategy.total_capital = max(
                0.0, live_eq * self.grid_capital_pct - grid_inv_val
            )

        # ---- GRID (always running on primary_interval, gated by macro filter) ----
        current_grid = self._grid_configs.get(symbol)

        # Stop-loss check first (FIXED: calls .emergency(), not nonexistent .emergency_stop())
        if current_grid is not None:
            if self.grid_strategy.check_stop_loss(indicators.close, current_grid):
                logger.error(
                    f"⛔ GRID STOP-LOSS triggered for {symbol}! "
                    f"Price {indicators.close:.5f} <= {current_grid.stop_loss_price:.5f}"
                )
                grid_signal = self.grid_strategy.generate_stop_signal(
                    current_grid, reason="stop_loss"
                )
                self._grid_configs.pop(symbol, None)
                self.state_machine.emergency(reason=f"grid_stop_loss:{symbol}")

        # ---- Macro-bear protection (two-tier: pause buys on BEAR; liquidate only on deep bear) ----
        macro_bear = (
            self.macro_cfg.enabled
            and self.macro_cfg.pause_grid_in_bear
            and macro_trend == MacroTrend.BEAR
        )
        was_macro_paused = self._macro_paused_grid.get(symbol, False)
        if macro_bear:
            depth_pct = self.macro_cfg.bear_exit_depth_pct
            deep_bear_liq = (
                self.macro_cfg.close_grid_in_bear
                and not self._macro_liquidated.get(symbol, False)
                and (
                    depth_pct <= 0.0
                    or (
                        macro_ema_slow_val > 0
                        and indicators.close <= macro_ema_slow_val * (1.0 - depth_pct / 100.0)
                    )
                )
            )
            if not was_macro_paused:
                logger.warning(
                    f"🐻 Macro BEAR detected for {symbol} ({self.macro_cfg.interval} "
                    f"EMA{self.macro_cfg.ema_fast} < EMA{self.macro_cfg.ema_slow}). "
                    f"Pausing new grid buys (deep-bear exit threshold={depth_pct:.1f}% below EMA200)."
                )
                self._macro_paused_grid[symbol] = True
                if grid_signal is None and not deep_bear_liq:
                    # Tier 1: cancel resting BUY orders only, let existing TP sells fill naturally
                    if current_grid is not None:
                        grid_signal = self.grid_strategy.generate_stop_signal(
                            current_grid, reason="macro_bear_pause"
                        )
                        grid_signal.metadata["liquidate_inventory"] = False
                        self._grid_configs.pop(symbol, None)
                        current_grid = None
            if grid_signal is None and deep_bear_liq:
                # Tier 2: price broke deep below EMA200 -> liquidate grid inventory
                logger.warning(
                    f"🐻 Deep BEAR liquidation for {symbol}: price {indicators.close:.5f} "
                    f"<= EMA200×(1-{depth_pct:.1f}%)"
                )
                self._macro_liquidated[symbol] = True
                if current_grid is not None:
                    grid_signal = self.grid_strategy.generate_stop_signal(
                        current_grid, reason="macro_bear"
                    )
                    grid_signal.metadata["liquidate_inventory"] = True
                    self._grid_configs.pop(symbol, None)
                    current_grid = None
                else:
                    grid_signal = StrategySignal(
                        action=SignalAction.STOP_GRID,
                        symbol=symbol,
                        score=1.0,
                        metadata={
                            "grid_id": "",
                            "reason": "macro_bear",
                            "liquidate_inventory": True,
                        },
                        strategy_id="GridStrategy",
                    )
        elif was_macro_paused:
            logger.info(f"✓ Macro BEAR cleared for {symbol} ({macro_trend.value}) — resuming grid")
            self._macro_paused_grid[symbol] = False
            self._macro_liquidated[symbol] = False
            current_grid = None  # force fresh deployment

        # ---- Consecutive buy circuit breaker ----
        cb_triggered = self.order_manager._consecutive_buys >= self.order_manager._consecutive_buy_limit
        if cb_triggered and current_grid is not None:
            logger.warning(
                f"🛑 CIRCUIT BREAKER: {self.order_manager._consecutive_buys} consecutive buys. "
                f"Pausing new grid buys — possible one-sided market."
            )

        # ---- Trend gate (per-symbol): pause new grid buys in strong trends ----
        strong_trend = regime_result.is_trending and regime_result.confidence > 0.80
        was_trending = self._trend_paused_grid.get(symbol, False)
        if strong_trend and not was_trending and current_grid is not None:
            logger.warning(
                f"⚠ Strong trend detected for {symbol} (conf={regime_result.confidence:.2f}). "
                f"Pausing new grid buys — trend strategy takes over."
            )
            self._trend_paused_grid[symbol] = True
        elif not strong_trend and was_trending:
            logger.info(f"✓ Trend subsided for {symbol} — resuming grid")
            self._trend_paused_grid[symbol] = False
            current_grid = None  # force fresh deployment

        trend_state = self._trend_states.get(symbol, TrendState.flat(symbol))
        active_short = trend_state.is_active and trend_state.direction.value == "SHORT"

        if grid_signal is None:
            grid_frozen = (
                self._manual_paused
                or active_short
                or macro_bear
                or strong_trend
                or cb_triggered
            )
            if grid_frozen:
                pass  # hold or stay flat, don't deploy new buys
            elif current_grid is None and self.grid_strategy.total_capital >= min_notional:
                ref_price = self.grid_strategy.compute_rebalance_price(ohlcv)
                current_grid = self.grid_strategy.compute_grid(
                    reference_price=ref_price, symbol=symbol,
                    atr=indicators.atr, is_ranging=is_ranging,
                    min_notional=min_notional,
                )
                self._grid_configs[symbol] = current_grid
                grid_signal = self.grid_strategy.generate_signal(current_grid)
                logger.info(
                    f" Grid deployed: {symbol} {len(current_grid.buy_levels)} buy lvls "
                    f"@ {ref_price:.5f} sl={current_grid.stop_loss_price:.5f}"
                )
                self.state_machine.activate_grid()

            elif current_grid is not None and (
                self.grid_strategy.check_rebalance(indicators.close, current_grid)
                or (self._tick_count > 0 and self._tick_count % 144 == 0)
            ) and self.grid_strategy.total_capital >= min_notional:
                if self._tick_count > 0 and self._tick_count % 144 == 0:
                    logger.info(f"  Periodic grid rebuild (tick #{self._tick_count})")
                ref_price = self.grid_strategy.compute_rebalance_price(ohlcv)
                new_grid = self.grid_strategy.compute_grid(
                    reference_price=ref_price, symbol=symbol,
                    atr=indicators.atr, is_ranging=is_ranging,
                    min_notional=min_notional,
                )
                self._grid_configs[symbol] = new_grid
                grid_signal = self.grid_strategy.generate_signal(new_grid)
                logger.info(
                    f" Grid rebalanced: {symbol} @ {ref_price:.5f} "
                    f"({len(new_grid.buy_levels)} buy lvls)"
                )

        # ---- TREND (decoupled 1h trend_interval; active positions ALWAYS monitored!) ----
        if trend_state.is_active:
            if indicators.close > trend_state.highest_price:
                trend_state.highest_price = indicators.close
            if trend_state.lowest_price <= 0 or indicators.close < trend_state.lowest_price:
                trend_state.lowest_price = indicators.close
        trend_cooldown = self._tick_count < 30
        should_eval_trend = trend_state.is_active or (not trend_cooldown and not self._manual_paused)
        if should_eval_trend:
            trend_ohlcv = (
                await self.data_engine.get_ohlcv(symbol, interval=self.trend_interval)
                if self.trend_interval != self.primary_interval
                else ohlcv
            )
            if len(trend_ohlcv) >= 30:
                t_ind = compute_all(symbol, trend_ohlcv)
                if t_ind.atr > 0 and t_ind.close > 0:
                    eff_lev = (
                        self.app_config.trading.leverage
                        if self.app_config.exchange.market == "futures"
                        else 1.0
                    )
                    trend_capital = live_eq * self.trend_capital_pct * eff_lev
                    macro_bull = (
                        (macro_trend == MacroTrend.BULL)
                        if self.macro_cfg.enabled
                        else None
                    )
                    if (
                        macro_bull
                        and self.app_config.strategy.trend_following.require_ema200_rising
                        and not macro_ema200_rising
                    ):
                        macro_bull = False
                    macro_bear_gate = short_macro_bearish if self.macro_cfg.enabled else None
                    raw_trend = self.trend_strategy.evaluate(
                        symbol=symbol,
                        current_price=indicators.close,  # latest mark price for stops
                        ema_fast_val=t_ind.ema_fast,
                        ema_slow_val=t_ind.ema_slow,
                        macd_hist=t_ind.macd_hist,
                        atr=t_ind.atr,
                        current_state=trend_state,
                        capital=trend_capital,
                        adx=t_ind.adx,
                        macro_bullish=macro_bull,
                        macro_bearish=macro_bear_gate,
                        plus_di=t_ind.plus_di,
                        minus_di=t_ind.minus_di,
                        adx_slope=t_ind.adx_slope,
                        rel_vol_blend=t_ind.relative_volume_blend,
                        choppiness=t_ind.choppiness,
                        current_time=datetime.now(timezone.utc).isoformat(),
                    )
                    if raw_trend is not None:
                        if (
                            raw_trend.action == SignalAction.START_TREND
                            and not trend_state.is_active
                            and not self._manual_paused
                        ):
                            # Cap notional strictly at allocated trend_capital (never overshoot on tight ATR)
                            ep = float(raw_trend.metadata.get("entry_price") or indicators.close)
                            ps = float(raw_trend.metadata.get("position_size") or 0.0)
                            if ep > 0 and trend_capital > 0 and ps * ep > trend_capital:
                                capped = round(trend_capital / ep, 8)
                                logger.info(
                                    f"Capping {symbol} trend size to trend_capital "
                                    f"(${trend_capital:.2f}): {ps:.2f} → {capped:.2f}"
                                )
                                raw_trend.metadata["position_size"] = capped
                            trend_signal = raw_trend
                        elif raw_trend.action in (
                            SignalAction.STOP_TREND,
                            SignalAction.MODIFY_POSITION,
                        ) and trend_state.is_active:
                            trend_signal = raw_trend

        # 5. Route signals — Futures One-Way Mode mutex: clear Grid LONG before opening Trend SHORT
        if (
            trend_signal is not None
            and trend_signal.action == SignalAction.START_TREND
            and trend_signal.metadata.get("direction") == "SHORT"
            and self.app_config.exchange.market == "futures"
        ):
            logger.warning(
                f"🔀 Futures One-Way mutex for {symbol}: pausing & clearing Grid LONG "
                f"before opening Trend SHORT"
            )
            grid_signal = None
            mutex_stop = StrategySignal(
                action=SignalAction.STOP_GRID,
                symbol=symbol,
                score=1.0,
                metadata={
                    "grid_id": self._grid_configs[symbol].grid_id if symbol in self._grid_configs else "",
                    "reason": "trend_short_mutex",
                    "liquidate_inventory": True,
                },
                strategy_id="FuturesMutex",
            )
            await self.order_manager.dispatch_signal(mutex_stop)
            self._grid_configs.pop(symbol, None)
            # Also cancel any residual grid TP sells so they don't collide with the SHORT
            try:
                await self.order_manager._cancel_orders_by_prefix(symbol, GRID_BUY_PREFIXES + ("tp_",))
            except Exception as e:
                logger.debug(f"Pre-SHORT grid order cleanup warning for {symbol}: {e}")

        if trend_signal is not None:
            await self._route_signal(trend_signal)
        if grid_signal is not None:
            await self._route_signal(grid_signal)

    async def _route_signal(self, signal: StrategySignal):
        """
        Route a signal through the risk guard and (if approved) to execution.
        """
        self._signal_count += 1

        if signal.is_expired():
            logger.debug(f"Discarded expired signal: {signal}")
            return

        # --- Risk Check ---
        verdict = self.risk_guard.check_signal(signal)
        if verdict.verdict == Verdict.BLOCKED:
            logger.warning(f" SIGNAL BLOCKED by risk: {verdict.reason}")
            return

        # --- Dispatch ---
        modified_params = verdict.modified_params if verdict.verdict == Verdict.MODIFIED else None
        if modified_params:
            logger.info(f"Signal modified by risk: {verdict.reason}")

        try:
            tracked_orders = await self.order_manager.dispatch_signal(signal, modified_params)
            logger.info(
                f"Dispatched signal {signal.signal_id}: "
                f"{signal.action.value} {signal.symbol} → {len(tracked_orders)} orders"
            )
            if signal.action == SignalAction.START_GRID and len(tracked_orders) > 0:
                self.order_manager.grid_active = True
                self.order_manager.grid_deployed_at = time.time()

            # Update strategy state based on dispatch result
            if signal.action == SignalAction.START_TREND and len(tracked_orders) > 0:
                fill_price = signal.metadata.get("entry_price", 0.0)
                old_state = self._trend_states.get(signal.symbol, TrendState.flat(signal.symbol))
                new_state = self.trend_strategy.update_state(old_state, signal, fill_price)
                self._trend_states[signal.symbol] = new_state
                mf_score = signal.metadata.get("mf_score")
                mf_mult = signal.metadata.get("mf_size_mult", 1.0)
                mf_line = (
                    f"- 多因子置信度: `{mf_score:.2f}` (仓位系数 `{mf_mult:.2f}×`)\n"
                    if mf_score is not None
                    else ""
                )
                if mf_score is not None:
                    logger.info(
                        f"ContMF4 entry {new_state.direction.value} {signal.symbol}: "
                        f"score={mf_score:.3f}, size_mult={mf_mult:.2f}x, "
                        f"factors={signal.metadata.get('mf_factors', {})}"
                    )
                self.notifier.send_background(
                    title=f"趋势开仓 {new_state.direction.value} · {signal.symbol}",
                    body=(
                        f"- 入场价: `{fill_price:.5f}`\n"
                        f"- 止损价: `{new_state.stop_loss_price:.5f}`\n"
                        f"- 数量: `{new_state.position_size:.2f}`\n"
                        f"{mf_line}"
                        f"- 当前净值: `${self._cached_live_equity:.2f}`"
                    ),
                    level="SUCCESS",
                )

            elif signal.action == SignalAction.MODIFY_POSITION:
                old_state = self._trend_states.get(signal.symbol, TrendState.flat(signal.symbol))
                if old_state.is_active:
                    self._trend_states[signal.symbol] = self.trend_strategy.update_state(
                        old_state, signal, signal.metadata.get("current_price", old_state.entry_price)
                    )

            elif signal.action == SignalAction.STOP_TREND:
                old_state = self._trend_states.get(signal.symbol, TrendState.flat(signal.symbol))
                self._trend_states[signal.symbol] = self.trend_strategy.update_state(
                    old_state, signal, signal.metadata.get("exit_price", 0.0)
                )
                pnl = signal.metadata.get("pnl_pct", 0.0)
                self.risk_guard.register_trade_result(pnl)
                self.notifier.send_background(
                    title=f"趋势平仓 · {signal.symbol}",
                    body=(
                        f"- 原因: `{signal.metadata.get('exit_reason', 'signal')}`\n"
                        f"- 收益率: `{pnl:+.2f}%`\n"
                        f"- 当前净值: `${self._cached_live_equity:.2f}`"
                    ),
                    level="SUCCESS" if pnl >= 0 else "WARN",
                )

            elif signal.action == SignalAction.STOP_GRID:
                self._grid_configs.pop(signal.symbol, None)
                if signal.metadata.get("liquidate_inventory"):
                    self.notifier.send_background(
                        title=f"宏观熊市清仓网格 · {signal.symbol}",
                        body=f"- 原因: `{signal.metadata.get('reason', 'macro_bear')}`\n- 当前净值: `${self._cached_live_equity:.2f}`",
                        level="WARN",
                        dedup_key=f"macro_liq:{signal.symbol}",
                    )

        except Exception as e:
            logger.error(f"Failed to dispatch signal {signal.signal_id}: {e}")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _watchdog(self, tick_interval: float) -> None:
        """Independent watchdog: logs if main loop hasn't ticked for 2× interval."""
        while self.running:
            remaining = tick_interval * 2
            while remaining > 0 and self.running:
                await asyncio.sleep(1.0)
                remaining -= 1.0
            if not self.running:
                break
            elapsed = time.time() - self._last_tick_time
            if elapsed > tick_interval * 2:
                logger.error(
                    f"WATCHDOG: Main loop stalled! {elapsed:.0f}s since last tick "
                    f"(tick_interval={tick_interval}s, tick_count={self._tick_count})"
                )

    def _get_tick_interval_seconds(self) -> float:
        """Convert primary interval string to seconds."""
        interval = self.config.get("data", {}).get("primary_interval", "5m")
        unit = interval[-1]
        value = int(interval[:-1])
        multipliers = {"s": 1, "m": 60, "h": 3600, "d": 86400}
        return value * multipliers.get(unit, 60)

    async def _print_order_summary(self):
        """Print a clean minutely summary: open orders table + real P&L."""
        try:
            # Fetch open orders and unified live equity from exchange
            orders = await self.exchange_client.get_open_orders()
            equity = await self._get_equity_async()

            buys = []
            sells = []
            for o in orders:
                px = float(o.get("price") or 0.0)
                if px <= 0:
                    px = float(o.get("stopPrice") or 0.0)
                qty = float(o.get("origQty") or 0.0)
                is_sl = bool(o.get("_is_algo")) or "STOP" in str(o.get("type", "")).upper()
                if str(o.get("side", "")).upper() == "BUY":
                    buys.append((px, qty, is_sl))
                else:
                    sells.append((px, qty, is_sl))

            buys.sort(key=lambda x: x[0], reverse=True)
            sells.sort(key=lambda x: x[0])

            initial = getattr(self, '_initial_equity', 0.0)
            if initial <= 0:
                initial = float(self.config["trading"].get("fallback_equity", 12))
            pnl = equity - initial
            pnl_pct = pnl / initial * 100 if initial > 0 else 0.0

            # Build table
            lines = []
            lines.append("")
            lines.append("┌──────────────────────────────────────────────────┐")
            lines.append("│              ORDER SUMMARY (60s)                 │")
            lines.append("├─────────────────┬────────────────────────────────┤")
            lines.append(f"│ {'BUY orders':<15} │ {'SELL orders':<30} │")
            lines.append("├─────────────────┼────────────────────────────────┤")
            max_rows = max(len(buys), len(sells), 1)
            for i in range(max_rows):
                if i < len(buys):
                    tag = " SL" if buys[i][2] else ""
                    buy_str = f"{buys[i][1]:.0f}@{buys[i][0]:.5f}{tag}" if tag else f"{buys[i][1]:.0f} @ {buys[i][0]:.5f}"
                else:
                    buy_str = ""
                if i < len(sells):
                    tag = " [SL]" if sells[i][2] else ""
                    sell_str = f"{sells[i][1]:.0f} @ {sells[i][0]:.5f}{tag}"
                else:
                    sell_str = ""
                lines.append(f"│ {buy_str:<15} │ {sell_str:<30} │")
            lines.append("├─────────────────┴────────────────────────────────┤")
            lines.append(f"│ Equity: ${equity:.4f}  |  P&L: {pnl:+.4f} ({pnl_pct:+.2f}%)  │")
            lines.append("└──────────────────────────────────────────────────┘")
            for line in lines:
                logger.info(line)
        except Exception as e:
            logger.debug(f"Order summary failed: {e}")

    async def _log_status_async(self):
        """Log current system status with live exchange equity."""
        sm = self.state_machine.snapshot()
        equity = await self._get_equity_async()
        self.risk_guard.update_peak_equity()
        positions = len(self._get_positions())
        risk = self.risk_guard.get_risk_summary()

        logger.info(
            f"TICK #{self._tick_count} | State: {sm.state} | "
            f"Equity: ${equity:,.2f} | Positions: {positions} | "
            f"DD: {risk['drawdown_pct']:.1f}% | "
            f"Signals: {self._signal_count}"
        )


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------

async def main():
    """Application entry point."""
    config = load_config()
    system = TradingSystem(config)

    # Graceful shutdown on signals (Unix only; Windows raises NotImplementedError)
    loop = asyncio.get_running_loop()
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: asyncio.create_task(system.stop()))
    except NotImplementedError:
        # Windows: asyncio signal handlers not supported. Ctrl+C still works.
        pass

    try:
        await system.start()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
    finally:
        await system.stop()


if __name__ == "__main__":
    asyncio.run(main())
