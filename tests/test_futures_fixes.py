"""
Regression tests for Futures execution, WebSocket URL migration, startup position
recovery, RiskGuard drawdown clamping, and monitor token log redaction.
"""

from __future__ import annotations

import logging
import os
import sys
import time
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data.market_data import MarketDataEngine
from execution.exchange_client import (
    BalanceInfo,
    ExchangeClient,
    OrderRequest,
    OrderResponse,
    SymbolInfo,
)
from execution.order_manager import OrderManager
from monitor.web_server import TokenRedactFilter, redact_tokens
from risk.risk_guard import RiskGuard
from strategy.signal import SignalAction, SignalBuilder
from strategy.trend_strategy import TrendDirection, TrendState


# ---------------------------------------------------------------------------
# 1. ExchangeClient: _signed_request immutability + Futures WS /private URLs
# ---------------------------------------------------------------------------

class _FakeHTTPResponse:
    def __init__(self, status: int, payload: Any):
        self.status = status
        self._payload = payload

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, responses: Dict[str, Any]):
        self.responses = responses
        self.requested_urls: List[str] = []

    def get(self, url: str, headers=None, timeout=None):
        self.requested_urls.append(url)
        path = urlparse(url).path
        return _FakeHTTPResponse(200, self.responses.get(path, []))


class TestExchangeClientFixes:
    @pytest.mark.asyncio
    async def test_signed_request_does_not_mutate_params_and_open_orders_signs_cleanly(self):
        """
        Regression for Binance API error [400]: Signature for this request is not valid.
        get_open_orders() calls /openOrders then /openAlgoOrders; both must carry valid
        fresh HMAC signatures computed WITHOUT any leaked signature parameter.
        """
        client = ExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            testnet=True,
            market="futures",
        )
        fake_sess = _FakeSession({
            "/fapi/v1/openOrders": [
                {"symbol": "DOGEUSDT", "orderId": 101, "side": "BUY", "price": "0.055", "origQty": "100"}
            ],
            "/fapi/v1/openAlgoOrders": [
                {
                    "algoId": 202,
                    "clientAlgoId": "trend_sl_xyz",
                    "symbol": "DOGEUSDT",
                    "side": "BUY",
                    "orderType": "STOP_MARKET",
                    "price": "0.00000",
                    "triggerPrice": "0.059",
                    "quantity": "1000",
                    "reduceOnly": True,
                }
            ],
        })
        client._session = fake_sess

        # Caller dict must remain unmutated across calls
        shared_params = {"symbol": "DOGEUSDT"}
        await client._signed_request("GET", "/fapi/v1/openOrders", shared_params)
        assert shared_params == {"symbol": "DOGEUSDT"}

        # get_open_orders must merge both endpoints with valid signatures
        fake_sess.requested_urls.clear()
        orders = await client.get_open_orders("DOGEUSDT")
        assert len(orders) == 2
        algo_order = next(o for o in orders if o.get("_is_algo"))
        assert algo_order["price"] == "0.059"
        assert len(fake_sess.requested_urls) == 2

        for url in fake_sess.requested_urls:
            qs = parse_qs(urlparse(url).query)
            assert len(qs["signature"]) == 1
            sig_sent = qs["signature"][0]
            unsigned = {k: v[0] for k, v in qs.items() if k != "signature"}
            assert client._sign(unsigned) == sig_sent

    def test_futures_private_user_stream_urls(self):
        live = ExchangeClient(api_key="k", api_secret="s", testnet=False, market="futures")
        test = ExchangeClient(api_key="k", api_secret="s", testnet=True, market="futures")
        assert live.get_user_stream_ws_url("lk123") == "wss://fstream.binance.com/private/ws/lk123"
        assert test.get_user_stream_ws_url("lk123") == "wss://fstream.binancefuture.com/private/ws/lk123"

    @pytest.mark.asyncio
    async def test_futures_get_my_trades_returns_latest_tail_across_batches(self):
        """
        Regression: Binance Futures /fapi/v1/userTrades without startTime/fromId returns
        the OLDEST N trades in the 7d window. get_my_trades(limit=30) must fetch up to the
        newest tail and return the latest 30 fills (even across >1000 trades).
        """
        client = ExchangeClient(api_key="k", api_secret="s", testnet=True, market="futures")

        # Case 1: 37 total trades in single batch -> limit=30 returns IDs 8..37
        all_37 = [{"id": i, "time": 1000 + i} for i in range(1, 38)]

        async def fake_req_single(method, endpoint, params=None):
            assert endpoint == "/fapi/v1/userTrades"
            lim = int((params or {}).get("limit", 50))
            return all_37[:lim]

        client._signed_request = fake_req_single
        got = await client.get_my_trades("DOGEUSDT", limit=30)
        assert len(got) == 30
        assert [t["id"] for t in got] == list(range(8, 38))

        # Case 2: 1025 total trades spanning 2 batches -> limit=30 returns IDs 996..1025
        all_1025 = [{"id": i, "time": 1000 + i} for i in range(1, 1026)]
        calls = []

        async def fake_req_multi(method, endpoint, params=None):
            p = dict(params or {})
            calls.append(p)
            fid = int(p.get("fromId", 1))
            lim = int(p.get("limit", 1000))
            subset = [t for t in all_1025 if t["id"] >= fid]
            return subset[:lim]

        client._signed_request = fake_req_multi
        got2 = await client.get_my_trades("DOGEUSDT", limit=30)
        assert len(calls) == 2
        assert calls[1]["fromId"] == 1001
        assert len(got2) == 30
        assert [t["id"] for t in got2] == list(range(996, 1026))



# ---------------------------------------------------------------------------
# 2. MarketDataEngine: Binance 2026 /market WS URL builder
# ---------------------------------------------------------------------------

class TestMarketDataWSUrl:
    def test_futures_market_ws_url_preserves_market_path(self):
        eng = MarketDataEngine(
            symbols=["DOGEUSDT"],
            intervals=["5m", "1h"],
            ws_base_url="wss://fstream.binance.com/market/ws",
        )
        url, streams = eng._build_combined_stream_url()
        assert streams == ["dogeusdt@kline_5m", "dogeusdt@kline_1h"]
        assert url == "wss://fstream.binance.com/market/stream?streams=dogeusdt@kline_5m/dogeusdt@kline_1h"

    def test_spot_ws_url_strips_exact_ws_suffix(self):
        eng = MarketDataEngine(
            symbols=["BTCUSDT"],
            intervals=["5m"],
            ws_base_url="wss://stream.binance.com:9443/ws",
        )
        url, _ = eng._build_combined_stream_url()
        assert url == "wss://stream.binance.com:9443/stream?streams=btcusdt@kline_5m"


# ---------------------------------------------------------------------------
# 3. OrderManager: Futures userTrades side parsing, rebuy guards & delayed ACK
# ---------------------------------------------------------------------------

class _FuturesMockClient:
    def __init__(self, long_pos: float = 0.0):
        self.market = "futures"
        self.api_key = ""
        self._long_pos = long_pos
        self._ticker_price = 0.0565
        self._my_trades: List[Dict[str, Any]] = []
        self._open_orders: List[Dict[str, Any]] = []
        self._order_statuses: Dict[str, Dict[str, Any]] = {}
        self.placed_orders: List[OrderRequest] = []
        self._next_oid = 5000
        self._market_ack_zero_once = False

    def get_symbol_info(self, symbol: str) -> SymbolInfo:
        return SymbolInfo.default_for(symbol)

    async def get_futures_positions(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        return [{"symbol": "DOGEUSDT", "positionAmt": str(self._long_pos)}]

    async def get_asset_balance(self, asset: str) -> BalanceInfo:
        return BalanceInfo(asset=asset.upper(), free=5000.0, locked=0.0)

    async def get_ticker_price(self, symbol: str) -> float:
        return self._ticker_price

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        return list(self._open_orders)

    async def get_my_trades(self, symbol: str, limit: int = 50, **kw) -> List[Dict[str, Any]]:
        return list(self._my_trades)

    async def get_order_status(self, symbol: str, order_id: Optional[str] = None, **kw) -> Dict[str, Any]:
        return self._order_statuses.get(str(order_id), {"status": "FILLED", "executedQty": "0"})

    async def place_order(self, request: OrderRequest) -> OrderResponse:
        self._next_oid += 1
        oid = str(self._next_oid)
        self.placed_orders.append(request)
        exec_qty = request.quantity if request.order_type == "MARKET" else 0.0
        status = "FILLED" if request.order_type == "MARKET" else "NEW"
        if request.order_type == "MARKET" and self._market_ack_zero_once:
            self._market_ack_zero_once = False
            exec_qty = 0.0
            status = "NEW"
            self._order_statuses[oid] = {
                "status": "FILLED",
                "executedQty": str(request.quantity),
                "cumQuote": str(request.quantity * self._ticker_price),
            }
        return OrderResponse(
            order_id=request.client_order_id or oid,
            exchange_order_id=oid,
            client_order_id=request.client_order_id or oid,
            symbol=request.symbol,
            side=request.side,
            order_type=request.order_type,
            status=status,
            price=request.price or self._ticker_price,
            quantity=request.quantity,
            executed_qty=exec_qty,
            cummulative_quote_qty=exec_qty * self._ticker_price,
            created_at="",
            updated_at="",
        )

    async def cancel_order(self, symbol: str, **kw):
        return {"status": "CANCELED"}


def _build_futures_mgr(client: _FuturesMockClient):
    grid_fills: Dict[str, Dict[str, Any]] = {}

    def buy_fill(trade_id, symbol, exchange_order_id, buy_price, buy_qty, buy_time, profit_pct):
        grid_fills[trade_id] = {
            "trade_id": trade_id,
            "symbol": symbol,
            "exchange_order_id": exchange_order_id,
            "buy_price": buy_price,
            "buy_qty": buy_qty,
            "buy_time": buy_time,
            "sell_price": buy_price * (1.0 + profit_pct / 100.0),
            "sell_placed": False,
            "sell_filled": False,
            "sell_order_id": None,
            "sell_client_order_id": None,
        }
        return True

    def sell_placed(trade_id, soid, scid):
        if trade_id in grid_fills:
            grid_fills[trade_id]["sell_placed"] = True
            grid_fills[trade_id]["sell_order_id"] = soid
            grid_fills[trade_id]["sell_client_order_id"] = scid

    def sell_filled(trade_id, px, ts):
        if trade_id in grid_fills:
            grid_fills[trade_id]["sell_filled"] = True

    mgr = OrderManager(
        exchange_client=client,
        ledger_record_order=lambda **kw: f"ord_{len(client.placed_orders)}",
        grid_profit_pct=1.8,
        enable_user_stream=False,
        symbols=["DOGEUSDT"],
        ledger_grid_buy_fill=buy_fill,
        ledger_grid_sell_placed=sell_placed,
        ledger_grid_sell_filled=sell_filled,
        ledger_get_pending_tp_fills=lambda sym=None: [
            r for r in grid_fills.values() if not r["sell_filled"]
        ],
        ledger_get_grid_fill_by_sell_order=lambda soid: next(
            (r for r in grid_fills.values() if r["sell_order_id"] == soid), None
        ),
    )
    mgr.grid_active = True
    mgr.grid_deployed_at = time.time() - 60.0
    return mgr, grid_fills


class TestOrderManagerFuturesFixes:
    @pytest.mark.asyncio
    async def test_futures_user_trades_buy_is_not_misclassified_as_sell(self):
        """
        Regression for order_manager.reconcile() misclassifying Futures BUY fills
        as SELL because /fapi/v1/userTrades uses 'side'/'buyer', NOT 'isBuyer'.
        """
        client = _FuturesMockClient(long_pos=1381.0)
        now_ms = int(time.time() * 1000)
        client._my_trades = [{
            "id": 183535352,
            "orderId": 2399799196,
            "symbol": "DOGEUSDT",
            "side": "BUY",
            "buyer": True,  # Futures payload — NO 'isBuyer' key!
            "price": "0.05644",
            "qty": "1381",
            "commission": "0.0156",
            "commissionAsset": "USDT",
            "time": now_ms,
        }]
        mgr, _ = _build_futures_mgr(client)
        await mgr.reconcile()

        # Must place a reduceOnly TP SELL, NOT a rebuy BUY!
        assert len(client.placed_orders) == 1
        tp = client.placed_orders[0]
        assert tp.side == "SELL"
        assert tp.reduce_only is True
        assert tp.client_order_id == "tp_183535352"
        assert mgr._consecutive_buys == 1

    @pytest.mark.asyncio
    async def test_non_grid_sell_and_nearby_open_buy_do_not_spawn_duplicate_rebuy(self):
        """
        1) An untagged Trend SHORT SELL must NOT trigger a grid rebuy.
        2) A Grid TP SELL whose rebuy price is within 0.3% of an existing open BUY
           must skip rebuy (preventing 1-tick duplicate stacking).
        """
        client = _FuturesMockClient(long_pos=0.0)
        now_ms = int(time.time() * 1000)
        mgr, grid_fills = _build_futures_mgr(client)

        # Case 1: Trend SHORT SELL (not in grid_fills, no tp_ cid) -> NO rebuy
        client._my_trades = [{
            "id": 9001, "orderId": 8001, "side": "SELL", "buyer": False,
            "price": "0.05699", "qty": "61321", "commission": "1.39",
            "commissionAsset": "USDT", "time": now_ms,
        }]
        await mgr.reconcile()
        assert client.placed_orders == []

        # Case 2: Valid Grid TP SELL, but an open BUY already exists 1 tick away (0.05545 vs 0.05544)
        grid_fills["buy_1"] = {
            "trade_id": "buy_1", "symbol": "DOGEUSDT", "exchange_order_id": "7001",
            "buy_price": 0.05544, "buy_qty": 1381.0, "buy_time": "2026-11-28T06:00:00+00:00",
            "sell_price": 0.05644, "sell_placed": True, "sell_filled": False,
            "sell_order_id": "8002", "sell_client_order_id": "tp_buy_1",
        }
        client._open_orders = [
            {"orderId": "2399799199", "symbol": "DOGEUSDT", "side": "BUY", "price": "0.05545", "origQty": "1406"}
        ]
        client._my_trades = [{
            "id": 9002, "orderId": 8002, "side": "SELL", "buyer": False,
            "price": "0.05644", "qty": "1381", "commission": "0.015",
            "commissionAsset": "USDT", "time": now_ms,
        }]
        await mgr.reconcile()
        assert grid_fills["buy_1"]["sell_filled"] is True
        assert client.placed_orders == []

    @pytest.mark.asyncio
    async def test_reconcile_futures_stale_grid_fills_clears_ghosts_when_flat_or_short(self):
        client = _FuturesMockClient(long_pos=0.0)
        mgr, grid_fills = _build_futures_mgr(client)
        for i in range(3):
            tid = f"ghost_{i}"
            grid_fills[tid] = {
                "trade_id": tid, "symbol": "DOGEUSDT", "exchange_order_id": f"b_{i}",
                "buy_price": 0.057, "buy_qty": 2000.0, "buy_time": "2026-11-27T14:00:00+00:00",
                "sell_price": 0.058, "sell_placed": False, "sell_filled": False,
                "sell_order_id": None, "sell_client_order_id": None,
            }

        # When open_long_qty > 0, nothing is cleared
        assert await mgr.reconcile_futures_stale_grid_fills("DOGEUSDT", open_long_qty=2000.0) == 0
        # When open_long_qty == 0, all 3 ghost fills are settled
        assert await mgr.reconcile_futures_stale_grid_fills("DOGEUSDT", open_long_qty=0.0, mark_price=0.0565) == 3
        assert all(g["sell_filled"] for g in grid_fills.values())

    @pytest.mark.asyncio
    async def test_dispatch_trend_places_stop_loss_even_when_market_ack_has_zero_exec_qty(self):
        client = _FuturesMockClient(long_pos=0.0)
        client._market_ack_zero_once = True
        mgr, _ = _build_futures_mgr(client)

        sig = (
            SignalBuilder(SignalAction.START_TREND, "DOGEUSDT", 0.9)
            .with_metadata("direction", "SHORT")
            .with_metadata("entry_price", 0.0565)
            .with_metadata("position_size", 5000.0)
            .with_metadata("stop_loss", 0.0585)
            .build()
        )
        tracked = await mgr.dispatch_signal(sig)
        assert len(tracked) == 1
        assert len(client.placed_orders) == 2
        assert client.placed_orders[1].order_type == "STOP_MARKET"
        assert client.placed_orders[1].side == "BUY"
        assert client.placed_orders[1].reduce_only is True


# ---------------------------------------------------------------------------
# 4. RiskGuard drawdown clamping & Monitor token redaction
# ---------------------------------------------------------------------------

class TestRiskAndSecurityFixes:
    def test_risk_summary_drawdown_is_never_negative(self):
        eq = [5000.0]
        rg = RiskGuard(
            config={"max_drawdown_pct": 15.0, "max_daily_loss_pct": 5.0},
            equity_provider=lambda: eq[0],
            positions_provider=lambda: [],
            trade_history_provider=lambda _s: [],
        )
        rg.sync_baseline(5000.0)
        eq[0] = 5025.0  # Equity rose above peak before next peak update
        summary = rg.get_risk_summary()
        assert summary["drawdown_pct"] == 0.0

    def test_token_redaction_masks_query_secrets(self):
        raw = 'GET /api/status?token=supersecret123&foo=bar HTTP/1.1 "http://1.2.3.4:8080/?token=supersecret123"'
        clean = redact_tokens(raw)
        assert "supersecret123" not in clean
        assert "token=***" in clean
        assert "&foo=bar" in clean

        flt = TokenRedactFilter()
        rec = logging.LogRecord(
            name="aiohttp.access", level=logging.INFO, pathname="", lineno=0,
            msg='127.0.0.1 "%s" 200', args=("GET /api/orders?token=abc999 HTTP/1.1",),
            exc_info=None,
        )
        assert flt.filter(rec) is True
        assert "abc999" not in rec.getMessage()
        assert "token=***" in rec.getMessage()


# ---------------------------------------------------------------------------
# 5. TradingSystem Futures startup position recovery & emergency_stop signals
# ---------------------------------------------------------------------------

class TestTradingSystemFuturesIntegration:
    @pytest.mark.asyncio
    async def test_startup_position_sync_recovers_open_short_and_clears_ghost_grid_fills(self):
        """
        Verify TradingSystem._sync_futures_positions_on_startup() recovers an open
        -41,775 DOGE SHORT into _trend_states (freezing Grid LONG and preventing
        duplicate SHORT entries) and clears stale ghost grid_fills.
        """
        from config.schema import AppConfig
        from main import TradingSystem

        # Construct a minimal TradingSystem instance without touching PostgreSQL
        ts = object.__new__(TradingSystem)
        ts.app_config = AppConfig.model_validate({
            "exchange": {"market": "futures", "testnet": True},
            "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5},
            "strategy": {"trend_following": {"allow_short": True}},
        })
        ts._trend_states = {}
        ts._cached_futures_positions = []
        ts._futures_positions_synced = False

        client = _FuturesMockClient(long_pos=0.0)

        async def fake_positions(symbol=None):
            return [{
                "symbol": "DOGEUSDT",
                "positionAmt": "-41775",
                "entryPrice": "0.05699",
                "markPrice": "0.05648",
                "unRealizedProfit": "21.30525",
            }]

        client.get_futures_positions = fake_positions
        mgr, grid_fills = _build_futures_mgr(client)
        grid_fills["old_1"] = {
            "trade_id": "old_1", "symbol": "DOGEUSDT", "exchange_order_id": "b1",
            "buy_price": 0.0573, "buy_qty": 2500.0, "buy_time": "2026-11-27T14:31:00+00:00",
            "sell_price": 0.0583, "sell_placed": False, "sell_filled": False,
            "sell_order_id": None, "sell_client_order_id": None,
        }

        ts.exchange_client = client
        ts.order_manager = mgr
        ts._ledger_get_pending_tp_fills = lambda sym=None: [
            r for r in grid_fills.values() if not r["sell_filled"]
        ]

        await ts._sync_futures_positions_on_startup()

        recovered = ts._trend_states.get("DOGEUSDT")
        assert recovered is not None
        assert recovered.is_active is True
        assert recovered.direction == TrendDirection.SHORT
        assert recovered.position_size == 41775.0
        assert recovered.entry_price == 0.05699
        assert recovered.stop_loss_price > 0.05699
        assert grid_fills["old_1"]["sell_filled"] is True
        assert len(ts._get_positions()) == 1
        assert ts._get_positions()[0]["quantity"] == -41775.0

    @pytest.mark.asyncio
    async def test_emergency_stop_builds_valid_strategy_signals(self):
        """
        Regression for emergency_stop failing with TypeError on invalid
        StrategySignal(confidence=..., source=...) kwargs.
        """
        from config.schema import AppConfig
        from core.state_machine import TradingStateMachine
        from main import TradingSystem

        ts = object.__new__(TradingSystem)
        ts.app_config = AppConfig.model_validate({
            "exchange": {"market": "futures", "testnet": True},
            "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5},
        })
        ts._manual_paused = False
        ts._cached_live_equity = 5000.0
        ts._grid_configs = {}
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.SHORT,
                entry_price=0.057,
                position_size=1000.0,
                stop_loss_price=0.059,
                trailing_stop_price=0.059,
            )
        }
        ts.state_machine = TradingStateMachine()

        dispatched = []

        class _FakeOM:
            async def dispatch_signal(self, sig):
                dispatched.append(sig)
                return []

        class _FakeEC:
            async def cancel_all_orders(self, sym):
                return []

        class _FakeNotifier:
            async def send(self, **kw):
                return None

        ts.order_manager = _FakeOM()
        ts.exchange_client = _FakeEC()
        ts.notifier = _FakeNotifier()

        res = await ts._handle_web_control("emergency_stop", {"confirm": "STOP"})
        assert res["ok"] is True
        assert [s.action for s in dispatched] == [SignalAction.STOP_TREND, SignalAction.STOP_GRID]
        assert all(s.score == 1.0 and s.strategy_id == "WebControl" for s in dispatched)
        assert ts._trend_states["DOGEUSDT"].is_active is False

    def test_monitor_snapshot_computes_unrealized_pnl_for_futures_and_spot(self):
        from config.schema import AppConfig
        from core.state_machine import TradingStateMachine
        from main import TradingSystem

        class _FakeData:
            def __init__(self, px: float):
                self._px = px
            def get_latest_price_sync(self, sym):
                return self._px
            def get_data_age(self, sym):
                return 1.0

        class _FakeLedger:
            def get_total_equity(self):
                return 5000.0
            def get_trade_history(self, limit=25):
                return []
            def get_equity_curve(self, limit=120):
                return []

        class _FakeNotifier:
            enabled = False

        class _FakeRisk:
            def get_risk_summary(self):
                return {"drawdown_pct": 0.0}

        def _base_ts(market: str, px: float):
            ts = object.__new__(TradingSystem)
            ts.app_config = AppConfig.model_validate({
                "exchange": {"market": market, "testnet": True},
                "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5 if market == "futures" else 1.0},
            })
            ts.running = True
            ts._manual_paused = False
            ts._cached_live_equity = 5025.0
            ts._initial_equity = 5000.0
            ts._start_time = time.time() - 60
            ts._tick_count = 3
            ts._signal_count = 1
            ts._trend_states = {}
            ts._grid_configs = {}
            ts._current_regime = {}
            ts._macro_trend = {}
            ts._macro_paused_grid = {}
            ts._trend_paused_grid = {}
            ts._short_macro_bearish = {}
            ts._last_prices = {"DOGEUSDT": px}
            ts._cached_futures_positions = []
            ts.data_engine = _FakeData(px)
            ts.ledger = _FakeLedger()
            ts.notifier = _FakeNotifier()
            ts.risk_guard = _FakeRisk()
            ts.state_machine = TradingStateMachine()
            ts._get_tunable_params = lambda: {}
            ts._ledger_get_pending_tp_fills = lambda sym=None: []
            return ts

        # 1) Futures SHORT: -41,775 @ 0.05699, live=0.05626 -> +$30.49575 (+1.281%)
        ts_fut = _base_ts("futures", 0.05626)
        ts_fut._cached_futures_positions = [{
            "symbol": "DOGEUSDT",
            "quantity": -41775.0,
            "avg_entry_price": 0.05699,
            "current_price": 0.05626,
            "unrealized_pnl": 30.49575,
        }]
        snap_fut = ts_fut._build_monitor_snapshot()
        assert abs(snap_fut["unrealized_pnl_usd"] - 30.4958) < 0.01
        assert abs(snap_fut["symbols"][0]["unrealized_pnl_usd"] - 30.4958) < 0.01
        assert abs(snap_fut["symbols"][0]["unrealized_pnl_pct"] - 1.281) < 0.01
        assert abs(snap_fut["wallet_balance"] - (5025.0 - 30.4958)) < 0.02

        # 2) Spot grid holdings: 1000 DOGE bought @ 0.055, live=0.057 -> +$2.00 (+3.636%)
        ts_spot = _base_ts("spot", 0.057)
        ts_spot._ledger_get_pending_tp_fills = lambda sym=None: [
            {"buy_qty": 1000.0, "buy_price": 0.055}
        ]
        snap_spot = ts_spot._build_monitor_snapshot()
        assert abs(snap_spot["unrealized_pnl_usd"] - 2.0) < 0.001
        assert abs(snap_spot["symbols"][0]["grid_unrealized_pnl_usd"] - 2.0) < 0.001
        assert snap_spot["symbols"][0]["grid_qty"] == 1000.0
        assert abs(snap_spot["symbols"][0]["unrealized_pnl_pct"] - 3.636) < 0.01

    def test_exchange_hard_sl_fill_arms_cooldown_but_trailing_sl_does_not(self):
        """_on_trend_stop_filled must arm SL cooldown on hard SL, not on ratcheted trailing SL."""
        from main import TradingSystem
        from strategy.trend_strategy import TrendDirection, TrendState, TrendStrategy

        class _FakeNotifier:
            def send_background(self, **kwargs):
                pass

        class _FakeRisk:
            def __init__(self):
                self.results = []

            def register_trade_result(self, pnl):
                self.results.append(pnl)

        ts = TradingSystem.__new__(TradingSystem)
        ts._cached_live_equity = 5000.0
        ts.notifier = _FakeNotifier()
        ts.risk_guard = _FakeRisk()
        ts.trend_strategy = TrendStrategy(stop_loss_cooldown_hours=6.0, allow_short=True)

        # Case 1: Hard SL on SHORT (trailing_stop >= stop_loss) -> arms last_stop_loss_time
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.SHORT,
                entry_price=0.057,
                position_size=1000.0,
                stop_loss_price=0.0585,
                trailing_stop_price=0.0595,  # wider than SL -> hard SL hit
            )
        }
        ts._on_trend_stop_filled("DOGEUSDT", fill_price=0.0585, fill_qty=1000.0)
        assert not ts._trend_states["DOGEUSDT"].is_active
        assert ts._trend_states["DOGEUSDT"].last_stop_loss_time is not None

        # Case 2: Ratcheted trailing stop on SHORT (0 < trailing_stop < stop_loss) -> NO cooldown
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.SHORT,
                entry_price=0.057,
                position_size=1000.0,
                stop_loss_price=0.0585,
                trailing_stop_price=0.0550,  # tighter than SL -> profitable trailing stop
            )
        }
        ts._on_trend_stop_filled("DOGEUSDT", fill_price=0.0550, fill_qty=1000.0)
        assert not ts._trend_states["DOGEUSDT"].is_active
        assert ts._trend_states["DOGEUSDT"].last_stop_loss_time is None
        assert ts._trend_states["DOGEUSDT"].last_trailing_exit_time is not None
        assert ts._trend_states["DOGEUSDT"].last_trailing_exit_direction == "SHORT"

    @pytest.mark.asyncio
    async def test_manual_close_futures_partial_resizes_sl(self):
        """
        50% manual close of an active Futures SHORT must:
          1) cancel existing trend_sl_* orders,
          2) submit reduceOnly BUY MARKET for half qty with trend_manual_* cid,
          3) shrink TrendState.position_size to exact remaining qty,
          4) re-arm a fresh STOP_MARKET reduceOnly stop-loss for remaining qty.
        """
        from config.schema import AppConfig
        from main import TradingSystem

        class _FakeNotifier:
            def __init__(self):
                self.msgs = []

            def send_background(self, **kwargs):
                self.msgs.append(kwargs)

        client = _FuturesMockClient(long_pos=0.0)
        client._ticker_price = 0.0560
        pos_state = {"amt": -40000.0}

        async def fake_positions(symbol=None):
            if abs(pos_state["amt"]) <= 1e-12:
                return []
            return [{
                "symbol": "DOGEUSDT",
                "positionAmt": str(pos_state["amt"]),
                "entryPrice": "0.0570",
                "markPrice": "0.0560",
                "unRealizedProfit": str((0.0570 - 0.0560) * abs(pos_state["amt"])),
            }]

        orig_place = client.place_order

        async def tracking_place(req: OrderRequest):
            if req.order_type == "MARKET" and req.side == "BUY":
                pos_state["amt"] += req.quantity
            return await orig_place(req)

        client.get_futures_positions = fake_positions
        client.place_order = tracking_place
        client._open_orders = [{
            "symbol": "DOGEUSDT",
            "orderId": "9001",
            "clientOrderId": "trend_sl_old123",
            "side": "BUY",
            "type": "STOP_MARKET",
            "price": "0.05766",
            "origQty": "40000",
        }]
        cancelled = []

        async def fake_cancel(symbol, **kw):
            cancelled.append((symbol, kw))
            client._open_orders = []
            return {"status": "CANCELED"}

        client.cancel_order = fake_cancel

        mgr, _ = _build_futures_mgr(client)

        ts = object.__new__(TradingSystem)
        ts.app_config = AppConfig.model_validate({
            "exchange": {"market": "futures", "testnet": True},
            "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5},
            "strategy": {"trend_following": {"allow_short": True}},
        })
        ts.exchange_client = client
        ts.order_manager = mgr
        ts.notifier = _FakeNotifier()
        ts._last_prices = {"DOGEUSDT": 0.0560}
        ts._cached_live_equity = 5040.0
        ts._open_orders_cache_ts = 999.0
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.SHORT,
                entry_price=0.0570,
                position_size=40000.0,
                stop_loss_price=0.0585,
                trailing_stop_price=0.05766,
            )
        }

        async def noop_equity():
            return 5040.0

        ts._get_equity_async = noop_equity

        res = await ts._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 50})
        assert res["ok"] is True
        assert res["direction"] == "SHORT"
        assert res["closed_qty"] == 20000.0
        assert res["remaining_qty"] == 20000.0
        assert abs(res["est_pnl_usd"] - 20.0) < 0.05
        assert abs(res["new_stop_loss"] - 0.05766) < 1e-6
        assert ts._open_orders_cache_ts == 0.0

        # Old trend_sl_ was cancelled
        assert len(cancelled) == 1

        # Placed 2 orders: (1) reduceOnly BUY MARKET 20000, (2) reduceOnly STOP_MARKET 20000 @ 0.05766
        assert len(client.placed_orders) == 2
        mkt, sl = client.placed_orders
        assert mkt.order_type == "MARKET"
        assert mkt.side == "BUY"
        assert mkt.reduce_only is True
        assert mkt.quantity == 20000.0
        assert (mkt.client_order_id or "").startswith("trend_manual_")

        assert sl.order_type == "STOP_MARKET"
        assert sl.side == "BUY"
        assert sl.reduce_only is True
        assert sl.quantity == 20000.0
        assert abs(sl.stop_price - 0.05766) < 1e-6
        assert (sl.client_order_id or "").startswith("trend_sl_")

        # Local TrendState updated cleanly
        assert ts._trend_states["DOGEUSDT"].is_active is True
        assert ts._trend_states["DOGEUSDT"].position_size == 20000.0
        assert len(ts.notifier.msgs) == 1

    @pytest.mark.asyncio
    async def test_manual_close_futures_full_dust_promotion_and_validation(self):
        """
        Verify:
          - 100% full close resets TrendState to FLAT without arming SL cooldown and does not re-arm SL.
          - Dust protection promotes partial close to 100% when leftover < minNotional.
          - Partial close whose closed portion < minNotional is rejected with ValueError.
          - Invalid pct or unconfigured symbol raises ValueError.
          - Full Futures LONG close settles stale pending grid_fills.
        """
        from config.schema import AppConfig
        from main import TradingSystem

        class _FakeNotifier:
            def send_background(self, **kwargs):
                pass

        def _make_ts(pos_amt: float, direction: TrendDirection):
            client = _FuturesMockClient(long_pos=0.0)
            client._ticker_price = 0.0560

            async def fake_positions(symbol=None):
                return [{
                    "symbol": "DOGEUSDT",
                    "positionAmt": str(pos_amt),
                    "entryPrice": "0.0570",
                    "markPrice": "0.0560",
                    "unRealizedProfit": "0.0",
                }]

            client.get_futures_positions = fake_positions
            mgr, grid_fills = _build_futures_mgr(client)

            ts = object.__new__(TradingSystem)
            ts.app_config = AppConfig.model_validate({
                "exchange": {"market": "futures", "testnet": True},
                "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5},
            })
            ts.exchange_client = client
            ts.order_manager = mgr
            ts.notifier = _FakeNotifier()
            ts._last_prices = {"DOGEUSDT": 0.0560}
            ts._cached_live_equity = 5000.0
            ts._open_orders_cache_ts = 100.0
            ts._trend_states = {
                "DOGEUSDT": TrendState(
                    symbol="DOGEUSDT",
                    direction=direction,
                    entry_price=0.0570,
                    position_size=abs(pos_amt),
                    stop_loss_price=0.0585 if direction == TrendDirection.SHORT else 0.0550,
                    trailing_stop_price=0.0585 if direction == TrendDirection.SHORT else 0.0550,
                )
            }

            async def noop_equity():
                return 5000.0

            ts._get_equity_async = noop_equity
            return ts, client, grid_fills

        # 1) Validation failures
        ts_val, client_val, _ = _make_ts(-1000.0, TrendDirection.SHORT)
        for bad in (
            {"symbol": "XYZUSDT", "pct": 50},
            {"symbol": "DOGEUSDT", "pct": 0},
            {"symbol": "DOGEUSDT", "pct": -10},
            {"symbol": "DOGEUSDT", "pct": 120},
            {"symbol": "DOGEUSDT", "pct": "abc"},
        ):
            with pytest.raises(ValueError):
                await ts_val._handle_web_control("close_position", bad)
        assert client_val.placed_orders == []

        # 2) Close amount below min_notional ($1.00 for default DOGEUSDT): 100 * 10% = 10 DOGE = $0.56
        ts_small, client_small, _ = _make_ts(-100.0, TrendDirection.SHORT)
        with pytest.raises(ValueError, match="最小下单额"):
            await ts_small._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 10})
        assert client_small.placed_orders == []

        # 3) Dust promotion: 100 DOGE ($5.60) at 90% leaves 10 DOGE ($0.56 < $1.00) -> promotes to 100% full close
        ts_dust, client_dust, _ = _make_ts(-100.0, TrendDirection.SHORT)
        res_dust = await ts_dust._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 90})
        assert res_dust["closed_qty"] == 100.0
        assert res_dust["remaining_qty"] == 0.0
        assert len(client_dust.placed_orders) == 1  # market close only, NO new SL
        assert ts_dust._trend_states["DOGEUSDT"].is_active is False
        assert ts_dust._trend_states["DOGEUSDT"].last_stop_loss_time is None

        # 4) Full close of Futures LONG settles pending grid_fills
        ts_long, client_long, grid_fills = _make_ts(2000.0, TrendDirection.LONG)
        grid_fills["g1"] = {
            "trade_id": "g1", "symbol": "DOGEUSDT", "exchange_order_id": "b1",
            "buy_price": 0.056, "buy_qty": 1000.0, "buy_time": "2026-11-28T00:00:00+00:00",
            "sell_price": 0.057, "sell_placed": False, "sell_filled": False,
            "sell_order_id": None, "sell_client_order_id": None,
        }
        res_long = await ts_long._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 100})
        assert res_long["direction"] == "LONG"
        assert res_long["remaining_qty"] == 0.0
        assert client_long.placed_orders[0].side == "SELL"
        assert client_long.placed_orders[0].reduce_only is True
        assert grid_fills["g1"]["sell_filled"] is True

    @pytest.mark.asyncio
    async def test_manual_close_spot_partial_and_full(self):
        """Spot manual close sells base balance via MARKET SELL and re-arms/clears TrendState."""
        from config.schema import AppConfig
        from main import TradingSystem

        client = _FuturesMockClient(long_pos=0.0)
        client.market = "spot"
        client._ticker_price = 0.0600
        spot_bal = {"free": 1000.0}

        async def fake_balances():
            return [BalanceInfo(asset="DOGE", free=spot_bal["free"], locked=0.0)]

        async def fake_asset_bal(asset):
            return BalanceInfo(asset=asset.upper(), free=spot_bal["free"], locked=0.0)

        orig_place = client.place_order

        async def spot_place(req: OrderRequest):
            if req.order_type == "MARKET" and req.side == "SELL":
                spot_bal["free"] = max(0.0, spot_bal["free"] - req.quantity)
            return await orig_place(req)

        client.get_balances = fake_balances
        client.get_asset_balance = fake_asset_bal
        client.place_order = spot_place

        mgr, _ = _build_futures_mgr(client)
        ts = object.__new__(TradingSystem)
        ts.app_config = AppConfig.model_validate({
            "exchange": {"market": "spot", "testnet": True},
            "trading": {"symbols": ["DOGEUSDT"]},
        })
        ts.exchange_client = client
        ts.order_manager = mgr
        ts._last_prices = {"DOGEUSDT": 0.0600}
        ts._open_orders_cache_ts = 100.0
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.LONG,
                entry_price=0.0550,
                position_size=1000.0,
                stop_loss_price=0.0520,
                trailing_stop_price=0.0540,
            )
        }

        # 50% Spot partial sell -> sells 500, shrinks trend_state to 500, re-arms STOP_LOSS_LIMIT
        res1 = await ts._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 50})
        assert res1["ok"] is True
        assert res1["closed_qty"] == 500.0
        assert res1["remaining_qty"] == 500.0
        assert client.placed_orders[0].order_type == "MARKET"
        assert client.placed_orders[0].side == "SELL"
        assert client.placed_orders[0].reduce_only is False
        assert client.placed_orders[1].order_type == "STOP_LOSS_LIMIT"
        assert client.placed_orders[1].quantity == 500.0
        assert ts._trend_states["DOGEUSDT"].position_size == 500.0

        # 100% Spot full sell -> resets to FLAT
        res2 = await ts._handle_web_control("close_position", {"symbol": "DOGEUSDT", "pct": 100})
        assert res2["closed_qty"] == 500.0
        assert res2["remaining_qty"] == 0.0
        assert ts._trend_states["DOGEUSDT"].is_active is False

    @pytest.mark.asyncio
    async def test_reconcile_futures_ghost_positions_self_heal_grace_and_partial_sync(self):
        """
        Verify _reconcile_futures_ghost_positions:
          1) Respects 30s grace period for brand-new entries.
          2) Self-heals ghost SHORT when exchange positionAmt == 0 (cancels trend_sl_, resets to FLAT).
          3) Syncs local position_size downward when externally partially closed on Binance App.
        """
        from datetime import datetime, timedelta, timezone
        from config.schema import AppConfig
        from main import TradingSystem
        from strategy.trend_strategy import TrendStrategy

        class _FakeNotifier:
            def send_background(self, **kwargs):
                pass

        class _FakeRisk:
            def __init__(self):
                self.results = []

            def register_trade_result(self, pnl):
                self.results.append(pnl)

        client = _FuturesMockClient(long_pos=0.0)
        client._open_orders = [{
            "symbol": "DOGEUSDT",
            "orderId": "8801",
            "clientOrderId": "trend_sl_stale",
            "side": "BUY",
            "type": "STOP_MARKET",
            "price": "0.0585",
            "origQty": "40000",
        }]
        cancelled = []

        async def fake_cancel(symbol, **kw):
            cancelled.append((symbol, kw))
            client._open_orders = []
            return {"status": "CANCELED"}

        client.cancel_order = fake_cancel
        mgr, grid_fills = _build_futures_mgr(client)

        ts = object.__new__(TradingSystem)
        ts.app_config = AppConfig.model_validate({
            "exchange": {"market": "futures", "testnet": True},
            "trading": {"symbols": ["DOGEUSDT"], "leverage": 1.5},
        })
        ts.exchange_client = client
        ts.order_manager = mgr
        ts.notifier = _FakeNotifier()
        ts.risk_guard = _FakeRisk()
        ts.trend_strategy = TrendStrategy(stop_loss_cooldown_hours=6.0, allow_short=True)
        ts._cached_live_equity = 5000.0
        ts._last_prices = {"DOGEUSDT": 0.0565}
        ts._open_orders_cache_ts = 999.0

        # Case 1: Brand-new entry (< 30s ago) -> protected by grace period even if live_pos is empty
        recent_iso = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
        ts._trend_states = {
            "DOGEUSDT": TrendState(
                symbol="DOGEUSDT",
                direction=TrendDirection.SHORT,
                entry_price=0.0570,
                entry_time=recent_iso,
                position_size=40000.0,
                stop_loss_price=0.0585,
                trailing_stop_price=0.05766,
            )
        }
        await ts._reconcile_futures_ghost_positions(live_pos=[])
        assert ts._trend_states["DOGEUSDT"].is_active is True
        assert cancelled == []

        # Case 2: External partial reduction (> 30s old, exchange shows -15000 vs local 40000) -> sync qty
        # Also verify phantom grid_fills row is auto-healed while exchange holds SHORT (no open LONG)
        grid_fills["phantom_short_cover"] = {
            "trade_id": "phantom_short_cover", "symbol": "DOGEUSDT", "exchange_order_id": "p1",
            "buy_price": 0.0551, "buy_qty": 50847.0, "buy_time": "2026-12-03T13:48:52+00:00",
            "sell_price": 0.0561, "sell_placed": False, "sell_filled": False,
            "sell_order_id": None, "sell_client_order_id": None,
        }
        old_iso = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        ts._trend_states["DOGEUSDT"].entry_time = old_iso
        await ts._reconcile_futures_ghost_positions(live_pos=[{
            "symbol": "DOGEUSDT",
            "quantity": -15000.0,
            "avg_entry_price": 0.0570,
            "current_price": 0.0565,
            "unrealized_pnl": 7.5,
        }])
        assert ts._trend_states["DOGEUSDT"].is_active is True
        assert ts._trend_states["DOGEUSDT"].position_size == 15000.0
        assert grid_fills["phantom_short_cover"]["sell_filled"] is True
        assert cancelled == []

        # Case 3: Exchange position gone (0) on > 30s old SHORT -> self-heal to FLAT & cancel stale trend_sl_
        await ts._reconcile_futures_ghost_positions(live_pos=[])
        assert ts._trend_states["DOGEUSDT"].is_active is False
        assert len(cancelled) == 1
        assert ts._open_orders_cache_ts == 0.0

    @pytest.mark.asyncio
    async def test_futures_short_cover_buy_never_pollutes_grid_fills(self):
        """
        Regression for 2026-12-03 live incident:
        A Futures SHORT stop-loss BUY (50,847 @ 0.0551, rp=+126.61) arrived via WS with
        trend_sl_* cid, then 60s later REST /userTrades replayed the same trade_id WITHOUT
        clientOrderId. Neither WS nor REST replay nor a breakeven cover when flat may write
        into grid_fills or spawn a phantom grid_qty!
        """
        client = _FuturesMockClient(long_pos=0.0)
        mgr, grid_fills = _build_futures_mgr(client)
        now_ms = int(time.time() * 1000)

        # 1) WS ORDER_TRADE_UPDATE for trend_sl_ SHORT cover BUY
        await mgr._handle_user_stream_message({
            "e": "ORDER_TRADE_UPDATE",
            "T": now_ms,
            "o": {
                "s": "DOGEUSDT",
                "c": "trend_sl_abc123",
                "S": "BUY",
                "x": "TRADE",
                "t": 777001,
                "i": 999001,
                "L": "0.05510",
                "l": "50847",
                "n": "1.12",
                "N": "USDT",
                "T": now_ms,
                "rp": "126.609",
            },
        })
        # 2) REST reconcile replays the exact same trade WITHOUT clientOrderId
        client._my_trades = [
            {
                "id": 777001, "orderId": 999001, "symbol": "DOGEUSDT",
                "side": "BUY", "buyer": True, "price": "0.05510", "qty": "50847",
                "realizedPnl": "126.609", "commission": "1.12", "commissionAsset": "USDT",
                "time": now_ms,
            },
            # 3) Untracked REST-only SHORT cover with non-zero realizedPnl
            {
                "id": 777002, "orderId": 999002, "symbol": "DOGEUSDT",
                "side": "BUY", "buyer": True, "price": "0.05600", "qty": "10000",
                "realizedPnl": "-5.25", "commission": "0.22", "commissionAsset": "USDT",
                "time": now_ms,
            },
            # 4) Breakeven SHORT cover (realizedPnl == 0) while exchange has NO open LONG (long_pos=0)
            {
                "id": 777003, "orderId": 999003, "symbol": "DOGEUSDT",
                "side": "BUY", "buyer": True, "price": "0.05600", "qty": "5000",
                "realizedPnl": "0", "commission": "0.11", "commissionAsset": "USDT",
                "time": now_ms,
            },
        ]
        await mgr.reconcile()

        assert grid_fills == {}
        assert client.placed_orders == []
        assert mgr._consecutive_buys == 0




