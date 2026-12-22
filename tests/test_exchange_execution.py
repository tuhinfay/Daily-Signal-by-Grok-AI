from concurrent.futures import ThreadPoolExecutor
import threading
import unittest

from scanner.execution_manager import execute_entry, execute_add, execute_reduce, cancel_entry_order, fetch_entry_status, fetch_position_state, fetch_position_close_summary, cancel_protection_orders


class FakeExchange:
    def __init__(self, free=1000, max_leverage=50, contract_size=1, protection=True):
        self.markets = {}
        self.free = free
        self.max_leverage = max_leverage
        self.contract_size = contract_size
        self.protection = protection
        self.ticker_price = 100.0
        self.leverage_set = None
        self.order_status = "open"
        self.fail_cancel = False
        self.cancelled = []
        self.created = []
        self.closed = False
        self.positions = [{"symbol": "BTC/USDT:USDT", "side": "LONG", "contracts": 1.25,
                           "entryPrice": 100, "markPrice": 101, "leverage": 10}]

    def load_markets(self):
        self.markets = {
            "BTC/USDT:USDT": {
                "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT",
                "settle": "USDT", "swap": True, "active": True,
                "contractSize": self.contract_size,
                "precision": {"amount": 3},
                "limits": {"amount": {"min": 0.001}, "cost": {"min": 5}},
                "info": {},
            }
        }
        return self.markets

    def market(self, symbol):
        return self.markets[symbol]

    def fetch_leverage_tiers(self, symbols):
        return {symbols[0]: getattr(self, "tiers", [{"maxLeverage": self.max_leverage}])}

    def feature_value(self, symbol, section, feature):
        if feature in ("stopLoss", "stopLossPrice", "takeProfit", "takeProfitPrice"):
            return self.protection
        return None

    def fetch_balance(self, params=None):
        return {"free": {"USDT": self.free}}

    def fetch_ticker(self, symbol):
        return {"last": self.ticker_price, "timestamp": 1890000000000}

    def set_margin_mode(self, *args):
        return {}

    def set_position_mode(self, *args):
        return {}

    def set_leverage(self, leverage, *args):
        self.leverage_set = leverage
        return {}

    def amount_to_precision(self, symbol, amount):
        return f"{amount:.3f}"

    def price_to_precision(self, symbol, price):
        return f"{price:.2f}"

    def create_order(self, symbol, kind, side, amount, price, params):
        self.created.append((symbol, kind, side, amount, price, params))
        if params.get("reduceOnly") or params.get("tradeSide") == "close":
            for pos in self.positions:
                if pos["symbol"] == symbol:
                    pos["contracts"] = max(0, pos["contracts"] - amount)
        return {"id": "demo-order-1", "status": "closed" if kind == "market" else "open",
                "filled": amount if kind == "market" else 0, "average": price or 100}

    def fetch_positions(self, symbols=None):
        return self.positions

    def fetch_order(self, order_id, symbol):
        return {"id": order_id, "status": self.order_status, "filled": 0, "average": None}

    def cancel_order(self, order_id, symbol):
        if self.fail_cancel:
            raise RuntimeError("cancel unavailable")
        self.cancelled.append(order_id)
        self.order_status = "canceled"
        return {"id": order_id, "status": "canceled"}

    def close(self):
        self.closed = True


def _run(clients, **overrides):
    args = {
        "exchange_ids": list(clients), "mode": "demo", "symbol": "BTCUSDT",
        "side": "LONG", "order_type": "MARKET", "price": 100,
        "notional_usd": 100, "requested_leverage": 10,
        "margin_mode": "ISOLATED", "stop_loss": 95, "take_profit": 110,
        "client_factory": lambda ex, mode: clients[ex],
    }
    args.update(overrides)
    return execute_entry(**args)


def test_broadcast_keeps_success_when_one_exchange_has_insufficient_balance():
    ok = FakeExchange(free=100)
    poor = FakeExchange(free=1)
    result = _run({"binance": ok, "bybit": poor})
    assert result["success_count"] == 1
    assert result["results"]["binance"]["status"] == "OPEN"
    assert result["results"]["bybit"]["status"] == "REJECTED"
    assert "INSUFFICIENT_EXCHANGE_BALANCE" in result["results"]["bybit"]["reason"]
    assert ok.created and not poor.created


def test_market_entry_uses_exchange_live_price_not_scanner_reference():
    client = FakeExchange()
    client.ticker_price = 200.0
    result = _run({"binance": client}, price=100.0, stop_loss=190.0, take_profit=220.0)
    row = result["results"]["binance"]
    assert row["status"] == "OPEN"
    assert row["exchange_reference_price"] == 200.0
    assert client.created[0][3] == 0.5


def test_dca_uses_exchange_live_price_for_contract_sizing():
    client = FakeExchange()
    client.ticker_price = 200.0
    result = execute_add(
        execution={"symbol": "BTC/USDT:USDT", "leverage": 10},
        exchange_id="binance", mode="demo", symbol="BTCUSDT",
        side="LONG", notional_usd=100, reference_price=100,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "OPEN"
    assert client.created[0][3] == 0.5


def test_requested_notional_is_not_silently_reduced():
    client = FakeExchange(free=1)
    result = _run({"binance": client}, notional_usd=250)
    row = result["results"]["binance"]
    assert row["status"] == "REJECTED"
    assert row["requested_notional"] == 250
    assert not client.created


def test_exchange_leverage_tier_is_checked_before_order():
    client = FakeExchange(max_leverage=5)
    result = _run({"binance": client}, requested_leverage=10)
    assert result["results"]["binance"]["status"] == "REJECTED"
    assert "LEVERAGE_EXCEEDS_EXCHANGE_TIER" in result["results"]["binance"]["reason"]
    assert not client.created


def test_missing_native_stop_protection_blocks_entry():
    client = FakeExchange(protection=False)
    result = _run({"binance": client})
    assert result["results"]["binance"]["status"] == "REJECTED"
    assert result["results"]["binance"]["reason"] == "NATIVE_ATTACHED_PROTECTION_UNSUPPORTED"
    assert not client.created


def test_contract_size_and_amount_precision_are_exchange_specific():
    client = FakeExchange(contract_size=0.01)
    result = _run({"binance": client})
    row = result["results"]["binance"]
    assert row["status"] == "OPEN"
    # $100 at $100 = 1 BTC, divided by 0.01 BTC per contract = 100 contracts.
    assert client.created[0][3] == 100.0
    assert row["requested_notional"] == 100

from scanner.execution_manager import execute_reduce, cancel_entry_order, fetch_entry_status, fetch_position_state, update_position_take_profit


def test_reduce_closes_actual_exchange_contracts_not_local_target_qty():
    client = FakeExchange()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", fraction=0.5,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "PARTIALLY_CLOSED"
    assert result["closed_amount"] == 0.625
    assert result["remaining_amount"] == 0.625
    assert client.created[0][2] == "sell"
    assert client.created[0][5]["reduceOnly"] is True


def test_pending_order_cancellation_uses_venue_order_id():
    client = FakeExchange()
    result = cancel_entry_order(
        exchange_id="binance", mode="demo", symbol="BTCUSDT",
        order_id="demo-order-1", client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "CANCELED"


def test_pending_order_status_does_not_assume_local_price_fill():
    client = FakeExchange()
    result = fetch_entry_status(
        execution={"symbol": "BTC/USDT:USDT", "order_id": "demo-order-1"},
        exchange_id="binance", mode="demo", client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "PENDING"


def test_position_state_reports_exchange_leverage_and_contracts():
    client = FakeExchange()
    result = fetch_position_state(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="binance",
        mode="demo", side="LONG", client_factory=lambda ex, mode: client,
    )
    assert result["found"] is True
    assert result["contracts"] == 1.25
    assert result["leverage"] == 10

from scanner.execution_manager import _max_tier_leverage, update_position_stop, update_position_take_profit, preflight_entry


def test_exchange_metadata_fallback_when_ccxt_has_no_leverage_tier_endpoint():
    class NoTierExchange(FakeExchange):
        def fetch_leverage_tiers(self, symbols):
            raise NotImplementedError("exchange adapter has no leverage tiers endpoint")
    client = NoTierExchange()
    client.load_markets()
    market = client.market("BTC/USDT:USDT")
    market["info"]["maxLeverage"] = "125"
    assert _max_tier_leverage(client, "BTC/USDT:USDT", market) == 125


def test_full_close_is_confirmed_from_remaining_exchange_position():
    client = FakeExchange()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", fraction=1.0,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "CLOSED"
    assert result["remaining_amount"] == 0

def test_exchange_stop_loss_tightening_uses_reduce_side_trigger():
    client = FakeExchange()
    result = update_position_stop(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", stop_loss=98,
        client_factory=lambda ex, mode: client,
    )
    assert result["stop_loss"] == 98
    assert client.created[0][2] == "sell"
    assert float(client.created[0][5]["stopLossPrice"]) == 98
    assert client.created[0][5]["reduceOnly"] is True


def test_exchange_tp2_tightening_uses_native_trigger():
    client = FakeExchange()
    result = update_position_take_profit(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", take_profit=105,
        client_factory=lambda ex, mode: client,
    )
    assert result["take_profit"] == 105
    assert client.created[0][2] == "sell"
    assert float(client.created[0][5]["takeProfitPrice"]) == 105
    assert client.created[0][5]["reduceOnly"] is True

def test_read_only_preflight_never_submits_orders():
    client = FakeExchange(free=100)
    result = preflight_entry(
        exchange_ids=["binance"], mode="demo", symbol="BTCUSDT", side="LONG",
        price=100, notional_usd=100, requested_leverage=10,
        margin_mode="ISOLATED", stop_loss=95, take_profit=110,
        client_factory=lambda ex, mode: client,
    )
    assert result["ready_count"] == 1
    assert result["results"]["binance"]["status"] == "READY"
    assert client.created == []

def test_max_leverage_mode_uses_each_exchange_contract_tier():
    client = FakeExchange(max_leverage=50, free=10)
    result = _run({"binance": client}, use_max_leverage=True, notional_usd=100)
    row = result["results"]["binance"]
    assert row["status"] == "OPEN"
    assert row["leverage"] == 50
    assert client.leverage_set == 50
    assert row["margin_required"] == 2


def test_read_only_preflight_uses_exchange_max_leverage_without_order():
    client = FakeExchange(max_leverage=50, free=10)
    result = preflight_entry(
        exchange_ids=["binance"], mode="demo", symbol="BTCUSDT", side="LONG",
        price=100, notional_usd=100, requested_leverage=10, use_max_leverage=True,
        margin_mode="ISOLATED", stop_loss=95, take_profit=110,
        client_factory=lambda ex, mode: client,
    )
    row = result["results"]["binance"]
    assert row["status"] == "READY"
    assert row["leverage"] == 50
    assert row["margin_required"] == 2
    assert client.created == []

def test_max_leverage_is_selected_from_notional_specific_tier():
    client = FakeExchange()
    client.load_markets()
    client.tiers = [
        {"minNotional": 0, "maxNotional": 1000, "maxLeverage": 100},
        {"minNotional": 1000.01, "maxNotional": 100000, "maxLeverage": 20},
    ]
    assert _max_tier_leverage(client, "BTC/USDT:USDT", client.market("BTC/USDT:USDT"), 5000) == 20

def test_full_close_defers_tracked_native_protection_cleanup():
    client = FakeExchange()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT", "stop_order_id": "stop-1", "take_profit_order_id": "tp-1"},
        exchange_id="bybit", mode="demo", side="LONG", fraction=1,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "CLOSED"
    assert client.cancelled == []
    assert result["stale_protection_orders"] == ["stop-1", "tp-1"]
    assert result["protection_reconcile_pending"] is True


def test_full_close_reports_protection_orders_for_background_cleanup():
    client = FakeExchange()
    client.fail_cancel = True
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT", "stop_order_id": "stop-1"},
        exchange_id="bybit", mode="demo", side="LONG", fraction=1,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "CLOSED"
    assert result["stale_protection_orders"] == ["stop-1"]
    assert result["protection_reconcile_pending"] is True
    assert client.cancelled == []

def test_minimum_notional_from_amount_step_is_checked_before_precision_conversion():
    class GoldExchange(FakeExchange):
        def load_markets(self):
            self.markets = {
                "XAU/USDT:USDT": {
                    "symbol": "XAU/USDT:USDT", "base": "XAU", "quote": "USDT",
                    "settle": "USDT", "swap": True, "active": True,
                    "contractSize": 1, "precision": {"amount": 2},
                    "limits": {"amount": {"min": 0.01}, "cost": {"min": 5}}, "info": {},
                }
            }
            return self.markets

        def amount_to_precision(self, symbol, amount):
            if amount < 0.01:
                raise AssertionError("amount precision conversion should not run below the minimum")
            return f"{amount:.2f}"

    client = GoldExchange()
    result = _run({"binance": client}, symbol="XAUUSDT", price=4000, notional_usd=5)
    row = result["results"]["binance"]
    assert row["status"] == "REJECTED"
    assert "need at least 40.0000 USDT" in row["reason"]
    assert not client.created


def test_market_universe_includes_only_active_usdt_perpetuals():
    class MixedMarkets(FakeExchange):
        def load_markets(self):
            self.markets = {
                "BTC/USDT:USDT": {"symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT", "settle": "USDT", "swap": True, "active": True, "contractSize": 1, "precision": {"amount": 3}, "limits": {"amount": {"min": 0.001}, "cost": {"min": 5}}},
                "BTC/USDT": {"symbol": "BTC/USDT", "base": "BTC", "quote": "USDT", "settle": None, "swap": False, "active": True},
                "OLD/USDT:USDT": {"symbol": "OLD/USDT:USDT", "base": "OLD", "quote": "USDT", "settle": "USDT", "swap": True, "active": False},
            }
            return self.markets

    from scanner.execution_manager import get_market_universe
    client = MixedMarkets()
    universe = get_market_universe(["binance"], "demo", client_factory=lambda ex, mode: client)
    assert "BTCUSDT" in universe["binance"]["markets"]
    assert "OLDUSDT" not in universe["binance"]["markets"]
    assert client.closed


def test_bybit_leverage_already_set_is_non_fatal_and_order_is_submitted():
    class BybitLeverageAlreadySet(FakeExchange):
        def set_leverage(self, leverage, *args):
            raise RuntimeError('{"retCode":110043,"retMsg":"leverage not modified"}')

    client = BybitLeverageAlreadySet()
    result = _run({"bybit": client})
    row = result["results"]["bybit"]
    assert row["status"] == "OPEN"
    assert client.created


def test_bybit_leverage_other_errors_still_block_order():
    class BybitLeverageFailure(FakeExchange):
        def set_leverage(self, leverage, *args):
            raise RuntimeError('{"retCode":110044,"retMsg":"leverage invalid"}')

    client = BybitLeverageFailure()
    result = _run({"bybit": client})
    assert result["results"]["bybit"]["status"] == "REJECTED"
    assert not client.created


def test_order_create_success_with_unavailable_fetch_order_is_pending_not_rejected():
    class BybitOrderLookupUnavailable(FakeExchange):
        def create_order(self, symbol, kind, side, amount, price, params):
            self.created.append((symbol, kind, side, amount, price, params))
            return {"id": "bybit-order-123", "status": "open", "filled": 0, "average": None}

        def fetch_order(self, order_id, symbol):
            raise RuntimeError('fetchOrder() can only access an order if it is in last 500 orders')

    client = BybitOrderLookupUnavailable()
    result = _run({"bybit": client})
    row = result["results"]["bybit"]
    assert row["status"] == "PENDING"
    assert row["order_id"] == "bybit-order-123"
    assert row["reason"].startswith("ORDER_CREATED_STATUS_UNCONFIRMED:")
    assert len(client.created) == 1


def test_bybit_order_lookup_falls_back_to_fetch_open_order():
    class BybitOpenOrderLookup(FakeExchange):
        def create_order(self, symbol, kind, side, amount, price, params):
            self.created.append((symbol, kind, side, amount, price, params))
            return {"id": "bybit-order-open-1", "status": "open", "filled": 0, "average": None}

        def fetch_order(self, order_id, symbol):
            raise RuntimeError('fetchOrder() can only access an order if it is in last 500 orders')

        def fetch_open_order(self, order_id, symbol):
            return {"id": order_id, "status": "closed", "filled": 1.0, "average": 100}

    client = BybitOpenOrderLookup()
    result = _run({"bybit": client})
    assert result["results"]["bybit"]["status"] == "OPEN"
    status = fetch_entry_status(
        execution={"symbol": "BTC/USDT:USDT", "order_id": "bybit-order-open-1"},
        exchange_id="bybit", mode="demo", client_factory=lambda ex, mode: client,
    )
    assert status["status"] == "OPEN"
    assert status["filled_amount"] == 1.0


from scanner.execution_manager import update_position_trailing


def test_bybit_native_trailing_uses_position_trading_stop_distance():
    class BybitTrailing(FakeExchange):
        def __init__(self):
            super().__init__()
            self.trailing_payload = None

        def private_post_v5_position_trading_stop(self, params):
            self.trailing_payload = params
            return {"retCode": 0, "retMsg": "OK", "result": {}}

    client = BybitTrailing()
    result = update_position_trailing(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", callback_rate=0.5, activation_price=102,
        client_factory=lambda ex, mode: client,
    )
    assert result["native_trailing"] is True
    assert result["native_trailing_type"] == "BYBIT_POSITION_TRAILING"
    assert float(client.trailing_payload["trailingStop"]) == 0.51
    assert float(client.trailing_payload["activePrice"]) == 102
    assert client.trailing_payload["positionIdx"] == 1


def test_binance_native_trailing_uses_callback_rate_and_hedge_side():
    client = FakeExchange()
    result = update_position_trailing(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="binance",
        mode="demo", side="LONG", callback_rate=0.5, activation_price=102,
        client_factory=lambda ex, mode: client,
    )
    assert result["native_trailing"] is True
    assert result["native_trailing_type"] == "BINANCE_TRAILING_STOP_MARKET"
    symbol, kind, side, amount, price, params = client.created[-1]
    assert kind == "trailingStopMarket"
    assert side == "sell"
    assert amount == 1.25
    assert params["callbackRate"] == 0.5
    assert params["activationPrice"] == "102.00"
    assert params["positionSide"] == "LONG"


def test_native_trailing_starts_immediately_when_activation_has_already_been_crossed():
    class BybitTrailing(FakeExchange):
        def __init__(self):
            super().__init__()
            self.trailing_payload = None

        def private_post_v5_position_trading_stop(self, params):
            self.trailing_payload = params
            return {"retCode": 0, "retMsg": "OK", "result": {}}

    client = BybitTrailing()
    result = update_position_trailing(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", callback_rate=0.5, activation_price=99,
        client_factory=lambda ex, mode: client,
    )
    assert result["native_trailing"] is True
    assert "activePrice" not in client.trailing_payload
    assert result["native_trailing_requested_activation_price"] == 99
    assert result["native_trailing_activation_price"] is None


def test_binance_trailing_replacement_covers_actual_position_and_cancels_old_order():
    client = FakeExchange()
    result = update_position_trailing(
        execution={"symbol": "BTC/USDT:USDT", "native_trailing_order_id": "old-trailing"},
        exchange_id="binance", mode="demo", side="LONG",
        callback_rate=0.8, activation_price=99,
        client_factory=lambda ex, mode: client,
    )
    assert result["native_trailing"] is True
    assert result["native_trailing_amount"] == 1.25
    assert result["native_trailing_requested_activation_price"] == 99
    assert "activationPrice" not in client.created[-1][5]
    assert client.cancelled == ["old-trailing"]


def test_bybit_profit_lock_updates_native_position_stop():
    from scanner.execution_manager import update_position_stop

    class BybitStop(FakeExchange):
        def __init__(self):
            super().__init__()
            self.stop_payload = None

        def fetch_positions(self, symbols=None):
            return [{"symbol": "BTC/USDT:USDT", "side": "short", "contracts": 1}]

        def private_post_v5_position_trading_stop(self, params):
            self.stop_payload = params
            return {"retCode": 0, "retMsg": "OK", "result": {}}

    client = BybitStop()
    result = update_position_stop(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="SHORT", stop_loss=99.75,
        client_factory=lambda ex, mode: client,
    )
    assert result["native_stop"] is True
    assert result["native_stop_type"] == "BYBIT_POSITION_STOP"
    assert client.stop_payload["stopLoss"] == "99.75"
    assert client.stop_payload["positionIdx"] == 2


def test_native_stop_update_installs_fee_buffered_stop_order():
    from scanner.execution_manager import update_position_stop

    client = FakeExchange()
    result = update_position_stop(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="binance",
        mode="demo", side="LONG", stop_loss=100.25,
        client_factory=lambda ex, mode: client,
    )
    assert result["stop_loss"] == 100.25
    assert result["stop_order_id"] == "demo-order-1"
    assert client.created[-1][5]["stopLossPrice"] == "100.25"


def test_full_close_defers_native_trailing_cleanup_too():
    client = FakeExchange()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT", "native_trailing_order_id": "trail-1"},
        exchange_id="binance", mode="demo", side="LONG", fraction=1,
        client_factory=lambda ex, mode: client,
    )
    assert result["status"] == "CLOSED"
    assert client.cancelled == []
    assert result["stale_protection_orders"] == ["trail-1"]
    assert result["protection_reconcile_pending"] is True


def test_closed_position_summary_uses_exchange_fills_fees_and_funding():
    client = FakeExchange()
    client.fetch_my_trades = lambda symbol, since, limit: [
        {"id": "entry-1", "symbol": symbol, "side": "buy", "amount": 1,
         "price": 100, "timestamp": "2026-12-01T00:00:10+00:00",
         "fee": {"cost": 0.10}, "info": {"positionIdx": 1, "orderId": "entry-order"}},
        {"id": "close-1", "symbol": symbol, "side": "sell", "amount": 1,
         "price": 110, "timestamp": "2026-12-01T00:00:50+00:00",
         "fee": {"cost": 0.11}, "info": {
             "positionIdx": 1, "orderId": "close-order", "reduceOnly": True, "realizedPnl": "10.0"}},
        # A later trade on the same symbol/side must not be assigned to this position.
        {"id": "close-later", "symbol": symbol, "side": "sell", "amount": 5,
         "price": 90, "timestamp": "2026-12-01T00:02:00+00:00",
         "fee": {"cost": 0.50}, "info": {
             "positionIdx": 1, "orderId": "later-order", "reduceOnly": True, "realizedPnl": "-50.0"}},
    ]
    client.fetch_ledger = lambda currency, since, limit: [
        {"amount": -0.05, "type": "funding", "timestamp": "2026-12-01T00:00:55+00:00", "info": {"symbol": "BTCUSDT"}}
    ]
    result = fetch_position_close_summary(
        execution={"symbol": "BTCUSDT", "created_at": "2026-12-01T00:00:00+00:00",
                   "closed_at": "2026-12-01T00:01:00+00:00", "filled_amount": 1,
                   "actual_entry_price": 100},
        exchange_id="bybit", mode="demo", side="LONG",
        entry_price=100, client_factory=lambda _exchange, _mode: client)
    assert result["available"] is True
    assert result["close_price"] == 110
    assert result["gross_realized_pnl"] == 10
    assert result["trading_fees"] == 0.21
    assert result["funding_pnl"] == -0.05
    assert result["net_realized_pnl"] == 9.74
    assert result["closed_amount"] == 1
    assert result["close_order_ids"] == ["close-order"]
    assert "later-order" not in result["close_order_ids"]


def test_close_summary_rejects_close_fills_larger_than_this_position():
    client = FakeExchange()
    client.fetch_my_trades = lambda symbol, since, limit: [
        {"symbol": symbol, "side": "sell", "amount": 2.5, "price": 90,
         "timestamp": "2026-12-01T00:00:50+00:00",
         "info": {"positionIdx": 1, "reduceOnly": True, "realizedPnl": "-25.0"}},
    ]
    client.fetch_ledger = lambda currency, since, limit: []
    result = fetch_position_close_summary(
        execution={"symbol": "BTCUSDT", "created_at": "2026-12-01T00:00:00+00:00",
                   "closed_at": "2026-12-01T00:01:00+00:00", "filled_amount": 1,
                   "actual_entry_price": 100},
        exchange_id="bybit", mode="demo", side="LONG",
        entry_price=100, client_factory=lambda _exchange, _mode: client)
    assert result["available"] is False
    assert result["reason"] == "CLOSE_FILL_QUANTITY_EXCEEDS_POSITION"
    assert result["expected_opened_amount"] == 1
    assert result["observed_closed_amount"] == 2.5


def test_full_market_close_uses_confirmed_fill_without_second_position_fetch():
    class CountFetchPositions(FakeExchange):
        def __init__(self):
            super().__init__()
            self.position_fetches = 0

        def fetch_positions(self, symbols=None):
            self.position_fetches += 1
            return super().fetch_positions(symbols)

    client = CountFetchPositions()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT"}, exchange_id="bybit",
        mode="demo", side="LONG", fraction=1.0,
        client_factory=lambda _exchange, _mode: client,
    )
    assert result["status"] == "CLOSED"
    assert result["closed_amount"] == 1.25
    assert client.position_fetches == 1


def test_full_close_defers_conditional_order_cleanup_from_hot_path():
    class CountFetchPositions(FakeExchange):
        def __init__(self):
            super().__init__()
            self.position_fetches = 0

        def fetch_positions(self, symbols=None):
            self.position_fetches += 1
            return super().fetch_positions(symbols)

    client = CountFetchPositions()
    result = execute_reduce(
        execution={"symbol": "BTC/USDT:USDT", "stop_order_id": "stop-123"},
        exchange_id="bybit", mode="demo", side="LONG", fraction=1.0,
        client_factory=lambda _exchange, _mode: client,
    )
    assert result["status"] == "CLOSED"
    assert result["protection_reconcile_pending"] is True
    assert result["stale_protection_orders"] == ["stop-123"]
    assert client.cancelled == []
    assert client.position_fetches == 1


def test_market_order_sizing_uses_exchange_executable_side_quote():
    from scanner.execution_manager import _fetch_reference_price

    class QuoteExchange(FakeExchange):
        def fetch_ticker(self, symbol):
            return {"last": 100.0, "ask": 101.0, "bid": 99.0}

    client = QuoteExchange()
    assert _fetch_reference_price(client, "BTC/USDT:USDT", "LONG") == 101.0
    assert _fetch_reference_price(client, "BTC/USDT:USDT", "SHORT") == 99.0
    assert _fetch_reference_price(client, "BTC/USDT:USDT") == 100.0


def test_market_entry_fetches_executable_quote_after_preflight_configuration():
    events = []

    class OrderedExchange(FakeExchange):
        def load_markets(self):
            events.append("markets")
            return super().load_markets()

        def fetch_leverage_tiers(self, symbols):
            events.append("tiers")
            return super().fetch_leverage_tiers(symbols)

        def fetch_balance(self, params=None):
            events.append("balance")
            return super().fetch_balance(params)

        def set_margin_mode(self, *args):
            events.append("margin")
            return super().set_margin_mode(*args)

        def set_position_mode(self, *args):
            events.append("position_mode")
            return super().set_position_mode(*args)

        def set_leverage(self, leverage, *args):
            events.append("leverage")
            return super().set_leverage(leverage, *args)

        def fetch_ticker(self, symbol):
            events.append("ticker")
            return super().fetch_ticker(symbol)

        def create_order(self, *args):
            events.append("order")
            return super().create_order(*args)

    client = OrderedExchange()
    result = _run({"binance": client})
    assert result["results"]["binance"]["status"] == "OPEN"
    assert events.index("leverage") < events.index("ticker") < events.index("order")


def test_exchange_tp1_tp2_orders_are_independent_partial_reduce_only_triggers():
    class UniqueOrderExchange(FakeExchange):
        def create_order(self, symbol, kind, side, amount, price, params):
            self.created.append((symbol, kind, side, amount, price, params))
            return {"id": f"tp-{len(self.created)}", "status": "open", "filled": 0, "average": None}

    client = UniqueOrderExchange()
    execution = {"symbol": "BTC/USDT:USDT"}
    tp1 = update_position_take_profit(
        execution=execution, exchange_id="bybit", mode="demo", side="LONG",
        take_profit=110, amount_fraction=0.4, order_slot="tp1",
        client_factory=lambda ex, mode: client,
    )
    execution.update(tp1)
    tp2 = update_position_take_profit(
        execution=execution, exchange_id="bybit", mode="demo", side="LONG",
        take_profit=120, amount_fraction=0.3, order_slot="tp2",
        client_factory=lambda ex, mode: client,
    )
    execution.update(tp2)

    assert execution["take_profit_order_ids"] == {"tp1": "tp-1", "tp2": "tp-2"}
    assert execution["take_profit_amounts"] == {"tp1": 0.5, "tp2": 0.375}
    assert client.created[0][5]["takeProfitPrice"] == "110.00"
    assert client.created[1][5]["takeProfitPrice"] == "120.00"
    assert client.created[0][5]["reduceOnly"] is True
    assert client.created[1][5]["reduceOnly"] is True
    assert client.cancelled == []

def test_binance_closed_trade_cancels_algo_protection_only_for_its_hedge_side():
    class FakeBinanceAlgo(FakeExchange):
        def __init__(self):
            super().__init__()
            self.algo_orders = [
                {"algoId": 101, "symbol": "BTCUSDT", "side": "SELL",
                 "positionSide": "LONG", "orderType": "STOP_MARKET", "algoStatus": "NEW"},
                {"algoId": 103, "symbol": "BTCUSDT", "side": "SELL",
                 "positionSide": "LONG", "orderType": "TRAILING_STOP_MARKET", "algoStatus": "NEW"},
                {"algoId": 104, "symbol": "BTCUSDT", "side": "SELL",
                 "positionSide": "LONG", "orderType": "TAKE_PROFIT_MARKET", "algoStatus": "NEW"},
                {"algoId": 202, "symbol": "BTCUSDT", "side": "BUY",
                 "positionSide": "SHORT", "orderType": "STOP_MARKET", "algoStatus": "NEW"},
            ]
            self.algo_cancelled = []

        def fapiPrivateGetOpenAlgoOrders(self, params):
            return list(self.algo_orders)

        def fapiPrivateDeleteAlgoOrder(self, params):
            algo_id = str(params["algoId"])
            self.algo_cancelled.append(algo_id)
            self.algo_orders = [row for row in self.algo_orders if str(row["algoId"]) != algo_id]
            return {"algoId": algo_id, "code": "200"}

    client = FakeBinanceAlgo()
    result = cancel_protection_orders(
        execution={
            "symbol": "BTC/USDT:USDT", "side": "LONG",
            "stop_order_id": "101", "take_profit_order_id": "102",
            "native_trailing_order_id": "103",
        },
        exchange_id="binance", mode="demo",
        client_factory=lambda exchange, mode: client,
    )
    assert result["stale_protection_order_ids"] == []
    assert set(client.algo_cancelled) == {"101", "103", "104"}
    assert "202" not in client.algo_cancelled
    assert "102" in client.cancelled

def test_close_history_returns_protective_fill_order_ids_and_fee_adjusted_net_pnl():
    class HistoryExchange(FakeExchange):
        def fetch_my_trades(self, symbol, since=None, limit=None):
            return [
                {
                    "side": "buy", "amount": 1.0, "price": 100.0, "order": "entry-1",
                    "fee": {"cost": 0.04, "currency": "USDT"},
                    "info": {"positionSide": "LONG"},
                },
                {
                    "side": "sell", "amount": 1.0, "price": 110.0, "order": "tp1-trigger-7",
                    "type": "TAKE_PROFIT_MARKET",
                    "fee": {"cost": 0.05, "currency": "USDT"},
                    "info": {"positionSide": "LONG", "reduceOnly": True, "realizedPnl": "10"},
                },
            ]

        def fetch_ledger(self, currency, since=None, limit=None):
            return [{"type": "funding", "amount": 0.1, "info": {"symbol": "BTCUSDT"}}]

    client = HistoryExchange()
    result = fetch_position_close_summary(
        execution={"symbol": "BTC/USDT:USDT"},
        exchange_id="binance", mode="demo", side="LONG", entry_price=100.0,
        client_factory=lambda exchange_id, mode: client,
    )

    assert result["available"] is True
    assert result["close_order_ids"] == ["tp1-trigger-7"]
    assert result["close_order_types"] == ["TAKE_PROFIT_MARKET"]
    assert result["net_realized_pnl"] == 10.01



def test_leverage_tier_cache_is_not_persisted_for_unauthenticated_clients(monkeypatch):
    import scanner.execution_manager as manager

    store = {}
    calls = {"count": 0}
    monkeypatch.setattr("scanner.db.get_meta", lambda key, default="": store.get(key, default))
    monkeypatch.setattr("scanner.db.set_meta", lambda key, value: store.__setitem__(key, value))
    manager._LEVERAGE_CACHE.clear()

    class TierClient(FakeExchange):
        def fetch_leverage_tiers(self, symbols):
            calls["count"] += 1
            return {symbols[0]: [{"minNotional": 0, "maxNotional": 10000, "maxLeverage": 40}]}

    client = TierClient()
    client.load_markets()
    market = client.market("BTC/USDT:USDT")
    first = manager._cached_max_tier_leverage(client, "binance", "demo", "BTC/USDT:USDT", market, 250)
    manager._LEVERAGE_CACHE.clear()
    second = manager._cached_max_tier_leverage(client, "binance", "demo", "BTC/USDT:USDT", market, 250)

    assert first == second == 40
    assert calls["count"] == 2
    assert store == {}


def test_leverage_tier_cache_persists_for_authenticated_clients(monkeypatch):
    import json
    import scanner.execution_manager as manager

    store = {}
    calls = {"count": 0}
    monkeypatch.setattr("scanner.db.get_meta", lambda key, default="": store.get(key, default))
    monkeypatch.setattr("scanner.db.set_meta", lambda key, value: store.__setitem__(key, value))
    monkeypatch.setattr(manager, "_credential_cache_token", lambda client: "test-credential-scope")
    manager._LEVERAGE_CACHE.clear()

    class TierClient(FakeExchange):
        def fetch_leverage_tiers(self, symbols):
            calls["count"] += 1
            return {symbols[0]: [{"minNotional": 0, "maxNotional": 10000, "maxLeverage": 40}]}

    client = TierClient()
    client.load_markets()
    market = client.market("BTC/USDT:USDT")
    first = manager._cached_max_tier_leverage(client, "binance", "demo", "BTC/USDT:USDT", market, 250)
    manager._LEVERAGE_CACHE.clear()
    second = manager._cached_max_tier_leverage(client, "binance", "demo", "BTC/USDT:USDT", market, 250)

    assert first == second == 40
    assert calls["count"] == 1
    assert store
    saved = json.loads(store["execution_leverage_cache_v1"])
    assert saved


class ConcurrentExecutionLoadTests(unittest.TestCase):
    def test_staged_concurrent_demo_execution_preflight_and_order_submission(self):
        # Isolated fake clients ensure this exercises local orchestration only;
        # no exchange credentials or real orders are used.
        for concurrency in (5, 10, 15, 20):
            barrier = threading.Barrier(concurrency)

            def run_one(_index):
                client = FakeExchange()
                barrier.wait(timeout=5)
                result = _run({"binance": client})
                return result["results"]["binance"]["status"], len(client.created), client.closed

            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                results = list(pool.map(run_one, range(concurrency)))

            self.assertEqual(len(results), concurrency)
            self.assertTrue(all(status == "OPEN" for status, _orders, _closed in results))
            self.assertTrue(all(orders == 1 for _status, orders, _closed in results))
            self.assertTrue(all(closed for _status, _orders, closed in results))


