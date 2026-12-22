import json

from fastapi.responses import JSONResponse

import api


def test_legacy_trade_payload_defaults_to_futures():
    body = api.TradeCreate(
        symbol="BTCUSDT", side="LONG", entry=100.0,
        stop_loss=95.0, tp1=110.0,
    )
    assert body.market_type == "FUTURES"


def test_spot_payload_is_rejected_by_futures_trade_route():
    body = api.TradeCreate(
        symbol="BTCUSDT", market_type="SPOT", side="LONG",
        entry=100.0, stop_loss=95.0, tp1=110.0,
    )
    result = api.create_trade(body)
    assert isinstance(result, JSONResponse)
    assert result.status_code == 409


def test_spot_positions_are_not_added_to_futures_cvd_subscription():
    original_trades = api._trades
    original_scan_symbols = api._cache.get("order_flow_scan_symbols")
    original_signals = api._cache.get("signals")
    try:
        api._trades = {
            "spot": {"symbol": "SOLUSDT", "status": "OPEN", "market_type": "SPOT"},
            "futures": {"symbol": "BTCUSDT", "status": "OPEN"},
            "legacy": {"symbol": "ETHUSDT", "status": "OPEN"},
        }
        api._cache["order_flow_scan_symbols"] = []
        api._cache["signals"] = []
        symbols = api._order_flow_symbols()
        assert "SOLUSDT" not in symbols
        assert "BTCUSDT" in symbols
        assert "ETHUSDT" in symbols
    finally:
        api._trades = original_trades
        if original_scan_symbols is None:
            api._cache.pop("order_flow_scan_symbols", None)
        else:
            api._cache["order_flow_scan_symbols"] = original_scan_symbols
        if original_signals is None:
            api._cache.pop("signals", None)
        else:
            api._cache["signals"] = original_signals


def test_my_trades_endpoint_filters_spot_and_futures_independently():
    original_trades = api._trades
    original_book = api._spot_book
    original_account = dict(api._account)
    try:
        api._trades = {
            "futures": {"id": "futures", "symbol": "BTCUSDT", "side": "SHORT", "status": "CLOSED",
                        "hit": "SL", "realized_pnl": -2.0},
            "legacy": {"id": "legacy", "symbol": "ETHUSDT", "side": "LONG", "status": "CLOSED",
                       "hit": "TP1", "realized_pnl": 3.0},
        }
        api._spot_book = {"cash_usdt": 1000, "equity_usdt": 1000, "start_balance_usdt": 1000,
                          "realized_pnl_usdt": 5, "positions": [
            {"id": "spot", "symbol": "SOLUSDT", "side": "LONG", "status": "CLOSED",
             "market_type": "SPOT", "hit": "TP1", "realized_pnl": 5.0}]}
        spot_response = api.api_trades("SPOT")
        futures_response = api.api_trades("FUTURES")
        spot = json.loads(spot_response.body)
        futures = json.loads(futures_response.body)
        assert [row["id"] for row in spot["trades"]] == ["spot"]
        assert spot["account"]["cash_usdt"] == 1000
        assert spot["stats"]["total_trades"] == 1
        assert [row["id"] for row in futures["trades"]] == ["futures", "legacy"]
        assert futures["stats"]["total_trades"] == 2
    finally:
        api._trades = original_trades
        api._spot_book = original_book
        api._account.clear()
        api._account.update(original_account)
