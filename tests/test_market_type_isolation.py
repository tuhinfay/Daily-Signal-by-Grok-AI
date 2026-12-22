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