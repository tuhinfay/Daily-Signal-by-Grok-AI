import pytest

from scanner.spot_trading import (
    create_paper_position, execute_spot_live_entry, mark_paper_positions,
    normalize_spot_symbol, validate_levels,
)


def fresh_book(cash=1000.0):
    return {"cash_usdt": cash, "equity_usdt": cash, "start_balance_usdt": cash,
            "realized_pnl_usdt": 0.0, "positions": []}


def test_spot_symbol_and_long_only_levels():
    assert normalize_spot_symbol("BTCUSDT") == "BTC/USDT"
    assert normalize_spot_symbol("BTC/USDT") == "BTC/USDT"
    with pytest.raises(ValueError):
        normalize_spot_symbol("BTCBUSD")
    with pytest.raises(ValueError):
        validate_levels(100, 105, 110)
    with pytest.raises(ValueError):
        validate_levels(100, 95, 110, 109)


def test_paper_buy_reserves_cash_and_sl_closes_position():
    book = fresh_book()
    pos = create_paper_position(book, symbol="SOLUSDT", entry=100, stop_loss=95,
                                tp1=110, notional=100, trade_id="a")
    assert pos["status"] == "OPEN"
    assert book["cash_usdt"] == pytest.approx(899.9)
    events = mark_paper_positions(book, {"SOLUSDT": 94})
    assert events == [{"id": "a", "event": "CLOSED_SL"}]
    assert pos["status"] == "CLOSED"
    assert book["cash_usdt"] > 899.9


def test_paper_limit_order_fills_only_when_price_reaches_limit():
    book = fresh_book()
    pos = create_paper_position(book, symbol="ETHUSDT", entry=100, stop_loss=90,
                                tp1=120, notional=100, order_type="LIMIT",
                                limit_price=100, trade_id="b")
    assert pos["status"] == "PENDING"
    assert book["cash_usdt"] == 1000
    assert not mark_paper_positions(book, {"ETHUSDT": 101})
    assert pos["status"] == "PENDING"
    assert mark_paper_positions(book, {"ETHUSDT": 99})[0]["event"] == "FILLED"
    assert pos["status"] == "OPEN"


def test_live_entry_is_locked_before_client_or_order_submission():
    called = {"factory": False}
    def factory(*_):
        called["factory"] = True
        raise AssertionError("Exchange client must not be created while execution is locked")
    with pytest.raises(RuntimeError, match="SPOT_EXECUTION_LOCKED"):
        execute_spot_live_entry("binance", "live", "BTCUSDT", 100, 90, 120,
                                client_factory=factory)
    assert called["factory"] is False


def test_partial_tp1_then_tp2_tracks_remaining_quantity_and_all_fees():
    book = fresh_book()
    pos = create_paper_position(book, symbol="SOLUSDT", entry=100, stop_loss=95,
                                tp1=110, tp2=120, notional=100, trade_id="c")
    first = mark_paper_positions(book, {"SOLUSDT": 110})
    assert first[0]["event"] == "TP1_PARTIAL"
    assert pos["remaining_qty"] == pytest.approx(pos["initial_qty"] * 0.6)
    assert pos["unrealized_pnl"] == pytest.approx(5.94)
    second = mark_paper_positions(book, {"SOLUSDT": 120})
    assert second[0]["event"] == "CLOSED_TP2"
    assert pos["status"] == "CLOSED"
    assert pos["entry_fee_remaining"] == pytest.approx(0.0)
    assert pos["average_close_price"] == pytest.approx(116.0)
    assert pos["trading_fees_usdt"] > pos["entry_fee"]
    assert pos["pnl_source"] == "spot_paper_net_fees"
    assert book["realized_pnl_usdt"] == pytest.approx(pos["realized_pnl"])


def test_api_spot_paper_trade_uses_separate_book(monkeypatch):
    import api
    original_book = api._spot_book
    original_trades = api._trades
    original_prices = dict(api._spot_price_cache)
    monkeypatch.setattr(api.db, "set_meta", lambda *args, **kwargs: None)
    try:
        api._spot_book = fresh_book()
        api._trades = {}
        api._spot_price_cache.clear()
        response = api.api_create_spot_paper_trade(api.SpotPaperCreate(
            symbol="SOLUSDT", entry=100, stop_loss=95, tp1=110, notional=50))
        assert response["ok"] is True
        assert response["trade"]["market_type"] == "SPOT"
        assert response["trade"]["side"] == "LONG"
        assert api._spot_book["cash_usdt"] < 1000
        assert api._trades == {}
    finally:
        api._spot_book = original_book
        api._trades = original_trades
        api._spot_price_cache.clear(); api._spot_price_cache.update(original_prices)


def test_spot_exchange_routing_is_off_by_default():
    import api
    original = dict(api._spot_execution_config)
    try:
        api._spot_execution_config["enabled"] = True
        response = api.api_spot_live_entry({"symbol":"BTCUSDT","notional":25,
                                             "stop_loss":90,"tp1":120,"confirm_live":True})
        assert response.status_code == 409
        assert b"SPOT_EXECUTION_LOCKED" in response.body
    finally:
        api._spot_execution_config.clear(); api._spot_execution_config.update(original)
