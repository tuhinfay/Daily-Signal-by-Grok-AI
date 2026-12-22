import pytest

from scanner.spot_trading import (
    create_paper_position, execute_spot_live_entry, mark_paper_positions,
    normalize_spot_symbol, validate_levels, add_paper_dca, spot_dca_trigger_plan,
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


def test_spot_dca_updates_weighted_average_fees_cash_and_history():
    book=fresh_book()
    pos=create_paper_position(book,symbol="SOLUSDT",entry=100,stop_loss=80,tp1=130,
                              notional=100,trade_id="dca")
    old_qty=pos["remaining_qty"]
    updated=add_paper_dca(book,"dca",90,50)
    assert updated["dca_count"]==1
    assert updated["remaining_qty"]==pytest.approx(old_qty+50/90)
    assert updated["average_entry"]==pytest.approx((100*old_qty+50)/ (old_qty+50/90))
    assert updated["dca_history"][0]["reason"]=="MANUAL"
    assert updated["trading_fees_usdt"]==pytest.approx(.15)
    assert book["cash_usdt"]<899.9


def test_spot_dca_trigger_gap_limit_and_hybrid_support():
    pos={"id":"x","status":"OPEN","entry":100,"original_entry":100,"dca_count":0}
    cfg={"dca_mode":"traditional","dca_gap_pct":1.5,"dca_max_orders":100,"dca_cooldown_seconds":0}
    assert spot_dca_trigger_plan(pos,99,cfg)["wait"]
    assert spot_dca_trigger_plan(pos,98,cfg)["triggered"]
    cfg["dca_mode"]="hybrid";cfg["dca_fixed_fallback"]=False
    assert spot_dca_trigger_plan(pos,98,cfg,[],[])["wait"]


def test_api_spot_scaled_orders_create_isolated_pending_buy_ladder(monkeypatch):
    import api
    original_book=api._spot_book; original_trades=api._trades
    original_prices=dict(api._spot_price_cache)
    monkeypatch.setattr(api.db,"set_meta",lambda *args,**kwargs:None)
    try:
        api._spot_book=fresh_book();api._trades={};api._spot_price_cache.clear();api._spot_price_cache["SOLUSDT"]=100
        result=api.api_create_spot_paper_trade(api.SpotPaperCreate(
            symbol="SOLUSDT",entry=100,stop_loss=80,tp1=120,notional=100,
            order_type="SCALED_ASCENDING",scale_orders=4,scale_lower_price=90,scale_upper_price=98))
        assert result["ok"] and result["scaled"] is True
        rows=result["trades"]
        assert len(rows)==4
        assert all(x["status"]=="PENDING" and x["market_type"]=="SPOT" for x in rows)
        assert [x["entry"] for x in rows]==pytest.approx([98,95.3333333333,92.6666666667,90])
        assert rows[-1]["notional"]>rows[0]["notional"]
        assert api._trades=={}
    finally:
        api._spot_book=original_book;api._trades=original_trades
        api._spot_price_cache.clear();api._spot_price_cache.update(original_prices)


def test_spot_wallet_funds_add_remove_has_no_small_fixed_ceiling(monkeypatch):
    import api
    original=api._spot_book
    monkeypatch.setattr(api.db,"set_meta",lambda *args,**kwargs:None)
    try:
        api._spot_book=fresh_book()
        result=api.api_spot_paper_funds(api.SpotFundsAdjustment(action="add",amount=2_000_000_000))
        assert result["ok"] and result["account"]["cash_usdt"]==pytest.approx(2_000_001_000)
        result=api.api_spot_paper_funds(api.SpotFundsAdjustment(action="remove",amount=2_000_000_000))
        assert result["ok"] and result["account"]["cash_usdt"]==pytest.approx(1000)
    finally:
        api._spot_book=original


def test_spot_dca_refuses_add_below_stop_or_after_tp1():
    book=fresh_book()
    pos=create_paper_position(book,symbol="SOLUSDT",entry=100,stop_loss=95,tp1=110,notional=100,trade_id="guard")
    with pytest.raises(ValueError,match="between"):
        add_paper_dca(book,"guard",94,25)
    pos["tp1_filled"]=True
    with pytest.raises(ValueError,match="after TP1"):
        add_paper_dca(book,"guard",100,25)


def test_api_manual_spot_dca_route_uses_spot_price_and_wallet(monkeypatch):
    import api
    original_book=api._spot_book; original_prices=dict(api._spot_price_cache)
    monkeypatch.setattr(api.db,"set_meta",lambda *args,**kwargs:None)
    try:
        api._spot_book=fresh_book();api._spot_price_cache["SOLUSDT"]=90
        pos=create_paper_position(api._spot_book,symbol="SOLUSDT",entry=100,stop_loss=80,tp1=130,notional=100,trade_id="manual-dca")
        result=api.api_spot_paper_dca("manual-dca",{"notional":25})
        assert result["ok"] is True
        assert result["trade"]["dca_count"]==1
        assert result["trade"]["average_entry"]<100
    finally:
        api._spot_book=original_book;api._spot_price_cache.clear();api._spot_price_cache.update(original_prices)


def test_spot_hybrid_dca_requires_both_timeframe_support_and_confirmation():
    pos={"id":"smart","status":"OPEN","entry":100,"original_entry":100,"dca_count":0}
    cfg={"dca_mode":"hybrid","dca_gap_pct":1.5,"dca_max_orders":100,"dca_cooldown_seconds":0,
         "dca_fixed_fallback":False,"dca_confirmation_score":2,"dca_atr_multiplier":1}
    rows=[]
    for i in range(10):
        rows.append([i,97.2,99.2,97.0,98.2 if i==8 else 97.8,1000])
    plan=spot_dca_trigger_plan(pos,97.5,cfg,rows,rows)
    assert plan["triggered"] is True
    assert plan["confirmation_score"]==2
    bearish=list(rows);bearish[-2]=[8,98.5,99.2,97.0,97.5,1000]
    plan=spot_dca_trigger_plan(pos,97.5,cfg,rows,bearish)
    assert plan["wait"] is True
