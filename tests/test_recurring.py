"""
tests/test_recurring.py

Savings plans: schedule generation, booking at the execution day's close
(weekends/holidays roll forward, foreign listings converted to EUR),
idempotency, waiting for prices, pausing, the back-booking guard, and the API.
"""
import pandas as pd
import pytest

from tests.conftest import seed, seed_security


def _price(db_path, sid, date, close):
    seed(db_path, "INSERT INTO prices (security_id, date, close, adj_close) VALUES (?, ?, ?, ?)",
         (sid, date, close, close))


def _plan(db_path, sid, start, budget=210.0, fees=0.0, freq="monthly", end=None, active=1, pf=1):
    seed(db_path, "INSERT INTO recurring_transactions (portfolio_id, security_id, budget, fees, start_date, "
                  "end_date, frequency, active) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
         (pf, sid, budget, fees, start, end, freq, active))
    return int(pd.read_sql("SELECT MAX(id) AS id FROM recurring_transactions",
                           __import__("sqlite3").connect(db_path)).iloc[0]["id"])


@pytest.fixture
def no_fetch(mw, monkeypatch):
    # add_transaction → add_security starts a background Yahoo fetch for new symbols
    import sys
    monkeypatch.setattr(sys.modules["middleware.transactions"], "add_security",
                        lambda symbol, *a, **k: mw.db.get_security_id(symbol))
    return mw


def _txs(mw):
    return mw.db._read_sql("SELECT date, type, quantity, price, fees, external_ref FROM transactions ORDER BY date")


def test_scheduled_dates_monthly_quarterly_and_month_end(mw):
    assert mw.scheduled_dates("2027-01-19", "monthly", "2027-04-30") == \
        ["2027-01-19", "2027-02-19", "2027-03-19", "2027-04-19"]
    assert mw.scheduled_dates("2027-01-31", "monthly", "2027-03-31")[1] == "2027-02-28"
    assert mw.scheduled_dates("2027-01-15", "quarterly", "2027-12-31") == \
        ["2027-01-15", "2027-04-15", "2027-07-15", "2027-10-15"]
    assert mw.scheduled_dates("2027-01-19", "monthly", "2027-12-31", end_date="2027-02-28") == \
        ["2027-01-19", "2027-02-19"]


def test_books_at_execution_day_close_rolling_over_weekend(no_fetch, db_path):
    mw = no_fetch
    sid = seed_security(db_path, "EUNL.DE")
    seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'EUR')", (sid,))
    _plan(db_path, sid, "2026-12-19")                  # a Saturday
    _price(db_path, sid, "2026-12-18", 100.0)
    _price(db_path, sid, "2026-12-21", 105.0)          # Monday → execution day
    booked = mw.book_due_plans(today="2026-12-22")
    assert len(booked) == 1
    tx = _txs(mw).iloc[0]
    assert tx["date"] == "2026-12-21" and tx["type"] == "buy"
    assert tx["price"] == pytest.approx(105.0) and tx["quantity"] == pytest.approx(2.0)
    assert tx["external_ref"].startswith("plan:") and tx["external_ref"].endswith(":2026-12-19")


def test_idempotent_and_waits_for_prices(no_fetch, db_path):
    mw = no_fetch
    sid = seed_security(db_path, "VHYL.DE")
    _plan(db_path, sid, "2026-11-16", budget=50.0)
    _price(db_path, sid, "2026-11-16", 50.0)
    # December's price isn't stored yet: November books, December waits.
    assert [b["scheduled"] for b in mw.book_due_plans(today="2026-12-17")] == ["2026-11-16"]
    assert mw.book_due_plans(today="2026-12-17") == []
    _price(db_path, sid, "2026-12-16", 40.0)
    later = mw.book_due_plans(today="2026-12-17")
    assert [b["scheduled"] for b in later] == ["2026-12-16"] and later[0]["quantity"] == pytest.approx(1.25)
    assert len(_txs(mw)) == 2


def test_foreign_listing_converted_to_eur_and_fees_deducted(no_fetch, db_path):
    mw = no_fetch
    sid = seed_security(db_path, "MSFT")
    seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'USD')", (sid,))
    seed(db_path, "INSERT INTO fx_rates (date, base_currency, target_currency, rate) VALUES ('2026-12-15', 'USD', 'EUR', 0.9)")
    _plan(db_path, sid, "2026-12-15", budget=100.99, fees=0.99)
    _price(db_path, sid, "2026-12-15", 500.0)
    mw.book_due_plans(today="2026-12-16")
    tx = _txs(mw).iloc[0]
    assert tx["price"] == pytest.approx(450.0)
    assert tx["quantity"] == pytest.approx(100.0 / 450.0, abs=1e-6) and tx["fees"] == pytest.approx(0.99)


def test_paused_plan_books_nothing(no_fetch, db_path):
    mw = no_fetch
    sid = seed_security(db_path, "EUNL.DE")
    _plan(db_path, sid, "2026-12-01", active=0)
    _price(db_path, sid, "2026-12-01", 100.0)
    assert mw.book_due_plans(today="2026-12-20") == []


def test_create_plan_guards_past_start(no_fetch, db_path):
    mw = no_fetch
    seed_security(db_path, "EUNL.DE")
    with pytest.raises(mw.PlanError, match="in the past"):
        mw.create_plan(1, "EUNL.DE", 250, "2020-01-19")
    assert mw.create_plan(1, "EUNL.DE", 250, "2020-01-19", backfill=True) > 0
    with pytest.raises(mw.PlanError, match="frequency"):
        mw.create_plan(1, "EUNL.DE", 250, "2099-01-19", frequency="weekly")
    with pytest.raises(mw.PlanError, match="Unknown security"):
        mw.create_plan(1, "NOPE", 250, "2099-01-19")


def test_api_plan_lifecycle(api_client, db_path):
    sid = seed_security(db_path, "EUNL.DE")
    r = api_client.post("/recurring", json={"portfolio_id": 1, "symbol": "EUNL.DE", "budget": 250,
                                            "start_date": "2099-01-19"})
    assert r.status_code == 200, r.text
    pid = r.json()["id"]
    plans = api_client.get("/recurring").json()
    assert plans[0]["symbol"] == "EUNL.DE" and plans[0]["next_execution"] == "2099-01-19"
    assert api_client.put(f"/recurring/{pid}", json={"budget": -5}).status_code == 422
    assert api_client.put(f"/recurring/{pid}", json={"active": False}).status_code == 200
    assert api_client.get("/recurring").json()[0]["next_execution"] is None
    assert api_client.delete(f"/recurring/{pid}").status_code == 200
    assert api_client.get("/recurring").json() == []
