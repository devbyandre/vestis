"""
tests/test_data_sources.py

Per-security price sources: listing resolver (ISIN check, OpenFIGI → Yahoo
mapping, scoring), ECB FX parsing, the confirmed-currency override, the
price sanity check, switching listings, and the fetcher routing prices
through the confirmed listing. Nothing here talks to Yahoo/OpenFIGI/ECB.
"""
import sys

import pandas as pd
import pytest

from tests.conftest import seed, seed_security


# ── Listing resolver (pure) ──────────────────────────────────────────────────

@pytest.fixture
def lr():
    import listing_resolver
    return listing_resolver


@pytest.mark.parametrize("isin,ok", [
    ("DE0007164600", True),    # SAP
    ("US0378331005", True),    # Apple
    ("NL0010273215", True),    # ASML
    (" de0007164600 ", True),  # normalised
    ("DE0007164601", False),   # wrong check digit
    ("DE000716460", False),    # too short
    ("", False),
    (None, False),
])
def test_isin_is_valid(lr, isin, ok):
    assert lr.isin_is_valid(isin) is ok


@pytest.mark.parametrize("ticker,exch,expected", [
    ("SAP", "GY", "SAP.DE"),
    ("EUNL", "GR", "EUNL.DE"),     # XETRA ETFs show up under the German composite
    ("AAPL", "US", "AAPL"),
    ("BRK/B", "US", "BRK-B"),
    ("SHEL", "LN", "SHEL.L"),
    ("ASML", "NA", "ASML.AS"),
    ("SAP", "XX", None),
])
def test_yahoo_symbol_from_figi(lr, ticker, exch, expected):
    assert lr.yahoo_symbol_from_figi(ticker, exch) == expected


def test_base_symbol_strips_known_suffixes_only(lr):
    assert lr.base_symbol("AIXA.DE") == "AIXA"
    assert lr.base_symbol("1MUV2.MI") == "1MUV2"
    assert lr.base_symbol("BRK-B") == "BRK-B"
    assert lr.base_symbol("MSFT") == "MSFT"


def test_candidates_mark_isin_confirmed_and_guesses(lr):
    figi = [{"ticker": "SAP", "exchCode": "GY", "name": "SAP SE"},
            {"ticker": "SAP", "exchCode": "GF", "name": "SAP SE"},
            {"ticker": "SAP", "exchCode": "GY", "name": "SAP SE"},   # duplicate listing
            {"ticker": "SAP", "exchCode": "ZZ", "name": "SAP SE"}]   # unmapped exchange
    c = lr.candidate_symbols("SAP.DE", figi)
    assert c["SAP.DE"]["isin_confirmed"] and c["SAP.F"]["isin_confirmed"]
    assert c["SAP"]["isin_confirmed"] is False          # bare guess = NYSE ADR
    assert "SAP.MU" in c and not c["SAP.MU"]["isin_confirmed"]


def test_name_similarity_ignores_legal_forms(lr):
    assert lr.name_similarity("SAP SE", "SAP SE") == 1.0
    assert lr.name_similarity("ASML HOLDING NV", "ASML Holding N.V.") >= 0.9
    assert lr.name_similarity("SAP SE", "Sapiens International") < 0.5
    assert lr.name_similarity(None, "SAP SE") is None


def _cand(**kw):
    base = dict(symbol="X", n_bars=60, last_date="2026-12-23", turnover_eur=1e6,
                volume_days_ratio=1.0, currency="EUR", isin_confirmed=True, name="SAP SE")
    base.update(kw)
    return base


def test_score_prefers_liquid_fresh_listing(lr):
    today = pd.Timestamp("2026-12-24")
    primary = lr.score_candidate(_cand(symbol="SAP.DE", turnover_eur=2e8, has_fundamentals=True),
                                 "SAP SE", None, True, today)
    regional = lr.score_candidate(_cand(symbol="SAP.MU", turnover_eur=5e3, volume_days_ratio=0.3),
                                  "SAP SE", None, True, today)
    stale = lr.score_candidate(_cand(symbol="SAP.VI", last_date="2026-11-01"), "SAP SE", None, True, today)
    assert primary["score"] > regional["score"]
    assert primary["score"] > stale["score"]
    assert any("days old" in w for w in stale["warnings"])
    assert any("only 30%" in w for w in regional["warnings"])


def test_score_penalises_unconfirmed_and_wrong_name(lr):
    today = pd.Timestamp("2026-12-24")
    confirmed = lr.score_candidate(_cand(), "SAP SE", None, True, today)
    adr_guess = lr.score_candidate(_cand(isin_confirmed=False), "SAP SE", None, True, today)
    other_co = lr.score_candidate(_cand(isin_confirmed=False, name="Sapiens International"),
                                  "SAP SE", None, True, today)
    assert confirmed["score"] > adr_guess["score"] > other_co["score"]
    assert any("ADR" in w for w in adr_guess["warnings"])
    assert any("doesn't match" in w for w in other_co["warnings"])


def test_score_without_data_is_none(lr):
    c = lr.score_candidate({"symbol": "UNVB.DE", "n_bars": 0}, None, None, False)
    assert c["score"] is None and c["warnings"] == ["no price data on Yahoo"]


def test_recommend_ranks_with_fake_provider(lr, monkeypatch):
    bars = lambda close, vol: pd.DataFrame({
        "date": pd.date_range("2026-10-01", "2026-12-23", freq="B").strftime("%Y-%m-%d")})\
        .assign(open=close, high=close, low=close, close=close, adj_close=close, volume=vol)

    class FakeYahoo:
        def fetch_history(self, symbols, start=None, period=None, max_retries=3):
            data = {"ASML.AS": bars(600.0, 500_000), "ASMLF": bars(700.0, 100)}   # OTC: ~€63k/day
            return {s: data[s] for s in symbols if s in data}

    monkeypatch.setattr(lr, "get_provider", lambda name: FakeYahoo())
    meta = {"ASML.AS": {"currency": "EUR", "name": "ASML Holding N.V.", "has_fundamentals": True},
            "ASMLF": {"currency": "USD", "name": "ASML Holding N.V."}}
    monkeypatch.setattr(lr, "_yahoo_meta", lambda s, full: meta.get(s, {}))
    monkeypatch.setattr(lr.time, "sleep", lambda s: None)
    monkeypatch.setattr(lr, "yahoo_search_symbols", lambda isin: [])
    figi = [{"ticker": "ASML", "exchCode": "NA", "name": "ASML HOLDING NV"},
            {"ticker": "ASMLF", "exchCode": "US", "name": "ASML HOLDING NV"}]
    r = lr.recommend(isin="NL0010273215", current_symbol="ASMLF", figi_rows=figi,
                     fx_to_eur=lambda c: {"EUR": 1.0, "USD": 0.9}.get(c))
    assert r["recommended"] == "ASML.AS"
    assert r["candidates"][0]["symbol"] == "ASML.AS"
    assert r["candidates"][0]["last_close_eur"] == pytest.approx(600.0)


def test_healthy_current_listing_is_kept_with_alternative(lr, monkeypatch):
    bars = lambda close, vol: pd.DataFrame({
        "date": pd.date_range("2026-10-01", "2026-12-23", freq="B").strftime("%Y-%m-%d")})\
        .assign(open=close, high=close, low=close, close=close, adj_close=close, volume=vol)

    class FakeYahoo:
        def fetch_history(self, symbols, start=None, period=None, max_retries=3):
            data = {"NVDA": bars(150.0, 100_000_000), "NVD.DE": bars(130.0, 200_000)}
            return {s: data[s] for s in symbols if s in data}

    monkeypatch.setattr(lr, "get_provider", lambda name: FakeYahoo())
    monkeypatch.setattr(lr, "_yahoo_meta", lambda s, full: {"currency": "USD" if s == "NVDA" else "EUR",
                                                            "has_fundamentals": True})
    monkeypatch.setattr(lr.time, "sleep", lambda s: None)
    figi = [{"ticker": "NVDA", "exchCode": "US", "name": "NVIDIA CORP"},
            {"ticker": "NVD", "exchCode": "GY", "name": "NVIDIA CORP"}]
    fx = lambda c: {"EUR": 1.0, "USD": 0.9}.get(c)
    # Current NVD.DE is fine (€26M/day): keep it, mention NVDA as the more liquid option.
    r = lr.recommend(isin="US67066G1040", current_symbol="NVD.DE", figi_rows=figi, fx_to_eur=fx, search_yahoo=False)
    assert r["recommended"] == "NVD.DE" and r["alternative"] == "NVDA"
    # Turnover is no longer capped: Nasdaq's billions outrank XETRA's millions.
    r = lr.recommend(isin="US67066G1040", current_symbol=None, figi_rows=figi, fx_to_eur=fx, search_yahoo=False)
    assert r["recommended"] == "NVDA" and r["alternative"] is None


def test_isin_confirmed_listing_ignores_abbreviated_name(lr):
    c = lr.score_candidate(_cand(name="Vanguard FTSE All-World High Dividend Yield UCITS ETF USD Distributing"),
                           "VANG FTSE HDY USDD", None, True, pd.Timestamp("2026-12-24"))
    assert not any("doesn't match" in w for w in c["warnings"])


def test_share_class_spellings_count_as_confirmed(lr):
    figi = [{"ticker": "NOVOB", "exchCode": "DC", "name": "NOVO NORDISK A/S-B"}]
    c = lr.candidate_symbols("NOVO-B.CO", figi)
    assert c["NOVO-B.CO"]["isin_confirmed"] is True
    assert c["NOVOB.CO"]["isin_confirmed"] is True


def test_yahoo_isin_search_results_are_confirmed(lr):
    c = lr.candidate_symbols(None, [], [{"symbol": "NOVO-B.CO", "name": "Novo Nordisk B A/S"}])
    assert c["NOVO-B.CO"]["isin_confirmed"] is True


# ── ECB parsing & provider normalisation ─────────────────────────────────────

def test_parse_ecb_csv_inverts_to_eur_per_unit():
    import ecb_fx
    text = ("KEY,FREQ,CURRENCY,TIME_PERIOD,OBS_VALUE\n"
            "EXR.D.USD.EUR.SP00.A,D,USD,2026-12-23,1.0678\n"
            "EXR.D.USD.EUR.SP00.A,D,USD,2026-12-24,1.25\n")
    df = ecb_fx.parse_ecb_csv(text, "USD")
    assert list(df.columns) == ["date", "base_currency", "target_currency", "rate"]
    assert df["rate"].iloc[1] == pytest.approx(0.8)
    assert (df["target_currency"] == "EUR").all()


def test_ecb_skips_unpublished_currency_without_request(monkeypatch):
    import ecb_fx
    monkeypatch.setattr(ecb_fx.requests, "get", lambda *a, **k: pytest.fail("no request expected"))
    assert ecb_fx.fetch_ecb_rates("XYZ", "2026-01-01").empty


def test_normalize_history_fills_adj_close_and_drops_empty_rows():
    from price_providers import normalize_history
    raw = pd.DataFrame({"Open": [1.0, None], "Close": [2.0, None], "Adj Close": [None, None],
                        "Volume": [10, None]}, index=pd.to_datetime(["2026-12-22", "2026-12-23"]))
    raw.index.name = "Date"
    h = normalize_history(raw)
    assert len(h) == 1 and h["adj_close"].iloc[0] == 2.0 and h["date"].iloc[0] == "2026-12-22"


# ── DB layer: overrides & targets ────────────────────────────────────────────

def test_confirmed_currency_survives_yahoo_refresh(db, db_path):
    sid = seed_security(db_path, "UNVB.DE")
    db.upsert_source(sid, "yahoo", None, "EUR")
    db.store_security_cache(sid, {"currency": "USD", "longName": "Some Co", "quoteType": "EQUITY"})
    row = db._read_sql("SELECT currency FROM securities_cache WHERE security_id=?", (sid,))
    assert row.iloc[0]["currency"] == "EUR"


def test_fetch_targets_default_and_override(db, db_path):
    a = seed_security(db_path, "ASMLF")
    seed_security(db_path, "MSFT")
    db.upsert_source(a, "yahoo", "ASML.AS", "EUR")
    t = db.get_fetch_targets(["ASMLF", "MSFT"])
    assert t["ASMLF"] == {"provider": "yahoo", "fetch_symbol": "ASML.AS"}
    assert t["MSFT"] == {"provider": "yahoo", "fetch_symbol": "MSFT"}


# ── Middleware: sanity check, ISIN, switching listings ───────────────────────

def _price(db_path, sid, date, close):
    seed(db_path, "INSERT INTO prices (security_id, date, close, adj_close) VALUES (?, ?, ?, ?)",
         (sid, date, close, close))


def _buy(db_path, sid, date, price, qty=10):
    seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price, fees) "
                  "VALUES (1, ?, ?, 'buy', ?, ?, 0)", (sid, date, qty, price))


def test_sanity_ok_and_minor_unit(mw, db_path):
    ok = seed_security(db_path, "SAP.DE")
    _buy(db_path, ok, "2026-06-01", 200.0)
    _price(db_path, ok, "2026-05-29", 205.0)            # last trading day before the buy
    assert mw.check_price_sanity(ok, "EUR")["status"] == "ok"

    pence = seed_security(db_path, "SHEL.L")
    _buy(db_path, pence, "2026-06-01", 30.0)
    _price(db_path, pence, "2026-06-01", 3000.0)        # stored in pence but treated as EUR
    assert mw.check_price_sanity(pence, "EUR")["status"] == "minor_unit"


def test_sanity_accounts_for_later_split(mw, db_path):
    sid = seed_security(db_path, "NVDA")
    _buy(db_path, sid, "2024-01-02", 500.0)
    seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price, fees) "
                  "VALUES (1, ?, '2024-06-10', 'split', 10, 0, 0)", (sid,))
    _price(db_path, sid, "2024-01-02", 49.0)            # Yahoo closes are split-adjusted
    assert mw.check_price_sanity(sid, "EUR")["status"] == "ok"


def test_set_isin_validates_and_rejects_duplicates(mw, db_path):
    a = seed_security(db_path, "SAP.DE", isin="DE0007164600")
    b = seed_security(db_path, "SAP")
    with pytest.raises(mw.SourceError, match="not a valid ISIN"):
        mw.set_isin(b, "DE0007164601")
    with pytest.raises(mw.SourceError, match="already belongs to SAP.DE"):
        mw.set_isin(b, "de0007164600")
    assert mw.set_isin(a, " DE0007164600 ") == "DE0007164600"


@pytest.fixture
def fake_provider(mw, monkeypatch):
    calls = {"refetch": []}

    class Fake:
        name = "yahoo"
        def fetch_history(self, symbols, start=None, period=None, max_retries=3):
            return {s: pd.DataFrame({"date": ["2026-12-23"], "close": [1.0]}) for s in symbols if s != "NODATA"}
        def quote_currency(self, symbol):
            return {"ASML.AS": "EUR", "SHEL.L": "GBp"}.get(symbol)

    ds = sys.modules["middleware.data_sources"]
    monkeypatch.setattr(ds, "get_provider", lambda name: Fake())
    monkeypatch.setattr(ds, "_refetch", lambda sym: calls["refetch"].append(sym))
    return calls


def test_switching_listing_replaces_prices(mw, db_path, fake_provider):
    sid = seed_security(db_path, "ASMLF")
    _price(db_path, sid, "2026-12-22", 700.0)
    r = mw.set_source(sid, provider_symbol="ASML.AS")
    assert r["listing_changed"] and r["quote_currency"] == "EUR"
    assert r["deleted_prices"] == 1 and r["refetch_started"]
    src = mw.db.get_source(sid)
    assert src["provider_symbol"] == "ASML.AS" and src["quote_currency"] == "EUR"


def test_switching_to_listing_without_data_is_rejected(mw, db_path, fake_provider):
    sid = seed_security(db_path, "UNVB.DE")
    _price(db_path, sid, "2026-01-02", 10.0)
    with pytest.raises(mw.SourceError, match="no recent prices"):
        mw.set_source(sid, provider_symbol="NODATA")
    assert mw.db.get_source(sid) is None
    assert len(mw.db._read_sql("SELECT * FROM prices WHERE security_id=?", (sid,))) == 1


def test_confirming_same_listing_and_currency_keeps_prices(mw, db_path, fake_provider):
    sid = seed_security(db_path, "SAP.DE")
    seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'EUR')", (sid,))
    _price(db_path, sid, "2026-12-22", 200.0)
    r = mw.set_source(sid, quote_currency="EUR")
    assert not r["listing_changed"] and not r["currency_changed"] and r["deleted_prices"] == 0
    assert fake_provider["refetch"] == []


def test_reset_source_removes_override(mw, db_path, fake_provider):
    sid = seed_security(db_path, "ASMLF")
    mw.set_source(sid, provider_symbol="ASML.AS")
    r = mw.reset_source(sid)
    assert r["ok"] and mw.db.get_source(sid) is None
    assert mw.db.get_fetch_targets(["ASMLF"])["ASMLF"]["fetch_symbol"] == "ASMLF"


# ── Fetcher routes through the confirmed listing ─────────────────────────────

def test_fetch_prices_batch_uses_confirmed_listing(mw, db_path, monkeypatch):
    sid = seed_security(db_path, "ASMLF")
    mw.db.upsert_source(sid, "yahoo", "ASML.AS", "EUR")
    import data_fetcher
    requested, stored = [], []

    class Fake:
        name = "yahoo"
        def fetch_history(self, symbols, start=None, period=None, max_retries=3):
            requested.extend(symbols)
            return {"ASML.AS": pd.DataFrame({"date": ["2026-12-23"], "open": [1.0], "high": [1.0], "low": [1.0],
                                             "close": [600.0], "adj_close": [600.0], "volume": [5.0]})}

    monkeypatch.setattr(data_fetcher, "get_provider", lambda name: Fake())
    monkeypatch.setattr(data_fetcher.mw, "store_prices", lambda s, h: stored.append((s, len(h))))
    res = data_fetcher.fetch_prices_batch(["ASMLF"], data_fetcher.Throttler(max_per_min=6000),
                                          price_update_hours=0)
    assert requested == ["ASML.AS"]
    assert stored == [(sid, 1)]
    assert res == {"ASMLF": True}


# ── API ──────────────────────────────────────────────────────────────────────

def test_api_lists_sources_with_sanity(api_client, db_path):
    sid = seed_security(db_path, "SAP.DE", isin="DE0007164600")
    seed(db_path, "INSERT INTO securities_cache (security_id, currency, longName) VALUES (?, 'EUR', 'SAP SE')", (sid,))
    _buy(db_path, sid, "2026-06-01", 200.0)
    _price(db_path, sid, "2026-06-01", 201.0)
    r = api_client.get("/data-sources")
    assert r.status_code == 200
    row = next(x for x in r.json() if x["symbol"] == "SAP.DE")
    assert row["held"] is True and row["fetch_symbol"] == "SAP.DE"
    assert row["sanity_status"] == "ok" and row["n_prices"] == 1


def test_api_isin_validation(api_client, db_path):
    sid = seed_security(db_path, "SAP.DE")
    assert api_client.put(f"/data-sources/{sid}/isin", json={"isin": "XX123"}).status_code == 422
    r = api_client.put(f"/data-sources/{sid}/isin", json={"isin": "DE0007164600"})
    assert r.status_code == 200 and r.json()["isin"] == "DE0007164600"


def test_api_settings_masks_openfigi_key(api_client):
    import config_utils
    config_utils.set_config("openfigi_api_key", "secret")
    body = api_client.get("/settings").json()
    assert "openfigi_api_key" not in body and body["openfigi_api_key_set"] is True
