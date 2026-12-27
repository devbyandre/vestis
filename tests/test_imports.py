"""
tests/test_imports.py

Batch import: the broker parsers (Trade Republic CSV, EquatePlus xlsx,
Scalable paste, generic CSV + template), and preview/commit — security
matching, routing, duplicate detection, savings-plan replacement, truncated
quantities, alias learning, and the shared validation.
"""
import base64
import io
import sys
import zipfile

import pytest

from tests.conftest import seed, seed_security

TR_HEAD = ('"datetime","date","account_type","category","type","asset_class","name","symbol","shares","price",'
           '"amount","fee","tax","currency","original_amount","original_currency","fx_rate","description",'
           '"transaction_id","counterparty_name","counterparty_iban","payment_reference","mcc_code"\n')


def tr_line(date, typ, isin, shares, amount, fee="", tid="t1", category="TRADING", asset="FUND", tax=""):
    return (f'"{date}T10:00:00Z","{date}","DEFAULT","{category}","{typ}","{asset}","Fund","{isin}","{shares}","",'
            f'"{amount}","{fee}","{tax}","EUR","","","","","{tid}","","","",""\n')


def xlsx(rows):
    """Minimal .xlsx with inline strings — enough for the EquatePlus reader."""
    def cell(ref, v):
        if isinstance(v, (int, float)):
            return f'<c r="{ref}"><v>{v}</v></c>'
        return f'<c r="{ref}" t="inlineStr"><is><t>{v}</t></is></c>'
    body = "".join(
        f'<row r="{i}">' + "".join(cell(f"{chr(65 + j)}{i}", v) for j, v in enumerate(r)) + "</row>"
        for i, r in enumerate(rows, 1))
    sheet = ('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
             f"<sheetData>{body}</sheetData></worksheet>")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("xl/worksheets/sheet1.xml", sheet)
    return buf.getvalue()


SCALABLE = """Montag, 21 Dezember 2026

    Sparplan
    iShares Core MSCI World (Acc)
    2,47 Stk.
    -250,00 €
    Ausschüttung
    NVIDIA
    4,12 €

Dienstag, 7 April 2026

    Ausbuchung
    Booking Holdings
    2 Stk.
    Einbuchung
    Booking Holdings
    50 Stk.
    Kauf
    SAP SE
    5 Stk.
    Storniert

Montag, 1 Juni 2026

    Verkauf
    Intel Corp
    10 Stk.
    512,34 €
    Einzahlung
    Rente / Sparen
    1.000,00 €
"""


@pytest.fixture
def im():
    import importers
    return importers


# ── parsers ──────────────────────────────────────────────────────────────────

def test_trade_republic_parser(im):
    csv = (TR_HEAD + tr_line("2026-12-16", "BUY", "IE00B4L5Y983", "0.412345", "-50.00", tid="a")
           + tr_line("2026-01-19", "BUY", "IE00B4L5Y983", "3.0", "-339.57", fee="-1.00", tid="b")
           + tr_line("2026-06-01", "FREE_RECEIPT", "BTC", "0.008095", "", tid="c", category="DELIVERY", asset="CRYPTO")
           + tr_line("2026-07-01", "DIVIDEND", "IE00B8GKDB10", "31.3", "25.45", tid="d", category="CASH")
           + tr_line("2026-07-02", "CARD_TRANSACTION", "", "", "-12.00", tid="e", category="CASH")).encode()
    assert im.detect_kind(csv, "x.csv") == "trade_republic"
    out = im.parse("trade_republic", csv, {})
    rows = {r["external_ref"]: r for r in out["rows"]}
    a, b = rows["tr:a"], rows["tr:b"]
    assert a["type"] == "buy" and a["isin"] == "IE00B4L5Y983" and a["price"] == pytest.approx(50 / 0.412345)
    assert b["price"] == pytest.approx(113.19) and b["fees"] == pytest.approx(1.0)
    assert rows["tr:c"]["type"] == "transfer_in" and rows["tr:c"]["symbol"] == "BTC-EUR"
    assert rows["tr:d"]["type"] == "dividend"
    assert "1 cash rows" in out["info"][0]


def test_equateplus_parser_uses_contribution_not_listed_price(im):
    data = xlsx([["Name des Teilnehmers", "X"], [],
                 ["Allokationsdatum", "Plan", "Instrumententyp", "Instrument", "Beitragsart",
                  "Ausübungspreis oder Kaufpreis", "Marktpreis", "Verfügbar ab", "Ablaufdatum", "Zugewiesene Menge"],
                 [44600.0, "EmployeePlan", "Aktien", "Company Share", "Unternehmensbeitrag", 11.50, 29.17, 45979, 401768, 30.123],
                 [44600.0, "EmployeePlan", "Aktien", "Company Share", "Kauf", 11.50, 29.17, 45979, 401768, 60.246]])
    assert im.detect_kind(data, "PortfolioDetails.xlsx") == "equateplus"
    rows = im.parse("equateplus", data, {"isin": "DE0007164600"})["rows"]
    assert len(rows) == 1
    r = rows[0]
    assert r["date"] == "2022-02-08" and r["quantity"] == pytest.approx(90.369)
    assert r["price"] == pytest.approx(1000 / 90.369) and r["external_ref"] == "equateplus:2022-02-08"
    assert any("dividend-adjusted" in w for w in r["warnings"])   # listed 11.50 vs 16.60 paid


def test_scalable_paste_parser(im):
    content = SCALABLE.encode()
    assert im.detect_kind(content, "") == "scalable_paste"
    out = im.parse("scalable_paste", content, {})
    by = {(r["type"], r["name"]): r for r in out["rows"]}
    plan = by[("buy", "iShares Core MSCI World (Acc)")]
    assert plan["quantity"] == 2.47 and plan["price"] == pytest.approx(250 / 2.47) and plan["fees"] == 0
    assert "qty_truncated" in plan["flags"]
    sale = by[("sell", "Intel Corp")]
    assert "price_estimated" in sale["flags"] and sale["fees"] == 0.99
    split = by[("corporate_action", "Booking Holdings")]
    assert "25:1 split" in split["warnings"][0]
    assert ("buy", "SAP SE") not in by                            # cancelled order
    assert by[("dividend", "NVIDIA")]["type"] == "dividend"
    assert any("cancelled" in i for i in out["info"])


def test_generic_csv_german_format_and_suggestion(im):
    from importers import generic_csv
    csv = ("Buchungstag;ISIN;Geschäftsart;Stück;Kurs;Gebühren;Referenz\n"
           "15.03.2026;DE0007164600;Kauf;5;1.234,50;4,90;A1\n"
           "16.03.2026;DE0007164600;Verkauf;2;1.300,00;4,90;A2\n").encode("cp1252")
    sug = generic_csv.suggest(csv)
    assert sug["mapping"]["date"] == "Buchungstag" and sug["mapping"]["quantity"] == "Stück"
    assert sug["mapping"]["price"] == "Kurs" and sug["type_values"] == {"Kauf": "buy", "Verkauf": "sell"}
    rows = im.parse("generic_csv", csv, {"columns": sug["mapping"], "type_values": sug["type_values"],
                                         "profile_name": "mybank"})["rows"]
    assert rows[0]["date"] == "2026-03-15" and rows[0]["price"] == pytest.approx(1234.5)
    assert rows[0]["fees"] == pytest.approx(4.9) and rows[1]["type"] == "sell"
    assert rows[0]["external_ref"] == "csv:mybank:A1"


def test_template_round_trip(im):
    t = im.template_csv().encode()
    assert im.detect_kind(t, "t.csv") == "template"
    rows = im.parse("template", t, {})["rows"]
    assert [r["type"] for r in rows] == ["buy", "sell"] and rows[0]["isin"] == "IE00B4L5Y983"


# ── preview / commit ─────────────────────────────────────────────────────────

@pytest.fixture
def mwi(mw, monkeypatch):
    # adding transactions must not start real Yahoo fetches
    monkeypatch.setattr(sys.modules["middleware.transactions"], "add_security",
                        lambda symbol, *a, **k: mw.db.get_security_id(symbol) or mw.db.insert_security(symbol))
    return mw


def _tx(db_path, pf, sid, date, qty, price, typ="buy", ref=None, fees=0.0):
    seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price, fees, external_ref) "
                  "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (pf, sid, date, typ, qty, price, fees, ref))


def test_preview_statuses(mwi, db_path):
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (2, 'Kid A'), (3, 'Kid B')")
    world = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    hdy = seed_security(db_path, "VGWD.DE", isin="IE00B8GKDB10")
    _tx(db_path, 2, world, "2026-11-16", 0.398765, 129.84, ref="tr:old")          # same ref
    _tx(db_path, 2, hdy, "2026-11-16", 0.601234, 84.73)                           # same day/qty, no ref
    _tx(db_path, 3, hdy, "2026-10-16", 0.623456, 81.87)                           # same trade, other portfolio
    _tx(db_path, 2, world, "2026-12-16", 0.40, 125.0, ref="plan:1:2026-12-16")    # plan estimate
    csv = (TR_HEAD
           + tr_line("2026-11-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="old")
           + tr_line("2026-11-16", "BUY", "IE00B8GKDB10", "0.601234", "-50.00", tid="x1")
           + tr_line("2026-10-16", "BUY", "IE00B8GKDB10", "0.623456", "-50.00", tid="x2")
           + tr_line("2026-12-16", "BUY", "IE00B4L5Y983", "0.412345", "-50.00", tid="x3")
           + tr_line("2026-12-17", "BUY", "IE00B8GKDB10", "0.62", "-50.00", tid="x4")
           + tr_line("2026-12-17", "BUY", "US0000000001", "1", "-10.00", tid="x5")).encode()
    res = mw.import_preview("auto", csv, "tr.csv", {"portfolio_id": 2})
    st = {r["external_ref"]: r["status"] for r in res["rows"]}
    assert st == {"tr:old": "duplicate", "tr:x1": "duplicate", "tr:x2": "possible_duplicate",
                  "tr:x3": "replaces_plan", "tr:x4": "new", "tr:x5": "unresolved"}
    assert res["counts"]["new"] == 1


def test_routes_send_an_isin_to_another_portfolio(mwi, db_path):
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (2, 'Trade Republic'), (5, 'Kid A')")
    seed_security(db_path, "IQQ0.DE", isin="IE00B8FHGS14")
    seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    csv = (TR_HEAD + tr_line("2026-12-16", "BUY", "IE00B8FHGS14", "1", "-60", tid="a")
           + tr_line("2026-12-16", "BUY", "IE00B4L5Y983", "1", "-120", tid="b")).encode()
    res = mwi.import_preview("trade_republic", csv, "", {"portfolio_id": 5, "routes": {"IE00B8FHGS14": 2}})
    assert {r["external_ref"]: r["portfolio_id"] for r in res["rows"]} == {"tr:a": 2, "tr:b": 5}


def test_commit_inserts_replaces_plan_and_is_idempotent(mwi, db_path):
    mw = mwi
    world = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    _tx(db_path, 1, world, "2026-12-16", 0.40, 125.0, ref="plan:1:2026-12-16")
    csv = (TR_HEAD + tr_line("2026-12-16", "BUY", "IE00B4L5Y983", "0.412345", "-50.00", tid="x3")
           + tr_line("2026-11-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="x4")).encode()
    res = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 1})
    out = mw.import_commit("trade_republic", res["rows"])
    assert out == {"inserted": 1, "replaced": 1, "skipped": 0}
    tx = mw.db._read_sql("SELECT date, quantity, external_ref FROM transactions ORDER BY date")
    assert tx["quantity"].tolist() == pytest.approx([0.398765, 0.412345])
    assert tx["external_ref"].tolist() == ["tr:x4", "plan:1:2026-12-16"]   # plan ref kept → no re-booking
    # same file again: nothing new
    again = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 1})
    assert again["counts"].get("new", 0) == 0 and again["counts"].get("replaces_plan", 0) == 0
    assert mw.import_commit("trade_republic", again["rows"]) == {"inserted": 0, "replaced": 0, "skipped": 0}


def test_scalable_name_matching_learns_aliases(mwi, db_path):
    mw = mwi
    a = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    m = seed_security(db_path, "MSCI")
    b = seed_security(db_path, "BRK-B")
    seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, ?), (?, ?), (?, ?)",
         (a, "iShares Core MSCI World UCITS ETF USD (Acc)", m, "MSCI Inc.", b, "Berkshire Hathaway Inc."))
    paste = ("Montag, 21 Dezember 2026\n\nSparplan\niShares Core MSCI World (Acc)\n2,47 Stk.\n-250,00 €\n"
             "Kauf\nBerkshire Hathaway B\n1 Stk.\n-450,99 €\n").encode()
    res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1})
    by = {r["name"]: r for r in res["rows"]}
    assert by["iShares Core MSCI World (Acc)"]["symbol"] == "EUNL.DE"      # not "MSCI Inc."
    brk = by["Berkshire Hathaway B"]
    assert brk["status"] == "unresolved" and brk["candidates"][0]["symbol"] == "BRK-B"
    # the user picks BRK-B once …
    res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1,
                                                          "security_overrides": {str(brk["idx"]): b}})
    mw.import_commit("scalable_paste", res["rows"])
    # … and next time it matches by itself
    res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1})
    assert {r["name"]: r["status"] for r in res["rows"]} == {
        "iShares Core MSCI World (Acc)": "duplicate", "Berkshire Hathaway B": "duplicate"}
    assert mw.db.get_import_aliases("scalable_paste")["Berkshire Hathaway B"] == b


def test_scalable_truncated_quantities_match_and_correct(mwi, db_path):
    mw = mwi
    a = seed_security(db_path, "EUNL.DE")
    seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, 'iShares Core MSCI World UCITS ETF')", (a,))
    _tx(db_path, 1, a, "2026-11-19", 2.539990, 98.43)              # recorded exactly; paste shows 2,53
    paste = ("Montag, 21 Dezember 2026\n\nSparplan\niShares Core MSCI World (Acc)\n2,47 Stk.\n-250,00 €\n\n"
             "Donnerstag, 19 November 2026\n\nSparplan\niShares Core MSCI World (Acc)\n2,53 Stk.\n-250,00 €\n").encode()
    res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1})
    st = {r["date"]: r["status"] for r in res["rows"]}
    assert st == {"2026-11-19": "duplicate", "2026-12-21": "new"}
    # broker says the position is 5.01998 → the new truncated row (2,47) is really 2.47999
    res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1, "positions": {f"1:{a}": 5.01998}})
    new = next(r for r in res["rows"] if r["status"] == "new")
    assert new["quantity"] == pytest.approx(2.47999) and new["price"] == pytest.approx(250 / 2.47999, rel=1e-6)
    # a gap truncation can't explain (2,47 can't be 2.48) is reported, not forced
    for broker in (5.01999, 7.0):
        res = mw.import_preview("scalable_paste", paste, "", {"portfolio_id": 1, "positions": {f"1:{a}": broker}})
        assert any("can't be explained" in i for i in res["info"])


def test_validation_shared_with_manual_entry(mwi, db_path):
    mw = mwi
    seed_security(db_path, "EUNL.DE")
    with pytest.raises(mw.TransactionError, match="quantity"):
        mw.add_transaction(1, "EUNL.DE", "2026-01-01", "buy", -1, 100)
    with pytest.raises(mw.TransactionError, match="type"):
        mw.add_transaction(1, "EUNL.DE", "2026-01-01", "dividend", 1, 100)
    with pytest.raises(mw.TransactionError, match="future"):
        mw.add_transaction(1, "EUNL.DE", "2999-01-01", "buy", 1, 100)
    with pytest.raises(mw.ImportError_, match="quantity"):
        mw.import_commit("template", [{"status": "new", "security_id": 1, "portfolio_id": 1, "type": "buy",
                                       "quantity": 0, "price": 1, "date": "2026-01-01", "line": 2}])


# ── API ──────────────────────────────────────────────────────────────────────

def test_api_import_flow(api_client, db_path):
    seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    assert api_client.get("/import/template").text.startswith("date,isin,symbol,type")
    csv = TR_HEAD + tr_line("2026-11-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="z")
    r = api_client.post("/import/preview", json={"content_b64": base64.b64encode(csv.encode()).decode(),
                                                 "filename": "tr.csv", "options": {"portfolio_id": 1}})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["kind"] == "trade_republic" and body["counts"] == {"new": 1}
    r = api_client.post("/import/commit", json={"kind": body["kind"], "rows": body["rows"]})
    assert r.status_code == 200 and r.json()["inserted"] == 1
    assert api_client.post("/import/preview", json={"text": "nothing useful", "kind": "trade_republic"}).status_code == 422
    assert api_client.put("/import/profiles", json={"name": "TR", "kind": "trade_republic",
                                                    "config": {"portfolio_id": 1}}).status_code == 200
    assert api_client.get("/import/profiles").json()[0]["config"] == {"portfolio_id": 1}
    r = api_client.post("/transactions", json={"portfolio_id": 1, "symbol": "EUNL.DE", "tx_date": "2026-01-01",
                                               "tx_type": "buy", "quantity": -3, "price": 10})
    assert r.status_code == 422


# ── smart defaults: routing from history, date correction, remembered settings ──

def test_history_routes_a_security_to_where_its_earlier_trades_are(mwi, db_path):
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (2, 'Own'), (5, 'Kid A')")
    world = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    minvol = seed_security(db_path, "IQQ0.DE", isin="IE00B8FHGS14")
    _tx(db_path, 5, world, "2026-10-16", 0.398765, 125.39)         # kid's plan, recorded
    _tx(db_path, 2, minvol, "2026-10-07", 5.0, 62.11)              # own ETF, recorded elsewhere
    csv = (TR_HEAD + tr_line("2026-10-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="w1")
           + tr_line("2026-10-07", "BUY", "IE00B8FHGS14", "5.0", "-310.55", tid="m1")
           + tr_line("2026-11-16", "BUY", "IE00B4L5Y983", "0.412345", "-50.00", tid="w2")
           + tr_line("2026-11-20", "BUY", "IE00B8FHGS14", "1.0", "-63.00", tid="m2")).encode()
    res = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 5})
    by = {r["external_ref"]: r for r in res["rows"]}
    assert by["tr:m2"]["portfolio_id"] == 2 and by["tr:m2"]["route"] == "history" and by["tr:m2"]["status"] == "new"
    assert by["tr:w2"]["portfolio_id"] == 5 and by["tr:m1"]["status"] == "duplicate"


def test_history_routing_needs_the_file_known_in_the_target(mwi, db_path):
    """A sibling's identical plan must not pull a first import into their portfolio."""
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (5, 'Kid A'), (6, 'Kid B')")
    world = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    _tx(db_path, 5, world, "2026-10-16", 0.398765, 125.39)
    csv = (TR_HEAD + tr_line("2026-10-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="b1")).encode()
    res = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 6})
    r = res["rows"][0]
    assert r["portfolio_id"] == 6 and r["route"] == "target" and r["status"] == "possible_duplicate"


def test_broker_date_corrects_a_recorded_date(mwi, db_path):
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (4, 'Plan')")
    sid = seed_security(db_path, "SAP.DE", isin="DE0007164600")
    _tx(db_path, 4, sid, "2025-02-08", 90.369, 1000 / 90.369)     # entered two days early
    data = xlsx([["Allokationsdatum", "Plan", "Instrumententyp", "Instrument", "Beitragsart",
                  "Ausübungspreis oder Kaufpreis", "Marktpreis", "Verfügbar ab", "Ablaufdatum", "Zugewiesene Menge"],
                 [45698.0, "EmployeePlan", "Aktien", "Company Share", "Unternehmensbeitrag", 16.6, 20, 0, 0, 30.123],
                 [45698.0, "EmployeePlan", "Aktien", "Company Share", "Kauf", 16.6, 20, 0, 0, 60.246]])
    res = mw.import_preview("equateplus", data, "p.xlsx", {"portfolio_id": 4})   # no ISIN given …
    r = res["rows"][0]
    assert r["isin"] == "DE0007164600"                                          # … taken from the portfolio
    assert r["date"] == "2025-02-10" and r["status"] == "corrects_date"
    mw.import_commit("equateplus", res["rows"])
    assert mw.db._read_sql("SELECT date FROM transactions")["date"].astype(str).tolist() == ["2025-02-10"]


def test_settings_are_remembered_per_source_and_portfolio(mwi, db_path):
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (2, 'Own'), (5, 'Kid A')")
    seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    minvol = seed_security(db_path, "IQQ0.DE", isin="IE00B8FHGS14")
    csv = (TR_HEAD + tr_line("2026-11-20", "BUY", "IE00B8FHGS14", "1.0", "-63.00", tid="m3")).encode()
    res = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 5, "routes": {f"sec:{minvol}": 2}})
    out = mw.import_commit("trade_republic", res["rows"], 5, res["parser_config"], None, res["routing"])
    assert out["profile"] == "Trade Republic → Kid A"
    # next quarter: no routes passed — the saved ones apply
    csv2 = (TR_HEAD + tr_line("2027-02-20", "BUY", "IE00B8FHGS14", "1.0", "-64.00", tid="m4")).encode()
    res2 = mw.import_preview("trade_republic", csv2, "", {"portfolio_id": 5})
    assert res2["profile"] == "Trade Republic → Kid A"
    assert res2["rows"][0]["portfolio_id"] == 2 and res2["rows"][0]["route"] == "rule"


def test_history_routing_matches_partial_fills_against_one_recorded_row(mwi, db_path):
    mw = mwi
    seed(db_path, "INSERT INTO portfolios (id, name) VALUES (2, 'Own'), (5, 'Kid A')")
    world = seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    minvol = seed_security(db_path, "IQQ0.DE", isin="IE00B8FHGS14")
    _tx(db_path, 5, world, "2026-10-16", 0.398765, 125.39)
    _tx(db_path, 2, minvol, "2026-10-07", 5.5, 62.11)                  # recorded as one row …
    csv = (TR_HEAD + tr_line("2026-10-16", "BUY", "IE00B4L5Y983", "0.398765", "-50.00", tid="w1")
           + tr_line("2026-10-07", "BUY", "IE00B8FHGS14", "5.0", "-310.55", tid="m1")    # … two fills here
           + tr_line("2026-10-07", "BUY", "IE00B8FHGS14", "0.5", "-31.06", tid="m2")).encode()
    res = mw.import_preview("trade_republic", csv, "", {"portfolio_id": 5})
    by = {r["external_ref"]: r for r in res["rows"]}
    assert by["tr:m1"]["portfolio_id"] == 2 and by["tr:m1"]["route"] == "history"
    assert by["tr:m1"]["status"] == by["tr:m2"]["status"] == "duplicate"
