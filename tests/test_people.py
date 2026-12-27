"""
tests/test_people.py

People (the user, partner, children): CRUD rules, mutual joint filing,
portfolio ownership, the default-person migration, and the API.
"""
import sqlite3

import pytest

from tests.conftest import seed


def test_create_update_delete_rules(mw, db_path):
    kid = mw.create_person("Kid A", tax_allowance=1000)
    with pytest.raises(mw.PeopleError, match="already exists"):
        mw.create_person("Kid A")
    with pytest.raises(mw.PeopleError, match="required"):
        mw.create_person("  ")
    mw.update_person(kid, name="Kid A2")
    assert mw.db.get_person(kid)["name"] == "Kid A2"
    pid = mw.create_portfolio("Kid A depot", kid)
    with pytest.raises(mw.PeopleError, match="still has 1 portfolio"):
        mw.delete_person(kid)
    mw.assign_portfolio(pid, 1)
    mw.delete_person(kid)
    with pytest.raises(mw.PeopleError, match="last person"):
        mw.delete_person(1)


def test_joint_filing_is_mutual(mw):
    a = 1
    b = mw.create_person("Partner")
    c = mw.create_person("Other")
    mw.update_person(a, joint_with=b)
    assert mw.db.get_person(b)["joint_with"] == a and mw.db.get_person(a)["joint_with"] == b
    mw.update_person(a, joint_with=c)                     # re-link: old partner released
    assert mw.db.get_person(b)["joint_with"] is None and mw.db.get_person(c)["joint_with"] == a
    mw.update_person(a, joint_with=None)
    assert mw.db.get_person(c)["joint_with"] is None
    with pytest.raises(mw.PeopleError, match="themselves"):
        mw.update_person(a, joint_with=a)


def test_new_portfolios_default_to_the_first_person(mw):
    pid = mw.create_portfolio("Broker X")
    df = mw.list_portfolios()
    assert int(df.loc[df["id"] == pid, "person_id"].iloc[0]) == 1


def test_migration_assigns_existing_portfolios(db_path, monkeypatch):
    # an old database: portfolios without owners, no people table
    conn = sqlite3.connect(db_path)
    conn.executescript("DROP TABLE people; CREATE TABLE p2 (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);"
                       "INSERT INTO p2 SELECT id, name FROM portfolios; DROP TABLE portfolios;"
                       "ALTER TABLE p2 RENAME TO portfolios; INSERT INTO portfolios (name) VALUES ('Second');")
    conn.close()
    from tests.conftest import _patch_config_and_env, _pop_package_modules
    _patch_config_and_env(db_path, monkeypatch)
    _pop_package_modules("db_utils")
    import importlib.util, os, sys
    spec = importlib.util.spec_from_file_location("db_init_t", os.path.join(os.path.dirname(__file__), "..", "app", "setup", "db_init.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m.init_db()
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT name FROM people").fetchall() == [("Me",)]
    assert {r[0] for r in conn.execute("SELECT person_id FROM portfolios")} == {1}
    conn.close()


def test_import_row_portfolio_override(mw, db_path, monkeypatch):
    import sys
    from tests.conftest import seed_security
    monkeypatch.setattr(sys.modules["middleware.transactions"], "add_security",
                        lambda symbol, *a, **k: mw.db.get_security_id(symbol))
    seed(db_path, "INSERT INTO portfolios (id, name, person_id) VALUES (2, 'Other', 1)")
    seed_security(db_path, "EUNL.DE", isin="IE00B4L5Y983")
    csv = ("date,isin,symbol,type,quantity,price,fees,currency,reference\n"
           "2026-03-02,IE00B4L5Y983,,buy,1,100,0,EUR,r1\n2026-03-03,IE00B4L5Y983,,buy,2,101,0,EUR,r2\n").encode()
    res = mw.import_preview("template", csv, "", {"portfolio_id": 1, "row_portfolios": {"1": 2}})
    assert [(r["portfolio_id"], r["route"]) for r in res["rows"]] == [(1, "target"), (2, "manual")]
    assert all(x["route"] != "manual" for x in res["routing"])   # a row choice isn't a rule


def test_people_api(api_client):
    r = api_client.post("/people", json={"name": "Kid B"})
    assert r.status_code == 200
    kid = r.json()["id"]
    assert api_client.post("/people", json={"name": "Kid B"}).status_code == 422
    pf = api_client.post("/portfolios", json={"name": "Kid B depot", "person_id": kid}).json()["id"]
    people = {p["name"]: p for p in api_client.get("/people").json()}
    assert people["Kid B"]["portfolios"] == 1
    assert api_client.put(f"/portfolios/{pf}/person", json={"person_id": 999}).status_code == 422
    assert api_client.put(f"/portfolios/{pf}/person", json={"person_id": 1}).status_code == 200
    assert api_client.put(f"/people/{kid}", json={"tax_allowance": 1000}).status_code == 200
    assert api_client.delete(f"/people/{kid}").status_code == 200
    assert {p["person_id"] for p in api_client.get("/portfolios").json()} == {1}


def test_scoped_lists(api_client, db_path):
    seed(db_path, "INSERT INTO portfolios (id, name, person_id) VALUES (2, 'Kid depot', 1)")
    assert [p["id"] for p in api_client.get("/portfolios", params={"portfolio_ids": "2"}).json()] == [2]
    assert api_client.get("/portfolios", params={"portfolio_ids": "-1"}).json() == []
    assert len(api_client.get("/portfolios").json()) == 2
    api_client.put("/import/profiles", json={"name": "A", "kind": "trade_republic", "config": {"portfolio_id": 2}})
    assert api_client.get("/import/profiles", params={"portfolio_ids": "1"}).json() == []
    assert len(api_client.get("/import/profiles", params={"portfolio_ids": "2"}).json()) == 1
