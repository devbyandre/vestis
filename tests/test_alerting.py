"""alerting package: digest wiring and the telegram_worker entry point."""
import json
import sys

import pandas as pd

from tests.conftest import seed, seed_security


class TestDigest:
    def test_digest_lists_alerts_logged_for_that_mode_and_records_send_time(self, mw, alerting, db_path, monkeypatch):
        sec_id = seed_security(db_path, "TSM")
        aid = mw.create_alert(sec_id, "pct_change", {"pct": 5, "direction": "down"}, notify_mode="digest_daily")
        mw.log_trigger(aid, {"note": "digest_daily", "detail": "-6.0% (100.00 → 94.00 USD)"})
        cfg, sent = {}, []
        monkeypatch.setattr(alerting.digest, "get_config", lambda k: cfg.get(k))
        monkeypatch.setattr(alerting.digest, "set_config", lambda k, v: cfg.__setitem__(k, v))

        alerting.digest.send_digest(lambda text, link=None: sent.append(text) or True, "daily")

        assert len(sent) == 1
        assert "Alerts since last digest" in sent[0] and "-6.0%" in sent[0]
        assert "TSM" in sent[0] and "• *?*" not in sent[0]     # regression: security showed as "?"
        assert "last_digest_sent_daily" in cfg

    def test_failed_send_does_not_advance_the_digest_window(self, mw, alerting, monkeypatch):
        cfg = {}
        monkeypatch.setattr(alerting.digest, "get_config", lambda k: cfg.get(k))
        monkeypatch.setattr(alerting.digest, "set_config", lambda k, v: cfg.__setitem__(k, v))
        alerting.digest.send_digest(lambda text, link=None: False, "daily")
        assert cfg == {}


    def _snapshot(self, mw, monkeypatch, moves):
        snap = pd.DataFrame([{"security_id": 1, "symbol": "SAP.DE", "name": "SAP", "market_value": 1200.0,
                              "cost_basis": 1000.0}, {"security_id": 2, "symbol": "VNA.DE", "name": "Vonovia",
                                                      "market_value": 800.0, "cost_basis": 1000.0}])
        monkeypatch.setattr(mw, "get_latest_holdings_snapshot", lambda aggregate=True: snap)
        monkeypatch.setattr(mw, "holding_moves", lambda k=2.0: moves)
        monkeypatch.setattr(mw, "get_security_cache_row", lambda sid: {})

    def _send(self, alerting, monkeypatch, freq):
        cfg, sent = {}, []
        monkeypatch.setattr(alerting.digest, "get_config", lambda k: cfg.get(k))
        monkeypatch.setattr(alerting.digest, "set_config", lambda k, v: cfg.__setitem__(k, v))
        monkeypatch.setattr(alerting.digest, "news_digest_lines", lambda since: [])
        alerting.digest.send_digest(lambda text, link=None: sent.append(text) or True, freq)
        return sent[0]

    def test_daily_digest_on_a_quiet_day_is_short(self, mw, alerting, monkeypatch):
        d = pd.Timestamp("2026-12-08")
        self._snapshot(mw, monkeypatch, [
            {"security_id": 1, "symbol": "SAP.DE", "value": 1200.0, "change": 0.004, "market": 0.0, "z": 0.3,
             "unusual": False, "date": d}])
        text = self._send(alerting, monkeypatch, "daily")
        assert "Quiet day" in text and "since purchase" not in text and "€2,000" in text

    def test_daily_digest_lists_unusual_moves_and_weekly_the_performers(self, mw, alerting, monkeypatch):
        d = pd.Timestamp("2026-12-08")
        self._snapshot(mw, monkeypatch, [
            {"security_id": 2, "symbol": "VNA.DE", "value": 800.0, "change": -0.06, "market": -0.005, "z": -3.4,
             "unusual": True, "date": d}])
        monkeypatch.setattr(alerting.digest, "likely_causes", lambda sid, limit=1: (["     • 📉 Vonovia cuts outlook"], set()))
        text = self._send(alerting, monkeypatch, "daily")
        assert "Unusual moves today" in text and "*Vonovia* (VNA.DE) -6.0% (3.4× its usual move" in text
        assert "Vonovia cuts outlook" in text
        weekly = self._send(alerting, monkeypatch, "weekly")
        assert "Best since purchase" in weekly and "Unusual moves" not in weekly


    def test_calendar_has_earnings_for_watchlist_and_dividends_for_holdings(self, mw, alerting, monkeypatch):
        today = pd.Timestamp.utcnow().tz_localize(None).normalize()
        self._snapshot(mw, monkeypatch, [])
        caches = {
            1: {"earningsTimestamp": (today + pd.Timedelta(days=1, hours=13)).isoformat(),
                "exDividendDate": today.isoformat(), "lastDividendValue": 2.0},
            2: {"dividendDate": (today + pd.Timedelta(days=5)).isoformat(), "lastDividendValue": 1.0},
            9: {"shortName": "ASML", "earningsTimestamp": (today + pd.Timedelta(hours=20)).isoformat()},
        }
        monkeypatch.setattr(mw, "get_security_cache_row", lambda sid: caches.get(int(sid), {}))
        monkeypatch.setattr(mw, "get_watchlist_symbols", lambda: ["ASML.AS"])
        monkeypatch.setattr(mw, "get_security", lambda s: {"id": 9})
        lines = alerting.digest._calendar_lines(mw.get_latest_holdings_snapshot().assign(quantity=[10, 4]), today, 1)
        text = "\n".join(lines)
        assert lines[0] == "📅 *Coming up:*"
        assert "SAP (SAP.DE): ex-dividend today (≈ €20.00)" in text and "SAP (SAP.DE): earnings tomorrow" in text
        assert "ASML (ASML.AS) 👀: earnings today" in text
        assert "Vonovia" not in text                                   # paid in 5 days: weekly only
        week = "\n".join(alerting.digest._calendar_lines(
            mw.get_latest_holdings_snapshot().assign(quantity=[10, 4]), today, 7))
        assert "Vonovia (VNA.DE): dividend paid" in week and "(≈ €4.00)" in week


class TestHeldSummary:
    def test_held_alerts_are_bundled_per_security_with_short_name_first(self, mw, alerting, db_path, monkeypatch):
        msft = seed_security(db_path, "MSFT")
        seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, 'Microsoft Corporation')", (msft,))
        sap = seed_security(db_path, "SAP.DE")
        a1 = mw.create_alert(msft, "unusual_move", {"k": 3, "direction": "down"})
        a2 = mw.create_alert(msft, "decline_streak", {"days": 5, "pct": 10})
        a3 = mw.create_alert(sap, "pct_change", {"pct": 5, "days": 1, "direction": "down"})
        for a in (a1, a3, a2):
            mw.log_trigger(a, {"note": "held", "detail": f"detail {a}"})
        cfg, sent = {}, []
        monkeypatch.setattr(alerting.engine, "get_config", lambda k: cfg.get(k))
        monkeypatch.setattr(alerting.engine, "set_config", lambda k, v: cfg.__setitem__(k, v))
        assert alerting.engine.flush_held(lambda text, link=None: sent.append(text) or True) == 3
        text = sent[0]
        assert text.count("Microsoft") == 1 and "*Microsoft* (MSFT)" in text and "*SAP.DE*" in text
        block = text[text.index("*Microsoft*"):]
        assert "Unusual drop" in block and "Losing streak" in block.split("*SAP.DE*")[0]

    def test_alert_header_names_the_company_first(self, alerting):
        assert alerting.messages.sec_label("Microsoft Corporation", "MSFT") == "*Microsoft* (MSFT)"
        assert alerting.messages.sec_label(None, "VWCE.DE") == "*VWCE.DE*"
        assert alerting.messages.sec_label("Allianz SE (Germany)", "ALV.DE") == "*Allianz* (ALV.DE)"


class TestWorkerEntryPoint:
    def test_notifier_is_none_without_credentials(self, mw, alerting, monkeypatch):
        monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
        monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
        sys.modules.pop("telegram_worker", None)
        import telegram_worker
        monkeypatch.setattr(telegram_worker.tg, "get_creds", lambda *a, **k: ("", ""))
        assert telegram_worker.make_notifier() is None

    def test_notifier_sends_with_button(self, mw, alerting, monkeypatch):
        sys.modules.pop("telegram_worker", None)
        import telegram_worker
        calls = []
        monkeypatch.setattr(telegram_worker.tg, "get_creds", lambda *a, **k: ("tok", "chat"))
        monkeypatch.setattr(telegram_worker.tg, "send_message",
                            lambda tok, chat, text, **k: calls.append((tok, chat, text, k.get("link"))) or True)
        notify = telegram_worker.make_notifier()
        assert notify("hi", ("Open", "https://x")) is True
        assert calls == [("tok", "chat", "hi", ("Open", "https://x"))]


class TestSecurityCacheRow:
    def _cache(self, db_path, sec_id, earnings, currency="USD"):
        seed(db_path, "INSERT INTO securities_cache (security_id, earningsTimestamp, currency) VALUES (?, ?, ?)",
             (sec_id, earnings, currency))

    def test_row_is_a_dict_and_unknown_id_is_empty(self, mw, db_path):
        sec_id = seed_security(db_path, "AAPL")
        assert mw.get_security_cache_row(sec_id)["currency"] is None
        assert mw.get_security_cache_row(99999) == {}
        self._cache(db_path, sec_id, None, "EUR")
        assert mw.get_security_cache_row(sec_id)["currency"] == "EUR"

    def test_earnings_date_accepts_iso_epoch_and_missing(self, mw):
        import pandas as pd
        assert mw.earnings_date({}) is None
        assert mw.earnings_date({"earningsTimestamp": float("nan")}) is None
        assert mw.earnings_date({"earningsTimestamp": "2026-10-05T20:00:00+00:00"}) == pd.Timestamp("2026-10-05 20:00")
        assert mw.earnings_date({"earningsTimestamp": 1768915800}) == pd.Timestamp("2026-01-20 13:30")

    def test_earnings_soon_fires_once_per_date(self, mw, db_path):
        import pandas as pd
        sec_id = seed_security(db_path, "AAPL")
        when = (pd.Timestamp.utcnow() + pd.Timedelta(days=2, hours=1)).isoformat()
        self._cache(db_path, sec_id, when)
        for i in range(30):
            d = (pd.Timestamp.utcnow().normalize() - pd.Timedelta(days=30 - i)).strftime("%Y-%m-%d")
            seed(db_path, "INSERT INTO prices (security_id, date, open, high, low, close, adj_close, volume) "
                 "VALUES (?, ?, 100, 101, 99, 100, 100, 1000)", (sec_id, d))
        aid = mw.create_alert(sec_id, "earnings_soon", {"days": 3})
        alert = {**mw.get_alerts().set_index("id").loc[aid].to_dict(), "id": aid}
        assert mw.evaluate_alert(alert) is True
        assert "earnings " in alert["_detail"] and "on your watchlist" in alert["_detail"]
        mw.save_alert_state(alert)
        again = {**mw.get_alerts().set_index("id").loc[aid].to_dict(), "id": aid}
        assert mw.evaluate_alert(again) is False

    def test_currency_comes_from_the_cache_row(self, mw, db_path):
        sec_id = seed_security(db_path, "SAP")
        self._cache(db_path, sec_id, None, "EUR")
        assert mw.alerts._currency({"security_id": sec_id}) == "EUR"


class TestNewsUpdates:
    def _setup(self, mw, alerting, db_path, monkeypatch, cfg):
        held = seed_security(db_path, "ALV.DE")
        seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, 'Allianz SE')", (held,))
        seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price) "
                      "VALUES (1, ?, '2024-01-02', 'buy', 5, 100)", (held,))
        nu = alerting.news_updates
        monkeypatch.setattr(nu, "get_config", lambda k: cfg.get(k))
        monkeypatch.setattr(nu, "set_config", lambda k, v: cfg.__setitem__(k, v))
        monkeypatch.setattr(nu, "quiet_hours_active", lambda: False)
        return held, nu

    def _store(self, mw, held, rows, fetched_at, publisher="Wire"):
        mw.db.upsert_news(held, [{"uid": u, "title": t, "publisher": publisher, "url": f"https://x/{u}",
                                  "published_at": "2026-10-05T08:00:00", "sentiment": s} for u, t, s in rows],
                          fetched_at)

    def test_off_by_default(self, mw, alerting, db_path, monkeypatch):
        cfg, sent = {}, []
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, cfg)
        assert nu.send_news_alerts(lambda t, l=None: sent.append(t) or True) == 0 and not sent

    def test_sends_critical_events_once_and_nothing_else(self, mw, alerting, db_path, monkeypatch):
        cfg, sent = {"news_alerts": True}, []
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, cfg)
        notify = lambda t, l=None: sent.append(t) or True
        self._store(mw, held, [("old", "Allianz issues profit warning", -0.6)], "2026-10-05T07:00:00")
        nu.send_news_alerts(notify, now=pd.Timestamp("2026-10-05T07:30:00"))    # first run: no backlog
        assert not sent and cfg["news_alerts_sent_until"] == "2026-10-05T07:30:00"

        # an earnings beat or a strongly worded headline is not critical: it goes with price alerts / the digest
        self._store(mw, held, [("a", "Allianz beats estimates", 0.8), ("b", "Allianz shares plunge", -0.8)],
                    "2026-10-05T08:15:00")
        assert nu.send_news_alerts(notify, now=pd.Timestamp("2026-10-05T08:20:00")) == 0 and not sent
        assert cfg["news_alerts_sent_until"] == "2026-10-05T08:15:00"

        self._store(mw, held, [("c", "Allianz issues profit warning", -0.6)], "2026-10-05T09:15:00")
        assert nu.send_news_alerts(notify, now=pd.Timestamp("2026-10-05T09:20:00")) == 1
        assert "🔴 *Allianz* (ALV.DE) — profit warning" in sent[0] and "beats" not in sent[0]

        # the same event reported again later the same day is not sent again
        self._store(mw, held, [("d", "Allianz warns on lower profits", -0.6)], "2026-10-05T10:15:00")
        assert nu.send_news_alerts(notify, now=pd.Timestamp("2026-10-05T10:20:00")) == 0 and len(sent) == 1

    def test_event_already_sent_with_a_price_alert_is_not_repeated(self, mw, alerting, db_path, monkeypatch):
        cfg, sent = {"news_alerts": True, "news_alerts_sent_until": "2026-10-05T00:00:00"}, []
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, cfg)
        now = pd.Timestamp("2026-10-05T09:00:00")
        self._store(mw, held, [("a", "Allianz issues profit warning", -0.6)], "2026-10-05T08:15:00")
        nu.mark_shown(held, {"profit_warning"}, now=now)
        assert nu.send_news_alerts(lambda t, l=None: sent.append(t) or True, now=now) == 0 and not sent

    def test_roundups_partners_and_questions_are_not_events(self, mw, alerting, db_path, monkeypatch):
        cfg, sent = {"news_alerts": True, "news_alerts_sent_until": "2026-10-05T00:00:00"}, []
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, cfg)
        self._store(mw, held, [("b", "Allianz, BASF, Siemens issue profit warnings", -0.6),
                               ("c", "Is a takeover coming for Allianz?", 0.0),
                               ("d", "Allianz partner Munich Re issues profit warning", -0.5)], "2026-10-05T08:15:00")
        assert nu.send_news_alerts(lambda t, l=None: sent.append(t) or True,
                                   now=pd.Timestamp("2026-10-05T08:20:00")) == 0
        assert not sent

    def test_quiet_hours_and_failed_sends_keep_items_for_later(self, mw, alerting, db_path, monkeypatch):
        cfg = {"news_alerts": True, "news_alerts_sent_until": "2026-10-05T00:00:00"}
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, cfg)
        now = pd.Timestamp("2026-10-05T09:00:00")
        self._store(mw, held, [("a", "Allianz files for insolvency", -0.5)], "2026-10-05T08:15:00")
        monkeypatch.setattr(nu, "quiet_hours_active", lambda: True)
        assert nu.send_news_alerts(lambda t, l=None: True, now=now) == 0
        monkeypatch.setattr(nu, "quiet_hours_active", lambda: False)
        assert nu.send_news_alerts(lambda t, l=None: False, now=now) == 0                 # send failed
        assert cfg["news_alerts_sent_until"] == "2026-10-05T00:00:00"
        sent = []
        assert nu.send_news_alerts(lambda t, l=None: sent.append(t) or True, now=now) == 1
        assert "📉" in sent[0] and "insolvency" in sent[0]

    def test_likely_causes_put_events_first_and_skip_weak_or_unrelated(self, mw, alerting, db_path, monkeypatch):
        held, nu = self._setup(mw, alerting, db_path, monkeypatch, {})
        now = pd.Timestamp("2026-10-05T12:00:00")
        self._store(mw, held, [("a", "Allianz shares slide", -0.6), ("b", "Allianz cuts full-year outlook", -0.4),
                               ("c", "Allianz board meets", 0.0), ("d", "Allianz partner Munich Re slumps", -0.8)],
                    "2026-10-05T08:15:00")
        lines, keys = nu.likely_causes(held, now=now)
        assert len(lines) == 2 and "cuts full-year outlook" in lines[0] and "shares slide" in lines[1]
        assert keys == {"guidance_cut"}
        assert nu.likely_causes(held, now=now + pd.Timedelta(days=3)) == ([], set())     # too old

    def test_digest_shows_only_events_and_broad_negative_coverage(self, mw, alerting, db_path, monkeypatch):
        alv, nu = self._setup(mw, alerting, db_path, monkeypatch, {})
        recent = (pd.Timestamp.utcnow().replace(tzinfo=None) - pd.Timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")
        others = {}
        for sym, name in (("VNA.DE", "Vonovia SE"), ("MSFT", "Microsoft Corporation"), ("KO", "Coca-Cola Co")):
            sid = seed_security(db_path, sym)
            seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, ?)", (sid, name))
            seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price) "
                          "VALUES (1, ?, '2024-01-02', 'buy', 1, 10)", (sid,))
            others[sym] = sid
        def put(sid, rows):
            mw.db.upsert_news(sid, [{"uid": f"{sid}-{i}", "title": t, "publisher": p, "url": f"https://x/{sid}{i}",
                                     "published_at": recent, "sentiment": v} for i, (t, v, p) in enumerate(rows)], recent)
        put(alv, [("Allianz beats estimates", 0.8, "Wire")])
        put(others["VNA.DE"], [("Vonovia shares slide", -0.6, "Reuters"), ("Vonovia tumbles", -0.7, "FT"),
                               ("Vonovia sinks", -0.6, "Bloomberg")])
        put(others["MSFT"], [("Microsoft rallies", 0.7, "Wire"), ("Microsoft probe widens", -0.5, "Wire")])
        put(others["KO"], [("Coca-Cola annual meeting", 0.0, "Wire")])
        lines = nu.news_digest_lines(pd.Timestamp.utcnow().replace(tzinfo=None) - pd.Timedelta(days=1))
        heads = [l for l in lines if l[:1] and l[0] in "🔴🟢"]
        assert lines[0] == "📰 *News that matters:*"
        assert heads == ["🔴 *Vonovia* (VNA.DE) — negative coverage from 3 sources",
                         "🟢 *Allianz* (ALV.DE) — earnings beat"]
        assert "Microsoft" not in "\n".join(lines) and "Coca-Cola" not in "\n".join(lines)


class TestTelegramSplitting:
    def test_long_messages_split_at_line_breaks_under_the_limit(self):
        import telegram_client as tg
        lines = [f"line {i} " + "x" * 50 for i in range(200)]
        parts = tg.split_message("\n".join(lines), limit=1000)
        assert all(len(p) <= 1000 for p in parts) and len(parts) > 1
        assert "\n".join(parts) == "\n".join(lines)            # nothing lost or reordered
        assert tg.split_message("short") == ["short"]

    def test_button_only_on_the_last_part(self, monkeypatch):
        import telegram_client as tg
        sent = []

        class R:
            status_code = 200
            text = "ok"
        monkeypatch.setattr(tg.requests, "post", lambda url, json, timeout: sent.append(json) or R())
        assert tg.send_message("t", "c", "\n".join(["y" * 100] * 100), link=("Open", "https://v"))
        assert len(sent) > 1
        assert [("reply_markup" in p) for p in sent] == [False] * (len(sent) - 1) + [True]


class TestDatabaseRestarts:
    """Deploys restart Postgres; a scheduled run caught in that window must not
    page the user, but a real outage must."""

    def _shutting_down(self):
        from sqlalchemy.exc import OperationalError
        return OperationalError("SELECT 1", {}, Exception(
            'connection to server at "db" (10.0.48.2), port 5432 failed: '
            "FATAL:  the database system is shutting down"))

    def test_connection_errors_are_recognised(self, db):
        import sqlite3
        from sqlalchemy.exc import OperationalError
        assert db.is_connection_error(self._shutting_down())
        try:
            try:
                raise ConnectionRefusedError("Connection refused")
            except ConnectionRefusedError as inner:
                raise RuntimeError("fetch failed") from inner
        except RuntimeError as wrapped:
            assert db.is_connection_error(wrapped)          # found via the cause chain
        # Same exception type, but a broken query — not an outage
        assert not db.is_connection_error(OperationalError("x", {}, sqlite3.OperationalError("no such table: prices")))
        assert not db.is_connection_error(ValueError("bad value"))

    def test_wait_for_db_retries_until_reachable(self, db, monkeypatch):
        import time
        from db_utils import core
        calls = {"n": 0}
        real_connect = core._engine.connect

        def flaky_connect():
            calls["n"] += 1
            if calls["n"] < 3:
                raise self._shutting_down()
            return real_connect()
        monkeypatch.setattr(core._engine, "connect", flaky_connect)
        monkeypatch.setattr(time, "sleep", lambda s: None)
        assert core.wait_for_db(timeout=60, interval=0)
        assert calls["n"] == 3

    def _notify(self, monkeypatch, recovered):
        import telegram_client as tg
        from db_utils import core
        sent = []
        monkeypatch.setattr(core, "wait_for_db", lambda timeout=90, interval=5: recovered)
        monkeypatch.setattr(tg, "get_creds", lambda *a: ("token", "chat"))
        monkeypatch.setattr(tg, "send_message", lambda *a, **k: sent.append(a) or True)
        return tg, sent

    def test_no_alert_when_database_comes_back(self, db, monkeypatch):
        tg, sent = self._notify(monkeypatch, recovered=True)
        assert tg.notify_error("telegram_worker", error=self._shutting_down()) is False
        assert sent == []

    def test_alert_when_database_stays_down(self, db, monkeypatch):
        tg, sent = self._notify(monkeypatch, recovered=False)
        assert tg.notify_error("telegram_worker", error=self._shutting_down())
        assert len(sent) == 1

    def test_other_errors_alert_without_waiting(self, db, monkeypatch):
        tg, sent = self._notify(monkeypatch, recovered=True)
        assert tg.notify_error("data_fetcher", error=ValueError("boom"))
        assert len(sent) == 1
