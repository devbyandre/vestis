"""Smarter alert rules: the statistics, the alert types built on them, the
market-day message and news attached to alerts as the likely cause."""
import sys

import numpy as np
import pandas as pd
import pytest

from tests.conftest import seed, seed_security

sys.path.insert(0, "app")
from middleware import signals  # noqa: E402


def _series(moves, start=100.0):
    """Price series from daily returns, indexed by business days."""
    prices = start * np.cumprod([1.0] + [1 + m for m in moves])
    return pd.Series(prices, index=pd.bdate_range("2026-01-01", periods=len(prices)))


def _noise(n, sd=0.01, seed_=1):
    return list(np.random.default_rng(seed_).normal(0, sd, n))


@pytest.mark.unit
class TestSignals:
    def test_a_move_is_unusual_relative_to_the_stocks_own_swings(self):
        calm = signals.unusual_move(_series(_noise(80, 0.005) + [-0.04]), k=2.5)
        wild = signals.unusual_move(_series(_noise(80, 0.03) + [-0.04]), k=2.5)
        assert calm["hit"] and calm["z"] < -2.5
        assert not wild["hit"]

    def test_a_market_wide_drop_is_not_unusual_for_one_stock(self):
        idx = pd.bdate_range("2026-01-01", periods=82)
        stock = _series(_noise(80, 0.005) + [-0.04])
        market = pd.Series(_noise(81, 0.004, seed_=2) + [-0.038], index=idx)
        m = signals.unusual_move(stock, market, k=2.5)
        assert not m["hit"] and abs(m["market"] + 0.038) < 1e-9

    def test_too_little_history_says_nothing(self):
        assert signals.unusual_move(_series([-0.1] * 5)) is None

    def test_decline_streak_needs_length_and_size(self):
        base = _noise(60, 0.01)
        hit = signals.decline_streak(_series(base + [-0.025] * 4), days=4, pct=8)
        small = signals.decline_streak(_series(base + [-0.005] * 4), days=4, pct=8)
        short = signals.decline_streak(_series(base + [0.01, -0.05, -0.05]), days=4, pct=8)
        assert hit["hit"] and hit["days"] >= 4 and hit["change"] < -0.08
        assert not small["hit"] and not short["hit"]

    def test_peak_break_width_follows_volatility(self):
        dates = pd.bdate_range("2026-01-01", periods=60)
        price = pd.Series(list(np.linspace(100, 130, 50)) + [128, 126, 124, 122, 120, 118, 116, 115, 114, 112])
        bars = pd.DataFrame({"date": dates, "price": price, "high": price * 1.005, "low": price * 0.995})
        m = signals.peak_break(bars, mult=3)
        assert m["peak"] == pytest.approx(130) and m["hit"]
        assert not signals.peak_break(bars, mult=20)["hit"]

    def test_buy_conditions(self):
        assert [k for k, _ in signals.buy_conditions(_series(_noise(40)), mos=0.3)] == ["value"]
        assert signals.buy_conditions(_series(_noise(40)), mos=0.1) == []
        # uptrend, then a 20 % pullback and an oversold bounce
        moves = [0.004] * 230 + [-0.02] * 11 + [0.05]
        keys = [k for k, _ in signals.buy_conditions(_series(moves))]
        assert "pullback" in keys and "rebound" in keys

    def test_market_returns_is_the_median_where_enough_names(self):
        idx = pd.bdate_range("2026-01-01", periods=3)
        prices = {s: pd.Series(v, index=idx) for s, v in
                  {"A": [100, 101, 102], "B": [100, 99, 98], "C": [100, 102, 100]}.items()}
        med = signals.market_returns(prices)
        assert len(med) == 2 and med.iloc[0] == pytest.approx(0.01)
        assert signals.market_returns(prices, min_names=4).empty


def _seed_bars(db_path, sec_id, closes):
    """Daily bars ending yesterday, so they're inside every lookback window."""
    end = pd.Timestamp.utcnow().tz_localize(None).normalize() - pd.Timedelta(days=1)
    for d, c in zip(pd.bdate_range(end=end, periods=len(closes)), closes):
        seed(db_path, "INSERT INTO prices (security_id, date, open, high, low, close, adj_close, volume) "
                      "VALUES (?, ?, ?, ?, ?, ?, ?, 1000)",
             (sec_id, d.strftime("%Y-%m-%d"), c, c * 1.005, c * 0.995, c, c))


def _alert(sec_id, symbol, a_type, params, state=None):
    import json
    return {"id": None, "security_id": sec_id, "symbol": symbol, "alert_type": a_type,
            "params": json.dumps(params), "state": json.dumps(state or {})}


class TestNewAlertTypes:
    def test_unusual_move_fires_once_per_bar(self, mw, db_path):
        sec = seed_security(db_path, "SAP.DE")
        closes = list(_series(_noise(80, 0.005) + [-0.05]).to_numpy())
        _seed_bars(db_path, sec, closes)
        a = _alert(sec, "SAP.DE", "unusual_move", {"k": 2.5, "direction": "down"})
        assert mw.evaluate_alert(a) is True and "usual daily move" in a["_detail"]
        b = _alert(sec, "SAP.DE", "unusual_move", {"k": 2.5, "direction": "down"}, a["_state"])
        assert mw.evaluate_alert(b) is False

    def test_decline_streak(self, mw, db_path):
        sec = seed_security(db_path, "BAS.DE")
        _seed_bars(db_path, sec, list(_series(_noise(60, 0.01) + [0.01] + [-0.025] * 5).to_numpy()))
        a = _alert(sec, "BAS.DE", "decline_streak", {"days": 4, "pct": 8})
        assert mw.evaluate_alert(a) is True and "lower closes in a row" in a["_detail"]

    def test_peak_break_fires_once_until_a_clearly_higher_peak(self, mw, db_path):
        sec = seed_security(db_path, "NVDA")
        closes = list(np.linspace(100, 130, 60)) + list(np.linspace(129, 105, 10))
        _seed_bars(db_path, sec, closes)
        params = {"mult": 3, "min_drawdown": 15, "cost": 0.0001}
        a = _alert(sec, "NVDA", "peak_break", params)
        assert mw.evaluate_alert(a) is True and "below the" in a["_detail"]
        assert a["_state"]["last_peak"] == pytest.approx(130)
        b = _alert(sec, "NVDA", "peak_break", params, {"last_peak": 115})      # 130 is a clearly higher peak
        assert mw.evaluate_alert(b) is True
        c = _alert(sec, "NVDA", "peak_break", params, {"last_peak": 125})      # not 10 % higher: same story
        assert mw.evaluate_alert(c) is False
        d = _alert(sec, "NVDA", "peak_break", {**params, "min_drawdown": 25})
        assert mw.evaluate_alert(d) is False

    def test_breakeven_arms_under_water_and_fires_back_at_cost(self, mw, db_path):
        sec = seed_security(db_path, "VNA.DE")
        seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'EUR')", (sec,))
        _seed_bars(db_path, sec, [100.0] * 30 + [85.0])
        a = _alert(sec, "VNA.DE", "breakeven", {"depth": 10, "cost": 100})
        assert mw.evaluate_alert(a) is False and a["_state"]["armed"] is True
        today = pd.Timestamp.utcnow().strftime("%Y-%m-%d")
        seed(db_path, "INSERT INTO prices (security_id, date, open, high, low, close, adj_close, volume) "
                      "VALUES (?, ?, 101, 101, 101, 101, 101, 1000)", (sec, today))
        b = _alert(sec, "VNA.DE", "breakeven", {"depth": 10, "cost": 100}, a["_state"])
        assert mw.evaluate_alert(b) is True and b["_state"]["armed"] is False

    def test_breakeven_never_under_water_stays_quiet(self, mw, db_path):
        sec = seed_security(db_path, "ALV.DE")
        seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'EUR')", (sec,))
        _seed_bars(db_path, sec, [100.0] * 30 + [101.0])
        a = _alert(sec, "ALV.DE", "breakeven", {"depth": 10, "cost": 100})
        assert mw.evaluate_alert(a) is False

    def test_buy_setup_needs_two_conditions_and_rearms_when_none_hold(self, mw, db_path, monkeypatch):
        sec = seed_security(db_path, "ASML.AS")
        _seed_bars(db_path, sec, list(_series([0.004] * 230 + [-0.02] * 11 + [0.05]).to_numpy()))
        a = _alert(sec, "ASML.AS", "buy_setup", {"min_conditions": 2})
        assert mw.evaluate_alert(a) is True and "below 52w high" in a["_detail"]
        b = _alert(sec, "ASML.AS", "buy_setup", {"min_conditions": 2}, a["_state"])
        assert mw.evaluate_alert(b) is False                     # not again until conditions clear
        c = _alert(sec, "ASML.AS", "buy_setup", {"min_conditions": 3})
        assert mw.evaluate_alert(c) is False

    def test_dividend_alert_before_the_ex_date_with_the_expected_amount(self, mw, db_path, monkeypatch):
        sec = seed_security(db_path, "ALV.DE")
        _seed_bars(db_path, sec, [100.0] * 30)
        ex = (pd.Timestamp.utcnow().tz_localize(None).normalize() + pd.Timedelta(days=1)).isoformat()
        pay = (pd.Timestamp.utcnow().tz_localize(None).normalize() + pd.Timedelta(days=5)).isoformat()
        seed(db_path, "INSERT INTO securities_cache (security_id, currency, exDividendDate, dividendDate, "
                      "lastDividendValue) VALUES (?, 'EUR', ?, ?, 15.4)", (sec, ex, pay))
        monkeypatch.setattr(mw.alerts, "position", lambda sid: {"quantity": 10, "value": 1000.0, "avg_cost": 90.0})
        a = _alert(sec, "ALV.DE", "dividend_soon", {"days": 2})
        assert mw.evaluate_alert(a) is True
        assert "ex-dividend tomorrow" in a["_detail"] and "€154.00 on your 10 shares" in a["_detail"]
        assert "paid" in a["_detail"]
        b = _alert(sec, "ALV.DE", "dividend_soon", {"days": 2}, a["_state"])
        assert mw.evaluate_alert(b) is False                         # once per ex-date

    def test_52w_high_only_after_a_quiet_spell(self, mw, db_path):
        sec = seed_security(db_path, "SIE.DE")
        trend = list(np.linspace(100, 150, 260))                     # new highs every day
        _seed_bars(db_path, sec, trend)
        assert mw.evaluate_alert(_alert(sec, "SIE.DE", "52w", {"type": "high", "quiet_days": 20})) is False
        assert mw.evaluate_alert(_alert(sec, "SIE.DE", "52w", {"type": "high", "quiet_days": 0})) is True

    def test_volume_spike_direction_and_rsi_recover(self, mw, db_path):
        sec = seed_security(db_path, "BAS.DE")
        closes = [100.0] * 40 + [95.0]
        _seed_bars(db_path, sec, closes)
        seed(db_path, "UPDATE prices SET volume=5000 WHERE security_id=? AND date=(SELECT MAX(date) FROM prices)", (sec,))
        up = _alert(sec, "BAS.DE", "volume_spike", {"multiplier": 2, "lookback": 20, "direction": "up"})
        down = _alert(sec, "BAS.DE", "volume_spike", {"multiplier": 2, "lookback": 20, "direction": "down"})
        assert mw.evaluate_alert(up) is False
        assert mw.evaluate_alert(down) is True and "price -5.0% on the day" in down["_detail"]
        # RSI "recover": quiet while oversold, fires once it is back above the level
        r = _alert(sec, "BAS.DE", "rsi", {"threshold": 30, "direction": "recover"}, {"armed": True})
        assert mw.evaluate_alert(r) is False                         # still oversold after the drop

    def test_price_threshold_vs_average_cost(self, mw, db_path, monkeypatch):
        sec = seed_security(db_path, "SAP.DE")
        seed(db_path, "INSERT INTO securities_cache (security_id, currency) VALUES (?, 'EUR')", (sec,))
        _seed_bars(db_path, sec, [100.0] * 30 + [121.0])
        monkeypatch.setattr(mw.alerts, "position", lambda sid: {"quantity": 1, "value": 121.0, "avg_cost": 100.0})
        params = {"threshold": 20, "direction": "above", "basis": "cost"}
        a = _alert(sec, "SAP.DE", "price", params, {"side": "below"})
        assert mw.evaluate_alert(a) is True and "+20% vs your average cost" in a["_detail"]

    def test_params_are_validated(self, mw):
        assert mw.validate_alert_params("unusual_move", {})["k"] == 3
        assert "cost" not in mw.validate_alert_params("breakeven", {"cost": ""})
        with pytest.raises(ValueError):
            mw.validate_alert_params("decline_streak", {"days": 1})
        assert mw.validate_alert_params("price", {"threshold": -10, "basis": "cost"})["threshold"] == -10
        with pytest.raises(ValueError):
            mw.validate_alert_params("price", {"threshold": -10})
        assert mw.validate_alert_params("ma_crossover", {})["ma_type"] == "SMA"
        assert mw.validate_alert_params("52w", {})["quiet_days"] == 20


@pytest.mark.unit
class TestMarketDay:
    def _moves(self, changes, unusual=()):
        d = pd.Timestamp("2026-12-08")
        return [{"security_id": i, "symbol": f"S{i}", "value": 1000.0, "change": c, "market": -0.02,
                 "z": -3.0 if i in unusual else -0.5, "unusual": i in unusual, "date": d}
                for i, c in enumerate(changes)]

    def test_broad_drop_is_one_message(self, alerting):
        from alerting import market_day
        v = market_day.assess(self._moves([-0.03, -0.025, -0.02, -0.028, -0.01, 0.002], unusual={0}), 75, 1.5)
        assert v["along"] == 5 and v["count"] == 6 and v["pnl"] < 0
        text = market_day.message(v)
        assert "Broad market move" in text and "5 of 6 holdings down" in text and "S0" in text

    def test_mixed_or_small_days_are_not(self, alerting):
        from alerting import market_day
        assert market_day.assess(self._moves([-0.03, 0.02, -0.02, 0.03, -0.01, 0.01]), 75, 1.5) is None
        assert market_day.assess(self._moves([-0.005] * 6), 75, 1.5) is None
        assert market_day.assess(self._moves([-0.03] * 3), 75, 1.5) is None          # too few holdings


class TestAlertsCarryTheirNews:
    def test_alert_message_includes_likely_cause(self, mw, alerting, db_path, monkeypatch):
        sec = seed_security(db_path, "ALV.DE")
        seed(db_path, "INSERT INTO securities_cache (security_id, longName) VALUES (?, 'Allianz SE')", (sec,))
        seed(db_path, "INSERT INTO transactions (portfolio_id, security_id, date, type, quantity, price) "
                      "VALUES (1, ?, '2024-01-02', 'buy', 5, 100)", (sec,))
        recent = (pd.Timestamp.utcnow().replace(tzinfo=None) - pd.Timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%S")
        mw.db.upsert_news(sec, [{"uid": "a", "title": "Allianz issues profit warning", "publisher": "Wire",
                                 "url": "https://x/a", "published_at": recent, "sentiment": -0.6}], recent)
        mw.create_alert(sec, "pct_change", {"pct": 5, "days": 1, "direction": "down"})
        eng = alerting.engine
        monkeypatch.setattr(eng, "quiet_hours_active", lambda: False)
        monkeypatch.setattr(eng.mw, "evaluate_alert", lambda a: True)
        shown = []
        monkeypatch.setattr(eng, "mark_shown", lambda sid, keys: shown.append((sid, keys)))
        sent = []
        eng.run_immediate(lambda text, link=None: sent.append(text) or True)
        assert len(sent) == 1 and "Likely related" in sent[0] and "profit warning" in sent[0]
        assert shown == [(sec, {"profit_warning"})]

    def test_no_news_says_so(self, mw, alerting, db_path, monkeypatch):
        sec = seed_security(db_path, "MSFT")
        mw.create_alert(sec, "unusual_move", {"k": 2.5})
        eng = alerting.engine
        monkeypatch.setattr(eng, "quiet_hours_active", lambda: False)
        monkeypatch.setattr(eng.mw, "evaluate_alert", lambda a: True)
        sent = []
        eng.run_immediate(lambda text, link=None: sent.append(text) or True)
        assert "No company news" in sent[0]
