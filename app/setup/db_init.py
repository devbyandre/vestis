#!/usr/bin/env python3
"""
db_init.py  -  creates all tables for both SQLite (local dev) and PostgreSQL (production).

SQLite:   used automatically when DATABASE_URL is not set
Postgres: used when DATABASE_URL=postgresql://...

Run once at startup:  PYTHONPATH=app python app/setup/db_init.py
"""

import logging
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")


def wait_for_db(engine, retries=15, delay=2.0):
    from sqlalchemy import text
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logging.info("Database is reachable.")
            return
        except Exception as exc:
            logging.warning(f"DB not ready ({attempt}/{retries}): {exc}")
            time.sleep(delay)
    logging.error("Could not connect to database after multiple retries.")
    sys.exit(1)


# Dialect-neutral DDL — uses only types both SQLite and PostgreSQL accept
# AUTOINCREMENT and INSERT OR IGNORE are converted for Postgres below
DDL_STATEMENTS = [
    """CREATE TABLE IF NOT EXISTS portfolios (
        id   INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL
    )""",

    """INSERT OR IGNORE INTO portfolios (id, name) VALUES (1, 'Default')""",

    """CREATE TABLE IF NOT EXISTS securities (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        yahoo_ticker TEXT UNIQUE,
        isin         TEXT,
        created_at   DATETIME DEFAULT CURRENT_TIMESTAMP
    )""",

    """CREATE TABLE IF NOT EXISTS fx_rates (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        date            TEXT NOT NULL,
        base_currency   TEXT NOT NULL,
        target_currency TEXT NOT NULL,
        rate            REAL NOT NULL,
        UNIQUE (date, base_currency, target_currency)
    )""",

    """CREATE TABLE IF NOT EXISTS securities_cache (
        security_id        INTEGER PRIMARY KEY,
        security_type      TEXT,
        country            TEXT,
        exchange           TEXT,
        sector             TEXT,
        industry           TEXT,
        shortName          TEXT,
        longName           TEXT,
        regularMarketPrice REAL,
        fiftyTwoWeekHigh   REAL,
        fiftyTwoWeekLow    REAL,
        volume             BIGINT,
        averageVolume      BIGINT,
        marketCap          BIGINT,
        beta               REAL,
        trailingPE         REAL,
        forwardPE          REAL,
        trailingEps        REAL,
        exDividendDate     DATETIME,
        dividendDate       DATETIME,
        lastDividendValue  REAL,
        earningsTimestamp  DATETIME,
        dividendRate       REAL,
        dividendYield      REAL,
        enterpriseValue    BIGINT,
        profitMargins      REAL,
        operatingMargins   REAL,
        returnOnAssets     REAL,
        returnOnEquity     REAL,
        totalRevenue       BIGINT,
        revenuePerShare    REAL,
        grossProfits       BIGINT,
        ebitda             BIGINT,
        totalCash          BIGINT,
        totalDebt          BIGINT,
        currentRatio       REAL,
        bookValue          REAL,
        operatingCashflow  BIGINT,
        freeCashflow       BIGINT,
        sharesOutstanding  BIGINT,
        currency           TEXT,
        financialCurrency  TEXT,
        kpis_updated_at    DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS transactions (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        portfolio_id INTEGER,
        security_id  INTEGER,
        date         TEXT,
        type         TEXT,
        quantity     REAL,
        price        REAL,
        fees         REAL DEFAULT 0,
        FOREIGN KEY (portfolio_id) REFERENCES portfolios(id),
        FOREIGN KEY (security_id)  REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS recurring_transactions (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        portfolio_id INTEGER,
        security_id  INTEGER,
        budget       REAL,
        fees         REAL,
        start_date   TEXT,
        end_date     TEXT,
        frequency    TEXT,
        FOREIGN KEY (portfolio_id) REFERENCES portfolios(id),
        FOREIGN KEY (security_id)  REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS prices (
        security_id       INTEGER,
        date              TEXT NOT NULL,
        open              REAL,
        high              REAL,
        low               REAL,
        close             REAL,
        adj_close         REAL,
        volume            REAL,
        prices_updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (security_id, date),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS holdings_timeseries (
        date         TEXT    NOT NULL,
        portfolio_id INTEGER NOT NULL,
        security_id  INTEGER NOT NULL,
        quantity     REAL    NOT NULL,
        market_value REAL    NOT NULL,
        cost_basis   REAL,
        PRIMARY KEY (date, portfolio_id, security_id),
        FOREIGN KEY (portfolio_id) REFERENCES portfolios(id),
        FOREIGN KEY (security_id)  REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS security_risk_timeseries (
        date          TEXT    NOT NULL,
        security_id   INTEGER NOT NULL,
        risk_score    REAL    NOT NULL,
        market_value  REAL    NOT NULL,
        weighted_risk REAL    NOT NULL,
        PRIMARY KEY (date, security_id)
    )""",

    """CREATE TABLE IF NOT EXISTS dividends (
        security_id          INTEGER,
        date                 TEXT NOT NULL,
        dividend             REAL,
        dividends_updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (security_id, date),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS financials (
        security_id     INTEGER,
        statement       TEXT NOT NULL,
        period          TEXT,
        as_of_date      TEXT NOT NULL,
        payload         TEXT,
        kpis_updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (security_id, statement, as_of_date),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS valuations (
        id                    INTEGER PRIMARY KEY AUTOINCREMENT,
        security_id           INTEGER,
        intrinsic_per_share   REAL,
        total_pv              REAL,
        terminal_value        REAL,
        market_price          REAL,
        margin_of_safety      REAL,
        rating                TEXT,
        assumptions           TEXT,
        valuation_computed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (security_id),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS alerts (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        security_id      INTEGER NOT NULL,
        alert_type       TEXT    NOT NULL,
        params           TEXT,
        active           INTEGER DEFAULT 1,
        snooze_until     TEXT,
        cooldown_seconds INTEGER DEFAULT 3600,
        notify_mode      TEXT    DEFAULT 'immediate',
        last_evaluated   TEXT,
        last_triggered   TEXT,
        note             TEXT,
        auto_managed     INTEGER DEFAULT 0,
        state            TEXT
    )""",

    """CREATE TABLE IF NOT EXISTS alerts_log (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        alert_id     INTEGER NOT NULL,
        triggered_at TEXT    NOT NULL,
        payload      TEXT,
        FOREIGN KEY (alert_id) REFERENCES alerts(id)
    )""",

    """CREATE TABLE IF NOT EXISTS news (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        security_id  INTEGER NOT NULL,
        uid          TEXT    NOT NULL,
        title        TEXT    NOT NULL,
        publisher    TEXT,
        url          TEXT,
        published_at TEXT    NOT NULL,
        sentiment    REAL,
        fetched_at   TEXT    NOT NULL,
        summary      TEXT,
        UNIQUE (security_id, uid),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    "CREATE INDEX IF NOT EXISTS idx_news_published ON news (published_at)",

    """CREATE TABLE IF NOT EXISTS news_fetch_log (
        security_id INTEGER PRIMARY KEY,
        fetched_at  TEXT    NOT NULL,
        items       INTEGER DEFAULT 0,
        query       TEXT,
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    """CREATE TABLE IF NOT EXISTS market_news (
        uid          TEXT    PRIMARY KEY,
        title        TEXT    NOT NULL,
        publisher    TEXT,
        url          TEXT,
        published_at TEXT    NOT NULL,
        sentiment    REAL,
        feed         TEXT,
        fetched_at   TEXT    NOT NULL,
        summary      TEXT
    )""",

    "CREATE INDEX IF NOT EXISTS idx_market_news_published ON market_news (published_at)",

    # Confirmed price listing per security (see db_utils/sources.py). No row =
    # Yahoo with the security's own yahoo_ticker and Yahoo's reported currency.
    """CREATE TABLE IF NOT EXISTS security_sources (
        security_id     INTEGER PRIMARY KEY,
        provider        TEXT NOT NULL DEFAULT 'yahoo',
        provider_symbol TEXT,
        quote_currency  TEXT,
        confirmed_at    DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",

    # People whose money is tracked (you, partner, children). Every portfolio
    # belongs to one; the UI shows one person (or the household) at a time,
    # and tax settings are per person.
    """CREATE TABLE IF NOT EXISTS people (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        name          TEXT UNIQUE NOT NULL,
        tax_allowance REAL,
        joint_with    INTEGER,
        sort_order    INTEGER DEFAULT 0
    )""",

    # Saved import settings per source/broker: column mapping, target
    # portfolio, per-ISIN routing, options (see middleware/imports.py).
    """CREATE TABLE IF NOT EXISTS import_profiles (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        name       TEXT UNIQUE NOT NULL,
        kind       TEXT NOT NULL,
        config     TEXT,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )""",

    # Names a broker uses for a security (Scalable pastes have no ISIN),
    # learned when an import is confirmed.
    """CREATE TABLE IF NOT EXISTS import_aliases (
        source      TEXT NOT NULL,
        alias       TEXT NOT NULL,
        security_id INTEGER NOT NULL,
        PRIMARY KEY (source, alias),
        FOREIGN KEY (security_id) REFERENCES securities(id)
    )""",
]


def _pg(sql):
    """Convert SQLite-specific syntax to PostgreSQL."""
    sql = sql.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "SERIAL PRIMARY KEY")
    sql = sql.replace("INSERT OR IGNORE INTO", "INSERT INTO")
    sql = sql.replace("VALUES (1, 'Default')", "VALUES (1, 'Default') ON CONFLICT DO NOTHING")
    sql = sql.replace("DATETIME DEFAULT CURRENT_TIMESTAMP", "TIMESTAMPTZ DEFAULT NOW()")
    sql = sql.replace("DATETIME", "TIMESTAMPTZ")
    return sql


def _lowercase_quoted_columns(engine):
    """Rename case-sensitive columns (e.g. "longName") to their lowercase form.

    The DDL declares columns unquoted, so Postgres creates them lowercase and the
    queries reference them unquoted. Databases whose columns were once renamed to
    quoted camelCase would otherwise fail every query touching them.
    """
    from sqlalchemy import text
    with engine.begin() as conn:
        rows = conn.execute(text("""
            SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema = current_schema() AND column_name <> lower(column_name)
        """)).fetchall()
        existing = {(t, c) for t, c in conn.execute(text(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema = current_schema()")).fetchall()}
        renamed = 0
        for table, col in rows:
            if (table, col.lower()) in existing:
                logging.warning(f'Not renaming {table}."{col}": a column "{col.lower()}" already exists')
                continue
            conn.execute(text(f'ALTER TABLE "{table}" RENAME COLUMN "{col}" TO "{col.lower()}"'))
            renamed += 1
    if renamed:
        logging.info(f"Renamed {renamed} case-sensitive columns to lowercase")


def init_db():
    from db_utils import get_engine
    engine = get_engine()
    wait_for_db(engine)

    is_postgres = "postgresql" in str(engine.url) or "postgres" in str(engine.url)
    dialect = "PostgreSQL" if is_postgres else "SQLite"

    from sqlalchemy import text
    ok = 0
    skipped = 0
    with engine.begin() as conn:
        for stmt in DDL_STATEMENTS:
            sql = _pg(stmt) if is_postgres else stmt
            try:
                conn.execute(text(sql))
                ok += 1
            except Exception as exc:
                logging.warning(f"DDL skipped: {exc}")
                skipped += 1

    if is_postgres:
        # The 'Default' portfolio is seeded with an explicit id=1, which
        # doesn't advance Postgres' SERIAL sequence — without this, the next
        # plain INSERT (no explicit id) collides with id=1.
        with engine.begin() as conn:
            conn.execute(text(
                "SELECT setval(pg_get_serial_sequence('portfolios', 'id'), "
                "COALESCE((SELECT MAX(id) FROM portfolios), 1))"
            ))

        _lowercase_quoted_columns(engine)

        # Migration: operatingCashflow/freeCashflow were originally declared
        # INTEGER (max ~2.1B), too small for large-cap cashflow figures.
        # CREATE TABLE IF NOT EXISTS above won't widen an already-existing
        # column, so do it explicitly — safe/idempotent to rerun.
        for col in ("operatingCashflow", "freeCashflow"):
            try:
                with engine.begin() as conn:
                    # Unquoted: Postgres folds this to the actual (lowercase) column name.
                    conn.execute(text(
                        f"ALTER TABLE securities_cache ALTER COLUMN {col} TYPE BIGINT"
                    ))
            except Exception as exc:
                logging.warning(f"Column widen skipped for {col}: {exc}")

    # Migration: alerts.state holds per-alert edge-trigger state (last side,
    # armed flag, last fired bar) so alerts fire on transitions, not levels.
    with engine.begin() as conn:
        try:
            if is_postgres:
                conn.execute(text("ALTER TABLE alerts ADD COLUMN IF NOT EXISTS state TEXT"))
            else:
                cols = [r[1] for r in conn.execute(text("PRAGMA table_info(alerts)"))]
                if "state" not in cols:
                    conn.execute(text("ALTER TABLE alerts ADD COLUMN state TEXT"))
        except Exception as exc:
            logging.warning(f"alerts.state migration skipped: {exc}")

    # Migration: securities_cache.financialCurrency — the currency a company
    # reports in (TSM trades in USD but reports in TWD). Adds an empty column
    # only; the next KPI refresh fills it.
    try:
        with engine.begin() as conn:
            if is_postgres:
                conn.execute(text("ALTER TABLE securities_cache ADD COLUMN IF NOT EXISTS financialCurrency TEXT"))
            else:
                cols = [r[1].lower() for r in conn.execute(text("PRAGMA table_info(securities_cache)"))]
                if "financialcurrency" not in cols:
                    conn.execute(text("ALTER TABLE securities_cache ADD COLUMN financialCurrency TEXT"))
    except Exception as exc:
        logging.warning(f"securities_cache.financialCurrency migration skipped: {exc}")

    # Migration: upcoming dividend dates and the last dividend per share, for
    # dividend alerts and the digest calendar. Adds empty columns only; the
    # next fundamentals refresh fills them from the same Yahoo response.
    for col, typ in (("exDividendDate", "TEXT"), ("dividendDate", "TEXT"), ("lastDividendValue", "REAL")):
        try:
            with engine.begin() as conn:
                if is_postgres:
                    conn.execute(text(f"ALTER TABLE securities_cache ADD COLUMN IF NOT EXISTS {col} {typ}"))
                else:
                    cols = [r[1].lower() for r in conn.execute(text("PRAGMA table_info(securities_cache)"))]
                    if col.lower() not in cols:
                        conn.execute(text(f"ALTER TABLE securities_cache ADD COLUMN {col} {typ}"))
        except Exception as exc:
            logging.warning(f"securities_cache.{col} migration skipped: {exc}")

    # Migration: news abstracts (headline + abstract sentiment). Adds empty columns only.
    for table in ("news", "market_news"):
        try:
            with engine.begin() as conn:
                if is_postgres:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS summary TEXT"))
                else:
                    cols = [r[1] for r in conn.execute(text(f"PRAGMA table_info({table})"))]
                    if "summary" not in cols:
                        conn.execute(text(f"ALTER TABLE {table} ADD COLUMN summary TEXT"))
        except Exception as exc:
            logging.warning(f"{table}.summary migration skipped: {exc}")

    # Migration: dividendYield used to be stored in percent. Where rate/price
    # shows a row is still in percent, convert it to a fraction (idempotent).
    # London & co. quote prices in the minor unit (GBp = pence) but the
    # dividend rate in the major one — without scaling the price, a correct
    # fraction looked like percent and was divided by 100 on every deploy.
    # ETFs have no dividendRate; a yield above 100% can only be percent.
    try:
        with engine.begin() as conn:
            res = conn.execute(text("""
                UPDATE securities_cache SET dividendYield = dividendYield / 100.0
                WHERE dividendYield > 0 AND (
                    (dividendRate > 0 AND regularMarketPrice > 0
                     AND ABS(dividendYield - 100.0 * dividendRate * (CASE WHEN currency IN ('GBp', 'GBX', 'ZAc', 'ILA') THEN 100.0 ELSE 1.0 END) / regularMarketPrice)
                       < ABS(dividendYield - dividendRate * (CASE WHEN currency IN ('GBp', 'GBX', 'ZAc', 'ILA') THEN 100.0 ELSE 1.0 END) / regularMarketPrice))
                    OR ((dividendRate IS NULL OR dividendRate = 0) AND dividendYield > 1)
                )
            """))
            if res.rowcount:
                logging.info(f"Converted {res.rowcount} dividend yields from percent to fractions")
    except Exception as exc:
        logging.warning(f"dividendYield migration skipped: {exc}")

    # Migration: REAL is a 4-byte float on Postgres (~7 significant digits) —
    # 123.456789 shares would be stored as 123.4568. Widen the money/quantity
    # columns to DOUBLE PRECISION. Lossless: existing values keep exactly what
    # they hold; only new values stop losing precision. SQLite's REAL is
    # already 8 bytes, so nothing to do there.
    if is_postgres:
        for table, cols in (("transactions", ("quantity", "price", "fees")),
                            ("recurring_transactions", ("budget", "fees")),
                            ("holdings_timeseries", ("quantity", "market_value", "cost_basis")),
                            ("fx_rates", ("rate",))):
            for col in cols:
                try:
                    with engine.begin() as conn:
                        typ = conn.execute(text(
                            "SELECT data_type FROM information_schema.columns "
                            "WHERE table_schema = current_schema() AND table_name=:t AND column_name=:c"),
                            {"t": table, "c": col}).scalar()
                        if typ == "real":
                            conn.execute(text(f"ALTER TABLE {table} ALTER COLUMN {col} TYPE DOUBLE PRECISION"))
                            logging.info(f"Widened {table}.{col} to DOUBLE PRECISION")
                except Exception as exc:
                    logging.warning(f"Widening {table}.{col} skipped: {exc}")

    # Migration: transactions.external_ref — where a row came from when it
    # wasn't typed in by hand: "plan:<id>:<date>" for savings-plan bookings,
    # a broker's reference for imports. Keeps both idempotent.
    # recurring_transactions.active — pause a savings plan without ending it.
    for table, col, typ in (("transactions", "external_ref", "TEXT"),
                            ("recurring_transactions", "active", "INTEGER DEFAULT 1"),
                            ("recurring_transactions", "note", "TEXT")):
        try:
            with engine.begin() as conn:
                if is_postgres:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {typ}"))
                else:
                    cols = [r[1].lower() for r in conn.execute(text(f"PRAGMA table_info({table})"))]
                    if col not in cols:
                        conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {col} {typ}"))
        except Exception as exc:
            logging.warning(f"{table}.{col} migration skipped: {exc}")
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_transactions_external_ref ON transactions (external_ref)"))
    except Exception as exc:
        logging.warning(f"external_ref index skipped: {exc}")

    # Migration: portfolios.person_id. Existing portfolios go to a default
    # person ("Me") — the user creates the others and reassigns in the UI.
    try:
        with engine.begin() as conn:
            if is_postgres:
                conn.execute(text("ALTER TABLE portfolios ADD COLUMN IF NOT EXISTS person_id INTEGER"))
            else:
                cols = [r[1].lower() for r in conn.execute(text("PRAGMA table_info(portfolios)"))]
                if "person_id" not in cols:
                    conn.execute(text("ALTER TABLE portfolios ADD COLUMN person_id INTEGER"))
            if not conn.execute(text("SELECT 1 FROM people LIMIT 1")).first():
                conn.execute(text("INSERT INTO people (name, sort_order) VALUES ('Me', 0)"))
            first = conn.execute(text("SELECT MIN(id) FROM people")).scalar()
            conn.execute(text("UPDATE portfolios SET person_id=:p WHERE person_id IS NULL"), {"p": first})
    except Exception as exc:
        logging.warning(f"people / portfolios.person_id migration skipped: {exc}")

    # Migration: an ISIN identifies one security. Partial index, so securities
    # without an ISIN (crypto, older rows) stay allowed. If existing rows share
    # an ISIN the index is skipped and the duplicates are logged — fixing them
    # is a data decision, not something to do silently at startup.
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_securities_isin ON securities (isin) "
                "WHERE isin IS NOT NULL AND isin <> ''"
            ))
    except Exception as exc:
        try:
            with engine.connect() as conn:
                dups = conn.execute(text(
                    "SELECT isin, COUNT(*) FROM securities WHERE isin IS NOT NULL AND isin <> '' "
                    "GROUP BY isin HAVING COUNT(*) > 1"
                )).fetchall()
            logging.warning(f"Unique ISIN index skipped — duplicate ISINs: {[d[0] for d in dups]} ({exc})")
        except Exception:
            logging.warning(f"Unique ISIN index skipped: {exc}")

    # Migration (SQLite only): older fetches stored numpy int64 volumes as raw
    # 8-byte blobs, which crash JSON encoding in the price endpoints.
    if not is_postgres:
        try:
            with engine.begin() as conn:
                rows = conn.execute(text(
                    "SELECT security_id, date, volume FROM prices WHERE typeof(volume)='blob'"
                )).fetchall()
                for sid, d, blob in rows:
                    conn.execute(
                        text("UPDATE prices SET volume=:v WHERE security_id=:s AND date=:d"),
                        {"v": float(int.from_bytes(bytes(blob), "little", signed=True)), "s": sid, "d": d},
                    )
                if rows:
                    logging.info(f"Repaired {len(rows)} blob-typed price volumes")
        except Exception as exc:
            logging.warning(f"prices.volume repair skipped: {exc}")

    logging.info(f"Schema initialised on {dialect}: {ok} statements OK, {skipped} skipped.")


if __name__ == "__main__":
    init_db()
