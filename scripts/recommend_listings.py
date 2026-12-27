#!/usr/bin/env python3
"""
Recommend the best Yahoo listing for a list of securities — read-only, writes
nothing to the database.

    # from a CSV with an "isin" column (optional: "symbol", "name")
    python scripts/recommend_listings.py --csv my_isins.csv --out recommendations.csv

    # every security already in the Vestis DB (uses stored ISINs where present)
    python scripts/recommend_listings.py --from-db --held-only

Prints one line per security (current symbol → recommended symbol, with the
reasons and warnings) and optionally writes all candidates to --out.
"""
import argparse
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import pandas as pd  # noqa: E402

import listing_resolver as lr  # noqa: E402


def _rows_from_csv(path):
    df = pd.read_csv(path, sep=None, engine="python", dtype=str)
    df.columns = [c.strip().lower() for c in df.columns]
    if "isin" not in df.columns and "symbol" not in df.columns:
        sys.exit("CSV needs an 'isin' and/or 'symbol' column")
    return [{"isin": r.get("isin"), "symbol": r.get("symbol"), "name": r.get("name")}
            for r in df.fillna("").to_dict(orient="records")]


def _rows_from_db(held_only):
    import db_utils as db
    df = db.list_data_sources()
    held = {sid for (_, sid), q in db.get_net_quantities().items() if q > 1e-9}
    rows = []
    for r in df.to_dict(orient="records"):
        if held_only and int(r["security_id"]) not in held:
            continue
        rows.append({"isin": r.get("isin") if isinstance(r.get("isin"), str) else "",
                     "symbol": r.get("provider_symbol") or r["symbol"],
                     "name": r.get("name") if isinstance(r.get("name"), str) else ""})
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--csv", help="CSV with isin[,symbol,name] columns")
    src.add_argument("--from-db", action="store_true", help="all securities in the Vestis DB")
    ap.add_argument("--held-only", action="store_true", help="with --from-db: only currently held")
    ap.add_argument("--out", help="write every candidate with its score to this CSV")
    args = ap.parse_args()

    logging.basicConfig(level=logging.ERROR)
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)

    rows = _rows_from_csv(args.csv) if args.csv else _rows_from_db(args.held_only)
    for r in rows:
        r["isin"] = lr.normalize_isin(r.get("isin")) or None
        if r["isin"] and not lr.isin_is_valid(r["isin"]):
            print(f"!! {r['isin']}: not a valid ISIN — skipped ISIN lookup", file=sys.stderr)
            r["isin"] = None

    figi = lr.openfigi_lookup([r["isin"] for r in rows if r["isin"]])
    out = []
    for i, r in enumerate(rows, 1):
        res = lr.recommend(isin=r["isin"], current_symbol=r.get("symbol") or None,
                           ref_name=r.get("name") or None,
                           figi_rows=figi.get(r["isin"], []) if r["isin"] else None)
        best = next((c for c in res["candidates"] if c["symbol"] == res["recommended"]), None)
        cur = r.get("symbol") or "—"
        verdict = ("keep" if res["recommended"] == r.get("symbol")
                   else "NO DATA" if not best else "switch")
        print(f"[{i}/{len(rows)}] {r['isin'] or '(no ISIN)':<12} {cur:<10} → {res['recommended'] or '—':<10} "
              f"{verdict:<7} {res['reference_name'] or r.get('name') or ''}")
        if best:
            print(f"      {best.get('currency')} · score {best['score']} · " + "; ".join(best["reasons"]))
            if res.get("alternative"):
                print(f"      (more liquid alternative: {res['alternative']} — not worth replacing the price history)")
            for w in best["warnings"]:
                print(f"      ⚠ {w}")
        for c in res["candidates"]:
            out.append({"isin": r["isin"], "current_symbol": r.get("symbol"), "candidate": c["symbol"],
                        "recommended": c["symbol"] == res["recommended"], "score": c.get("score"),
                        "currency": c.get("currency"), "exchange": c.get("exchange_name") or c.get("exchange"),
                        "last_date": c.get("last_date"), "last_close_eur": c.get("last_close_eur"),
                        "turnover_eur": c.get("turnover_eur"), "name": c.get("name") or c.get("figi_name"),
                        "isin_confirmed": c.get("isin_confirmed"),
                        "reasons": "; ".join(c.get("reasons", [])), "warnings": "; ".join(c.get("warnings", []))})
    if args.out:
        pd.DataFrame(out).to_csv(args.out, index=False)
        print(f"\nAll candidates written to {args.out}")


if __name__ == "__main__":
    main()
