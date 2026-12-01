"""Quality-controlled ETL pipeline for scraped property listings.

Stages
  extract    read the scraped CSV as text so nothing is silently converted
  transform  parse mixed units, validate (hard rules reject, soft rules flag), clean
  load       incremental, idempotent upsert into a star-schema warehouse, with price history
  enrich     warehouse-wide duplicate detection (entity resolution) and statistical outlier flags
  reconcile  assert that every raw row is accounted for

Design choice: hard problems (cannot trust the row at all) go to a quarantine table;
soft problems (row is usable but suspicious) are kept and flagged, so analysts can decide.
"""
import argparse
import hashlib
import json
import re
import sqlite3
import time
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RAW = ROOT / "data" / "zameen_data_all_cities.csv"
DEFAULT_DB = ROOT / "data" / "warehouse.db"
REPORT_PATH = ROOT / "outputs" / "quality_report.json"
SCHEMA_PATH = ROOT / "sql" / "schema.sql"

REQUIRED_COLUMNS = ["url", "listing_id", "title", "type", "bath", "area", "purpose",
                    "bedroom", "added", "location", "price", "description", "city_scraped"]

# ---- unit conversions (documented assumptions) -------------------------------------------
MARLA_SQFT = 272.25                      # 1 marla = 272.25 sq ft (the standard used in Punjab / Islamabad)
AREA_TO_SQFT = {"marla": MARLA_SQFT, "kanal": 20 * MARLA_SQFT, "sqyd": 9.0,
                "sqft": 1.0, "sqm": 10.7639}
AREA_ALIASES = {"marla": "marla", "marlas": "marla", "kanal": "kanal", "kanals": "kanal",
                "sqyd": "sqyd", "sqyds": "sqyd", "sqyard": "sqyd", "sqyards": "sqyd",
                "squareyard": "sqyd", "squareyards": "sqyd", "yd": "sqyd",
                "sqft": "sqft", "squarefeet": "sqft", "squarefoot": "sqft",
                "sqm": "sqm", "squaremeter": "sqm", "squaremeters": "sqm"}
PRICE_MULTIPLIER = {"": 1.0, "thousand": 1e3, "k": 1e3, "lakh": 1e5, "lac": 1e5,
                    "crore": 1e7, "cr": 1e7, "arab": 1e9}
WARNING_FLAGS = ["flag_city_mismatch", "flag_price_description_mismatch", "flag_missing_bedrooms",
                 "flag_missing_bathrooms", "flag_baths_exceed_beds", "flag_ppsf_outlier",
                 "flag_area_outlier", "flag_possible_duplicate"]


# ======================================================================== parsing helpers
def parse_price(text):
    """'PKR 7.75 Crore' -> (7.75, 'crore', 77_500_000.0). Returns None if it cannot be parsed."""
    if pd.isna(text):
        return None
    m = re.match(r"^\s*(?:PKR|RS\.?)?\s*([\d,]+(?:\.\d+)?)\s*([A-Za-z]*)\s*$", str(text), re.I)
    if not m:
        return None
    unit = m.group(2).lower()
    if unit not in PRICE_MULTIPLIER:
        return None
    value = float(m.group(1).replace(",", ""))
    return value, unit, value * PRICE_MULTIPLIER[unit]


def parse_area(text):
    """'10 Marla' -> (10.0, 'marla', 2722.5). Returns None if it cannot be parsed."""
    if pd.isna(text):
        return None
    m = re.match(r"^\s*([\d,]+(?:\.\d+)?)\s*([A-Za-z\. ]+?)\s*$", str(text))
    if not m:
        return None
    unit = AREA_ALIASES.get(re.sub(r"[\.\s_]", "", m.group(2).lower()))
    if unit is None:
        return None
    value = float(m.group(1).replace(",", ""))
    return value, unit, value * AREA_TO_SQFT[unit]


def parse_count(text):
    """'3 Beds' -> 3, '5' -> 5, '-' or missing -> None."""
    if pd.isna(text):
        return None
    m = re.search(r"\d+", str(text))
    return int(m.group()) if m else None


def parse_age_hours(text):
    """'4 hours ago' -> 4.0, '2 days ago' -> 48.0, '30 minutes ago' -> 0.5. Relative to scrape time."""
    if pd.isna(text):
        return None
    t = str(text).strip().lower()
    if t in ("just now", "now"):
        return 0.0
    m = re.match(r"^(\d+)\s*(minute|hour|day|week)s?\s+ago$", t)
    if not m:
        return None
    return int(m.group(1)) * {"minute": 1 / 60, "hour": 1, "day": 24, "week": 168}[m.group(2)]


def split_location(text):
    """'DHA Defence, Lahore, Punjab' -> ('DHA Defence', 'Lahore', 'Punjab'); None if fewer than 3 parts."""
    if pd.isna(text):
        return None
    parts = [p.strip() for p in str(text).split(",") if p.strip()]
    if len(parts) < 3:
        return None
    return ", ".join(parts[:-2]), parts[-2], parts[-1]


_PRICE_RS = re.compile(r"(?:rs\.?|pkr)\s*([\d,]{6,})", re.I)
_PRICE_CR = re.compile(r"(\d+(?:\.\d+)?)\s*(crore|cr\b|lakh|lac)", re.I)


def description_price_conflict(description, price_pkr, tolerance=0.05):
    """True if the description quotes at least one price and none is within `tolerance` of the price field.

    Heuristic: a quoted figure can legitimately be a negotiation ('demand') price or a per-unit price,
    so this raises a flag for review, not a rejection.
    """
    if pd.isna(description):
        return False
    quoted = [float(m.group(1).replace(",", "")) for m in _PRICE_RS.finditer(description)]
    quoted += [float(m.group(1)) * (1e7 if m.group(2).lower().startswith("c") else 1e5)
               for m in _PRICE_CR.finditer(description)]
    if not quoted:
        return False
    return all(abs(q - price_pkr) / price_pkr > tolerance for q in quoted)


def find_pii(text):
    """Return the kinds of personal data found in free text (phone numbers, emails)."""
    if pd.isna(text):
        return []
    found = []
    if re.search(r"(?:\+?92|0092|\b0)\s*3\d{2}[\s\-]?\d{7}\b|\b03\d{2}[\s\-]?\d{7}\b", text):
        found.append("phone")
    if re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", text):
        found.append("email")
    return found


def robust_outliers(values: pd.Series, groups: pd.Series, min_group: int = 20, threshold: float = 3.5):
    """Flag values far from their group's median using the robust z-score (median / MAD).

    Groups smaller than `min_group` fall back to the statistics of the whole column.
    """
    out = pd.Series(False, index=values.index)

    def zscore(x, ref):
        med = ref.median()
        mad = (ref - med).abs().median()
        if mad == 0:
            return pd.Series(0.0, index=x.index)
        return 0.6745 * (x - med) / mad

    for _, idx in groups.groupby(groups).groups.items():
        sub = values.loc[idx]
        ref = sub if len(sub) >= min_group else values
        out.loc[idx] = zscore(sub, ref).abs() > threshold
    return out


# ============================================================================== extract
def extract(path: Path = DEFAULT_RAW) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=True, encoding_errors="replace")
    df.columns = [c.strip() for c in df.columns]
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Raw file is missing required columns: {missing}")
    return df[REQUIRED_COLUMNS]


# ========================================================================== transform
def transform(raw: pd.DataFrame):
    """Return (clean_df, rejected_df, stats)."""
    stats = {"raw_rows": len(raw)}
    df = raw.drop_duplicates().copy()
    stats["exact_duplicate_rows_removed"] = len(raw) - len(df)

    for col in ["url", "listing_id", "title", "type", "purpose", "location", "city_scraped"]:
        df[col] = df[col].str.strip()

    price = df["price"].map(parse_price)
    area = df["area"].map(parse_area)
    loc = df["location"].map(split_location)
    df["price_pkr"] = price.map(lambda t: t[2] if t else np.nan)
    df["area_value"] = area.map(lambda t: t[0] if t else np.nan)
    df["area_unit"] = area.map(lambda t: t[1] if t else None)
    df["area_sqft"] = area.map(lambda t: t[2] if t else np.nan)
    df["area_name"] = loc.map(lambda t: t[0] if t else None)
    df["city"] = loc.map(lambda t: t[1] if t else None)
    df["province"] = loc.map(lambda t: t[2] if t else None)
    df["bedrooms"] = df["bedroom"].map(parse_count).astype("Int64")
    df["bathrooms"] = df["bath"].map(parse_count).astype("Int64")
    df["listing_age_hours"] = df["added"].map(parse_age_hours)
    url_id = df["url"].str.extract(r"-(\d+)-\d+-\d+\.html", expand=False)

    # ---- hard validation: the first failing rule is the recorded reason
    id_ok = df["listing_id"].fillna("").str.fullmatch(r"\d+")
    rules = [
        ("missing_or_invalid_listing_id", ~id_ok),
        ("unsupported_purpose", df["purpose"].fillna("").str.lower() != "for sale"),
        ("unparseable_price", price.isna()),
        ("non_positive_price", ~(df["price_pkr"] > 0)),
        ("unparseable_area", area.isna()),
        ("non_positive_area", ~(df["area_sqft"] > 0)),
        ("invalid_location", loc.isna()),
        ("listing_id_url_mismatch", url_id.notna() & (url_id != df["listing_id"])),
    ]
    reason = pd.Series(None, index=df.index, dtype="object")
    for name, failed in rules:
        reason[reason.isna() & failed.fillna(False)] = name
    dup_id = df["listing_id"].duplicated(keep="first") & reason.isna()
    reason[dup_id] = "duplicate_listing_id"

    rejected = df[reason.notna()].copy()
    rejected["reason"] = reason[reason.notna()]
    clean = df[reason.isna()].copy()
    clean["listing_id"] = clean["listing_id"].astype(int)

    # ---- soft checks become flags
    clean["flag_city_inferred"] = clean["city_scraped"].isna().astype(int)
    clean["flag_city_mismatch"] = (clean["city_scraped"].notna() &
                                   (clean["city_scraped"].str.lower() != clean["city"].str.lower())).astype(int)
    clean["flag_missing_bedrooms"] = clean["bedrooms"].isna().astype(int)
    clean["flag_missing_bathrooms"] = clean["bathrooms"].isna().astype(int)
    clean["flag_baths_exceed_beds"] = ((clean["bathrooms"] - clean["bedrooms"]) > 2).fillna(False).astype(int)
    clean["flag_price_description_mismatch"] = [
        int(description_price_conflict(d, p)) for d, p in zip(clean["description"], clean["price_pkr"])]

    # ---- derived fields
    clean["price_per_sqft"] = clean["price_pkr"] / clean["area_sqft"]
    clean["description_length"] = clean["description"].fillna("").str.len()
    clean["description_hash"] = clean["description"].fillna("").map(
        lambda s: hashlib.sha1(s.encode("utf-8")).hexdigest()[:12])
    clean["fingerprint"] = (clean["city"] + "|" + clean["area_name"] + "|" + clean["type"].fillna("") + "|" +
                            clean["area_sqft"].round(0).astype(int).astype(str) + "|" +
                            clean["price_pkr"].round(0).astype(int).astype(str) + "|" +
                            clean["bedrooms"].astype("string").fillna("?") + "|" +
                            clean["bathrooms"].astype("string").fillna("?"))
    stats["pii_matches_in_free_text"] = int(sum(
        bool(find_pii(f"{t} {d}")) for t, d in zip(clean["title"], clean["description"])))

    stats["rejected_rows"] = len(rejected)
    stats["rejected_by_reason"] = rejected["reason"].value_counts().to_dict()
    stats["clean_rows"] = len(clean)
    return clean, rejected, stats


# ================================================================================ load
def connect(db_path: Path = DEFAULT_DB) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db_path)
    con.execute("PRAGMA foreign_keys = ON")
    con.executescript(SCHEMA_PATH.read_text())
    return con


_FACT_COLS = ["listing_id", "url", "title", "location_key", "type_key", "bedrooms", "bathrooms",
              "area_value", "area_unit", "area_sqft", "price_original", "price_pkr", "price_per_sqft",
              "listing_age_hours", "description_length", "description_hash", "fingerprint",
              "flag_city_inferred", "flag_city_mismatch", "flag_price_description_mismatch",
              "flag_missing_bedrooms", "flag_missing_bathrooms", "flag_baths_exceed_beds"]


def _py(v):
    """Convert pandas/numpy scalars to plain Python values for sqlite."""
    if v is None or v is pd.NA or (isinstance(v, float) and np.isnan(v)):
        return None
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.floating):
        return float(v)
    return v


def load_batch(con, clean, rejected, stats, batch_id, source_file):
    """Idempotent incremental load. Re-running the same batch changes nothing."""
    # dimensions
    for r in clean[["area_name", "city", "province"]].drop_duplicates().itertuples(index=False):
        con.execute("INSERT OR IGNORE INTO dim_location (area_name, city, province) VALUES (?,?,?)", tuple(r))
    for t in clean["type"].fillna("Unknown").unique():
        con.execute("INSERT OR IGNORE INTO dim_property_type (property_type) VALUES (?)", (t,))
    loc_key = {(a, c): k for k, a, c in con.execute("SELECT location_key, area_name, city FROM dim_location")}
    type_key = {t: k for k, t in con.execute("SELECT type_key, property_type FROM dim_property_type")}

    existing = dict(con.execute("SELECT listing_id, price_pkr FROM fact_listing").fetchall())
    insert_cols = _FACT_COLS + ["first_seen_batch", "last_seen_batch"]
    update_set = ", ".join(f"{c}=excluded.{c}" for c in _FACT_COLS[1:]) + ", last_seen_batch=excluded.last_seen_batch"
    sql = (f"INSERT INTO fact_listing ({', '.join(insert_cols)}) VALUES ({', '.join('?' * len(insert_cols))}) "
           f"ON CONFLICT(listing_id) DO UPDATE SET {update_set}")

    new = updated = price_changes = 0
    for r in clean.itertuples(index=False):
        row = r._asdict()
        row["location_key"] = loc_key[(row["area_name"], row["city"])]
        row["type_key"] = type_key[row["type"] if isinstance(row["type"], str) else "Unknown"]
        row["price_original"] = row["price"]
        params = [_py(row[c]) for c in _FACT_COLS] + [batch_id, batch_id]
        con.execute(sql, params)
        lid, price = row["listing_id"], float(row["price_pkr"])
        if lid in existing:
            updated += 1
            if abs(existing[lid] - price) > 0.5:
                price_changes += 1
        else:
            new += 1
        con.execute("INSERT OR REPLACE INTO price_history (listing_id, batch_id, price_pkr) VALUES (?,?,?)",
                    (lid, batch_id, price))

    # quarantine (replace this batch's rows so re-runs do not pile up)
    con.execute("DELETE FROM rejected_rows WHERE batch_id = ?", (batch_id,))
    for r in rejected.itertuples(index=False):
        d = r._asdict()
        raw_row = json.dumps({k: (None if pd.isna(v) else str(v)) for k, v in d.items()
                              if k in REQUIRED_COLUMNS and k != "description"}, ensure_ascii=False)
        con.execute("INSERT INTO rejected_rows VALUES (?,?,?,?)", (batch_id, d["listing_id"], d["reason"], raw_row))

    con.execute("INSERT OR REPLACE INTO load_batches VALUES (?,?,?,?,?,?,?,?,?)",
                (batch_id, str(source_file), datetime.now().isoformat(timespec="seconds"),
                 stats["raw_rows"], len(clean), len(rejected), new, updated, price_changes))
    con.commit()
    return {"new_listings": new, "updated_listings": updated, "price_changes": price_changes}


# ============================================================================== enrich
def enrich(con):
    """Warehouse-wide steps: duplicate groups (entity resolution) and statistical outlier flags."""
    df = pd.read_sql_query(
        "SELECT f.listing_id, f.fingerprint, f.price_per_sqft, f.area_sqft, f.flag_city_mismatch, "
        "f.flag_price_description_mismatch, f.flag_missing_bedrooms, f.flag_missing_bathrooms, "
        "f.flag_baths_exceed_beds, l.city, t.property_type "
        "FROM fact_listing f JOIN dim_location l USING(location_key) JOIN dim_property_type t USING(type_key)", con)
    if df.empty:
        return {}
    df = df.sort_values("listing_id").reset_index(drop=True)

    # entity resolution: listings with an identical fingerprint are copies of one property
    size = df.groupby("fingerprint")["listing_id"].transform("size")
    first = df.groupby("fingerprint")["listing_id"].transform("min")
    df["is_canonical"] = (df["listing_id"] == first).astype(int)
    group_ids = {fp: i + 1 for i, fp in enumerate(sorted(df.loc[size > 1, "fingerprint"].unique()))}
    df["duplicate_group_id"] = df["fingerprint"].map(group_ids)
    df["flag_possible_duplicate"] = ((size > 1) & (df["is_canonical"] == 0)).astype(int)

    # statistical outliers on the log scale, judged within city (price/sqft) and property type (area)
    df["flag_ppsf_outlier"] = robust_outliers(np.log(df["price_per_sqft"]), df["city"]).astype(int)
    df["flag_area_outlier"] = robust_outliers(np.log(df["area_sqft"]), df["property_type"]).astype(int)
    df["flag_count"] = df[WARNING_FLAGS].sum(axis=1)

    con.executemany(
        "UPDATE fact_listing SET duplicate_group_id=?, is_canonical=?, flag_possible_duplicate=?, "
        "flag_ppsf_outlier=?, flag_area_outlier=?, flag_count=? WHERE listing_id=?",
        [(_py(r.duplicate_group_id), int(r.is_canonical), int(r.flag_possible_duplicate),
          int(r.flag_ppsf_outlier), int(r.flag_area_outlier), int(r.flag_count), int(r.listing_id))
         for r in df.itertuples()])
    con.commit()
    return {"duplicate_groups": len(group_ids), "non_canonical_copies": int(df["flag_possible_duplicate"].sum())}


# ================================================================================= run
def run(raw_path: Path = DEFAULT_RAW, db_path: Path = DEFAULT_DB, batch_id: str = None) -> dict:
    t0 = time.perf_counter()
    batch_id = batch_id or f"batch_{date.today().isoformat()}"
    raw = extract(raw_path)
    clean, rejected, stats = transform(raw)
    con = connect(db_path)
    stats["batch_id"] = batch_id
    stats.update(load_batch(con, clean, rejected, stats, batch_id, Path(raw_path).name))
    stats.update(enrich(con))

    flag_cols = [c for c in WARNING_FLAGS + ["flag_city_inferred"]]
    stats["flag_counts_in_warehouse"] = {
        c.replace("flag_", ""): con.execute(f"SELECT SUM({c}) FROM fact_listing").fetchone()[0] or 0
        for c in flag_cols}
    stats["warehouse_table_rows"] = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                                     for t in ["dim_location", "dim_property_type", "fact_listing",
                                               "price_history", "rejected_rows", "load_batches"]}
    con.close()

    accounted = stats["clean_rows"] + stats["rejected_rows"] + stats["exact_duplicate_rows_removed"]
    stats["reconciliation_ok"] = accounted == stats["raw_rows"]
    assert stats["reconciliation_ok"], "Row counts do not reconcile"
    stats["runtime_seconds"] = round(time.perf_counter() - t0, 2)
    REPORT_PATH.parent.mkdir(exist_ok=True)
    REPORT_PATH.write_text(json.dumps(stats, indent=2, default=int))
    return stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Load a scraped listings CSV into the warehouse")
    ap.add_argument("--raw", default=str(DEFAULT_RAW), help="path to the scraped CSV")
    ap.add_argument("--db", default=str(DEFAULT_DB), help="path to the SQLite warehouse")
    ap.add_argument("--batch-id", default=None, help="label for this scrape (default: batch_<today>)")
    a = ap.parse_args()
    print(json.dumps(run(Path(a.raw), Path(a.db), a.batch_id), indent=2, default=int))
