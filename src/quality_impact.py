"""How much does data quality change what a price-prediction model appears to achieve?

Same model, same features, three ways of preparing and evaluating the data:

  A  all listings, random train/test split
       duplicate copies of one property can land in both train and test (leakage)
  B  all listings, duplicate-aware split
       copies of one property always stay together on one side of the split
  C  analysis-ready listings only (one copy per property, statistical outliers removed), random split
       NOTE: C also changes WHICH listings are tested, so it is not a like-for-like comparison with A/B

The like-for-like comparison is A versus B: identical rows, only the split differs.
Metrics are on held-out listings: R-squared of log price, the median absolute percentage error, and the share of
predictions within 5% of the true price (the metric most sensitive to memorised duplicates).
Each scenario is repeated over many random splits and reported as mean +/- standard deviation.
"""
import json
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import r2_score
from sklearn.model_selection import GroupShuffleSplit, ShuffleSplit

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "warehouse.db"
OUT_DIR = ROOT / "outputs"
N_SPLITS = 30
TEST_SIZE = 0.2
TOP_AREAS = 30


def load_frame(db_path: Path = DB_PATH) -> pd.DataFrame:
    con = sqlite3.connect(db_path)
    df = pd.read_sql_query(
        "SELECT f.listing_id, f.area_sqft, f.bedrooms, f.bathrooms, f.price_pkr, f.is_canonical, "
        "f.duplicate_group_id, f.flag_ppsf_outlier, f.flag_area_outlier, "
        "l.city, l.area_name, t.property_type "
        "FROM fact_listing f JOIN dim_location l USING(location_key) JOIN dim_property_type t USING(type_key)", con)
    con.close()
    return df


def make_features(df: pd.DataFrame):
    top = df["area_name"].value_counts().head(TOP_AREAS).index
    X = pd.DataFrame({
        "log_area": np.log(df["area_sqft"]),
        "bedrooms": df["bedrooms"].fillna(df["bedrooms"].median()),
        "bathrooms": df["bathrooms"].fillna(df["bathrooms"].median()),
        "bedrooms_missing": df["bedrooms"].isna().astype(int),
    })
    X = pd.concat([X,
                   pd.get_dummies(df["city"], prefix="city"),
                   pd.get_dummies(df["property_type"], prefix="type"),
                   pd.get_dummies(df["area_name"].where(df["area_name"].isin(top), "Other"), prefix="area")],
                  axis=1).astype(float)
    y = np.log(df["price_pkr"])
    return X, y


def evaluate(X, y, price, splitter, groups=None, seed=0):
    r2s, mdapes, within5 = [], [], []
    for tr, te in splitter.split(X, y, groups):
        model = RandomForestRegressor(n_estimators=150, min_samples_leaf=2, random_state=seed, n_jobs=-1)
        model.fit(X.iloc[tr], y.iloc[tr])
        pred = model.predict(X.iloc[te])
        r2s.append(r2_score(y.iloc[te], pred))
        ape = np.abs(np.exp(pred) - price.iloc[te]) / price.iloc[te]
        mdapes.append(float(np.median(ape)))
        within5.append(float((ape <= 0.05).mean()))
    return np.array(r2s), np.array(mdapes), np.array(within5)


def run() -> pd.DataFrame:
    df = load_frame()
    # copies of the same property share a group; unique listings form their own group
    df["group"] = df["duplicate_group_id"].fillna(-df["listing_id"]).astype(int)

    scenarios = []
    X, y = make_features(df)
    price = df["price_pkr"]

    r2, md, w5 = evaluate(X, y, price, ShuffleSplit(N_SPLITS, test_size=TEST_SIZE, random_state=1))
    scenarios.append(("A: all listings, random split", len(df), r2, md, w5))

    r2, md, w5 = evaluate(X, y, price, GroupShuffleSplit(N_SPLITS, test_size=TEST_SIZE, random_state=1),
                          groups=df["group"])
    scenarios.append(("B: all listings, duplicate-aware split", len(df), r2, md, w5))

    keep = (df["is_canonical"] == 1) & (df["flag_ppsf_outlier"] == 0) & (df["flag_area_outlier"] == 0)
    dfc = df[keep].reset_index(drop=True)
    Xc, yc = make_features(dfc)
    r2, md, w5 = evaluate(Xc, yc, dfc["price_pkr"], ShuffleSplit(N_SPLITS, test_size=TEST_SIZE, random_state=1))
    scenarios.append(("C: unique, outlier-free listings, random split", len(dfc), r2, md, w5))

    rows = [{"scenario": n, "listings_used": k,
             "r2_mean": round(r2.mean(), 3), "r2_std": round(r2.std(), 3),
             "median_abs_pct_error_mean": round(100 * md.mean(), 1), "median_abs_pct_error_std": round(100 * md.std(), 1),
             "within_5pct_mean": round(100 * w5.mean(), 1), "within_5pct_std": round(100 * w5.std(), 1)}
            for n, k, r2, md, w5 in scenarios]
    out = pd.DataFrame(rows)
    OUT_DIR.mkdir(exist_ok=True)
    out.to_csv(OUT_DIR / "quality_impact.csv", index=False)

    # paired comparison A vs B uses identical rows, so report the gap directly
    a, b = scenarios[0], scenarios[1]
    summary = {"splits_per_scenario": N_SPLITS, "test_size": TEST_SIZE,
               "r2_gap_A_minus_B": round(float(a[2].mean() - b[2].mean()), 3),
               "error_gap_B_minus_A_pct_points": round(float(100 * (b[3].mean() - a[3].mean())), 1),
               "within_5pct_gap_A_minus_B_pct_points": round(float(100 * (a[4].mean() - b[4].mean())), 1)}
    (OUT_DIR / "quality_impact_summary.json").write_text(json.dumps(summary, indent=2))
    return out, summary


if __name__ == "__main__":
    table, summary = run()
    print(table.to_string(index=False))
    print("\n", json.dumps(summary, indent=2))
