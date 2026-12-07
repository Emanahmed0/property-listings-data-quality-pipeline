"""Run the analytical queries in sql/analytics.sql and save each result as a CSV in outputs/."""
import re
import sqlite3
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "warehouse.db"
SQL_PATH = ROOT / "sql" / "analytics.sql"
OUT_DIR = ROOT / "outputs"


def load_queries() -> dict:
    parts = re.split(r"^-- name: (\w+)\s*$", SQL_PATH.read_text(), flags=re.MULTILINE)
    return {parts[i]: parts[i + 1].strip() for i in range(1, len(parts), 2)}


if __name__ == "__main__":
    OUT_DIR.mkdir(exist_ok=True)
    con = sqlite3.connect(DB_PATH)
    for name, sql in load_queries().items():
        df = pd.read_sql_query(sql, con)
        df.to_csv(OUT_DIR / f"{name}.csv", index=False)
        print(f"\n== {name} ({len(df)} rows) ==")
        print(df.head(12).to_string(index=False))
    con.close()
