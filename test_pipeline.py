"""Run: python -m unittest discover tests -v   (tests use hand-made rows, no scraped data needed)"""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import pipeline as pl  # noqa: E402


def raw_row(**o):
    base = dict(url="https://example.com/Property/x_y-1001-1-1.html", listing_id="1001",
                title="Nice House", type="House", bath="3", area="10 Marla", purpose="For Sale",
                bedroom="4", added="4 hours ago", location="DHA Defence, Lahore, Punjab",
                price="PKR 3.5 Crore", description="A fine house.", city_scraped="Lahore")
    base.update(o)
    return base


def frame(*rows):
    return pd.DataFrame(list(rows), columns=pl.REQUIRED_COLUMNS)


def reasons(*rows):
    _, rej, _ = pl.transform(frame(*rows))
    return list(rej["reason"])


class ParsingTests(unittest.TestCase):
    def test_price_units(self):
        self.assertEqual(pl.parse_price("PKR 7.75 Crore")[2], 77_500_000)
        self.assertEqual(pl.parse_price("PKR 85 Lakh")[2], 8_500_000)
        self.assertEqual(pl.parse_price("PKR 1.2 Arab")[2], 1_200_000_000)
        self.assertEqual(pl.parse_price("PKR 12,500,000")[2], 12_500_000)
        self.assertEqual(pl.parse_price("Rs. 4 Crore")[2], 40_000_000)

    def test_price_unparseable(self):
        for bad in ["Call for price", "PKR 5 Zillion", "", None, np.nan]:
            self.assertIsNone(pl.parse_price(bad), bad)

    def test_area_conversions(self):
        self.assertAlmostEqual(pl.parse_area("10 Marla")[2], 2722.5)
        self.assertAlmostEqual(pl.parse_area("1 Kanal")[2], 5445.0)
        self.assertAlmostEqual(pl.parse_area("120 Sq. Yd.")[2], 1080.0)
        self.assertAlmostEqual(pl.parse_area("1,200 Sq Ft")[2], 1200.0)

    def test_area_unparseable(self):
        for bad in ["big", "10 Furlongs", None]:
            self.assertIsNone(pl.parse_area(bad), bad)

    def test_counts(self):
        self.assertEqual(pl.parse_count("3 Beds"), 3)
        self.assertEqual(pl.parse_count("5"), 5)
        self.assertIsNone(pl.parse_count("-"))
        self.assertIsNone(pl.parse_count(np.nan))

    def test_relative_age(self):
        self.assertEqual(pl.parse_age_hours("4 hours ago"), 4)
        self.assertEqual(pl.parse_age_hours("1 hour ago"), 1)
        self.assertEqual(pl.parse_age_hours("2 days ago"), 48)
        self.assertEqual(pl.parse_age_hours("1 day ago"), 24)
        self.assertAlmostEqual(pl.parse_age_hours("30 minutes ago"), 0.5)
        self.assertIsNone(pl.parse_age_hours("last year"))

    def test_location_split(self):
        self.assertEqual(pl.split_location("Phase 7, DHA Defence, Lahore, Punjab"),
                         ("Phase 7, DHA Defence", "Lahore", "Punjab"))
        self.assertEqual(pl.split_location("G-13, Islamabad, Islamabad Capital"),
                         ("G-13", "Islamabad", "Islamabad Capital"))
        self.assertIsNone(pl.split_location("Lahore"))

    def test_price_description_conflict(self):
        self.assertTrue(pl.description_price_conflict("Demand 11 Crores", 77_500_000))
        self.assertTrue(pl.description_price_conflict("The price of Rs. 90000000 is fair", 77_500_000))
        self.assertFalse(pl.description_price_conflict("Price Rs. 77500000 only", 77_500_000))
        self.assertFalse(pl.description_price_conflict("No price mentioned here", 77_500_000))

    def test_pii_detection(self):
        self.assertEqual(pl.find_pii("Call 0300-1234567 now"), ["phone"])
        self.assertEqual(pl.find_pii("mail me at agent@example.com"), ["email"])
        self.assertEqual(pl.find_pii("A lovely 5 marla house"), [])

    def test_robust_outliers(self):
        values = pd.Series(np.log(np.r_[np.full(40, 20000.0) * np.linspace(0.9, 1.1, 40), 400000.0]))
        flags = pl.robust_outliers(values, pd.Series("Lahore", index=values.index))
        self.assertTrue(flags.iloc[-1])
        self.assertFalse(flags.iloc[:-1].any())


class TransformTests(unittest.TestCase):
    def test_valid_row_is_cleaned(self):
        clean, rej, _ = pl.transform(frame(raw_row()))
        self.assertEqual((len(clean), len(rej)), (1, 0))
        r = clean.iloc[0]
        self.assertEqual(r["price_pkr"], 35_000_000)
        self.assertAlmostEqual(r["area_sqft"], 2722.5)
        self.assertEqual((r["area_name"], r["city"], r["province"]), ("DHA Defence", "Lahore", "Punjab"))
        self.assertAlmostEqual(r["price_per_sqft"], 35_000_000 / 2722.5)

    def test_hard_rejections(self):
        self.assertEqual(reasons(raw_row(purpose="For Rent")), ["unsupported_purpose"])
        self.assertEqual(reasons(raw_row(price="Call for price")), ["unparseable_price"])
        self.assertEqual(reasons(raw_row(price="PKR 0 Crore")), ["non_positive_price"])
        self.assertEqual(reasons(raw_row(area="big plot")), ["unparseable_area"])
        self.assertEqual(reasons(raw_row(location="Lahore")), ["invalid_location"])
        self.assertEqual(reasons(raw_row(listing_id="abc")), ["missing_or_invalid_listing_id"])
        self.assertEqual(reasons(raw_row(listing_id="9999")), ["listing_id_url_mismatch"])

    def test_duplicate_listing_id_rejected(self):
        self.assertEqual(reasons(raw_row(), raw_row(title="Same id, other title")), ["duplicate_listing_id"])

    def test_missing_counts_flagged_not_rejected(self):
        clean, rej, _ = pl.transform(frame(raw_row(bedroom="-", bath=None)))
        self.assertEqual(len(rej), 0)
        self.assertEqual((clean.iloc[0]["flag_missing_bedrooms"], clean.iloc[0]["flag_missing_bathrooms"]), (1, 1))

    def test_city_inferred_when_scraped_city_missing(self):
        clean, _, _ = pl.transform(frame(raw_row(city_scraped=None)))
        self.assertEqual((clean.iloc[0]["flag_city_inferred"], clean.iloc[0]["flag_city_mismatch"]), (1, 0))
        self.assertEqual(clean.iloc[0]["city"], "Lahore")

    def test_city_mismatch_flagged(self):
        clean, _, _ = pl.transform(frame(raw_row(city_scraped="Karachi")))
        self.assertEqual(clean.iloc[0]["flag_city_mismatch"], 1)

    def test_baths_exceeding_beds_flagged(self):
        clean, _, _ = pl.transform(frame(raw_row(bedroom="2", bath="6")))
        self.assertEqual(clean.iloc[0]["flag_baths_exceed_beds"], 1)

    def test_reconciliation_counts(self):
        raw = frame(raw_row(), raw_row(), raw_row(listing_id="1002", url="https://e.com/x-1002-1-1.html",
                                                  purpose="For Rent"))
        clean, rej, stats = pl.transform(raw)
        self.assertEqual(len(clean) + len(rej) + stats["exact_duplicate_rows_removed"], len(raw))


class IncrementalLoadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "t.db"

    def tearDown(self):
        self.tmp.cleanup()

    def load(self, rows, batch):
        con = pl.connect(self.db)
        clean, rej, stats = pl.transform(frame(*rows))
        info = pl.load_batch(con, clean, rej, stats, batch, "test.csv")
        pl.enrich(con)
        con.close()
        return info

    def q(self, sql):
        con = sqlite3.connect(self.db)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def a(self, i, **o):
        return raw_row(listing_id=str(i), url=f"https://e.com/x-{i}-1-1.html", **o)

    def test_new_then_updated_with_price_change(self):
        i1 = self.load([self.a(1), self.a(2, price="PKR 2 Crore")], "b1")
        self.assertEqual(i1, {"new_listings": 2, "updated_listings": 0, "price_changes": 0})
        i2 = self.load([self.a(1, price="PKR 3 Crore"), self.a(3)], "b2")   # 1 repriced, 3 is new
        self.assertEqual(i2, {"new_listings": 1, "updated_listings": 1, "price_changes": 1})
        self.assertEqual(self.q("SELECT COUNT(*) FROM fact_listing")[0][0], 3)
        hist = self.q("SELECT batch_id, price_pkr FROM price_history WHERE listing_id=1 ORDER BY batch_id")
        self.assertEqual(hist, [("b1", 35_000_000.0), ("b2", 30_000_000.0)])
        self.assertEqual(self.q("SELECT first_seen_batch, last_seen_batch FROM fact_listing WHERE listing_id=1")[0],
                         ("b1", "b2"))

    def test_rerunning_a_batch_is_idempotent(self):
        rows = [self.a(1), self.a(2, price="PKR 2 Crore")]
        self.load(rows, "b1")
        again = self.load(rows, "b1")
        self.assertEqual(again["new_listings"], 0)
        self.assertEqual(again["price_changes"], 0)
        self.assertEqual(self.q("SELECT COUNT(*) FROM fact_listing")[0][0], 2)
        self.assertEqual(self.q("SELECT COUNT(*) FROM price_history")[0][0], 2)
        self.assertEqual(self.q("SELECT COUNT(*) FROM load_batches")[0][0], 1)

    def test_rejected_rows_replaced_not_duplicated_on_rerun(self):
        rows = [self.a(1), self.a(2, purpose="For Rent")]
        self.load(rows, "b1")
        self.load(rows, "b1")
        self.assertEqual(self.q("SELECT COUNT(*) FROM rejected_rows")[0][0], 1)

    def test_duplicate_listings_are_grouped_with_one_canonical(self):
        # same property posted three times under different listing ids, plus one different property
        self.load([self.a(10), self.a(11), self.a(12), self.a(13, price="PKR 9 Crore")], "b1")
        rows = self.q("SELECT listing_id, duplicate_group_id, is_canonical, flag_possible_duplicate "
                      "FROM fact_listing ORDER BY listing_id")
        self.assertEqual([r[2] for r in rows], [1, 0, 0, 1])
        self.assertEqual(len({r[1] for r in rows[:3]}), 1)
        self.assertIsNone(rows[3][1])
        self.assertEqual([r[3] for r in rows], [0, 1, 1, 0])

    def test_duplicates_detected_across_batches(self):
        self.load([self.a(20)], "b1")
        self.load([self.a(21)], "b2")   # identical property re-posted in a later scrape
        rows = self.q("SELECT listing_id, is_canonical FROM fact_listing ORDER BY listing_id")
        self.assertEqual(rows, [(20, 1), (21, 0)])


class WarehouseTests(unittest.TestCase):
    """Run against the real warehouse; skipped until `python src/pipeline.py` has been run."""

    @classmethod
    def setUpClass(cls):
        if not pl.DEFAULT_DB.exists():
            raise unittest.SkipTest("warehouse.db not built yet")
        cls.con = sqlite3.connect(pl.DEFAULT_DB)

    def q(self, sql):
        return self.con.execute(sql).fetchone()[0]

    def test_no_foreign_key_violations(self):
        self.assertEqual(self.con.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_listing_ids_unique(self):
        self.assertEqual(self.q("SELECT COUNT(*) - COUNT(DISTINCT listing_id) FROM fact_listing"), 0)

    def test_values_are_positive(self):
        self.assertEqual(self.q("SELECT COUNT(*) FROM fact_listing WHERE price_pkr <= 0 OR area_sqft <= 0"), 0)

    def test_exactly_one_canonical_per_duplicate_group(self):
        bad = self.q("SELECT COUNT(*) FROM (SELECT duplicate_group_id FROM fact_listing "
                     "WHERE duplicate_group_id IS NOT NULL GROUP BY duplicate_group_id "
                     "HAVING SUM(is_canonical) <> 1)")
        self.assertEqual(bad, 0)

    def test_every_listing_has_a_price_history_row(self):
        self.assertEqual(self.q("SELECT COUNT(*) FROM fact_listing f WHERE NOT EXISTS "
                                "(SELECT 1 FROM price_history h WHERE h.listing_id = f.listing_id)"), 0)

    def test_flag_count_matches_flags(self):
        cols = " + ".join(pl.WARNING_FLAGS)
        self.assertEqual(self.q(f"SELECT COUNT(*) FROM fact_listing WHERE flag_count <> ({cols})"), 0)


if __name__ == "__main__":
    unittest.main()
