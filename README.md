# Property Listings Data Quality Pipeline

![tests](https://github.com/Emanahmed0/property-listings-data-quality-pipeline/actions/workflows/tests.yml/badge.svg)

An ETL pipeline and star-schema warehouse for **property listings I scraped myself from Zameen.com**
(1,467 for-sale listings from Karachi, Lahore and Islamabad, collected with BeautifulSoup).
Scraped web data is messy, so the project focuses on what happens *before* analysis or modelling:
parsing mixed units, validating, detecting duplicate postings, flagging suspicious values,
and loading incrementally so repeated scrapes can be tracked over time.

> **Data note.** The scraped data is not included in this repository. To reproduce, place your own scrape at
> `data/zameen_data_all_cities.csv` with the 13 columns listed in `REQUIRED_COLUMNS` (`src/pipeline.py`).
> Check the source site's terms before scraping or sharing its content.

## What the pipeline does

```
 scraped CSV -> EXTRACT -> TRANSFORM -> LOAD (incremental upsert) -> ENRICH -> warehouse.db
 (all text)     read as     parse units,   dims + facts +            duplicate groups,
                strings     validate,      price history             outlier flags
                            flag
                              |
                              +--> rows that cannot be trusted -> rejected_rows (quarantine, with reason)
```

**Design choice: reject versus flag.** A row is *rejected* only when it cannot be trusted at all
(unparseable price or area, not a for-sale listing, malformed location, id that disagrees with the URL,
repeated listing id). Rows that are usable but suspicious are *kept and flagged*, so analysts decide.

| Problem found in the raw data | How it is handled |
|---|---|
| Areas in 3 different units (Marla, Kanal, Sq. Yd.) | converted to square feet (1 marla = 272.25 sq ft; assumption documented) |
| Prices in 3 units (Lakh, Crore, Arab) | converted to PKR |
| Bedrooms/bathrooms as `-`, `3 Beds`, `1 Bath` | parsed to integers; `-` becomes NULL and is flagged |
| `city_scraped` empty for every Lahore row (492) | city derived from the location text; marked `flag_city_inferred` |
| Relative timestamps (`4 hours ago`), no scrape date | converted to approximate `listing_age_hours` |
| Same property posted several times under different ids | **entity resolution** by fingerprint (location, type, area, price, beds, baths); one canonical copy per group |
| Price in the description disagrees with the price field | flagged for review (heuristic; a quoted figure may be a negotiation price) |
| Extreme price per sq ft or plot size | flagged with a robust z-score (median/MAD on the log scale, judged within city or property type) |

**Incremental and idempotent.** Each run is a labelled batch (`--batch-id`). New listings are inserted,
known ones updated, price changes recorded in `price_history`, and re-running the same batch changes nothing.
Free-text descriptions are not stored in the warehouse (only length and a hash), which limits exposure of
any personal data in scraped text; the pipeline also checks titles and descriptions for phone numbers and emails.

## Results on the scraped data

| Measure | Value |
|---|---|
| Raw rows | 1,467 (Karachi 497, Lahore 492, Islamabad 478) |
| Rejected by hard rules | 0 |
| Loaded into `fact_listing` | 1,467 |
| Duplicate groups / extra copies | 97 groups, 149 copies (10.2% of listings); 1,318 unique properties |
| Price vs description conflicts flagged | 102 of the 462 listings whose description quotes a price |
| Missing bedrooms / bathrooms | 30 / 39 |
| Bathrooms exceed bedrooms by more than 2 | 5 |
| Price-per-sq-ft outliers / plot-size outliers | 14 / 3 |
| Phone numbers or emails found in text | 0 |
| Reconciliation (`loaded + rejected + exact duplicates = raw`) | passes |
| Pipeline runtime | about 0.3 seconds |

Price and area conversions, parsed bedroom/bathroom counts, cities, duplicate groups and the price-conflict count
were recomputed from the raw file with separate code and match exactly. The outlier flags are statistical
heuristics and were checked by inspecting the flagged listings.

## Does data quality change model performance? A small experiment

`src/quality_impact.py` trains the same random forest to predict log price under three set-ups, over 30
random splits each (80/20). Scenarios A and B use the same rows and differ only in the split: B keeps all copies
of a property on one side, so no copy can leak from training into testing.

| Scenario | Listings | R-squared | Median abs. % error | Within 5% of true price |
|---|---|---|---|---|
| A: all listings, random split | 1,467 | 0.880 +/- 0.016 | 16.2% +/- 1.1 | 19.1% +/- 2.0 |
| B: all listings, duplicate-aware split | 1,467 | 0.878 +/- 0.016 | 16.0% +/- 1.6 | 19.1% +/- 2.4 |
| C: unique, outlier-free listings | 1,304 | 0.876 +/- 0.017 | 16.8% +/- 1.6 | 18.1% +/- 2.3 |

**Finding: no measurable effect.** With about 10% duplicated listings, duplicates did not noticeably inflate
the apparent performance of this model: every gap between A and B is smaller than one standard deviation.
Scenario C is not a like-for-like comparison (it also changes which listings are tested). The quality checks
matter for correctness and trust, but at this scale they did not change predictive accuracy.

## Run it

```bash
pip install -r requirements.txt
python src/pipeline.py --batch-id scrape_2026_nov    # build or update the warehouse
python -m unittest discover tests -v                 # 29 tests (23 run without the data file; 6 integrity tests need the warehouse built first)
python src/run_queries.py                            # analytical queries -> outputs/*.csv
python src/quality_impact.py                         # the experiment above
```

Load a later scrape into the same warehouse with another batch id; unchanged listings are updated in place,
new ones are added, and price changes are recorded:

```bash
python src/pipeline.py --raw data/second_scrape.csv --batch-id scrape_2026_dec
```

## Tests

29 automated tests cover parsing of every unit, hard and soft validation rules, incremental loading
(new, updated, repriced, idempotent re-runs), duplicate detection across batches, and integrity checks on the
real warehouse. I also checked that the tests catch bugs by deliberately breaking the code (a wrong unit
constant, a broken idempotency rule, the wrong canonical choice, a disabled validation rule); each was caught.

## Analytical queries (`sql/analytics.sql`)

Data-quality scorecard by city, area-unit mix, market summary on analysis-ready rows, top areas by price per
sq ft (window function), bedrooms versus price, price bands, and listing freshness.
These describe a single scrape of roughly 500 listings per city and are not representative market statistics.

## Limitations

- One snapshot: the incremental and price-history logic is tested but has only one real batch behind it.
- Duplicate detection uses an exact fingerprint, so it misses near-duplicates with slightly different prices.
- The marla conversion (272.25 sq ft) is a documented assumption; marla sizes vary by region.
- Outlier and price-conflict flags are heuristics, not ground truth.
- SQLite and a single local batch job; no scheduler, containers or streaming.

## Layout

```
src/pipeline.py        extract, transform, validate, incremental load, enrich, reconcile
src/quality_impact.py  duplicate/outlier impact experiment
src/run_queries.py     run sql/analytics.sql, save CSVs
sql/schema.sql         warehouse schema     sql/analytics.sql   analytical queries
tests/                 29 tests             outputs/            results from the last run
```
