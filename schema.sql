-- Warehouse schema for scraped property listings (SQLite; portable to PostgreSQL with small changes).
-- Tables are created only if missing, because the pipeline loads incrementally (batch by batch).

CREATE TABLE IF NOT EXISTS dim_location (
    location_key INTEGER PRIMARY KEY,
    area_name    TEXT NOT NULL,
    city         TEXT NOT NULL,
    province     TEXT NOT NULL,
    UNIQUE (area_name, city)
);

CREATE TABLE IF NOT EXISTS dim_property_type (
    type_key      INTEGER PRIMARY KEY,
    property_type TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS fact_listing (
    listing_key      INTEGER PRIMARY KEY,
    listing_id       INTEGER NOT NULL UNIQUE,      -- id from the source site
    url              TEXT NOT NULL,
    title            TEXT,
    location_key     INTEGER NOT NULL REFERENCES dim_location(location_key),
    type_key         INTEGER NOT NULL REFERENCES dim_property_type(type_key),
    bedrooms         INTEGER,                      -- NULL when the source shows '-'
    bathrooms        INTEGER,
    area_value       REAL NOT NULL,                -- as listed
    area_unit        TEXT NOT NULL,                -- as listed (marla, kanal, sqyd, ...)
    area_sqft        REAL NOT NULL CHECK (area_sqft > 0),
    price_original   TEXT NOT NULL,                -- as listed, e.g. 'PKR 7.75 Crore'
    price_pkr        REAL NOT NULL CHECK (price_pkr > 0),
    price_per_sqft   REAL NOT NULL,
    listing_age_hours REAL,                        -- approximate age at scrape time
    description_length INTEGER,                    -- description text itself is not stored
    description_hash TEXT,
    fingerprint      TEXT NOT NULL,                -- location|type|area|price|beds|baths
    duplicate_group_id INTEGER,                    -- NULL when the listing is unique
    is_canonical     INTEGER NOT NULL DEFAULT 1,   -- 1 = the kept copy of a duplicate group

    -- provenance flag (not counted as a defect)
    flag_city_inferred INTEGER NOT NULL DEFAULT 0, -- city missing in source, derived from location
    -- quality warning flags (counted in flag_count)
    flag_city_mismatch INTEGER NOT NULL DEFAULT 0,
    flag_price_description_mismatch INTEGER NOT NULL DEFAULT 0,
    flag_missing_bedrooms INTEGER NOT NULL DEFAULT 0,
    flag_missing_bathrooms INTEGER NOT NULL DEFAULT 0,
    flag_baths_exceed_beds INTEGER NOT NULL DEFAULT 0,
    flag_ppsf_outlier INTEGER NOT NULL DEFAULT 0,
    flag_area_outlier INTEGER NOT NULL DEFAULT 0,
    flag_possible_duplicate INTEGER NOT NULL DEFAULT 0,  -- 1 for non-canonical copies
    flag_count       INTEGER NOT NULL DEFAULT 0,

    first_seen_batch TEXT NOT NULL,
    last_seen_batch  TEXT NOT NULL
);

-- Every price a listing has had, one row per batch in which it was seen with that price
CREATE TABLE IF NOT EXISTS price_history (
    listing_id INTEGER NOT NULL,
    batch_id   TEXT NOT NULL,
    price_pkr  REAL NOT NULL,
    PRIMARY KEY (listing_id, batch_id)
);

CREATE TABLE IF NOT EXISTS load_batches (
    batch_id       TEXT PRIMARY KEY,
    source_file    TEXT,
    loaded_at      TEXT,
    raw_rows       INTEGER,
    loaded_rows    INTEGER,
    rejected_rows  INTEGER,
    new_listings   INTEGER,
    updated_listings INTEGER,
    price_changes  INTEGER
);

-- Quarantine: rows that failed hard validation, with the reason
CREATE TABLE IF NOT EXISTS rejected_rows (
    batch_id   TEXT NOT NULL,
    listing_id TEXT,
    reason     TEXT NOT NULL,
    raw_row    TEXT
);

CREATE INDEX IF NOT EXISTS idx_fact_location ON fact_listing(location_key);
CREATE INDEX IF NOT EXISTS idx_fact_type     ON fact_listing(type_key);
CREATE INDEX IF NOT EXISTS idx_fact_dupgrp   ON fact_listing(duplicate_group_id);
