-- name: data_quality_scorecard
-- Share of listings carrying each quality flag, by city
SELECT l.city,
       COUNT(*)                                                       AS listings,
       ROUND(100.0 * AVG(f.flag_possible_duplicate), 1)               AS pct_duplicate_copies,
       ROUND(100.0 * AVG(f.flag_price_description_mismatch), 1)       AS pct_price_vs_description,
       ROUND(100.0 * AVG(f.flag_missing_bedrooms), 1)                 AS pct_missing_bedrooms,
       ROUND(100.0 * AVG(f.flag_ppsf_outlier), 1)                     AS pct_price_per_sqft_outlier,
       ROUND(100.0 * AVG(f.flag_city_inferred), 1)                    AS pct_city_inferred,
       ROUND(AVG(f.flag_count), 2)                                    AS avg_flags_per_listing
FROM fact_listing f
JOIN dim_location l ON l.location_key = f.location_key
GROUP BY l.city
ORDER BY l.city;

-- name: area_unit_mix
-- Listing units differ by city, which is why standardisation to sq ft is required
SELECT l.city, f.area_unit, COUNT(*) AS listings
FROM fact_listing f
JOIN dim_location l ON l.location_key = f.location_key
GROUP BY l.city, f.area_unit
ORDER BY l.city, listings DESC;

-- name: market_by_city_and_type
-- Market summary on analysis-ready rows only: unique listings, no statistical outliers
SELECT l.city, t.property_type,
       COUNT(*)                              AS listings,
       ROUND(AVG(f.price_pkr) / 1e7, 2)      AS avg_price_crore,
       ROUND(AVG(f.area_sqft), 0)            AS avg_area_sqft,
       ROUND(AVG(f.price_per_sqft), 0)       AS avg_price_per_sqft
FROM fact_listing f
JOIN dim_location      l ON l.location_key = f.location_key
JOIN dim_property_type t ON t.type_key     = f.type_key
WHERE f.is_canonical = 1 AND f.flag_ppsf_outlier = 0 AND f.flag_area_outlier = 0
GROUP BY l.city, t.property_type
HAVING COUNT(*) >= 5
ORDER BY l.city, listings DESC;

-- name: top_areas_by_price_per_sqft
-- Window function: five most expensive areas (price per sq ft) in each city, at least 8 listings
SELECT city, area_name, listings, avg_price_per_sqft, rank_in_city
FROM (
    SELECT l.city, l.area_name,
           COUNT(*)                         AS listings,
           ROUND(AVG(f.price_per_sqft), 0)  AS avg_price_per_sqft,
           RANK() OVER (PARTITION BY l.city ORDER BY AVG(f.price_per_sqft) DESC) AS rank_in_city
    FROM fact_listing f
    JOIN dim_location l ON l.location_key = f.location_key
    WHERE f.is_canonical = 1 AND f.flag_ppsf_outlier = 0
    GROUP BY l.city, l.area_name
    HAVING COUNT(*) >= 8
)
WHERE rank_in_city <= 5
ORDER BY city, rank_in_city;

-- name: bedrooms_vs_price_houses
SELECT f.bedrooms, COUNT(*) AS listings,
       ROUND(AVG(f.price_pkr) / 1e7, 2) AS avg_price_crore,
       ROUND(AVG(f.price_per_sqft), 0)  AS avg_price_per_sqft
FROM fact_listing f
JOIN dim_property_type t ON t.type_key = f.type_key
WHERE t.property_type = 'House' AND f.bedrooms IS NOT NULL
  AND f.is_canonical = 1 AND f.flag_ppsf_outlier = 0 AND f.flag_area_outlier = 0
GROUP BY f.bedrooms
HAVING COUNT(*) >= 5
ORDER BY f.bedrooms;

-- name: price_bands_by_city
SELECT l.city,
       CASE WHEN f.price_pkr <  2e7 THEN '1. under 2 crore'
            WHEN f.price_pkr <  5e7 THEN '2. 2-5 crore'
            WHEN f.price_pkr <  1e8 THEN '3. 5-10 crore'
            ELSE                         '4. over 10 crore' END AS price_band,
       COUNT(*) AS listings,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY l.city), 1) AS pct_of_city
FROM fact_listing f
JOIN dim_location l ON l.location_key = f.location_key
WHERE f.is_canonical = 1
GROUP BY l.city, price_band
ORDER BY l.city, price_band;

-- name: freshness_by_city
-- How recently the listings were posted (age is relative to scrape time)
SELECT l.city,
       SUM(f.listing_age_hours <= 24)                              AS posted_within_24h,
       SUM(f.listing_age_hours > 24 AND f.listing_age_hours <= 72) AS posted_1_to_3_days,
       SUM(f.listing_age_hours > 72)                               AS older_than_3_days,
       ROUND(AVG(f.listing_age_hours), 1)                          AS avg_age_hours
FROM fact_listing f
JOIN dim_location l ON l.location_key = f.location_key
GROUP BY l.city
ORDER BY l.city;
