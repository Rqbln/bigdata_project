-- Hubs : une ligne par aéroport ayant au moins une route au départ.
-- Quatre métriques de centralité, et le rang de l'aéroport selon chacune d'elles.
CREATE OR REPLACE TABLE airport_hubs AS
WITH codes AS (  -- code porté par les routes de 2014 (peut différer du code IATA actuel)
    SELECT src_airport_id, src_code,
           row_number() OVER (PARTITION BY src_airport_id ORDER BY n DESC, src_code) AS rn
    FROM (SELECT src_airport_id, src_code, count(*) AS n FROM routes GROUP BY src_airport_id, src_code)
), departures AS (
    SELECT src_airport_id AS airport_id,
           any_value(c.src_code)                                           AS code_2014,
           count(*)                                                        AS routes_out,
           count(*) FILTER (WHERE NOT codeshare)                           AS operated_routes,
           count(DISTINCT dst_airport_id)                                  AS destinations,
           count(DISTINCT dst_country_iso) FILTER (WHERE is_international) AS foreign_countries,
           count(DISTINCT coalesce(CAST(airline_id AS VARCHAR), airline_code)) AS airlines,
           count(*) FILTER (WHERE is_international)                        AS international_routes,
           round(median(distance_km), 1)                                   AS median_distance_km
    FROM routes
    JOIN codes c USING (src_airport_id)
    WHERE c.rn = 1
    GROUP BY src_airport_id
), arrivals AS (
    SELECT dst_airport_id AS airport_id, count(*) AS routes_in
    FROM routes
    GROUP BY dst_airport_id
)
SELECT a.airport_id, a.iata, d.code_2014, a.icao, a.name, a.city, a.country_name, a.country_iso,
       d.routes_out,
       d.operated_routes,
       coalesce(r.routes_in, 0)                                 AS routes_in,
       d.destinations,
       d.foreign_countries,
       d.airlines,
       d.international_routes,
       round(100.0 * d.international_routes / d.routes_out, 1)  AS international_share_pct,
       d.median_distance_km,
       rank() OVER (ORDER BY d.routes_out DESC)                 AS rank_routes,
       rank() OVER (ORDER BY d.operated_routes DESC)            AS rank_operated,
       rank() OVER (ORDER BY d.destinations DESC)               AS rank_destinations,
       rank() OVER (ORDER BY d.foreign_countries DESC)          AS rank_foreign_countries
FROM departures d
JOIN airports a USING (airport_id)
LEFT JOIN arrivals r USING (airport_id)
ORDER BY rank_routes, airport_id;
