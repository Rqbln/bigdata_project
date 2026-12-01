-- Ouverture internationale : une ligne par pays de départ.
CREATE OR REPLACE TABLE country_connectivity AS
WITH per_airport AS (
    SELECT src_country_iso, src_airport_id, count(*) AS n
    FROM routes
    GROUP BY ALL
), main_hub AS (  -- aéroport le plus actif du pays (égalité : plus petit identifiant)
    SELECT p.src_country_iso, h.code_2014 AS main_hub, p.n AS main_hub_routes
    FROM per_airport p
    JOIN airport_hubs h ON h.airport_id = p.src_airport_id
    QUALIFY row_number() OVER (PARTITION BY p.src_country_iso ORDER BY p.n DESC, p.src_airport_id) = 1
)
SELECT r.src_country_iso                                                  AS country_iso,
       any_value(r.src_country_name)                                     AS country_name,
       count(DISTINCT r.src_airport_id)                                  AS airports_with_departures,
       count(*)                                                          AS routes_out,
       count(*) FILTER (WHERE NOT r.is_international)                    AS domestic_routes,
       count(*) FILTER (WHERE r.is_international)                        AS international_routes,
       round(100.0 * count(*) FILTER (WHERE r.is_international) / count(*), 1) AS international_share_pct,
       count(DISTINCT r.dst_country_iso) FILTER (WHERE r.is_international) AS foreign_countries_reached,
       any_value(h.main_hub)                                             AS main_hub,
       round(100.0 * any_value(h.main_hub_routes) / count(*), 1)         AS main_hub_share_pct
FROM routes r
JOIN main_hub h USING (src_country_iso)
GROUP BY r.src_country_iso
ORDER BY routes_out DESC, country_iso;
