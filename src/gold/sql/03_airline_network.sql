-- Réseau des compagnies : routes rattachées à un identifiant de compagnie connu.
CREATE OR REPLACE TABLE airline_network AS
WITH served AS (
    SELECT airline_id, count(*) AS airports_served
    FROM (SELECT airline_id, src_airport_id AS airport_id FROM routes WHERE airline_id IS NOT NULL
          UNION
          SELECT airline_id, dst_airport_id FROM routes WHERE airline_id IS NOT NULL)
    GROUP BY airline_id
)
SELECT al.airline_id, al.iata, al.icao, al.name, al.country, al.active,
       count(*)                                                         AS routes,
       any_value(s.airports_served)                                     AS airports_served,
       count(DISTINCT r.dst_country_iso)                                AS countries_served,
       round(100.0 * count(*) FILTER (WHERE r.is_international) / count(*), 1) AS international_share_pct,
       round(100.0 * count(*) FILTER (WHERE r.codeshare) / count(*), 1) AS codeshare_share_pct,
       round(median(r.distance_km), 1)                                  AS median_distance_km,
       max(r.distance_km)                                               AS max_distance_km,
       max({'km': r.distance_km, 'route': r.src_code || '-' || r.dst_code}).route AS longest_route
FROM routes r
JOIN airlines al USING (airline_id)
JOIN served s USING (airline_id)
GROUP BY al.airline_id, al.iata, al.icao, al.name, al.country, al.active
ORDER BY routes DESC, al.airline_id;
