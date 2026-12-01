"""Silver -> Gold avec DuckDB.

Charge les tables silver (Parquet sur S3), exécute les requêtes de src/gold/sql dans l'ordre,
écrit chaque table gold en Parquet (pour les traitements) et en CSV (pour la lecture humaine),
puis affiche les résultats qui répondent à la question de recherche.

Usage : uv run python src/gold/gold.py
"""
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from s3_duckdb import base_uri, connect  # noqa: E402

SQL_DIR = pathlib.Path(__file__).with_name("sql")
GOLD_TABLES = ["airport_hubs", "country_connectivity", "airline_network"]


def show(con, title, query):
    print(f"\n### {title}")
    con.sql(query).show(max_width=200, max_rows=40)


def main():
    t0 = time.perf_counter()
    base = base_uri()
    con = connect()
    print(f"[gold] DuckDB {con.sql('SELECT version()').fetchone()[0]} | silver {base}/silver")

    for table in ["routes", "airports", "airlines"]:
        con.execute(f"CREATE TABLE {table} AS FROM read_parquet('{base}/silver/{table}/*.parquet')")
        print(f"[gold] silver.{table} : {con.sql(f'SELECT count(*) FROM {table}').fetchone()[0]} lignes")

    for sql_file in sorted(SQL_DIR.glob("*.sql")):
        t = time.perf_counter()
        con.execute(sql_file.read_text())
        print(f"[gold] {sql_file.name} exécuté en {time.perf_counter() - t:.3f} s")

    for table in GOLD_TABLES:
        n = con.sql(f"SELECT count(*) FROM {table}").fetchone()[0]
        con.execute(f"COPY {table} TO '{base}/gold/{table}.parquet' (FORMAT parquet)")
        con.execute(f"COPY {table} TO '{base}/gold/{table}.csv' (FORMAT csv, HEADER)")
        print(f"[gold] {table} : {n} lignes -> {base}/gold/{table}.{{parquet,csv}}")

    # ------------------------------------------------------------ réponse à la question
    show(con, "Top 10 des hubs par nombre de routes au départ",
         "SELECT rank_routes AS rk, iata, code_2014, name, country_iso AS cc, routes_out, destinations, foreign_countries,"
         " rank_operated AS rk_op, rank_destinations AS rk_dest, rank_foreign_countries AS rk_ctry, international_share_pct AS intl_pct"
         " FROM airport_hubs WHERE rank_routes <= 10 ORDER BY rank_routes")
    show(con, "Top 10 par routes opérées (hors partage de code)",
         "SELECT rank_operated AS rk, iata, code_2014, name, country_iso AS cc, operated_routes, routes_out, rank_routes"
         " FROM airport_hubs WHERE rank_operated <= 10 ORDER BY rank_operated, iata")
    show(con, "Top 10 par destinations distinctes",
         "SELECT rank_destinations AS rk, iata, code_2014, name, country_iso AS cc, destinations, routes_out, rank_routes"
         " FROM airport_hubs WHERE rank_destinations <= 10 ORDER BY rank_destinations, iata")
    show(con, "Top 10 par pays étrangers desservis",
         "SELECT rank_foreign_countries AS rk, iata, code_2014, name, country_iso AS cc, foreign_countries, routes_out,"
         " rank_routes FROM airport_hubs WHERE rank_foreign_countries <= 10 ORDER BY rank_foreign_countries, iata")
    show(con, "Concordance des classements (Spearman = corrélation des rangs)",
         "SELECT count(*) AS airports,"
         " round(corr(rank_routes, rank_operated), 3) AS spearman_routes_vs_operated,"
         " round(corr(rank_routes, rank_destinations), 3) AS spearman_routes_vs_destinations,"
         " round(corr(rank_routes, rank_foreign_countries), 3) AS spearman_routes_vs_countries,"
         " (SELECT count(*) FROM (SELECT airport_id FROM airport_hubs WHERE rank_routes <= 10 INTERSECT"
         "   SELECT airport_id FROM airport_hubs WHERE rank_operated <= 10)) AS top10_common_operated,"
         " (SELECT count(*) FROM (SELECT airport_id FROM airport_hubs WHERE rank_routes <= 10 INTERSECT"
         "   SELECT airport_id FROM airport_hubs WHERE rank_foreign_countries <= 10)) AS top10_common_countries"
         " FROM airport_hubs")
    show(con, "Pays : 15 premiers par routes au départ",
         "SELECT country_iso AS cc, country_name, routes_out, airports_with_departures AS airports,"
         " international_share_pct AS intl_pct, foreign_countries_reached AS foreign, main_hub,"
         " main_hub_share_pct AS hub_pct FROM country_connectivity LIMIT 15")
    show(con, "Pays avec au moins 100 routes : les plus et les moins ouverts à l'international",
         "(SELECT 'plus ouverts' AS groupe, country_iso, country_name, routes_out, international_share_pct"
         "  FROM country_connectivity WHERE routes_out >= 100 ORDER BY international_share_pct DESC LIMIT 5)"
         " UNION ALL "
         "(SELECT 'moins ouverts', country_iso, country_name, routes_out, international_share_pct"
         "  FROM country_connectivity WHERE routes_out >= 100 ORDER BY international_share_pct ASC LIMIT 5)")
    show(con, "Compagnies : 10 premiers réseaux",
         "SELECT iata, name, country, routes, airports_served, countries_served, international_share_pct AS intl_pct,"
         " median_distance_km AS med_km, longest_route, max_distance_km AS max_km FROM airline_network LIMIT 10")
    print(f"\n[gold] OK en {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
