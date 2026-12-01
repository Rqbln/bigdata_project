"""Raw -> Silver avec PySpark.

Lit les fichiers OpenFlights bruts (.dat, CSV sans en-tête, \\N = NULL) déposés sur S3,
les type, applique les règles de qualité, isole les lignes rejetées avec leur motif,
enrichit les routes (pays, distance orthodromique, international) et écrit le tout en Parquet.

Usage : spark-submit --master 'local[*]' src/spark/silver.py
Variables : INGEST_DATE (obligatoire), LAB_BUCKET_NAME ou KUBERNETES_NAMESPACE, S3_ENDPOINT_URL
ou AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, PROJECT_PREFIX, OUT_DIR.
"""
import json
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

T0 = time.perf_counter()
BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("PROJECT_PREFIX", "project/openflights")
INGEST_DATE = os.environ["INGEST_DATE"]
S3_URL = os.environ.get("S3_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"
RAW = f"s3a://{BUCKET}/{PREFIX}/raw/ingest_date={INGEST_DATE}"
SILVER = f"s3a://{BUCKET}/{PREFIX}/silver"
OUT_DIR = os.environ.get("OUT_DIR", "evidence/logs")
ALIASES = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "ref", "country_aliases.csv"))
EARTH_RADIUS_KM = 6371.0088  # rayon moyen IUGG

# Onyxia fournit un jeton de session STS ; le SeaweedFS local utilise des clés statiques
token = os.environ.get("AWS_SESSION_TOKEN", "")
provider = ("org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider" if token
            else "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
spark = (
    SparkSession.builder.appName("openflights-silver")
    .config("spark.hadoop.fs.s3a.endpoint", S3_URL)
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(S3_URL.startswith("https")).lower())
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", token)
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", provider)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "8")  # 3,9 Mo : 200 partitions par défaut = 200 tâches quasi vides
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print(f"[silver] Spark {spark.version} | master {spark.sparkContext.master} | provider "
      f"{provider.rsplit('.', 1)[1]} | raw {RAW}", flush=True)

quality = {"ingest_date": INGEST_DATE, "raw_path": RAW, "spark_version": spark.version}


def read_raw(name, columns):
    """Lit un .dat en chaînes brutes : le typage est fait ensuite pour compter les échecs de conversion."""
    schema = T.StructType([T.StructField(c, T.StringType()) for c in columns]
                          + [T.StructField("_corrupt", T.StringType())])
    df = (spark.read.schema(schema)
          .option("header", "false").option("nullValue", "\\N")
          .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt")
          .csv(f"{RAW}/{name}.dat")
          .cache())
    quality[f"{name}_raw_rows"] = df.count()
    quality[f"{name}_malformed_rows"] = df.filter(F.col("_corrupt").isNotNull()).count()
    return df.drop("_corrupt")


def clean_str(c):
    """Espaces superflus, et marqueurs d'absence hétérogènes ('', '-', 'N/A', \\N) ramenés à NULL."""
    v = F.trim(F.col(c))
    return F.when(v.isin("", "-", "N/A", "\\N"), None).otherwise(v)


def to_int(c):
    return F.expr(f"try_cast({c} AS INT)")


def to_double(c):
    return F.expr(f"try_cast({c} AS DOUBLE)")


def count_cast_failures(df, raw_col, typed):
    return df.filter(F.col(raw_col).isNotNull() & typed.isNull()).count()


def write(df, name, partitions=1):
    # Volume minuscule : un seul fichier par table évite le problème des petits fichiers sur S3
    df.coalesce(partitions).write.mode("overwrite").parquet(f"{SILVER}/{name}")


# ---------------------------------------------------------------- pays
countries_raw = read_raw("countries", ["name", "iso_code", "dafif_code"])
countries = (countries_raw
             .select(clean_str("name").alias("country_name"), clean_str("iso_code").alias("iso_code"))
             .dropDuplicates(["country_name"]))  # India et Palestine apparaissent deux fois (deux codes DAFIF)
quality["countries_duplicate_names"] = quality["countries_raw_rows"] - countries.count()
aliases = (spark.read.option("header", "true").csv(f"file://{ALIASES}")
           .select(F.col("airport_country").alias("raw_country"), "country_name", "iso_code"))
# La table d'alias (versionnée, src/ref) a priorité sur countries.dat
country_map = (countries.join(aliases.select(F.col("raw_country").alias("country_name")), "country_name", "left_anti")
               .select(F.col("country_name").alias("raw_country"), "country_name", "iso_code")
               .unionByName(aliases))

# ---------------------------------------------------------------- aéroports
airports_raw = read_raw("airports", ["airport_id", "name", "city", "country", "iata", "icao", "latitude",
                                     "longitude", "altitude", "utc_offset", "dst", "tz_database", "type", "source"])
airports_typed = (airports_raw.select(
    to_int("airport_id").alias("airport_id"), F.col("airport_id").alias("raw_airport_id"),
    clean_str("name").alias("name"), clean_str("city").alias("city"),
    clean_str("country").alias("raw_country"), clean_str("iata").alias("iata"), clean_str("icao").alias("icao"),
    to_double("latitude").alias("latitude"), to_double("longitude").alias("longitude"),
    F.col("latitude").alias("raw_latitude"), F.col("longitude").alias("raw_longitude"),
    to_int("altitude").alias("altitude_ft"), to_double("utc_offset").alias("utc_offset_h"),
    clean_str("dst").alias("dst_rule"), clean_str("tz_database").alias("tz_database"))
    .join(F.broadcast(country_map), "raw_country", "left"))

quality["airports_lat_cast_failures"] = count_cast_failures(airports_typed, "raw_latitude", F.col("latitude"))
quality["airports_country_fixed_by_alias"] = airports_typed.join(
    F.broadcast(aliases.select("raw_country")), "raw_country", "left_semi").count()
quality["airports_country_unmapped"] = airports_typed.filter(F.col("iso_code").isNull()).count()
quality["airports_missing_iata"] = airports_typed.filter(F.col("iata").isNull()).count()
quality["airports_missing_tz_database"] = airports_typed.filter(F.col("tz_database").isNull()).count()

dup_window = Window.partitionBy("airport_id").orderBy("raw_airport_id")
airports_flagged = (airports_typed
                    .withColumn("_n", F.row_number().over(dup_window))
                    .withColumn("reject_reason", F.when(F.col("airport_id").isNull(), "invalid_airport_id")
                                .when(F.col("_n") > 1, "duplicate_airport_id")
                                .when(F.col("latitude").isNull() | F.col("longitude").isNull(), "missing_coordinates")
                                .when(~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180),
                                      "coordinates_out_of_range")
                                .when((F.col("latitude") == 0) & (F.col("longitude") == 0), "null_island_0_0"))
                    .drop("_n").cache())
airports = (airports_flagged.filter(F.col("reject_reason").isNull())
            .select("airport_id", "iata", "icao", "name", "city", F.col("country_name"),
                    F.col("iso_code").alias("country_iso"), "raw_country", "latitude", "longitude",
                    "altitude_ft", "utc_offset_h", "dst_rule", "tz_database")
            .cache())
airports_rejected = airports_flagged.filter(F.col("reject_reason").isNotNull())
quality["airports_rejected"] = {r["reject_reason"]: r["count"]
                                for r in airports_rejected.groupBy("reject_reason").count().collect()}
quality["airports_silver_rows"] = airports.count()

# ---------------------------------------------------------------- compagnies
airlines_raw = read_raw("airlines", ["airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active"])
airlines_typed = airlines_raw.select(
    to_int("airline_id").alias("airline_id"), clean_str("name").alias("name"), clean_str("alias").alias("alias"),
    clean_str("iata").alias("iata"), clean_str("icao").alias("icao"), clean_str("callsign").alias("callsign"),
    clean_str("country").alias("country"), (F.upper(F.trim("active")) == "Y").alias("active"))
airlines_flagged = airlines_typed.withColumn(
    "reject_reason", F.when(F.col("airline_id").isNull(), "invalid_airline_id")
    .when(F.col("airline_id") < 0, "sentinel_unknown_airline"))
airlines = airlines_flagged.filter(F.col("reject_reason").isNull()).drop("reject_reason").cache()
quality["airlines_rejected"] = {r["reject_reason"]: r["count"] for r in
                                airlines_flagged.filter(F.col("reject_reason").isNotNull())
                                .groupBy("reject_reason").count().collect()}
quality["airlines_silver_rows"] = airlines.count()
quality["airlines_iata_codes_shared_by_several_airlines"] = (
    airlines.filter(F.col("iata").isNotNull()).groupBy("iata").count().filter("count > 1").count())

# ---------------------------------------------------------------- routes
routes_raw = read_raw("routes", ["airline_code", "airline_id", "src_code", "src_airport_id", "dst_code",
                                 "dst_airport_id", "codeshare", "stops", "equipment"])
routes_typed = routes_raw.select(
    clean_str("airline_code").alias("airline_code"), to_int("airline_id").alias("airline_id"),
    clean_str("src_code").alias("src_code"), to_int("src_airport_id").alias("src_airport_id"),
    clean_str("dst_code").alias("dst_code"), to_int("dst_airport_id").alias("dst_airport_id"),
    (F.coalesce(F.trim("codeshare"), F.lit("")) == "Y").alias("codeshare"),
    to_int("stops").alias("stops"),
    F.split(F.trim("equipment"), " ").alias("equipment"))
quality["routes_missing_airline_id"] = routes_typed.filter(F.col("airline_id").isNull()).count()
quality["routes_with_stops"] = routes_typed.filter(F.col("stops") > 0).count()
quality["routes_codeshare"] = routes_typed.filter("codeshare").count()

src = airports.select(F.col("airport_id").alias("src_airport_id"), F.lit(True).alias("_src_ok"),
                      F.col("iata").alias("src_iata"), F.col("icao").alias("src_icao"),
                      F.col("name").alias("src_name"), F.col("country_name").alias("src_country_name"),
                      F.col("country_iso").alias("src_country_iso"),
                      F.col("latitude").alias("src_lat"), F.col("longitude").alias("src_lon"))
dst = airports.select(F.col("airport_id").alias("dst_airport_id"), F.lit(True).alias("_dst_ok"),
                      F.col("iata").alias("dst_iata"), F.col("icao").alias("dst_icao"),
                      F.col("name").alias("dst_name"), F.col("country_name").alias("dst_country_name"),
                      F.col("country_iso").alias("dst_country_iso"),
                      F.col("latitude").alias("dst_lat"), F.col("longitude").alias("dst_lon"))
# Un doublon rejeté ne doit pas invalider l'identifiant, dont la première occurrence reste en silver
bad_ids = (airports_rejected.where("reject_reason <> 'duplicate_airport_id' AND airport_id IS NOT NULL")
           .select(F.col("airport_id").alias("_bad_id")))
bad_src = bad_ids.select(F.col("_bad_id").alias("src_airport_id"), F.lit(True).alias("_src_bad"))
bad_dst = bad_ids.select(F.col("_bad_id").alias("dst_airport_id"), F.lit(True).alias("_dst_bad"))

route_key = Window.partitionBy("airline_code", "airline_id", "src_airport_id", "dst_airport_id") \
                  .orderBy("src_code", "dst_code")
routes_flagged = (routes_typed
                  .join(F.broadcast(src), "src_airport_id", "left")
                  .join(F.broadcast(dst), "dst_airport_id", "left")
                  .join(F.broadcast(bad_src), "src_airport_id", "left")
                  .join(F.broadcast(bad_dst), "dst_airport_id", "left")
                  .withColumn("_n", F.row_number().over(route_key))
                  .withColumn("reject_reason",
                              F.when(F.col("src_airport_id").isNull() | F.col("dst_airport_id").isNull(),
                                     "missing_airport_id")
                              .when(F.col("_src_bad") | F.col("_dst_bad"), "airport_rejected_in_silver")
                              .when(F.col("_src_ok").isNull() | F.col("_dst_ok").isNull(), "unknown_airport_id")
                              .when(F.col("src_airport_id") == F.col("dst_airport_id"), "self_loop")
                              .when(F.col("_n") > 1, "duplicate_route"))
                  .cache())

lat1, lat2 = F.radians("src_lat"), F.radians("dst_lat")
dlat, dlon = lat2 - lat1, F.radians(F.col("dst_lon") - F.col("src_lon"))
haversine_km = 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(
    F.pow(F.sin(dlat / 2), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2), 2)))

routes = (routes_flagged.filter(F.col("reject_reason").isNull())
          .withColumn("distance_km", F.round(haversine_km, 1))
          .withColumn("is_international", F.col("src_country_iso") != F.col("dst_country_iso"))
          # Le code IATA porté par la route (2014) ne correspond plus à celui de l'aéroport (fichier mis à jour)
          .withColumn("src_code_drift", F.col("src_code") != F.coalesce("src_iata", "src_icao"))
          .withColumn("dst_code_drift", F.col("dst_code") != F.coalesce("dst_iata", "dst_icao"))
          .withColumn("ingest_date", F.lit(INGEST_DATE).cast("date"))
          .select("airline_id", "airline_code", "src_airport_id", "src_code", "src_iata", "src_name",
                  "src_country_name", "src_country_iso", "dst_airport_id", "dst_code", "dst_iata", "dst_name",
                  "dst_country_name", "dst_country_iso", "codeshare", "stops", "equipment", "distance_km",
                  "is_international", "src_code_drift", "dst_code_drift", "ingest_date")
          .cache())
routes_rejected = (routes_flagged.filter(F.col("reject_reason").isNotNull())
                   .select("airline_code", "airline_id", "src_code", "src_airport_id", "dst_code",
                           "dst_airport_id", "codeshare", "stops", "equipment", "reject_reason"))

quality["routes_rejected"] = {r["reject_reason"]: r["count"]
                              for r in routes_rejected.groupBy("reject_reason").count().collect()}
quality["routes_silver_rows"] = routes.count()
quality["routes_code_drift"] = routes.filter("src_code_drift OR dst_code_drift").count()
quality["routes_code_drift_examples"] = [
    f"{r['src_code']} -> {r['src_iata']} ({r['n']} routes)" for r in
    routes.filter("src_code_drift").groupBy("src_code", "src_iata").agg(F.count("*").alias("n"))
    .orderBy(F.desc("n")).limit(5).collect()]
quality["routes_international"] = routes.filter("is_international").count()
quality["routes_null_country"] = routes.filter(
    F.col("src_country_iso").isNull() | F.col("dst_country_iso").isNull()).count()
stats = routes.agg(F.min("distance_km").alias("min"), F.max("distance_km").alias("max"),
                   F.expr("percentile_approx(distance_km, 0.5)").alias("median")).first()
quality["routes_distance_km"] = stats.asDict()

# ---------------------------------------------------------------- écriture
write(airports, "airports")
write(airlines, "airlines")
write(country_map.dropDuplicates(["raw_country"]), "countries")
write(routes, "routes")
write(airports_rejected.drop("raw_airport_id"), "_rejected/airports")
write(airlines_flagged.filter(F.col("reject_reason").isNotNull()), "_rejected/airlines")
write(routes_rejected, "_rejected/routes")

# Relecture : le Parquet écrit sur S3 contient bien ce qui a été calculé
quality["check_routes_parquet_rows"] = spark.read.parquet(f"{SILVER}/routes").count()
assert quality["check_routes_parquet_rows"] == quality["routes_silver_rows"]
assert quality["routes_silver_rows"] + sum(quality["routes_rejected"].values()) == quality["routes_raw_rows"]
quality["duration_s"] = round(time.perf_counter() - T0, 1)

os.makedirs(OUT_DIR, exist_ok=True)
with open(os.path.join(OUT_DIR, "quality_report.json"), "w") as fh:
    json.dump(quality, fh, indent=2, ensure_ascii=False)
print(json.dumps(quality, indent=2, ensure_ascii=False))
print("[silver] routes silver (extrait) :")
routes.select("airline_code", "src_iata", "dst_iata", "src_country_iso", "dst_country_iso",
              "distance_km", "is_international").show(5, truncate=False)
print(f"[silver] OK en {quality['duration_s']} s -> {SILVER}")
spark.stop()
