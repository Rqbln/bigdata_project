"""Mesures Spark : coût de démarrage, CSV vs Parquet, et passage à l'échelle (x1, x10, x100).

Prépare aussi les jeux agrandis lus ensuite par bench_duckdb.py (mêmes fichiers pour les deux moteurs).
Usage : spark-submit --master 'local[*]' --driver-memory 1g src/bench/bench_spark.py
"""
import json
import os
import statistics
import time

T0 = time.perf_counter()
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("PROJECT_PREFIX", "project/openflights")
INGEST_DATE = os.environ["INGEST_DATE"]
S3_URL = os.environ.get("S3_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"
BASE = f"s3a://{BUCKET}/{PREFIX}"
OUT_DIR = os.environ.get("OUT_DIR", "evidence/logs")
RUNS = int(os.environ.get("BENCH_RUNS", "5"))
SCALES = [1, 10, 100]

token = os.environ.get("AWS_SESSION_TOKEN", "")
spark = (
    SparkSession.builder.appName("openflights-bench")
    .config("spark.hadoop.fs.s3a.endpoint", S3_URL)
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(S3_URL.startswith("https")).lower())
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", token)
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider" if token
            else "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
startup = time.perf_counter() - T0
res = {"engine": "spark", "version": spark.version, "master": spark.sparkContext.master,
       "cores": spark.sparkContext.defaultParallelism, "startup_s": round(startup, 2), "runs": RUNS}
print(f"[bench-spark] Spark {spark.version}, {res['cores']} cœurs, session en {startup:.1f} s", flush=True)


def timed(fn, runs=RUNS):
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return round(statistics.median(times), 3)


def size_bytes(path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).getContentSummary(p).getLength()


def hubs(df):
    return (df.groupBy("src_airport_id")
            .agg(F.count("*").alias("n"), F.countDistinct("dst_airport_id").alias("d"))
            .orderBy(F.desc("n")).limit(10).collect())


raw_schema = T.StructType([T.StructField(c, T.StringType()) for c in
                           ["airline_code", "airline_id", "src_code", "src_airport_id", "dst_code",
                            "dst_airport_id", "codeshare", "stops", "equipment"]])
raw_path = f"{BASE}/raw/ingest_date={INGEST_DATE}/routes.dat"
res["raw_csv_bytes"] = size_bytes(raw_path)
res["q_raw_csv_s"] = timed(lambda: hubs(spark.read.schema(raw_schema).option("nullValue", "\\N").csv(raw_path)))

# Même contenu que le CSV brut, en Parquet typé : comparaison de format à contenu égal
typed = (spark.read.schema(raw_schema).option("nullValue", "\\N").csv(raw_path)
         .withColumn("src_airport_id", F.col("src_airport_id").cast("int"))
         .withColumn("dst_airport_id", F.col("dst_airport_id").cast("int"))
         .withColumn("airline_id", F.col("airline_id").cast("int"))
         .withColumn("stops", F.col("stops").cast("int")))
t = time.perf_counter()
typed.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/bench/routes_raw_parquet")
res["raw_to_parquet_write_s"] = round(time.perf_counter() - t, 3)
res["raw_parquet_bytes"] = size_bytes(f"{BASE}/bench/routes_raw_parquet")
res["q_raw_parquet_s"] = timed(lambda: hubs(spark.read.parquet(f"{BASE}/bench/routes_raw_parquet")))

# Jeux agrandis : chaque copie k décale les identifiants, le nombre de groupes croît donc avec l'échelle
silver = spark.read.parquet(f"{BASE}/silver/routes").select(
    "src_airport_id", "dst_airport_id", "airline_id", "dst_country_iso", "is_international", "distance_km")
res["scales"] = {}
for n in SCALES:
    path = f"{BASE}/bench/routes_x{n}"
    scaled = (silver.crossJoin(spark.range(n).withColumnRenamed("id", "k"))
              .withColumn("src_airport_id", F.col("src_airport_id") + F.col("k") * 100000)
              .withColumn("dst_airport_id", F.col("dst_airport_id") + F.col("k") * 100000)
              .drop("k"))
    t = time.perf_counter()
    # Tri intra-partition par aéroport : regroupe les valeurs proches, comme le ferait un clustering en production
    (scaled.repartition(max(1, n // 10), "src_airport_id").sortWithinPartitions("src_airport_id", "dst_airport_id")
     .write.mode("overwrite").parquet(path))
    write_s = time.perf_counter() - t
    rows = spark.read.parquet(path).count()
    q = timed(lambda p=path: hubs(spark.read.parquet(p)), runs=RUNS if n < 100 else 3)
    res["scales"][f"x{n}"] = {"rows": rows, "bytes": size_bytes(path), "write_s": round(write_s, 2), "q_s": q}
    print(f"[bench-spark] x{n}: {rows} lignes, requête hubs {q:.3f} s", flush=True)

os.makedirs(OUT_DIR, exist_ok=True)
json.dump(res, open(os.path.join(OUT_DIR, "bench_spark.json"), "w"), indent=2)
print(json.dumps(res, indent=2))
spark.stop()
