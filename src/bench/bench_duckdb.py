"""Mesures DuckDB et Python pur sur les mêmes fichiers S3 que bench_spark.py, puis tableau comparatif.

Usage : uv run python src/bench/bench_duckdb.py --raw-local DIR   (après bench_spark.py)
"""
import argparse
import collections
import csv
import json
import os
import pathlib
import statistics
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from s3_duckdb import base_uri, connect  # noqa: E402

OUT_DIR = os.environ.get("OUT_DIR", "evidence/logs")
RUNS = int(os.environ.get("BENCH_RUNS", "5"))
INGEST_DATE = os.environ["INGEST_DATE"]
HUBS = ("SELECT src_airport_id, count(*) AS n, count(DISTINCT dst_airport_id) AS d FROM {src} "
        "GROUP BY 1 ORDER BY n DESC LIMIT 10")
RAW_COLS = ("{'airline_code':'VARCHAR','airline_id':'VARCHAR','src_code':'VARCHAR','src_airport_id':'VARCHAR',"
            "'dst_code':'VARCHAR','dst_airport_id':'VARCHAR','codeshare':'VARCHAR','stops':'VARCHAR',"
            "'equipment':'VARCHAR'}")


def timed(fn, runs=RUNS):
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return round(statistics.median(times), 3)


def python_hubs(path):
    n, d = collections.Counter(), collections.defaultdict(set)
    with open(path, encoding="utf-8", newline="") as fh:
        for row in csv.reader(fh):
            n[row[3]] += 1
            d[row[3]].add(row[5])
    return n.most_common(10)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-local", required=True, help="dossier local contenant routes.dat")
    args = ap.parse_args()
    base = base_uri()

    t = time.perf_counter()
    con = connect()
    res = {"engine": "duckdb", "version": con.sql("SELECT version()").fetchone()[0],
           "startup_s": round(time.perf_counter() - t, 3), "runs": RUNS}
    con.execute("SET enable_external_file_cache = false")  # chaque exécution relit réellement S3
    raw = f"read_csv('{base}/raw/ingest_date={INGEST_DATE}/routes.dat', header=false, nullstr='\\N', columns={RAW_COLS})"
    res["q_raw_csv_s"] = timed(lambda: con.sql(HUBS.format(src=raw)).fetchall())
    res["q_raw_parquet_s"] = timed(lambda: con.sql(HUBS.format(
        src=f"read_parquet('{base}/bench/routes_raw_parquet/*.parquet')")).fetchall())
    res["scales"] = {}
    for n in (1, 10, 100):
        src = f"read_parquet('{base}/bench/routes_x{n}/*.parquet')"
        res["scales"][f"x{n}"] = {"rows": con.sql(f"SELECT count(*) FROM {src}").fetchone()[0],
                                  "q_s": timed(lambda s=src: con.sql(HUBS.format(src=s)).fetchall(),
                                               runs=RUNS if n < 100 else 3)}
    # Python pur (bibliothèque standard), fichier local : référence sans moteur
    res["python_stdlib_q_raw_local_s"] = timed(lambda: python_hubs(f"{args.raw_local}/routes.dat"))
    json.dump(res, open(os.path.join(OUT_DIR, "bench_duckdb.json"), "w"), indent=2)

    spark_file = pathlib.Path(OUT_DIR, "bench_spark.json")
    if not spark_file.exists():
        print(json.dumps(res, indent=2))
        return
    sp = json.loads(spark_file.read_text())
    lines = [
        f"Mesures du {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}, hôte {os.uname().nodename}, "
        f"médiane de {RUNS} exécutions (3 pour x100). Requête : routes et destinations distinctes par aéroport, top 10.",
        "",
        "| Mesure | Spark (local[*], {} cœurs) | DuckDB | Python stdlib |".format(sp["cores"]),
        "| --- | ---: | ---: | ---: |",
        f"| Démarrage du moteur (s) | {sp['startup_s']} | {res['startup_s']} | 0 |",
        f"| Requête sur routes.dat CSV, S3 (s) | {sp['q_raw_csv_s']} | {res['q_raw_csv_s']} | "
        f"{res['python_stdlib_q_raw_local_s']} (fichier local) |",
        f"| Requête sur le même contenu en Parquet, S3 (s) | {sp['q_raw_parquet_s']} | {res['q_raw_parquet_s']} | - |",
    ]
    for k, v in sp["scales"].items():
        lines.append(f"| Requête silver {k} : {v['rows']:,} lignes, {v['bytes'] / 1e6:.1f} Mo Parquet (s) | "
                     f"{v['q_s']} | {res['scales'][k]['q_s']} | - |")
    lines += ["", f"Taille routes.dat : CSV {sp['raw_csv_bytes'] / 1e6:.2f} Mo, "
                  f"Parquet {sp['raw_parquet_bytes'] / 1e6:.2f} Mo "
                  f"({100 * sp['raw_parquet_bytes'] / sp['raw_csv_bytes']:.0f} % du CSV)."]
    table = "\n".join(lines)
    pathlib.Path(OUT_DIR, "bench.md").write_text(table + "\n")
    print(table)


if __name__ == "__main__":
    main()
