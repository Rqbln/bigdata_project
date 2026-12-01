"""Vérification indépendante des résultats gold.

N'utilise ni Spark ni DuckDB ni le code du pipeline : uniquement la bibliothèque standard Python.
Repart des fichiers bruts téléchargés depuis S3, réapplique les règles de nettoyage décrites
dans le README, recalcule les indicateurs et les compare, ligne à ligne, aux tables gold.
Vérifie aussi des faits externes (chiffres publiés par OpenFlights) et la formule de distance
(haversine sphérique du pipeline contre la formule de Vincenty sur l'ellipsoïde WGS84).

Usage : python3 src/verify/verify_independent.py --raw DIR --gold DIR --quality FILE --out FILE
"""
import argparse
import collections
import csv
import json
import math
import statistics
import sys

PUBLISHED_ROUTES = 67663  # https://openflights.org/data.php : "67663 routes between 3321 airports on 548 airlines"
PUBLISHED_AIRLINES = 548
R_KM = 6371.0088

results = []


def check(name, expected, actual, ok=None):
    ok = (expected == actual) if ok is None else ok
    results.append({"check": name, "expected": expected, "actual": actual, "status": "PASS" if ok else "FAIL"})
    print(f"[{'PASS' if ok else 'FAIL'}] {name} : attendu {expected} | obtenu {actual}")


def read(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.reader(fh))


def none(v):
    v = v.strip()
    return None if v in ("", "-", "N/A", "\\N") else v


def as_int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def as_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def haversine(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R_KM * math.asin(math.sqrt(a))


def vincenty(lat1, lon1, lat2, lon2):
    """Distance géodésique sur l'ellipsoïde WGS84 (formule inverse de Vincenty), en km."""
    a, f = 6378137.0, 1 / 298.257223563
    b = (1 - f) * a
    u1, u2 = math.atan((1 - f) * math.tan(math.radians(lat1))), math.atan((1 - f) * math.tan(math.radians(lat2)))
    big_l = math.radians(lon2 - lon1)
    lam = big_l
    su1, cu1, su2, cu2 = math.sin(u1), math.cos(u1), math.sin(u2), math.cos(u2)
    for _ in range(200):
        sl, cl = math.sin(lam), math.cos(lam)
        ss = math.hypot(cu2 * sl, cu1 * su2 - su1 * cu2 * cl)
        if ss == 0:
            return 0.0
        cs = su1 * su2 + cu1 * cu2 * cl
        sigma = math.atan2(ss, cs)
        sa = cu1 * cu2 * sl / ss
        c2a = 1 - sa * sa
        c2sm = cs - 2 * su1 * su2 / c2a if c2a else 0.0
        c = f / 16 * c2a * (4 + f * (4 - 3 * c2a))
        prev, lam = lam, big_l + (1 - c) * f * sa * (sigma + c * ss * (c2sm + c * cs * (-1 + 2 * c2sm * c2sm)))
        if abs(lam - prev) < 1e-12:
            break
    else:
        return None  # points quasi antipodaux : pas de convergence
    u_sq = c2a * (a * a - b * b) / (b * b)
    k1 = 1 + u_sq / 16384 * (4096 + u_sq * (-768 + u_sq * (320 - 175 * u_sq)))
    k2 = u_sq / 1024 * (256 + u_sq * (-128 + u_sq * (74 - 47 * u_sq)))
    ds = k2 * ss * (c2sm + k2 / 4 * (cs * (-1 + 2 * c2sm ** 2)
                                     - k2 / 6 * c2sm * (-3 + 4 * ss ** 2) * (-3 + 4 * c2sm ** 2)))
    return b * k1 * (sigma - ds) / 1000


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--gold", required=True)
    ap.add_argument("--quality", required=True)
    ap.add_argument("--aliases", default="src/ref/country_aliases.csv")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    # ------------------------------------------------------------ pays
    iso = {}
    for name, code, _ in read(f"{args.raw}/countries.dat"):
        iso.setdefault(name.strip(), none(code))
    for row in csv.DictReader(open(args.aliases, encoding="utf-8")):
        iso[row["airport_country"]] = row["iso_code"]

    # ------------------------------------------------------------ aéroports
    airports = {}
    for row in read(f"{args.raw}/airports.dat"):
        aid, lat, lon = as_int(row[0]), as_float(row[6]), as_float(row[7])
        if aid is None or aid in airports or lat is None or lon is None:
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
            continue
        airports[aid] = {"lat": lat, "lon": lon, "iso": iso.get(row[3].strip())}

    # ------------------------------------------------------------ routes
    raw_routes = read(f"{args.raw}/routes.dat")
    check("Faits publiés : nombre de routes brutes (openflights.org)", PUBLISHED_ROUTES, len(raw_routes))
    check("Faits publiés : identifiants de compagnie distincts, \\N compris (openflights.org)",
          PUBLISHED_AIRLINES, len({r[1] for r in raw_routes}))

    valid, seen = [], set()
    rejected = collections.Counter()
    for code, al_id, src_code, src, dst_code, dst, codeshare, stops, equip in raw_routes:
        src, dst = as_int(src), as_int(dst)
        if src is None or dst is None:
            rejected["missing_airport_id"] += 1
        elif src not in airports or dst not in airports:
            rejected["unknown_airport_id"] += 1  # la seule exclusion d'aéroport (0,0) n'est desservie par aucune route
        elif src == dst:
            rejected["self_loop"] += 1
        elif (code, al_id, src, dst) in seen:
            rejected["duplicate_route"] += 1
        else:
            seen.add((code, al_id, src, dst))
            a, b = airports[src], airports[dst]
            valid.append({"airline_id": as_int(al_id), "src": src, "dst": dst, "codeshare": codeshare == "Y",
                          "src_iso": a["iso"], "dst_iso": b["iso"],
                          "km": haversine(a["lat"], a["lon"], b["lat"], b["lon"]),
                          "vincenty": vincenty(a["lat"], a["lon"], b["lat"], b["lon"])})

    quality = json.load(open(args.quality, encoding="utf-8"))
    check("Routes valides : recalcul indépendant = silver Spark", quality["routes_silver_rows"], len(valid))
    spark_rejected = collections.Counter(quality["routes_rejected"])
    spark_rejected["unknown_airport_id"] += spark_rejected.pop("airport_rejected_in_silver", 0)
    check("Routes rejetées par motif : recalcul = silver Spark", dict(sorted(spark_rejected.items())),
          dict(sorted(rejected.items())))

    # ------------------------------------------------------------ gold : hubs (toutes les lignes)
    out = collections.defaultdict(list)
    arrivals = collections.Counter()
    for r in valid:
        out[r["src"]].append(r)
        arrivals[r["dst"]] += 1
    mine = {}
    for aid, rows in out.items():
        intl = [r for r in rows if r["src_iso"] != r["dst_iso"]]
        mine[aid] = {"routes_out": len(rows), "routes_in": arrivals[aid],
                     "operated_routes": sum(not r["codeshare"] for r in rows),
                     "destinations": len({r["dst"] for r in rows}),
                     "foreign_countries": len({r["dst_iso"] for r in intl}),
                     "international_routes": len(intl),
                     "median_distance_km": statistics.median(round(r["km"], 1) for r in rows)}
    gold = {int(r["airport_id"]): r for r in csv.DictReader(open(f"{args.gold}/airport_hubs.csv", encoding="utf-8"))}
    check("airport_hubs : même ensemble d'aéroports", len(mine), len(gold), set(mine) == set(gold))
    mismatches = [aid for aid in mine if aid in gold and any(
        int(gold[aid][k]) != mine[aid][k]
        for k in ("routes_out", "operated_routes", "routes_in", "destinations", "foreign_countries",
                  "international_routes"))]
    check("airport_hubs : 6 compteurs identiques sur toutes les lignes (aéroports en écart)", 0, len(mismatches))
    dist_gap = max(abs(float(gold[aid]["median_distance_km"]) - mine[aid]["median_distance_km"])
                   for aid in mine if aid in gold)
    check("airport_hubs : écart max sur la distance médiane (km, tolérance arrondi 0,1)", "<= 0.1",
          round(dist_gap, 3), dist_gap <= 0.1 + 1e-9)
    top = sorted(mine, key=lambda a: (-mine[a]["routes_out"], a))[:10]
    gold_top = [int(r["airport_id"]) for r in sorted(gold.values(), key=lambda r: (int(r["rank_routes"]),
                                                                                    int(r["airport_id"])))][:10]
    check("Top 10 des hubs par routes : même liste et même ordre",
          [gold[a]["iata"] for a in gold_top], [gold[a]["iata"] for a in top], gold_top == top)

    # ------------------------------------------------------------ gold : pays
    by_country = collections.defaultdict(lambda: [0, 0])
    for r in valid:
        by_country[r["src_iso"]][0] += 1
        by_country[r["src_iso"]][1] += r["src_iso"] != r["dst_iso"]
    gold_c = {r["country_iso"]: r for r in csv.DictReader(open(f"{args.gold}/country_connectivity.csv",
                                                                encoding="utf-8"))}
    bad = [c for c, (n, i) in by_country.items()
           if c not in gold_c or int(gold_c[c]["routes_out"]) != n or int(gold_c[c]["international_routes"]) != i]
    check("country_connectivity : routes et routes internationales identiques (pays en écart)", 0, len(bad))

    # ------------------------------------------------------------ gold : compagnies
    by_airline = collections.Counter(r["airline_id"] for r in valid if r["airline_id"] is not None)
    gold_a = {int(r["airline_id"]): int(r["routes"]) for r in
              csv.DictReader(open(f"{args.gold}/airline_network.csv", encoding="utf-8"))}
    check("airline_network : nombre de routes par compagnie identique", True,
          {k: v for k, v in by_airline.items() if k in gold_a} == gold_a and set(by_airline) >= set(gold_a))

    # ------------------------------------------------------------ distance : 2e méthode
    devs = [abs(r["km"] - r["vincenty"]) / r["vincenty"] for r in valid if r["vincenty"]]
    worst = max(devs)
    check("Haversine (sphère) vs Vincenty (WGS84) : écart relatif max < 0,6 %", "< 0.6 %",
          f"{100 * worst:.3f} % (médiane {100 * statistics.median(devs):.3f} %, n={len(devs)})", worst < 0.006)

    failed = [r for r in results if r["status"] == "FAIL"]
    json.dump({"checks": results, "passed": len(results) - len(failed), "failed": len(failed)},
              open(args.out, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
    print(f"\n[verify] {len(results) - len(failed)}/{len(results)} vérifications réussies -> {args.out}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
