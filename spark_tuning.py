"""
Why is a Spark job slow, and how do we make it faster?
Spark UI reading, sort-merge vs broadcast join, shuffle partitions, AQE, and a skewed key.

  python -m pip install pyspark==3.5.3 playwright   # Java 17/21 must be installed
  python spark_tuning.py

Writes: data/ (parquet), results.md (timings, stage metrics, plans), metrics.json, screenshots/*.png
Uses a taxi-shaped generated dataset by default. To use real NYC TLC data instead:
  set TRIPS_PATH=path\\to\\yellow_tripdata_*.parquet  and  ZONES_PATH=path\\to\\taxi_zone_lookup.csv
"""
import json
import os
import statistics
import time
import urllib.request

from pyspark.sql import SparkSession, functions as F

N_TRIPS = int(os.environ.get("N_TRIPS", 10_000_000))
REPEATS = int(os.environ.get("REPEATS", 3))
SKEW_ZONE, SKEW_SHARE = 132, 0.4          # zone 132 = JFK; 40% of trips start there in the skewed copy
DATA, SHOTS = "data", "screenshots"
os.makedirs(SHOTS, exist_ok=True)

spark = (SparkSession.builder.master("local[2]").appName("spark-tuning")
         .config("spark.driver.memory", "4g")
         .config("spark.ui.port", "4040")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
UI, APP = sc.uiWebUrl, sc.applicationId
API = f"{UI}/api/v1/applications/{APP}"
OUT, METRICS = [], {}


def log(s=""):
    print(s)
    OUT.append(s)


def api(path):
    return json.loads(urllib.request.urlopen(f"{API}{path}").read())


# ------------------------------------------------------------------ data
def build_data():
    if os.environ.get("TRIPS_PATH"):
        trips = (spark.read.parquet(os.environ["TRIPS_PATH"])
                 .select(F.monotonically_increasing_id().alias("trip_id"),
                         F.col("PULocationID").cast("int").alias("pickup_zone_id"),
                         F.col("DOLocationID").cast("int").alias("dropoff_zone_id"),
                         F.col("fare_amount").alias("fare"), F.col("trip_distance").alias("distance"),
                         F.col("tpep_pickup_datetime").alias("pickup_ts")))
        zones = (spark.read.option("header", True).csv(os.environ["ZONES_PATH"])
                 .select(F.col("LocationID").cast("int").alias("zone_id"),
                         F.col("Borough").alias("borough"), F.col("Zone").alias("zone_name")))
    else:
        trips = spark.range(N_TRIPS).select(
            F.col("id").alias("trip_id"),
            (F.rand(1) * 265 + 1).cast("int").alias("pickup_zone_id"),
            (F.rand(2) * 265 + 1).cast("int").alias("dropoff_zone_id"),
            F.round(F.rand(3) * 60 + 3, 2).alias("fare"),
            F.round(F.rand(4) * 20, 2).alias("distance"),
            (F.lit(1798761600) + (F.rand(5) * 2_592_000).cast("long")).cast("timestamp").alias("pickup_ts"))
        boroughs = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
        zones = spark.range(1, 266).select(
            F.col("id").cast("int").alias("zone_id"),
            F.element_at(F.array(*[F.lit(b) for b in boroughs]), (F.col("id") % 6 + 1).cast("int")).alias("borough"),
            F.concat(F.lit("Zone "), F.col("id")).alias("zone_name"))
    skewed = trips.withColumn("pickup_zone_id",
                              F.when(F.rand(6) < SKEW_SHARE, F.lit(SKEW_ZONE)).otherwise(F.col("pickup_zone_id")))
    trips.write.mode("overwrite").parquet(f"{DATA}/trips")
    skewed.write.mode("overwrite").parquet(f"{DATA}/trips_skewed")
    zones.write.mode("overwrite").parquet(f"{DATA}/zones")


# ------------------------------------------------------------------ helpers
def set_conf(aqe=False, partitions=200, broadcast=False, skew_join=False):
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(skew_join).lower())
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    # -1 disables automatic broadcast (static and AQE), so we control the join strategy ourselves
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760" if broadcast else "-1")
    # demo-sized skew thresholds (defaults are 256MB / 64MB, too big for a laptop dataset)
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "8MB")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "8MB")


def join_group(trips, zones, broadcast_hint=False):
    z = F.broadcast(zones) if broadcast_hint else zones
    return (trips.join(z, trips.pickup_zone_id == z.zone_id)
                 .groupBy("borough")
                 .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"), F.avg("distance").alias("avg_dist")))


def salted_join_group(trips, zones, salts=16):
    t = trips.withColumn("salt", (F.rand(7) * salts).cast("int"))
    z = zones.crossJoin(spark.range(salts).select(F.col("id").cast("int").alias("salt")))
    return (t.join(z, (t.pickup_zone_id == z.zone_id) & (t.salt == z.salt))
             .groupBy("borough")
             .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"), F.avg("distance").alias("avg_dist")))


def plan(df):
    return sc._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), "simple")


def run(key, label, build, **conf):
    """Run a query REPEATS times, keep the median time; metrics/plan come from the last run."""
    set_conf(**conf)
    times = []
    for i in range(REPEATS):
        df = build()
        sc.setJobDescription(f"{label} [run {i + 1}]")
        t0 = time.perf_counter()
        rows = df.collect()
        times.append(time.perf_counter() - t0)
    sc.setJobDescription(None)
    desc = f"{label} [run {REPEATS}]"
    stages = [s for s in api("/stages?status=complete") if s.get("description") == desc]
    stage_rows = []
    for s in sorted(stages, key=lambda s: s["stageId"]):
        q = api(f"/stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,1.0")
        stage_rows.append({
            "stage": s["stageId"], "tasks": s["numTasks"], "name": s["name"].split(" at ")[0],
            "input_mb": s["inputBytes"] / 1e6, "shuffle_read_mb": s["shuffleReadBytes"] / 1e6,
            "shuffle_write_mb": s["shuffleWriteBytes"] / 1e6,
            "task_median_ms": q["executorRunTime"][0], "task_max_ms": q["executorRunTime"][1],
            "read_median_mb": q["shuffleReadMetrics"]["readBytes"][0] / 1e6,
            "read_max_mb": q["shuffleReadMetrics"]["readBytes"][1] / 1e6,
        })
    job_ids = {j["jobId"] for j in api("/jobs") if j.get("description") == desc}
    sql_id = next((e["id"] for e in api("/sql?details=false&length=10000")
                   if job_ids & set(e.get("successJobIds", []) + e.get("failedJobIds", []))), None)
    METRICS[key] = {"label": label, "conf": conf, "times": times, "median_s": statistics.median(times),
                    "stages": stage_rows, "sql_id": sql_id, "plan": plan(df),
                    "result": sorted([r.asDict() for r in rows], key=lambda r: r["borough"])}
    print(f"  {label:<60} median {METRICS[key]['median_s']:.2f}s  runs {[round(t, 2) for t in times]}")
    return METRICS[key]


def stage_table(key):
    log("| stage | tasks | input MB | shuffle read MB | shuffle write MB | task median ms | task max ms | read median MB | read max MB |")
    log("|---|---|---|---|---|---|---|---|---|")
    for s in METRICS[key]["stages"]:
        log(f"| {s['stage']} | {s['tasks']} | {s['input_mb']:.1f} | {s['shuffle_read_mb']:.1f} | {s['shuffle_write_mb']:.1f} "
            f"| {s['task_median_ms']:.0f} | {s['task_max_ms']:.0f} | {s['read_median_mb']:.2f} | {s['read_max_mb']:.2f} |")


def timing_table(keys, baseline):
    b = METRICS[baseline]["median_s"]
    log("| experiment | settings | median s | vs baseline |")
    log("|---|---|---|---|")
    for k in keys:
        m = METRICS[k]
        c = ", ".join(f"{a}={v}" for a, v in m["conf"].items())
        log(f"| {m['label']} | {c} | {m['median_s']:.2f} | {b / m['median_s']:.2f}x |")


def code(text):
    log("```")
    log(text.strip())
    log("```")


# ------------------------------------------------------------------ experiments
print("Generating data ...")
build_data()
trips, trips_skewed, zones = (spark.read.parquet(f"{DATA}/{n}") for n in ("trips", "trips_skewed", "zones"))
trips.count(), trips_skewed.count(), zones.count()   # warm the OS file cache

print("Warming up the JVM (untimed) ...")
set_conf()
for _ in range(2):
    join_group(trips, zones).collect()

print("Running experiments ...")
run("e1", "E1 baseline: SMJ + groupBy, 200 partitions, AQE off",
    lambda: join_group(trips, zones), aqe=False, partitions=200)
run("e2_smj", "E2 sort-merge join (broadcast disabled)",
    lambda: join_group(trips, zones), aqe=False, partitions=200)
run("e2_bhj", "E2 broadcast join (broadcast hint on zones)",
    lambda: join_group(trips, zones, broadcast_hint=True), aqe=False, partitions=200, broadcast=True)
for p in (8, 200, 2000):
    run(f"e3_p{p}", f"E3 shuffle.partitions={p}, AQE off",
        lambda: join_group(trips, zones), aqe=False, partitions=p)
for p in (200, 2000):
    run(f"e3_aqe{p}", f"E3 shuffle.partitions={p}, AQE on (coalesce)",
        lambda: join_group(trips, zones), aqe=True, partitions=p)
run("e4_skew", "E4 skewed key, SMJ, AQE off",
    lambda: join_group(trips_skewed, zones), aqe=False, partitions=200)
run("e4_aqe", "E4 skewed key, SMJ, AQE skew join on",
    lambda: join_group(trips_skewed, zones), aqe=True, partitions=200, skew_join=True)
run("e4_salt", "E4 skewed key, salted join (16 salts), AQE off",
    lambda: salted_join_group(trips_skewed, zones), aqe=False, partitions=200)
run("e4_bhj", "E4 skewed key, broadcast join",
    lambda: join_group(trips_skewed, zones, broadcast_hint=True), aqe=False, partitions=200, broadcast=True)

# every variant must return the same answer as its baseline: counts exact, float sums within rounding
def same_result(a, b):
    return all(x["borough"] == y["borough"] and x["trips"] == y["trips"]
               and abs(x["revenue"] - y["revenue"]) <= 1e-9 * abs(y["revenue"])
               and abs(x["avg_dist"] - y["avg_dist"]) <= 1e-9 for x, y in zip(a, b))


same = all(same_result(METRICS[k]["result"], METRICS["e1"]["result"]) for k in METRICS if not k.startswith("e4"))
same_skew = all(same_result(METRICS[k]["result"], METRICS["e4_skew"]["result"]) for k in METRICS if k.startswith("e4"))


# ------------------------------------------------------------------ screenshots
def shoot():
    from playwright.sync_api import sync_playwright
    chrome = os.environ.get("CHROME_PATH")  # optional: use an installed Chrome instead of playwright's
    pages = [
        ("01_jobs", f"{UI}/jobs/"),
        ("02_stages", f"{UI}/stages/"),
        ("03_sql_list", f"{UI}/SQL/"),
        ("04_e1_baseline_plan", f"{UI}/SQL/execution/?id={METRICS['e1']['sql_id']}"),
        ("05_e2_broadcast_plan", f"{UI}/SQL/execution/?id={METRICS['e2_bhj']['sql_id']}"),
        ("07_e4_aqe_skew_plan", f"{UI}/SQL/execution/?id={METRICS['e4_aqe']['sql_id']}"),
    ]
    skew_stage = max(METRICS["e4_skew"]["stages"], key=lambda s: s["shuffle_read_mb"])["stage"]
    pages.append(("06_e4_skewed_stage_tasks", f"{UI}/stages/stage/?id={skew_stage}&attempt=0"))
    fixed_stage = max(METRICS["e4_aqe"]["stages"], key=lambda s: s["shuffle_read_mb"])["stage"]
    pages.append(("08_e4_aqe_fixed_stage_tasks", f"{UI}/stages/stage/?id={fixed_stage}&attempt=0"))
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=chrome) if chrome else p.chromium.launch()
        pg = b.new_page(viewport={"width": 1500, "height": 1000})
        for name, url in sorted(pages):
            pg.goto(url)
            pg.wait_for_timeout(1500)
            pg.screenshot(path=f"{SHOTS}/{name}.png", full_page=True)
        b.close()
    return sorted(n for n, _ in pages)


try:
    shots = shoot()
except Exception as e:
    shots = []
    print(f"Screenshots skipped ({e}). Open {UI} while the script waits and take them by hand.")

# ------------------------------------------------------------------ report
log("# Spark tuning results")
log(f"Spark {spark.version}, local[2] (2 cores), driver 4g. Trips: {trips.count():,} rows "
    f"({'real NYC TLC' if os.environ.get('TRIPS_PATH') else 'generated, taxi-shaped'}); zones: {zones.count()} rows. "
    f"Each experiment ran {REPEATS} times; the median is reported. Generated {time.strftime('%Y-%m-%d %H:%M')}.")
log(f"Correctness: every variant returns the same trip counts and the same sums (to floating-point rounding) "
    f"as its baseline -> {'PASS' if same and same_skew else 'FAIL'}")

log("\n## 1. Baseline job in the Spark UI (join + groupBy)")
stage_table("e1")

log("\n## 2. Sort-merge join vs broadcast join")
timing_table(["e2_smj", "e2_bhj"], "e2_smj")
log("\nSort-merge join plan:")
code(METRICS["e2_smj"]["plan"])
stage_table("e2_smj")
log("\nBroadcast join plan:")
code(METRICS["e2_bhj"]["plan"])
stage_table("e2_bhj")

log("\n## 3. spark.sql.shuffle.partitions and AQE coalescing")
timing_table(["e3_p8", "e3_p200", "e3_p2000", "e3_aqe200", "e3_aqe2000"], "e3_p200")
log("\nTasks per stage:")
log("| experiment | tasks per stage |")
log("|---|---|")
for k in ["e3_p8", "e3_p200", "e3_p2000", "e3_aqe200", "e3_aqe2000"]:
    log(f"| {METRICS[k]['label']} | {' / '.join(str(s['tasks']) for s in METRICS[k]['stages'])} |")
log("\nAQE final plan (2000 partitions requested):")
code(METRICS["e3_aqe2000"]["plan"])

log("\n## 4. Skewed key and fixes")
timing_table(["e4_skew", "e4_aqe", "e4_salt", "e4_bhj"], "e4_skew")
for k in ["e4_skew", "e4_aqe", "e4_salt", "e4_bhj"]:
    log(f"\n**{METRICS[k]['label']}**")
    stage_table(k)
log("\nAQE skew-join final plan:")
code(METRICS["e4_aqe"]["plan"])
log("\nSalted join plan:")
code(METRICS["e4_salt"]["plan"])

log("\n## 5. Screenshots")
for n in shots:
    log(f"![{n}]({SHOTS}/{n}.png)")

open("results.md", "w").write("\n".join(OUT) + "\n")
json.dump(METRICS, open("metrics.json", "w"), indent=1, default=str)

if os.environ.get("KEEP_UI"):
    input(f"Spark UI is live at {UI}. Press Enter to stop ...")
spark.stop()
