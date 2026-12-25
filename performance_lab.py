"""Mission 7 + troubleshooting T01, T02, T05, T07/T03, with measured before/after evidence.
(Owner: Member 4)  Run after the pipeline:  python performance_lab.py
"""
import contextlib
import io
import shutil
import statistics
import time

from pyspark.sql import functions as F

from quickcart.common import get_spark, load_config, log, setup_logging
from quickcart.incremental import read_accepted


def plan(df):
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain("formatted")
    return buffer.getvalue()


def seconds(df, runs=3):
    """Median time to compute every row. The noop sink does the work without writing files."""
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - start)
    return round(statistics.median(times), 3)


def run_lab(spark, cfg):
    out = cfg["output_dir"]
    report_dir = out / "reports" / "performance"
    report_dir.mkdir(parents=True, exist_ok=True)
    lines = ["# Performance and troubleshooting evidence", "",
             "Measured on this machine; times vary with hardware and caching.", ""]
    spark.catalog.clearCache()
    orders = read_accepted(spark, out, "orders")
    products = read_accepted(spark, out, "products")
    payments = read_accepted(spark, out, "payments")

    saved = {k: spark.conf.get(k) for k in ("spark.sql.autoBroadcastJoinThreshold",
                                            "spark.sql.adaptive.enabled")}
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    # T05 slow large-to-small join
    slow = orders.join(products.hint("merge"), "product_id", "left")
    fast = orders.join(F.broadcast(products), "product_id", "left")
    (report_dir / "T05_plan_before.txt").write_text(plan(slow))
    (report_dir / "T05_plan_after.txt").write_text(plan(fast))
    lines += ["## T05 Large-to-small join", "",
              f"- Before (SortMergeJoin, shuffles both sides): {seconds(slow)} s",
              f"- After (BroadcastHashJoin, {products.count()} product rows): {seconds(fast)} s",
              "- Broadcast is used only because the dimension fits easily in memory.", ""]

    # Mission 7: prune columns and filter early
    last_month = orders.agg(F.max("order_month")).first()[0]
    late = (orders.join(products, "product_id").filter(F.col("order_month") == last_month)
            .groupBy("category").agg(F.sum("net_sales")))
    early = (orders.filter(F.col("order_month") == last_month)
             .select("product_id", "net_sales")
             .join(F.broadcast(products.select("product_id", "category")), "product_id")
             .groupBy("category").agg(F.sum("net_sales")))
    (report_dir / "M7_plan_before.txt").write_text(plan(late))
    (report_dir / "M7_plan_after.txt").write_text(plan(early))
    lines += ["## Mission 7 Filter early and select required columns", "",
              f"- Before (join everything, then filter): {seconds(late)} s",
              f"- After (filter, select columns, broadcast): {seconds(early)} s",
              "- Note: Catalyst already pushes many filters down; compare PartitionFilters and "
              "ReadSchema in the two plans.", ""]

    # T07 / T03 row multiplication and inflated revenue
    wrong = orders.join(payments, "order_id", "left")
    one_per_order = payments.groupBy("order_id").agg(F.count("*").alias("payment_count"))
    right = orders.join(one_per_order, "order_id", "left")
    truth = orders.agg(F.sum("net_sales")).first()[0]
    lines += ["## T07 / T03 Join multiplication", "",
              "| version | rows | net sales |", "|---|---|---|",
              f"| source lines | {orders.count()} | {truth} |"]
    for label, df in (("before: join raw payments", wrong), ("after: aggregate to order first", right)):
        lines.append(f"| {label} | {df.count()} | {df.agg(F.sum('net_sales')).first()[0]} |")
    lines.append("")

    # T02 small files
    sample = orders.select("order_id", "net_sales", "order_month")
    results = []
    for label, df in (("before: repartition(200) + partitionBy", sample.repartition(200)),
                      ("after: repartition(order_month) + partitionBy", sample.repartition("order_month"))):
        path = out / "lab_tmp"
        start = time.perf_counter()
        df.write.mode("overwrite").partitionBy("order_month").parquet(str(path))
        elapsed = time.perf_counter() - start
        files = list(path.rglob("*.parquet"))
        size = sum(f.stat().st_size for f in files)
        results.append(f"| {label} | {len(files)} | {size // max(len(files), 1)} | {elapsed:.3f} |")
        shutil.rmtree(path)
    lines += ["## T02 Too many small files", "",
              "| version | files | avg bytes | write s |", "|---|---|---|---|", *results, ""]

    # T01 data skew
    def per_task(df):
        return sorted((r["count"] for r in df.groupBy(F.spark_partition_id()).count().collect()), reverse=True)

    cities = orders.groupBy("city").count().orderBy(F.desc("count")).collect()
    total = sum(r["count"] for r in cities)
    lines += ["## T01 Data skew", "", "| city | rows | share |", "|---|---|---|",
              *[f"| {r['city']} | {r['count']} | {r['count'] / total:.1%} |" for r in cities], "",
              f"- Rows per task when shuffled by city (before): {per_task(orders.repartition(8, 'city'))}",
              f"- Rows per task when shuffled by order_id (after): {per_task(orders.repartition(8, 'order_id'))}",
              "- A join or window keyed on city would put the hot city in one task. We join on "
              "high-cardinality keys, and sum() aggregations pre-aggregate on the map side, "
              "so salting is not needed here.", ""]

    for key, value in saved.items():
        spark.conf.set(key, value)
    (report_dir / "summary.md").write_text("\n".join(lines))
    log.info("Performance evidence written to %s", report_dir)


if __name__ == "__main__":
    config = load_config("config.json")
    setup_logging(config, "performance")
    session = get_spark(config)
    try:
        run_lab(session, config)
    finally:
        session.stop()
