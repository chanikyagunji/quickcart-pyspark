"""Missions 6, 8, 9 - the repeatable end-to-end batch pipeline. (Owner: Member 4)"""
from pyspark.sql import functions as F

from . import advanced_dq, incremental, quality, sql_checks, transform, windows
from .common import log, save_csv, swap_dir
from .ingest import COLUMNS, raw_schema, read_batch


def _write(spark, df, path, partition=None):
    """Full, atomic overwrite of one output: rerunning can never append duplicates (T08)."""
    staging = path.with_name(path.name + "__staging")
    writer = df.repartition(partition).write.partitionBy(partition) if partition else df.coalesce(1).write
    writer.mode("overwrite").parquet(str(staging))
    swap_dir(spark, staging, path)


def run_batch(spark, cfg, batch_id, force=False):
    batch_dir = cfg["input_dir"] / batch_id
    out = cfg["output_dir"]
    if not batch_dir.is_dir():
        raise FileNotFoundError(f"Batch folder not found: {batch_dir}")

    state = incremental.load_state(out)
    digest = incremental.fingerprint(batch_dir)
    previous = state["batches"].get(batch_id)
    if previous and previous["fingerprint"] == digest and not force:
        log.info("Batch %s already processed with identical files - skipping", batch_id)
        return {"skipped": True}
    if previous and batch_id != list(state["batches"])[-1]:
        raise ValueError("Only the latest batch can be replayed; rebuild by deleting the output folder")

    log.info("=== Batch %s started (watermark=%s) ===", batch_id, state["watermark_order_date"])
    spark.catalog.clearCache()
    reports = out / "reports" / batch_id
    raw = read_batch(spark, batch_dir)

    # ---- clean, quarantine, upsert ------------------------------------------------------------
    reconciliation, issues, stats, late_rows, rejected_orders = [], None, {}, 0, None
    for name, frame in raw.items():
        accepted, rejected = quality.CLEANERS[name](frame)
        accepted, rejected = accepted.cache(), rejected.cache()
        source, ok, bad = frame.count(), accepted.count(), rejected.count()
        rejected_path = out / "rejected" / batch_id / name
        rejected.coalesce(1).write.mode("overwrite").parquet(str(rejected_path))
        if name == "orders":
            rejected_orders = rejected
            if state["watermark_order_date"]:
                late_rows = accepted.filter(F.col("order_date") <= F.lit(state["watermark_order_date"])
                                            .cast("date")).count()
        counts = quality.issue_counts(rejected, name)
        issues = counts if issues is None else issues.unionByName(counts)
        stats[name] = incremental.upsert(spark, accepted, out, name, batch_id)
        reconciliation.append((name, source, ok, bad, stats[name]["new"], stats[name]["changed"],
                               ok - stats[name]["new"] - stats[name]["changed"]))
        log.info("%s: source=%d accepted=%d rejected=%d %s", name, source, ok, bad, stats[name])
    save_csv(issues.orderBy("dataset", "issue"), reports / "data_quality_report.csv")
    save_csv(spark.createDataFrame(
        reconciliation, "dataset string, source long, accepted long, rejected long, "
                        "new long, changed long, unchanged long"), reports / "reconciliation_by_dataset.csv")

    # ---- integrate the merged state -----------------------------------------------------------
    tables = {name: incremental.read_accepted(spark, out, name) for name in COLUMNS}
    fact = transform.build_fact(tables["orders"], tables["customers"], tables["products"],
                                tables["payments"], tables["deliveries"])
    _write(spark, fact, out / "curated" / "fact_order_lines", partition="order_month")
    fact = spark.read.parquet(str(out / "curated" / "fact_order_lines")).cache()   # read-back

    summary = transform.order_summary(fact, tables["payments"]).cache()
    customers = transform.customer_summary(fact).cache()
    outputs = {
        "daily_sales": transform.sales_by(fact, "order_date"),
        "monthly_sales": transform.sales_by(fact, "order_month"),
        "category_channel_sales": transform.sales_by(fact, "category", "channel"),
        "top_products_by_category": windows.top_products_by_category(fact),
        "top_customers_by_city": windows.top_customers_by_city(customers),
        "running_daily_revenue": windows.running_daily_revenue(fact),
        "latest_order_per_customer": windows.latest_order_per_customer(fact),
        "customer_summary": customers,
        "order_summary": summary,
        "payment_status_summary": transform.payment_status_summary(fact),
        "delivery_summary": transform.delivery_summary(fact),
    }
    outputs.update(transform.exceptions(fact, tables["payments"], tables["deliveries"]))
    for name, df in outputs.items():
        _write(spark, df, out / "business" / name)
        save_csv(spark.read.parquet(str(out / "business" / name)), reports / "business" / f"{name}.csv")
        log.info("Output written: %s", name)

    raw_payments = raw.get("payments", spark.createDataFrame([], raw_schema("payments")))
    dq = advanced_dq.run_rules(raw_payments, fact, summary, cfg["high_value_threshold"]).cache()
    save_csv(dq.orderBy("rule_id", "record_key"), reports / "quality_issue_table.csv")
    save_csv(dq.groupBy("rule_id", "severity", "reason").count().orderBy("rule_id"),
             reports / "quality_issue_summary.csv")

    views = dict(tables)
    views.update({"fact": fact, "raw_orders": raw["orders"], "rejected_orders": rejected_orders,
                  "top_products": outputs["top_products_by_category"],
                  "top_customers": outputs["top_customers_by_city"]})
    sql = sql_checks.run_sql_checks(spark, views, reports)

    # ---- Mission 8: reconciliation gates ------------------------------------------------------
    def total(df, col="net_sales"):
        return df.agg(F.sum(col)).first()[0]

    accepted_lines, fact_rows = tables["orders"].count(), fact.count()
    net = total(tables["orders"])
    duplicate_keys = fact.groupBy("order_id", "product_id").count().filter("count > 1").count()
    checks = [
        ("source_equals_accepted_plus_rejected", all(r[1] == r[2] + r[3] for r in reconciliation)),
        ("joins_did_not_multiply_rows", fact_rows == accepted_lines),
        ("no_duplicate_order_lines", duplicate_keys == 0),
        ("net_sales_fact", total(fact) == net),
        ("net_sales_daily", total(outputs["daily_sales"]) == net),
        ("net_sales_category_channel", total(outputs["category_channel_sales"]) == net),
        ("net_sales_order_grain", total(summary) == net),
        ("top_products_verified", sql["07_top_product_mismatches"].count() == 0),
        ("top_customers_verified", sql["08_top_customer_mismatches"].count() == 0),
    ]
    rows = [(n, "PASS" if ok else "FAIL") for n, ok in checks]
    save_csv(spark.createDataFrame(rows, "check string, result string"), reports / "reconciliation_checks.csv")
    for name, result in rows:
        log.info("CHECK %-40s %s", name, result)
    failed = [n for n, ok in checks if not ok]
    if failed:
        raise AssertionError(f"Reconciliation failed: {failed}")   # state not saved, batch can be rerun

    watermark = str(tables["orders"].agg(F.max("order_date")).first()[0])
    state["watermark_order_date"] = watermark
    info = {"fingerprint": digest, "upsert": stats, "late_or_corrected_rows": late_rows,
            "fact_rows": fact_rows, "net_sales": str(net), "watermark_after": watermark}
    incremental.save_state(out, state, batch_id, info)
    log.info("=== Batch %s finished: fact_rows=%d net_sales=%s ===", batch_id, fact_rows, net)
    return info
