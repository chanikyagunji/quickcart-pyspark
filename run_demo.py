"""Full demonstration from a clean state: batch 1, batch 2, reruns (A2 proof), performance lab."""
import shutil

from performance_lab import run_lab
from quickcart.common import get_spark, load_config, log, save_csv, setup_logging
from quickcart.pipeline import run_batch


def main():
    cfg = load_config("config.json")
    shutil.rmtree(cfg["output_dir"], ignore_errors=True)
    setup_logging(cfg, "demo")
    spark = get_spark(cfg)
    fact_path = str(cfg["output_dir"] / "curated" / "fact_order_lines")
    evidence = []

    def step(label, batch, force=False):
        info = run_batch(spark, cfg, batch, force)
        spark.catalog.clearCache()
        fact = spark.read.parquet(fact_path)
        changes = info.get("upsert", {}).get("orders", {"new": 0, "changed": 0})
        evidence.append((label, bool(info.get("skipped")), changes["new"], changes["changed"],
                         fact.count(), str(fact.agg({"net_sales": "sum"}).first()[0])))

    try:
        step("1 first load", "batch_1")
        step("2 second batch", "batch_2")
        step("3 rerun same batch", "batch_2")
        step("4 forced replay", "batch_2", force=True)
        report = spark.createDataFrame(
            evidence, "run string, skipped boolean, new_lines long, changed_lines long, "
                      "fact_rows long, net_sales string")
        save_csv(report, cfg["output_dir"] / "reports" / "idempotency_evidence.csv")
        report.show(truncate=False)
        assert evidence[1][4:] == evidence[2][4:] == evidence[3][4:], "rerun changed the results"
        log.info("Idempotency proven. Starting performance lab")
        run_lab(spark, cfg)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
