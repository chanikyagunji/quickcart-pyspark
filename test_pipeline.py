"""End-to-end tests:  python -m pytest -q   (needs PySpark and Java)"""
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from independent_check import check                      # noqa: E402
from quickcart.common import get_spark, load_config      # noqa: E402
from quickcart.pipeline import run_batch                 # noqa: E402
from quickcart.quality import clean_orders, issue_counts  # noqa: E402
from quickcart.ingest import read_dataset                # noqa: E402


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    cfg = load_config(ROOT / "config.json")
    cfg["output_dir"] = tmp_path_factory.mktemp("output")
    spark = get_spark(cfg)
    yield spark, cfg
    spark.stop()


def test_spark_matches_independent_oracle(env):
    spark, cfg = env
    path = cfg["input_dir"] / "batch_1" / "orders.csv"
    expected = check(path)
    accepted, rejected = clean_orders(read_dataset(spark, path, "orders"))
    assert accepted.count() == expected["accepted_rows"]
    assert rejected.count() == expected["rejected_rows"]
    assert accepted.agg({"net_sales": "sum"}).first()[0] == Decimal(expected["net_sales"])
    got = {r["issue"]: r["rows"] for r in issue_counts(rejected, "orders").collect()}
    assert got == expected["issues"]


def test_batches_are_idempotent(env):
    spark, cfg = env
    run_batch(spark, cfg, "batch_1")
    second = run_batch(spark, cfg, "batch_2")
    assert second["upsert"]["orders"]["changed"] == 100
    assert run_batch(spark, cfg, "batch_2")["skipped"]
    replay = run_batch(spark, cfg, "batch_2", force=True)
    assert replay["upsert"]["orders"] == {"new": 0, "changed": 0}
    assert (replay["fact_rows"], replay["net_sales"]) == (second["fact_rows"], second["net_sales"])
