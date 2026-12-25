"""Extension A2 - incremental, idempotent upsert with batch state and watermark. (Owner: Member 4)"""
import hashlib
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from .common import swap_dir

KEYS = {"orders": ["order_id", "product_id"], "customers": ["customer_id"],
        "products": ["product_id"], "payments": ["payment_id"], "deliveries": ["delivery_id"]}


def fingerprint(batch_dir):
    digest = hashlib.md5()
    for path in sorted(batch_dir.glob("*.csv")):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


def load_state(output_dir):
    path = output_dir / "state" / "state.json"
    if path.exists():
        return json.loads(path.read_text())
    return {"batches": {}, "watermark_order_date": None}


def save_state(output_dir, state, batch_id, info):
    info["processed_at"] = datetime.now(timezone.utc).isoformat()
    state["batches"][batch_id] = info
    path = output_dir / "state" / "state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(path)           # state is written last and atomically


def _row_hash(df, keys):
    values = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
              for c in sorted(df.columns) if c not in keys + ["batch_id", "row_hash", "order_month"]]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("\u0001", *values), 256))


def upsert(spark, incoming, output_dir, name, batch_id):
    """Apply only new or changed rows. Re-applying the same rows changes nothing."""
    keys = KEYS[name]
    path = output_dir / "accepted" / name
    incoming = _row_hash(incoming.withColumn("batch_id", F.lit(batch_id)), keys)
    if path.exists():
        existing = spark.read.parquet(str(path))
        delta = incoming.join(existing.select(*keys, "row_hash"), keys + ["row_hash"], "left_anti").cache()
        total = delta.count()
        new = delta.join(existing.select(*keys), keys, "left_anti").count()
        merged = existing.join(delta.select(*keys), keys, "left_anti").unionByName(delta)
    else:
        delta = incoming.cache()
        total = new = delta.count()
        merged = delta
    stats = {"new": new, "changed": total - new}
    if total or not path.exists():
        staging = path.with_name(name + "__staging")
        if name == "orders":
            writer = merged.repartition("order_month").write.partitionBy("order_month")
        else:
            writer = merged.coalesce(1).write
        writer.mode("overwrite").parquet(str(staging))
        swap_dir(spark, staging, path)
    delta.unpersist()
    return stats


def read_accepted(spark, output_dir, name):
    return spark.read.parquet(str(output_dir / "accepted" / name)).drop("row_hash", "batch_id")
