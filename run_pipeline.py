"""Run one batch:  python run_pipeline.py --batch batch_1 [--config config.json] [--force]"""
import argparse

from quickcart.common import get_spark, load_config, setup_logging
from quickcart.pipeline import run_batch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", required=True)
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--force", action="store_true", help="replay the latest batch")
    args = parser.parse_args()
    cfg = load_config(args.config)
    setup_logging(cfg, f"pipeline_{args.batch}")
    spark = get_spark(cfg)
    try:
        run_batch(spark, cfg, args.batch, args.force)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
