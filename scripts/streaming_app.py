"""Spark Structured Streaming job for real-time book intelligence."""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys
import time

from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from book_recs.events import Interaction
from book_recs.metrics import aggregate_item_metrics
from book_recs.recommender import RealTimeRecommendationEngine, normalize_als_recommendations


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="book-ratings")
    parser.add_argument("--recommendations-input", default="artifacts/user_recommendations")
    parser.add_argument("--output-dir", default="artifacts/streaming_output")
    parser.add_argument("--checkpoint-dir", default="artifacts/checkpoints/book_stream")
    parser.add_argument("--catalog", default="data/raw/books.csv")
    parser.add_argument("--late-data-minutes", type=int, default=2)
    parser.add_argument("--trigger-seconds", type=int, default=2)
    parser.add_argument("--rating-alert-threshold", type=float, default=4.5)
    parser.add_argument("--min-item-alert-count", type=int, default=3)
    parser.add_argument("--user-activity-threshold", type=int, default=20)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--spark-kafka-package",
        default=(
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.1,"
            "org.apache.kafka:kafka-clients:3.4.1,"
            "org.apache.commons:commons-pool2:2.11.1"
        ),
        help="Spark Kafka connector package. Use an empty string if submitting with --packages yourself.",
    )
    return parser.parse_args()


def load_catalog(path: str) -> dict[int, str]:
    catalog_path = Path(path)
    if not catalog_path.exists():
        return {}
    with catalog_path.open(newline="", encoding="utf-8") as handle:
        return {int(row["item_id"]): row["title"] for row in csv.DictReader(handle)}


def build_spark(shuffle_partitions: int, spark_kafka_package: str) -> SparkSession:
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        raise SystemExit(
            "Java is required for Spark Structured Streaming. Install a JDK and set JAVA_HOME first."
        )
    builder = SparkSession.builder.appName("RealTimeBookRecommendationStreaming").config(
        "spark.sql.shuffle.partitions", str(shuffle_partitions)
    )
    if spark_kafka_package:
        builder = builder.config("spark.jars.packages", spark_kafka_package)
    return builder.getOrCreate()


def event_schema() -> T.StructType:
    return T.StructType(
        [
            T.StructField("user_id", T.IntegerType(), True),
            T.StructField("item_id", T.IntegerType(), True),
            T.StructField("rating", T.DoubleType(), True),
            T.StructField("timestamp", T.StringType(), True),
        ]
    )


def add_trending_score(df):
    variance = F.coalesce(F.col("rating_variance"), F.lit(0.0))
    return df.withColumn(
        "trending_score",
        F.round(
            (F.col("avg_rating") / F.lit(5.0))
            * F.log1p(F.col("interaction_count"))
            * (F.lit(1.0) + F.least(variance, F.lit(2.5)) / F.lit(5.0)),
            4,
        ),
    )


def main() -> None:
    args = parse_args()
    output_dir = Path(args.output_dir)
    checkpoint_dir = Path(args.checkpoint_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    spark = build_spark(args.shuffle_partitions, args.spark_kafka_package)
    spark.sparkContext.setLogLevel("WARN")

    catalog = load_catalog(args.catalog)
    base_recs_df = spark.read.parquet(args.recommendations_input).cache()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .load()
    )

    valid_event_expr = (
        F.col("user_id").isNotNull()
        & F.col("item_id").isNotNull()
        & F.col("rating").between(0.5, 5.0)
        & F.col("event_time").isNotNull()
    )

    parsed = (
        raw_stream.select(
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition"),
            F.col("offset"),
            F.col("key").cast("string").alias("message_key"),
            F.col("value").cast("string").alias("json_value"),
        )
        .withColumn("event", F.from_json("json_value", event_schema()))
        .select("kafka_timestamp", "partition", "offset", "message_key", "json_value", "event.*")
        .withColumn("event_time", F.coalesce(F.to_timestamp("timestamp"), F.col("kafka_timestamp")))
        .withColumn("is_valid", F.coalesce(valid_event_expr, F.lit(False)))
    )

    malformed = (
        parsed.filter(~F.col("is_valid"))
        .withColumn("processed_at", F.current_timestamp())
        .select("processed_at", "partition", "offset", "message_key", "json_value")
    )

    valid = (
        parsed.filter(F.col("is_valid"))
        .select("user_id", "item_id", "rating", "event_time", "partition", "offset")
        .withWatermark("event_time", f"{args.late_data_minutes} minutes")
    )

    item_metrics = add_trending_score(
        valid.groupBy(F.window("event_time", "30 seconds", "10 seconds"), "item_id").agg(
            F.avg("rating").alias("avg_rating"),
            F.count("*").alias("interaction_count"),
            F.variance("rating").alias("rating_variance"),
        )
    )

    user_activity = valid.groupBy(F.window("event_time", "30 seconds", "10 seconds"), "user_id").agg(
        F.count("*").alias("interaction_count")
    )

    item_alerts = (
        item_metrics.filter(
            (F.col("avg_rating") >= args.rating_alert_threshold)
            & (F.col("interaction_count") >= args.min_item_alert_count)
        )
        .select(
            F.lit("ITEM_RATING_SPIKE").alias("alert_type"),
            F.col("item_id").alias("entity_id"),
            F.col("avg_rating").alias("metric_value"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.concat(F.lit("Item "), F.col("item_id"), F.lit(" is trending")).alias("message"),
        )
    )

    user_alerts = (
        user_activity.filter(F.col("interaction_count") >= args.user_activity_threshold)
        .select(
            F.lit("USER_ACTIVITY_SPIKE").alias("alert_type"),
            F.col("user_id").alias("entity_id"),
            F.col("interaction_count").cast("double").alias("metric_value"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.concat(F.lit("User "), F.col("user_id"), F.lit(" activity spike")).alias("message"),
        )
    )
    alerts = item_alerts.unionByName(user_alerts)

    def write_recommendations(batch_df, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return

        started = time.perf_counter()
        users = [row.user_id for row in batch_df.select("user_id").distinct().limit(5000).collect()]
        base_rows = base_recs_df.where(F.col("user_id").isin(users)).collect()
        base_recs = {
            int(row.user_id): normalize_als_recommendations(row.recommendations)
            for row in base_rows
        }

        event_rows = batch_df.select("user_id", "item_id", "rating", "event_time").collect()
        interactions = [
            Interaction(
                user_id=int(row.user_id),
                item_id=int(row.item_id),
                rating=float(row.rating),
                timestamp=row.event_time.replace(tzinfo=timezone.utc),
            )
            for row in event_rows
        ]
        item_metrics_now = aggregate_item_metrics(interactions)
        trending_items = [
            {
                "item_id": metric.item_id,
                "trending_score": metric.trending_score,
                "avg_rating": metric.avg_rating,
                "interaction_count": metric.interaction_count,
            }
            for metric in item_metrics_now[:20]
        ]

        latest_by_user: dict[int, Interaction] = {}
        seen_by_user: dict[int, set[int]] = {}
        for interaction in interactions:
            latest_by_user[interaction.user_id] = interaction
            seen_by_user.setdefault(interaction.user_id, set()).add(interaction.item_id)

        engine = RealTimeRecommendationEngine(base_recs)
        elapsed_ms = (time.perf_counter() - started) * 1000
        output_records = []
        for user_id, latest_event in latest_by_user.items():
            result = engine.recommend(
                user_id=user_id,
                latest_event=latest_event,
                trending_items=trending_items,
                already_seen=seen_by_user[user_id],
                latency_ms=elapsed_ms,
            )
            recs = [
                {
                    "item_id": rec.item_id,
                    "title": catalog.get(rec.item_id, f"Book {rec.item_id}"),
                    "score": rec.score,
                    "reason": rec.reason,
                }
                for rec in result.recommendations
            ]
            output_records.append(
                {
                    "batch_id": batch_id,
                    "user_id": user_id,
                    "recommendations": json.dumps(recs),
                    "recommendation_count": len(recs),
                    "latency_ms": result.latency_ms,
                    "generated_at": result.generated_at.isoformat(),
                }
            )

        if output_records:
            spark.createDataFrame(output_records).write.mode("append").json(str(output_dir / "recommendations"))

    trigger = {"processingTime": f"{args.trigger_seconds} seconds"}
    queries = [
        malformed.writeStream.format("json")
        .option("path", str(output_dir / "malformed"))
        .option("checkpointLocation", str(checkpoint_dir / "malformed"))
        .outputMode("append")
        .trigger(**trigger)
        .start(),
        item_metrics.writeStream.format("json")
        .option("path", str(output_dir / "item_metrics"))
        .option("checkpointLocation", str(checkpoint_dir / "item_metrics"))
        .outputMode("append")
        .trigger(**trigger)
        .start(),
        user_activity.writeStream.format("json")
        .option("path", str(output_dir / "user_activity"))
        .option("checkpointLocation", str(checkpoint_dir / "user_activity"))
        .outputMode("append")
        .trigger(**trigger)
        .start(),
        alerts.writeStream.format("json")
        .option("path", str(output_dir / "alerts"))
        .option("checkpointLocation", str(checkpoint_dir / "alerts"))
        .outputMode("append")
        .trigger(**trigger)
        .start(),
        valid.writeStream.foreachBatch(write_recommendations)
        .option("checkpointLocation", str(checkpoint_dir / "recommendations"))
        .outputMode("append")
        .trigger(**trigger)
        .start(),
    ]

    print(f"Streaming from Kafka topic {args.topic}. Output: {output_dir}")
    spark.streams.awaitAnyTermination()
    for query in queries:
        query.stop()


if __name__ == "__main__":
    main()
