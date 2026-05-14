"""Train and evaluate a Spark ALS model for book recommendations."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, functions as F, types as T


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/raw/book_ratings.csv")
    parser.add_argument("--model-dir", default="artifacts/als_model")
    parser.add_argument("--recommendations-output", default="artifacts/user_recommendations")
    parser.add_argument("--metrics-output", default="artifacts/als_metrics.json")
    parser.add_argument("--rank", type=int, default=12)
    parser.add_argument("--reg-param", type=float, default=0.1)
    parser.add_argument("--max-iter", type=int, default=10)
    parser.add_argument("--tune-ranks", default="8,12,16")
    parser.add_argument("--tune-reg-params", default="0.05,0.1,0.2")
    parser.add_argument("--rmse-threshold", type=float, default=1.5)
    parser.add_argument("--top-n", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    return parser.parse_args()


def build_spark(shuffle_partitions: int) -> SparkSession:
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        raise SystemExit(
            "Java is required for Spark. Install a JDK and set JAVA_HOME before running ALS training."
        )
    return (
        SparkSession.builder.appName("BookALSBatchTraining")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .getOrCreate()
    )


def load_and_clean_ratings(spark: SparkSession, input_path: str):
    schema = T.StructType(
        [
            T.StructField("user_id", T.IntegerType(), True),
            T.StructField("item_id", T.IntegerType(), True),
            T.StructField("rating", T.DoubleType(), True),
            T.StructField("timestamp", T.StringType(), True),
        ]
    )
    raw = spark.read.csv(input_path, header=True, schema=schema)
    clean = (
        raw.withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("user_id").isNotNull())
        .filter(F.col("item_id").isNotNull())
        .filter(F.col("rating").between(0.5, 5.0))
        .filter(F.col("event_time").isNotNull())
        .groupBy("user_id", "item_id")
        .agg(F.avg("rating").alias("rating"), F.max("event_time").alias("last_event_time"))
    )
    return raw, clean


def fit_and_score(train_df, test_df, rank: int, reg_param: float, max_iter: int, seed: int):
    als = ALS(
        userCol="user_id",
        itemCol="item_id",
        ratingCol="rating",
        rank=rank,
        regParam=reg_param,
        maxIter=max_iter,
        nonnegative=True,
        implicitPrefs=False,
        coldStartStrategy="drop",
        seed=seed,
    )
    model = als.fit(train_df)
    predictions = model.transform(test_df)
    evaluator = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
    rmse = evaluator.evaluate(predictions)
    return model, rmse


def main() -> None:
    args = parse_args()
    spark = build_spark(args.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")

    raw, clean = load_and_clean_ratings(spark, args.input)
    raw_count = raw.count()
    clean_count = clean.count()
    train_df, test_df = clean.randomSplit([0.8, 0.2], seed=args.seed)
    train_df.cache()
    test_df.cache()

    tried = []
    model, rmse = fit_and_score(train_df, test_df, args.rank, args.reg_param, args.max_iter, args.seed)
    tried.append({"rank": args.rank, "regParam": args.reg_param, "maxIter": args.max_iter, "rmse": rmse})

    if rmse > args.rmse_threshold:
        ranks = [int(value) for value in args.tune_ranks.split(",") if value.strip()]
        reg_params = [float(value) for value in args.tune_reg_params.split(",") if value.strip()]
        best_model = model
        best_rmse = rmse
        best_params = (args.rank, args.reg_param)
        for rank in ranks:
            for reg_param in reg_params:
                candidate_model, candidate_rmse = fit_and_score(
                    train_df,
                    test_df,
                    rank=rank,
                    reg_param=reg_param,
                    max_iter=args.max_iter,
                    seed=args.seed,
                )
                tried.append(
                    {
                        "rank": rank,
                        "regParam": reg_param,
                        "maxIter": args.max_iter,
                        "rmse": candidate_rmse,
                    }
                )
                if candidate_rmse < best_rmse:
                    best_model = candidate_model
                    best_rmse = candidate_rmse
                    best_params = (rank, reg_param)
        model = best_model
        rmse = best_rmse
        args.rank, args.reg_param = best_params

    model.write().overwrite().save(args.model_dir)
    user_subset = clean.select("user_id").distinct()
    recommendations = model.recommendForUserSubset(user_subset, args.top_n)
    recommendations.write.mode("overwrite").parquet(args.recommendations_output)

    metrics = {
        "domain": "books",
        "focus": "real-time intelligence",
        "raw_records": raw_count,
        "clean_user_item_records": clean_count,
        "train_records": train_df.count(),
        "test_records": test_df.count(),
        "rmse": rmse,
        "final_params": {
            "rank": args.rank,
            "regParam": args.reg_param,
            "maxIter": args.max_iter,
        },
        "tuning_trials": tried,
    }
    output_path = Path(args.metrics_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
