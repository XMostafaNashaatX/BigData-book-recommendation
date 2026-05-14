# Real-Time Book Recommendation System

Domain: books  
Focus: real-time intelligence

This project implements the Mini Project 3 system from the assignment brief:

- Batch ML with Spark MLlib ALS for Top-5 book recommendations.
- Kafka producer that streams live book rating events.
- Spark Structured Streaming app for window analytics, malformed record handling, watermarking, alerts, and live recommendation blending.
- Optional near-real-time dashboard over the streaming JSON outputs.

## Project Structure

```text
src/book_recs/                     reusable validation, metrics, and recommendation logic
scripts/download_amazon_books_subset.py
scripts/train_als.py               Spark ALS preprocessing, training, RMSE, tuning, saved recs
scripts/create_kafka_topic.py      creates book-ratings with 2+ partitions
scripts/kafka_producer.py          Python Kafka producer
scripts/streaming_app.py           Spark Structured Streaming application
scripts/dashboard_server.py        optional dashboard
docs/PROJECT_REPORT.md             report content for submission
tests/                             local unit tests
```

## Setup

Install Python dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e .
```

Spark jobs require Java and, on native Windows, `winutils.exe` under `C:\hadoop\bin`.

Use the native Windows guide for the full run:
[docs/WINDOWS_NATIVE_RUN.md](docs/WINDOWS_NATIVE_RUN.md).

## 1. Download Real Book Ratings Dataset

Recommended dataset: UCSD Amazon Review Data 2018, Books 5-core. It has real
Amazon book reviews, ratings, and Unix timestamps. The project script streams a
525K-record subset and converts it into the assignment schema:
`user_id,item_id,rating,timestamp`.

```powershell
python scripts/download_amazon_books_subset.py `
  --records 525000 `
  --output data/raw/book_ratings.csv `
  --catalog data/raw/books.csv
```

Source: https://cseweb.ucsd.edu/~jmcauley/datasets/amazon_v2/

## 2. Train ALS Model

```powershell
python scripts/train_als.py `
  --input data/raw/book_ratings.csv `
  --model-dir artifacts/als_model `
  --recommendations-output artifacts/user_recommendations `
  --metrics-output artifacts/als_metrics.json
```

If RMSE is above `1.5`, the script tunes `rank` and `regParam` and saves the best model.

## 3. Start Kafka and Create Topic

Install and start Kafka directly on Windows using [docs/WINDOWS_NATIVE_RUN.md](docs/WINDOWS_NATIVE_RUN.md), then create the topic:

```powershell
python scripts/create_kafka_topic.py --topic book-ratings --partitions 2
```

Partitioning strategy: events are keyed by `user_id`, which keeps each user's events ordered while allowing Kafka and Spark to process multiple users in parallel.

## 4. Run Spark Streaming

```powershell
python scripts/streaming_app.py `
  --topic book-ratings `
  --recommendations-input artifacts/user_recommendations `
  --output-dir artifacts/streaming_output `
  --checkpoint-dir artifacts/checkpoints/book_stream `
  --trigger-seconds 2
```

The streaming app writes:

- `artifacts/streaming_output/item_metrics`
- `artifacts/streaming_output/user_activity`
- `artifacts/streaming_output/alerts`
- `artifacts/streaming_output/recommendations`
- `artifacts/streaming_output/malformed`

## 5. Start Producer

```powershell
python scripts/kafka_producer.py `
  --input data/raw/book_ratings.csv `
  --topic book-ratings `
  --rate-per-second 20 `
  --shuffle `
  --live-clock
```

## 6. Optional Dashboard

```powershell
python scripts/dashboard_server.py --output-dir artifacts/streaming_output --port 8050
```

Open [http://127.0.0.1:8050](http://127.0.0.1:8050).

## Test

```powershell
pytest
```

The tests validate event parsing, invalid record handling, custom trending metrics, alerts, and dynamic recommendation blending.
