"""Download and convert a real Amazon Books ratings subset for the project.

Source dataset:
UCSD Amazon Review Data 2018, Books 5-core JSON.

The raw records contain reviewerID, asin, overall, and unixReviewTime. This
script streams only the number of records needed instead of saving the full
multi-gigabyte source file.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
from urllib.request import Request, urlopen


DEFAULT_URL = (
    "https://mcauleylab.ucsd.edu/public_datasets/data/amazon_v2/"
    "categoryFilesSmall/Books_5.json.gz"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--records", type=int, default=525_000)
    parser.add_argument("--output", default="data/raw/book_ratings.csv")
    parser.add_argument("--catalog", default="data/raw/books.csv")
    parser.add_argument("--mapping", default="data/raw/amazon_id_mapping.json")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    output_path = Path(args.output)
    catalog_path = Path(args.catalog)
    mapping_path = Path(args.mapping)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    mapping_path.parent.mkdir(parents=True, exist_ok=True)

    user_ids: dict[str, int] = {}
    item_ids: dict[str, int] = {}
    written = 0

    request = Request(args.url, headers={"User-Agent": "Mozilla/5.0"})
    with urlopen(request, timeout=60) as response:
        with gzip.GzipFile(fileobj=response) as gz:
            with output_path.open("w", newline="", encoding="utf-8") as ratings_handle:
                writer = csv.writer(ratings_handle)
                writer.writerow(["user_id", "item_id", "rating", "timestamp"])

                for raw_line in gz:
                    if written >= args.records:
                        break
                    record = json.loads(raw_line.decode("utf-8"))
                    reviewer_id = record.get("reviewerID")
                    asin = record.get("asin")
                    rating = record.get("overall")
                    unix_time = record.get("unixReviewTime")
                    if not reviewer_id or not asin or rating is None or unix_time is None:
                        continue

                    if reviewer_id not in user_ids:
                        user_ids[reviewer_id] = len(user_ids) + 1
                    if asin not in item_ids:
                        item_ids[asin] = len(item_ids) + 1

                    timestamp = datetime.fromtimestamp(int(unix_time), tz=timezone.utc).isoformat()
                    writer.writerow([user_ids[reviewer_id], item_ids[asin], float(rating), timestamp])
                    written += 1

                    if written % 50_000 == 0:
                        print(f"Converted {written:,} Amazon Books ratings")

    with catalog_path.open("w", newline="", encoding="utf-8") as catalog_handle:
        writer = csv.writer(catalog_handle)
        writer.writerow(["item_id", "title", "author", "genre", "asin"])
        for asin, item_id in sorted(item_ids.items(), key=lambda pair: pair[1]):
            writer.writerow([item_id, f"Amazon Book {asin}", "Unknown", "Books", asin])

    mapping_path.write_text(
        json.dumps(
            {
                "source": args.url,
                "records": written,
                "users": len(user_ids),
                "items": len(item_ids),
                "user_id_map": user_ids,
                "item_id_map": item_ids,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print(f"Wrote {written:,} ratings to {output_path}")
    print(f"Wrote {len(item_ids):,} book records to {catalog_path}")
    print(f"Wrote ID mapping to {mapping_path}")


if __name__ == "__main__":
    main()
