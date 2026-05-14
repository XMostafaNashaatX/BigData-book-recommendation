"""Serve a tiny near-real-time dashboard over Spark streaming output JSON."""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlparse


HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Book Stream Intelligence</title>
  <style>
    :root { color-scheme: light; font-family: Arial, sans-serif; }
    body { margin: 0; background: #f5f7fb; color: #18202f; }
    header { padding: 18px 24px; background: #ffffff; border-bottom: 1px solid #d8deea; }
    h1 { margin: 0; font-size: 24px; letter-spacing: 0; }
    main { display: grid; grid-template-columns: repeat(2, minmax(280px, 1fr)); gap: 16px; padding: 16px; }
    section { background: #ffffff; border: 1px solid #d8deea; border-radius: 8px; padding: 14px; min-height: 220px; }
    h2 { margin: 0 0 10px; font-size: 16px; letter-spacing: 0; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { text-align: left; padding: 8px 6px; border-bottom: 1px solid #e7ebf3; vertical-align: top; }
    th { color: #506078; font-weight: 700; }
    .status { color: #506078; font-size: 13px; margin-top: 4px; }
    @media (max-width: 760px) { main { grid-template-columns: 1fr; } }
  </style>
</head>
<body>
  <header>
    <h1>Book Stream Intelligence</h1>
    <div class="status" id="status">Waiting for streaming output...</div>
  </header>
  <main>
    <section><h2>Recommendations</h2><table id="recommendations"></table></section>
    <section><h2>Trending Items</h2><table id="item_metrics"></table></section>
    <section><h2>User Activity</h2><table id="user_activity"></table></section>
    <section><h2>Alerts</h2><table id="alerts"></table></section>
  </main>
  <script>
    const endpoints = ["recommendations", "item_metrics", "user_activity", "alerts"];
    function table(id, rows) {
      const el = document.getElementById(id);
      if (!rows.length) { el.innerHTML = "<tbody><tr><td>No records yet</td></tr></tbody>"; return; }
      const keys = Object.keys(rows[0]).slice(0, 5);
      el.innerHTML = "<thead><tr>" + keys.map(k => `<th>${k}</th>`).join("") + "</tr></thead>" +
        "<tbody>" + rows.map(row => "<tr>" + keys.map(k => `<td>${String(row[k] ?? "").slice(0, 160)}</td>`).join("") + "</tr>").join("") + "</tbody>";
    }
    async function refresh() {
      const loaded = [];
      for (const name of endpoints) {
        const response = await fetch(`/api/${name}`);
        const rows = await response.json();
        table(name, rows);
        loaded.push(`${name}: ${rows.length}`);
      }
      document.getElementById("status").textContent = `Updated ${new Date().toLocaleTimeString()} | ${loaded.join(" | ")}`;
    }
    refresh();
    setInterval(refresh, 2000);
  </script>
</body>
</html>
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", default="artifacts/streaming_output")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--limit", type=int, default=20)
    return parser.parse_args()


def read_json_lines(path: Path, limit: int) -> list[dict]:
    records = []
    if not path.exists():
        return records
    for file_path in sorted(path.rglob("*.json"), key=lambda item: item.stat().st_mtime, reverse=True):
        with file_path.open(encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
                    if len(records) >= limit:
                        return records
    return records


def make_handler(output_dir: Path, limit: int):
    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/":
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(HTML.encode("utf-8"))
                return

            if parsed.path.startswith("/api/"):
                name = parsed.path.split("/")[-1]
                safe_names = {"recommendations", "item_metrics", "user_activity", "alerts"}
                if name not in safe_names:
                    self.send_error(404)
                    return
                rows = read_json_lines(output_dir / name, limit)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(rows).encode("utf-8"))
                return

            self.send_error(404)

        def log_message(self, format, *args):
            return

    return DashboardHandler


def main() -> None:
    args = parse_args()
    output_dir = Path(args.output_dir)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(output_dir, args.limit))
    print(f"Dashboard: http://{args.host}:{args.port}")
    print(f"Reading streaming output from {output_dir}")
    server.serve_forever()


if __name__ == "__main__":
    main()
