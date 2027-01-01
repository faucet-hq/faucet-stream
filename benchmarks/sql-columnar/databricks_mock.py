#!/usr/bin/env python3
"""A local stand-in for the Databricks Statement Execution API (EXTERNAL_LINKS + JSON_ARRAY).

Serves the same wide table the other sources use, every cell a JSON string as
the real service renders it.  This is a MOCK: it exercises the CLI's real
HTTP, JSON and decode path end to end, but there is no warehouse, no network
latency and no cloud-storage hop, so any speed-up measured against it is an
upper bound, not a measurement of the service.
"""
import json
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

CHUNK = 100_000
COLUMNS = [("id", "LONG"), ("small_value", "SHORT"), ("int_value", "INT"), ("big_value", "LONG"),
           ("amount", "DECIMAL"), ("ratio", "DOUBLE"), ("short_text", "STRING"), ("long_text", "STRING"),
           ("happened_at", "TIMESTAMP"), ("happened_on", "DATE"), ("active", "BOOLEAN")]


def chunk_rows(start, stop):
    import datetime
    import hashlib
    base = datetime.datetime(2020, 1, 1)
    day0 = datetime.date(2020, 1, 1)
    out = []
    for n in range(start, stop + 1):
        out.append([str(n), str(n % 30000), str(n % 2000000000), str(n * 1000000007),
                    f"{n / 10000:.4f}" if n % 17 else None,
                    "NaN" if n % 997 == 0 else repr(n * 0.125),
                    hashlib.md5(str(n).encode()).hexdigest(),
                    hashlib.md5(str(n * 17).encode()).hexdigest() * 4 if n % 11 else None,
                    (base + datetime.timedelta(seconds=n)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    (day0 + datetime.timedelta(days=n % 1825)).isoformat(),
                    "true" if n % 3 == 0 else "false"])
    return out


def main():
    rows, port, tmp = int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3])
    chunks = (rows + CHUNK - 1) // CHUNK
    for i in range(chunks):
        data = chunk_rows(i * CHUNK + 1, min(rows, (i + 1) * CHUNK))
        (tmp / f"chunk{i}.json").write_text(json.dumps(data))
    manifest = {"format": "JSON_ARRAY", "total_row_count": rows, "total_chunk_count": chunks,
                "schema": {"column_count": len(COLUMNS), "columns": [
                    {"name": n, "position": i, "type_name": t} for i, (n, t) in enumerate(COLUMNS)]}}

    def link(i):
        count = min(CHUNK, rows - i * CHUNK)
        entry = {"chunk_index": i, "row_offset": i * CHUNK, "row_count": count,
                 "external_link": f"http://127.0.0.1:{port}/data/{i}"}
        if i + 1 < chunks:
            entry["next_chunk_index"] = i + 1
            entry["next_chunk_internal_link"] = f"/api/2.0/sql/statements/s1/result/chunks/{i + 1}"
        return entry

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def send(self, body: bytes):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            first = link(0)
            self.send(json.dumps({"statement_id": "s1", "status": {"state": "SUCCEEDED"}, "manifest": manifest,
                                  "result": {"external_links": [first]}}).encode())

        def do_GET(self):
            if self.path.startswith("/data/"):
                self.send((tmp / f"chunk{int(self.path.rsplit('/', 1)[1])}.json").read_bytes())
            elif "/result/chunks/" in self.path:
                self.send(json.dumps({"external_links": [link(int(self.path.rsplit('/', 1)[1]))]}).encode())
            else:
                self.send(json.dumps({"statement_id": "s1", "status": {"state": "SUCCEEDED"}}).encode())

    srv = ThreadingHTTPServer(("127.0.0.1", port), H)
    print("ready", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
