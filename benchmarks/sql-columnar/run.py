#!/usr/bin/env python3
"""Row path vs opt-in scalar columnar read, per SQL source, source to local Parquet.

One source per invocation: start a throwaway container (or open an embedded
file), load a wide synthetic table, run the CLI with `columnar: false` and
`columnar: true` (one warm-up plus N timed runs in rotating order, peak RSS via
/usr/bin/time), check the two Parquet outputs match value for value, print the
result and remove the container.  See README.md for the method and the gate.
"""
import argparse
import json
import os
import platform
import re
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PAGE = 65_536
COLS = ["id", "small_value", "int_value", "big_value", "amount", "ratio",
        "short_text", "long_text", "happened_at", "happened_on", "active"]
# A fresh password per run (alphanumeric, so every client and URL takes it as is):
# the containers are throwaway, but a fixed, published password would let anything
# that reaches a bound port in.
PASSWORD = "Bn" + secrets.token_hex(10) + "A1"


def sh(cmd, stdin=None, check=True, timeout=None):
    r = subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{cmd[:6]} failed ({r.returncode}): {r.stdout[-800:]} {r.stderr[-800:]}")
    return r


def docker_cmd(name, image, ports, env=(), extra=()):
    """The `docker run` arguments: every published port binds to loopback only."""
    cmd = ["docker", "run", "-d", "--name", name]
    for p in ports:
        host_port_only = p.count(":") == 1
        cmd += ["-p", f"127.0.0.1:{p}" if host_port_only else p]
    for e in env:
        cmd += ["-e", e]
    cmd += list(extra) + [image]
    return cmd


def docker_run(name, image, ports, env=(), extra=()):
    sh(["docker", "rm", "-f", name], check=False)
    sh(docker_cmd(name, image, ports, env, extra))


def wait_for(probe, what, seconds=600):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if probe():
                return
        except Exception:
            pass
        time.sleep(3)
    raise RuntimeError(f"{what} did not become ready")


# ----- per source definitions ------------------------------------------------
# Each returns a dict: container (name or None), start(), load(rows), config(rows) -> source config.

def pg_sql(rows):
    return f"""
DROP TABLE IF EXISTS bench;
CREATE UNLOGGED TABLE bench AS
SELECT n::bigint AS id,
       (n % 30000)::smallint AS small_value,
       (n % 2000000000)::integer AS int_value,
       (n::bigint * 1000000007) AS big_value,
       CASE WHEN n % 17 <> 0 THEN (n / 10000.0)::numeric(18,4) END AS amount,
       CASE WHEN n % 997 = 0 THEN 'NaN'::double precision ELSE (n * 0.125)::double precision END AS ratio,
       md5(n::text) AS short_text,
       CASE WHEN n % 11 <> 0 THEN repeat(md5((n * 17)::text), 4) END AS long_text,
       TIMESTAMPTZ '2020-01-01 00:00:00+00' + n * INTERVAL '1 second' AS happened_at,
       DATE '2020-01-01' + (n % 1825) AS happened_on,
       n % 3 = 0 AS active
FROM generate_series(1, {rows}) AS g(n);
ALTER TABLE bench ADD PRIMARY KEY (id);
ANALYZE bench;
"""


class Postgres:
    container = "colbench-pg"
    image = "postgres:17"
    label = "PostgreSQL 17 (container)"
    kind = "real"

    def start(self):
        docker_run(self.container, self.image, ["55432:5432"], [f"POSTGRES_PASSWORD={PASSWORD}"],
                   ["--shm-size=1g"])
        wait_for(lambda: sh(["docker", "exec", self.container, "pg_isready", "-U", "postgres"], check=False).returncode == 0
                 and sh(["docker", "exec", self.container, "psql", "-U", "postgres", "-c", "select 1"], check=False).returncode == 0,
                 "postgres")

    def load(self, rows):
        sh(["docker", "exec", "-i", self.container, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1"],
           stdin=pg_sql(rows))

    def source(self, query):
        return {"type": "postgres", "config": {"connection_url": f"postgresql://postgres:{PASSWORD}@127.0.0.1:55432/postgres",
                                               "query": query, "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(COLS)} FROM bench ORDER BY id"


class Redshift(Postgres):
    container = "colbench-pg-rs"
    label = "Redshift source wire path against PostgreSQL 17 (PROXY: not Redshift)"
    kind = "proxy"

    def start(self):
        docker_run(self.container, self.image, ["55433:5432"], [f"POSTGRES_PASSWORD={PASSWORD}"], ["--shm-size=1g"])
        wait_for(lambda: sh(["docker", "exec", self.container, "psql", "-U", "postgres", "-c", "select 1"], check=False).returncode == 0,
                 "postgres")

    def source(self, query):
        return {"type": "redshift", "config": {
            "host": "127.0.0.1", "port": 55433, "database": "postgres", "user": "postgres", "tls": False,
            "credentials": {"type": "password", "config": {"password": PASSWORD}},
            "query": query, "batch_size": PAGE}}


class Mysql:
    container = "colbench-mysql"
    image = "mysql:8.4"
    label = "MySQL 8.4 (container)"
    kind = "real"

    def start(self):
        docker_run(self.container, self.image, ["53306:3306"],
                   [f"MYSQL_ROOT_PASSWORD={PASSWORD}", "MYSQL_DATABASE=bench"])
        wait_for(lambda: sh(["docker", "exec", self.container, "mysql", "-uroot", f"-p{PASSWORD}", "-h127.0.0.1", "bench", "-e", "select 1"],
                            check=False).returncode == 0, "mysql")

    def load(self, rows):
        sql = f"""
DROP TABLE IF EXISTS bench;
CREATE TABLE bench (id BIGINT PRIMARY KEY, small_value SMALLINT, int_value INT, big_value BIGINT,
  amount DECIMAL(18,4) NULL, ratio DOUBLE, short_text VARCHAR(32), long_text VARCHAR(160) NULL,
  happened_at DATETIME(6), happened_on DATE, active BOOLEAN);
SET SESSION cte_max_recursion_depth = {rows + 10};
INSERT INTO bench
WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {rows})
SELECT n, n % 30000, n % 2000000000, n * 1000000007,
       CASE WHEN n % 17 <> 0 THEN n / 10000.0 END, n * 0.125, MD5(n),
       CASE WHEN n % 11 <> 0 THEN REPEAT(MD5(n * 17), 4) END,
       TIMESTAMP('2020-01-01 00:00:00') + INTERVAL n SECOND,
       DATE_ADD('2020-01-01', INTERVAL (n % 1825) DAY), n % 3 = 0
FROM s;
ANALYZE TABLE bench;
"""
        sh(["docker", "exec", "-i", self.container, "mysql", "-uroot", f"-p{PASSWORD}", "-h127.0.0.1", "bench"], stdin=sql)

    def source(self, query):
        return {"type": "mysql", "config": {"connection_url": f"mysql://root:{PASSWORD}@127.0.0.1:53306/bench",
                                            "query": query, "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(COLS)} FROM bench ORDER BY id"


class Mssql:
    container = "colbench-mssql"
    image = "mcr.microsoft.com/mssql/server:2022-CU14-ubuntu-22.04"
    label = "SQL Server 2022 CU14 (container, amd64 under emulation)"
    kind = "real"
    sqlcmd = ["/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "sa", "-P", PASSWORD]

    def start(self):
        docker_run(self.container, self.image, ["51433:1433"],
                   ["ACCEPT_EULA=Y", f"MSSQL_SA_PASSWORD={PASSWORD}"])
        wait_for(lambda: sh(["docker", "exec", self.container, *self.sqlcmd, "-Q", "select 1"], check=False).returncode == 0,
                 "mssql", 900)

    def load(self, rows):
        sql = f"""
IF DB_ID('bench') IS NOT NULL DROP DATABASE bench;
CREATE DATABASE bench;
GO
USE bench;
CREATE TABLE dbo.bench (id BIGINT PRIMARY KEY, small_value SMALLINT, int_value INT, big_value BIGINT,
  amount DECIMAL(18,4) NULL, ratio FLOAT, short_text VARCHAR(32), long_text VARCHAR(160) NULL,
  happened_at DATETIME2(6), happened_on DATE, active BIT);
GO
INSERT INTO dbo.bench WITH (TABLOCK)
SELECT n, n % 30000, n % 2000000000, CAST(n AS BIGINT) * 1000000007,
  CASE WHEN n % 17 <> 0 THEN CAST(n / 10000.0 AS DECIMAL(18,4)) END, n * 0.125,
  LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', CAST(n AS VARCHAR(20))), 2)),
  CASE WHEN n % 11 <> 0 THEN REPLICATE(LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', CAST(n * 17 AS VARCHAR(20))), 2)), 4) END,
  DATEADD(SECOND, n, CAST('2020-01-01T00:00:00' AS DATETIME2(6))),
  DATEADD(DAY, n % 1825, CAST('2020-01-01' AS DATE)), CASE WHEN n % 3 = 0 THEN 1 ELSE 0 END
FROM (SELECT TOP ({rows}) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS BIGINT) AS n
      FROM sys.all_columns a CROSS JOIN sys.all_columns b CROSS JOIN sys.all_columns c) t;
GO
"""
        sh(["docker", "exec", "-i", self.container, *self.sqlcmd, "-b", "-i", "/dev/stdin"], stdin=sql, timeout=3600)

    def source(self, query):
        return {"type": "mssql", "config": {"connection_url": f"mssql://sa:{PASSWORD}@127.0.0.1:51433/bench",
                                            "tls": {"type": "trust_server_certificate"},
                                            "query": query, "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(COLS)} FROM dbo.bench ORDER BY id"


class Clickhouse:
    container = "colbench-ch"
    image = "clickhouse/clickhouse-server:23.3.8.21-alpine"
    label = "ClickHouse 23.3.8 (container); Decimal and Float columns omitted, they read on rows by design"
    kind = "real"
    cols = [c for c in COLS if c not in ("ratio", "amount")]

    def start(self):
        docker_run(self.container, self.image, ["58123:8123"],
                   ["CLICKHOUSE_USER=default", "CLICKHOUSE_PASSWORD=", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1"])
        wait_for(lambda: sh(["docker", "exec", self.container, "clickhouse-client", "-q", "select 1"], check=False).returncode == 0,
                 "clickhouse")

    def load(self, rows):
        sql = f"""
DROP TABLE IF EXISTS bench;
CREATE TABLE bench (id Int64, small_value Int16, int_value Int32, big_value Int64,
  amount Nullable(Decimal(18,4)), short_text String, long_text Nullable(String),
  happened_at DateTime64(6, 'UTC'), happened_on Date, active Bool) ENGINE = MergeTree ORDER BY id;
INSERT INTO bench
SELECT n, toInt16(n % 30000), toInt32(n % 2000000000), toInt64(n) * 1000000007,
  if(n % 17 != 0, toDecimal64(n / 10000, 4), NULL), lower(hex(MD5(toString(n)))),
  if(n % 11 != 0, repeat(lower(hex(MD5(toString(n * 17)))), 4), NULL),
  toDateTime64('2020-01-01 00:00:00', 6, 'UTC') + n, toDate('2020-01-01') + (n % 1825), n % 3 = 0
FROM (SELECT number + 1 AS n FROM numbers({rows}));
OPTIMIZE TABLE bench FINAL;
"""
        sh(["docker", "exec", "-i", self.container, "clickhouse-client", "--multiquery"], stdin=sql, timeout=3600)

    def source(self, query):
        return {"type": "clickhouse", "config": {"url": "http://127.0.0.1:58123", "query": query, "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(self.cols)} FROM bench ORDER BY id"


class Oracle:
    container = "colbench-ora"
    image = "gvenzl/oracle-free:23-slim"
    label = "Oracle Free 23 (container, arm64) via Instant Client 23.3; decimal column omitted, it reads on rows by design"
    kind = "real"
    cols = [c for c in COLS if c != "amount"]

    def start(self):
        docker_run(self.container, self.image, ["51521:1521"],
                   [f"ORACLE_PASSWORD={PASSWORD}", "APP_USER=app", f"APP_USER_PASSWORD={PASSWORD}"])
        wait_for(lambda: sh(["docker", "exec", "-i", self.container, "sqlplus", "-s", f"app/{PASSWORD}@//localhost/FREEPDB1"],
                            stdin="select 1 from dual;\nexit\n", check=False).stdout.strip().endswith("1"),
                 "oracle", 900)

    def load(self, rows):
        sql = f"""
WHENEVER SQLERROR EXIT FAILURE
SET TIMING OFF
BEGIN EXECUTE IMMEDIATE 'DROP TABLE bench PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;
/
CREATE TABLE bench (id NUMBER(18) PRIMARY KEY, small_value NUMBER(5), int_value NUMBER(10), big_value NUMBER(18),
  amount NUMBER(18,4), ratio BINARY_DOUBLE, short_text VARCHAR2(32), long_text VARCHAR2(160),
  happened_at TIMESTAMP(6), happened_on DATE, active NUMBER(1));
INSERT /*+ APPEND */ INTO bench
SELECT n, MOD(n, 30000), MOD(n, 2000000000), n * 1000000007,
  CASE WHEN MOD(n, 17) <> 0 THEN n / 10000 END,
  CASE WHEN MOD(n, 997) = 0 THEN BINARY_DOUBLE_NAN ELSE n * 0.125 END,
  LOWER(RAWTOHEX(STANDARD_HASH(TO_CHAR(n), 'MD5'))),
  CASE WHEN MOD(n, 11) <> 0 THEN RPAD(LOWER(RAWTOHEX(STANDARD_HASH(TO_CHAR(n * 17), 'MD5'))), 128, 'x') END,
  TIMESTAMP '2020-01-01 00:00:00' + NUMTODSINTERVAL(n, 'SECOND'),
  DATE '2020-01-01' + MOD(n, 1825), CASE WHEN MOD(n, 3) = 0 THEN 1 ELSE 0 END
FROM (SELECT (a.l - 1) * 2000 + b.l AS n FROM (SELECT LEVEL l FROM dual CONNECT BY LEVEL <= {max(1, rows // 2000)}) a,
      (SELECT LEVEL l FROM dual CONNECT BY LEVEL <= 2000) b);
COMMIT;
EXEC DBMS_STATS.GATHER_TABLE_STATS(USER, 'BENCH');
EXIT
"""
        sh(["docker", "exec", "-i", self.container, "sqlplus", "-s", f"app/{PASSWORD}@//localhost/FREEPDB1"], stdin=sql, timeout=3600)

    def source(self, query):
        return {"type": "oracle", "config": {"host": "127.0.0.1", "port": 51521, "service_name": "FREEPDB1",
                                             "username": "app", "password": PASSWORD, "query": query, "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(c.upper() for c in self.cols)} FROM BENCH ORDER BY ID"


class Spanner:
    container = "colbench-spanner"
    image = "gcr.io/cloud-spanner-emulator/emulator:1.5.59"
    label = "Cloud Spanner emulator 1.5.59 (EMULATOR: gRPC path real, server is not Spanner)"
    kind = "emulator"
    default_rows = 1_000_000

    def start(self):
        docker_run(self.container, self.image, ["59010:9010"])
        time.sleep(5)

    def load(self, rows):
        os.environ["SPANNER_EMULATOR_HOST"] = "127.0.0.1:59010"
        from google.api_core.exceptions import AlreadyExists
        from google.auth.credentials import AnonymousCredentials
        from google.cloud import spanner
        client = spanner.Client(project="bench", credentials=AnonymousCredentials())
        inst = client.instance("bench-inst", configuration_name="projects/bench/instanceConfigs/emulator-config")
        try:
            inst.create().result(120)
        except AlreadyExists:
            pass
        db = inst.database("bench-db", ddl_statements=["""CREATE TABLE bench (
            id INT64 NOT NULL, small_value INT64, int_value INT64, big_value INT64, amount NUMERIC,
            ratio FLOAT64, short_text STRING(32), long_text STRING(MAX), happened_at TIMESTAMP,
            happened_on DATE, active BOOL) PRIMARY KEY (id)"""])
        try:
            db.create().result(120)
        except AlreadyExists:
            pass
        import datetime
        import decimal
        import hashlib
        base = datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc)
        day0 = datetime.date(2020, 1, 1)
        cols = COLS
        step = 4000
        for start in range(1, rows + 1, step):
            vals = []
            for n in range(start, min(rows, start + step - 1) + 1):
                vals.append((n, n % 30000, n % 2000000000, n * 1000000007,
                             decimal.Decimal(n) / decimal.Decimal(10000) if n % 17 else None,
                             float("nan") if n % 997 == 0 else n * 0.125,
                             hashlib.md5(str(n).encode()).hexdigest(),
                             hashlib.md5(str(n * 17).encode()).hexdigest() * 4 if n % 11 else None,
                             base + datetime.timedelta(seconds=n), day0 + datetime.timedelta(days=n % 1825),
                             n % 3 == 0))
            with db.batch() as b:
                b.insert(table="bench", columns=cols, values=vals)
            if (start // step) % 10 == 0:
                print(f"  loaded {start + step - 1}", flush=True)

    def source(self, query):
        return {"type": "spanner", "config": {"project_id": "bench", "instance": "bench-inst", "database": "bench-db",
                                              "emulator_host": "127.0.0.1:59010", "query": query, "batch_size": PAGE}}

    def query(self):
        # No ORDER BY: the emulator caps its sort buffer at 128 MiB. A PK scan returns key order.
        return f"SELECT {', '.join(COLS)} FROM bench"


class Duckdb:
    container = None
    label = "DuckDB (embedded database file)"
    kind = "real"
    path = None

    def start(self):
        pass

    def load(self, rows):
        import duckdb
        # A private directory (0700, unpredictable name), not a fixed path in
        # the shared temp dir that another user could pre-create or link.
        Duckdb.dir = tempfile.mkdtemp(prefix="colbench-duck-")
        Duckdb.path = str(Path(Duckdb.dir) / "colbench.duckdb")
        con = duckdb.connect(Duckdb.path)
        con.execute(f"""
CREATE TABLE bench AS SELECT n::BIGINT AS id, (n % 30000)::SMALLINT AS small_value,
  (n % 2000000000)::INTEGER AS int_value, (n::BIGINT * 1000000007) AS big_value,
  CASE WHEN n % 17 <> 0 THEN (n / 10000.0)::DECIMAL(18,4) END AS amount,
  CASE WHEN n % 997 = 0 THEN 'NaN'::DOUBLE ELSE n * 0.125 END AS ratio,
  md5(n::VARCHAR) AS short_text,
  CASE WHEN n % 11 <> 0 THEN repeat(md5((n * 17)::VARCHAR), 4) END AS long_text,
  TIMESTAMP '2020-01-01 00:00:00' + n * INTERVAL 1 SECOND AS happened_at,
  DATE '2020-01-01' + (n % 1825)::INTEGER AS happened_on, n % 3 = 0 AS active
FROM range(1, {rows} + 1) t(n)""")
        con.close()

    def stop(self):
        if Duckdb.path and os.path.exists(Duckdb.path):
            os.unlink(Duckdb.path)
        if getattr(Duckdb, "dir", None):
            shutil.rmtree(Duckdb.dir, ignore_errors=True)

    def source(self, query):
        return {"type": "duckdb", "config": {"database": Duckdb.path, "read_only": True, "query": query,
                                             "batch_size": PAGE}}

    def query(self):
        return f"SELECT {', '.join(COLS)} FROM bench ORDER BY id"


class Databricks:
    container = None
    label = "Databricks Statement Execution API MOCK on loopback (no warehouse; not a real backend)"
    kind = "mock"
    proc = None
    tmp = None
    default_rows = 2_000_000

    def start(self):
        pass

    def load(self, rows):
        Databricks.tmp = tempfile.mkdtemp(prefix="colbench-dbx-")
        Databricks.proc = subprocess.Popen([sys.executable, str(HERE / "databricks_mock.py"), str(rows), "58999", Databricks.tmp],
                                           stdout=subprocess.PIPE, text=True)
        Databricks.proc.stdout.readline()

    def stop(self):
        if Databricks.proc:
            Databricks.proc.terminate()
        if Databricks.tmp:
            shutil.rmtree(Databricks.tmp, ignore_errors=True)

    def source(self, query):
        return {"type": "databricks", "config": {"workspace_url": "http://127.0.0.1:58999", "warehouse_id": "wh1",
                                                 "sql": query, "batch_size": PAGE,
                                                 "auth": {"type": "pat", "config": {"token": "tok"}}}}

    def query(self):
        return f"SELECT {', '.join(COLS)} FROM bench ORDER BY id"


SOURCES = {c.__name__.lower(): c for c in (Postgres, Mysql, Mssql, Clickhouse, Oracle, Spanner, Duckdb, Redshift, Databricks)}


# ----- measurement -------------------------------------------------------------
def timed(command, env, expect_columnar=None):
    darwin = platform.system() == "Darwin"
    flag = "-l" if darwin else "-v"
    if expect_columnar is not None:
        command = [command[0], "--log-level", "debug", *command[1:]]
    started = time.monotonic()
    # SIP strips DYLD_* from /usr/bin/time's own environment, so pass them through `env`.
    wrapped = ["env", *[f"{k}={v}" for k, v in env.items()], *map(str, command)] if env else list(map(str, command))
    r = subprocess.run(["/usr/bin/time", flag, *wrapped], env={**os.environ, "LC_ALL": "C"},
                       capture_output=True, text=True)
    elapsed = time.monotonic() - started
    if r.returncode:
        raise RuntimeError(f"CLI exited {r.returncode}: {r.stderr[-1500:]}")
    if expect_columnar is not None:
        used = "using scalar columnar read" in r.stderr
        if used != expect_columnar:
            raise RuntimeError(f"columnar route mismatch (wanted {expect_columnar}): {r.stderr[-1500:]}")
    m = re.search(r"([0-9]+)\s+maximum resident set size" if darwin else r"Maximum resident set size \(kbytes\):\s*([0-9]+)",
                  r.stderr)
    return elapsed, int(m[1]) * (1 if darwin else 1024)


def self_check():
    """`run.py --self-check`: no Docker needed. Every published port binds to
    loopback, and no source carries a fixed password."""
    cmd = docker_cmd("x", "img", ["55432:5432", "0.0.0.0:1:1", "127.0.0.1:2:2"])
    ports = [cmd[i + 1] for i, a in enumerate(cmd) if a == "-p"]
    assert ports[0] == "127.0.0.1:55432:5432", ports
    assert ports[1:] == ["0.0.0.0:1:1", "127.0.0.1:2:2"], ports  # already explicit: untouched
    assert PASSWORD not in ("bench", "app", "Bench_Pass1xyz") and len(PASSWORD) >= 20
    text = Path(__file__).read_text().split("def self_check")[0]
    for fixed in ("PASSWORD=bench", "PASSWORD=app", ":bench@", "-pbench", '"password": "bench"',
                  '"password": "app"', "app/app@"):
        assert fixed not in text, f"a fixed password is still in the harness: {fixed}"
    assert "colbench.duckdb" in text and "gettempdir()) / \"colbench.duckdb\"" not in text
    print("self-check ok")
    return 0


def main():
    if "--self-check" in sys.argv:
        sys.exit(self_check())
    ap = argparse.ArgumentParser()
    ap.add_argument("source", choices=sorted(SOURCES))
    ap.add_argument("--faucet", required=True, type=lambda p: Path(p).resolve())
    ap.add_argument("--rows", type=int)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--keep", action="store_true", help="leave the container running")
    ap.add_argument("--no-load", action="store_true")
    ap.add_argument("--out", type=Path, default=HERE / "results")
    args = ap.parse_args()
    sys.path.insert(0, str(HERE))
    from compare import compare
    src = SOURCES[args.source]()
    rows = args.rows or getattr(src, "default_rows", 2_000_000)
    args.out.mkdir(parents=True, exist_ok=True)
    result = {"source": args.source, "label": src.label, "kind": src.kind, "rows": rows}
    try:
        t0 = time.time()
        src.start()
        print(f"[{args.source}] started in {time.time() - t0:.0f}s", flush=True)
        if not args.no_load:
            t0 = time.time()
            src.load(rows)
            print(f"[{args.source}] loaded {rows} rows in {time.time() - t0:.0f}s", flush=True)
        query = src.query()
        with tempfile.TemporaryDirectory(prefix="colbench-") as tmp:
            work = Path(tmp)
            env = {}
            if args.source == "oracle":
                ic = os.path.expanduser("~/instantclient_23_3")
                env["DYLD_LIBRARY_PATH"] = ic
            cmds = {}
            for label, columnar in (("rows", False), ("columnar", True)):
                source = src.source(query)
                source["config"]["columnar"] = columnar
                cfg = {"version": 1, "pipeline": {"source": source, "sink": {"type": "file", "config": {
                    "path": str(work / f"{label}.parquet"), "parquet": {"compression": "snappy", "row_group_size": PAGE}}}}}
                (work / f"{label}.json").write_text(json.dumps(cfg))
                cmds[label] = [args.faucet, "run", "--no-env-file", work / f"{label}.json"]
            labels = ["rows", "columnar"]
            samples = {l: [] for l in labels}
            parity = []
            for i in range(args.runs + 1):
                order = labels if i % 2 == 0 else labels[::-1]
                for label in order:
                    elapsed, rss = timed(cmds[label], env, (label == "columnar") if i == 0 else None)
                    print(f"[{args.source}] {'warmup' if i == 0 else i} {label} {elapsed:.2f}s {rss / 2**20:.0f}MiB", flush=True)
                    if i:
                        samples[label].append((elapsed, rss))
                ok, msg = compare(work / "rows.parquet", work / "columnar.parquet")
                parity.append((ok, msg))
                print(f"[{args.source}] parity: {ok} {msg}", flush=True)
                for label in labels:
                    (work / f"{label}.parquet").unlink()
        med = {l: (statistics.median(t for t, _ in samples[l]), statistics.median(r for _, r in samples[l])) for l in labels}
        result.update({
            "rows_wall_s": round(med["rows"][0], 2), "columnar_wall_s": round(med["columnar"][0], 2),
            "speedup": round(med["rows"][0] / med["columnar"][0], 2),
            "rows_rss_mib": round(med["rows"][1] / 2**20), "columnar_rss_mib": round(med["columnar"][1] / 2**20),
            "samples": {l: [(round(t, 2), round(r / 2**20)) for t, r in samples[l]] for l in labels},
            "outputs_match": all(ok for ok, _ in parity), "parity": parity[-1][1],
        })
        result["gate"] = "pass" if result["outputs_match"] and result["speedup"] >= 1.2 else "fail"
    except Exception as e:
        result.update({"error": str(e)[-1500:], "gate": "unmeasured"})
        print(f"[{args.source}] ERROR {e}", flush=True)
    finally:
        if not args.keep:
            if src.container:
                sh(["docker", "rm", "-f", "-v", src.container], check=False)
            if hasattr(src, "stop"):
                src.stop()
    (args.out / f"{args.source}.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
