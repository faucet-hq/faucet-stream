import datetime
import hashlib
import itertools
import json
import os
import platform
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

root = Path(__file__).resolve().parent
repo = Path.cwd()
binaries = {
    'previous': Path(os.environ['RUNNER_TEMP']) / 'faucet-previous',
    'current': Path(os.environ['RUNNER_TEMP']) / 'faucet-current',
}
scratch = Path(tempfile.mkdtemp(prefix='faucet-controlled-'))
scenario = scratch / 'scenario'
data = scenario / 'benchmarks/data'
out = scenario / 'benchmarks/out'
data.mkdir(parents=True)
out.mkdir(parents=True)
environment = {key: os.environ[key] for key in ('PATH', 'TMPDIR') if key in os.environ}
environment.update(LC_ALL='C', TZ='UTC', FAUCET_LOG='error')
report = {'machine': platform.platform(), 'metrics': {}}
samples = 5


def generate(rows, filename):
    path = data / filename
    subprocess.run(['python3', repo / 'scripts/gen_bench_data.py', '--rows', str(rows),
                    '--seed', '42', '--out', path], check=True, env=environment)
    return path


def run_case(name, rows, config, prepare, verify):
    configs = {key: scenario / f'{name}-{key}.yaml' for key in binaries}
    for key, path in configs.items():
        path.write_text(config(key))

    def measure(key):
        prepare(key)
        with tempfile.TemporaryFile(mode='w+b') as stderr:
            command = [binaries[key], 'run', '--no-env-file', configs[key]]
            started = time.monotonic()
            process = subprocess.Popen(command, cwd=scenario, env=environment,
                                       stdout=subprocess.DEVNULL, stderr=stderr)
            _, status, usage = os.wait4(process.pid, 0)
            duration = time.monotonic() - started
            process.returncode = os.waitstatus_to_exitcode(status)
            if process.returncode:
                stderr.seek(0)
                raise RuntimeError(stderr.read().decode(errors='replace')[-2000:])
            return duration, usage.ru_maxrss / 1024

    order = tuple(binaries)
    for key in order:
        measure(key)
    measured = {key: [] for key in order}
    for index in range(samples):
        for key in order if index % 2 == 0 else order[::-1]:
            elapsed, rss = measure(key)
            measured[key].append((elapsed, rss))
            print(f'{name} round {index + 1} {key}: {elapsed:.4f} s, {rss:.2f} MiB', flush=True)
    parity = verify()
    result = {'rows': rows, 'samples_per_tool': samples, 'output': parity}
    for key, readings in measured.items():
        durations, memory = zip(*readings)
        elapsed = statistics.median(durations)
        result[key] = {'seconds': durations, 'rss_mib': memory, 'median_seconds': elapsed,
                       'median_rss_mib': statistics.median(memory), 'rows_per_second': rows / elapsed}
    report['metrics'][name] = result
    (root / f'controlled-{name}.json').write_text(json.dumps(report, indent=2) + '\n')


def verify_files(name, expected):
    files = [out / f'{name}-{key}.jsonl' for key in binaries]
    counts, hashes = [], []
    for path in files:
        with path.open('rb') as file:
            counts.append(sum(1 for _ in file))
        with path.open('rb') as file:
            hashes.append(hashlib.file_digest(file, 'sha256').hexdigest())
    assert counts == [expected, expected], counts
    if hashes[0] == hashes[1]:
        return 'byte-identical JSONL'
    with files[0].open('rb') as left, files[1].open('rb') as right:
        for index, (a, b) in enumerate(itertools.zip_longest(left, right), 1):
            if a == b:
                continue
            old, new = json.loads(a), json.loads(b)
            for record in (old, new):
                record['created_at'] = datetime.datetime.fromisoformat(record['created_at']).astimezone(datetime.timezone.utc)
            assert old == new, f'output differs at row {index}'
    return 'all records equal after normalizing timestamp spelling'


def postgres():
    rows = 1_000_000
    csv_path = generate(rows, 'bench.csv')
    environment['BENCH_PG_URL'] = os.environ['BENCH_PG_URL']
    psql = ['psql', environment['BENCH_PG_URL'], '-X', '-v', 'ON_ERROR_STOP=1']

    def sql(query):
        subprocess.run([*psql, '-q', '-c', query], check=True, env=environment)

    report['postgres'] = subprocess.check_output([*psql, '-At', '-c', 'SHOW server_version'],
                                                  env=environment, text=True).strip()
    columns = '''id bigint, first_name text, country text, amount double precision,
                 created_at timestamptz, active boolean, attributes jsonb'''
    sql(f'CREATE TABLE bench ({columns})')
    sql(f"\\copy bench FROM '{csv_path}' WITH (FORMAT csv, HEADER true)")
    for key in binaries:
        sql(f"CREATE TABLE bench_dest_{key} ({columns.replace('created_at timestamptz', 'created_at text')})")
    read_config = (repo / 'benchmarks/faucet/postgres_to_jsonl.yaml').read_text()
    run_case('postgres-jsonl', rows, lambda key: read_config.replace(
             './benchmarks/out/faucet_pg_out.jsonl', str(out / f'postgres-jsonl-{key}.jsonl')),
             lambda _: None, lambda: verify_files('postgres-jsonl', rows))

    def verify_database():
        hashes = []
        for table in ('bench', *(f'bench_dest_{key}' for key in binaries)):
            count = subprocess.check_output([*psql, '-At', '-c', f'SELECT count(*) FROM {table}'],
                                             env=environment, text=True)
            assert int(count) == rows
            dump = f'''COPY (SELECT id, first_name, country, amount, created_at::timestamptz,
                        active, attributes FROM {table} ORDER BY id) TO STDOUT WITH (FORMAT csv)'''
            with subprocess.Popen([*psql, '-q', '-c', dump], stdout=subprocess.PIPE,
                                  env=environment) as process:
                hashes.append(hashlib.file_digest(process.stdout, 'sha256').hexdigest())
                assert process.wait() == 0
        assert len(set(hashes)) == 1
        return 'all PostgreSQL rows equal after normalizing timestamp spelling'

    copy_config = (repo / 'benchmarks/faucet/postgres_to_postgres.yaml').read_text()
    run_case('postgres-postgres', rows, lambda key: copy_config.replace(
             'table_name: bench_dest', f'table_name: bench_dest_{key}'),
             lambda key: sql(f'TRUNCATE bench_dest_{key}'), verify_database)


try:
    postgres()
finally:
    shutil.rmtree(scratch)
