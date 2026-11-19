"""Capture a read-only, credential-free baseline before workflow migrations."""
import argparse
import asyncio
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import time

from platforms.factor_hub.domain.mining_contracts import SearchConfiguration, canonical_hash
from platforms.factor_hub.domain.template_search import search_templates


WORKLOAD = {
    'version': 'workflow-a-engineering-v1', 'data_origin': 'SYNTHETIC',
    'instruments': 1, 'bars': 1000, 'candidate_limit': 16,
    'combination_limit': 8, 'backtest_limit': 24, 'generation_limit': 3,
    'model_request_limit': 8, 'paid_model_calls_in_baseline': 0,
    'execution': 'DISABLED',
}


def file_manifest(root):
    root = Path(root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError('Artifact root must be a directory')
    result = {}
    for path in sorted(root.rglob('*')):
        if path.is_symlink():
            raise ValueError('Artifact baseline refuses symbolic links')
        if not path.is_file() or path.name.endswith('.lock'):
            continue
        if path.name.startswith('.env') or path.suffix.casefold() in {'.pem', '.key'}:
            raise ValueError('Credential files are outside the artifact baseline')
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024*1024), b''):
                digest.update(block)
        result[path.relative_to(root).as_posix()] = {'bytes': path.stat().st_size, 'sha256': digest.hexdigest()}
    return result


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


async def database_manifest(connection):
    """Consistent snapshot; no row bodies, URLs or credentials leave this function."""
    result = {}
    async with connection.transaction(isolation='repeatable_read', readonly=True):
        await connection.execute("set local time zone 'UTC'")
        tables = await connection.fetch("""select schemaname, tablename from pg_tables
            where schemaname not in ('pg_catalog','information_schema')
            and schemaname not like 'pg_toast%' order by schemaname,tablename""")
        for table in tables:
            schema, name = table['schemaname'], table['tablename']
            digest, count = hashlib.sha256(), 0
            query = f'select row_to_json(t)::text as value from {quoted(schema)}.{quoted(name)} t order by row_to_json(t)::text'
            async for row in connection.cursor(query, prefetch=256):
                raw = row['value'].encode('utf-8')
                digest.update(len(raw).to_bytes(8, 'big'))
                digest.update(raw)
                count += 1
            result[f'{schema}.{name}'] = {'rows': count, 'sha256': digest.hexdigest()}
    return result


def benchmark():
    """Technical template calculation only: no publication, provider or model access."""
    bars = tuple({'open': 100+i*.01, 'high': 102+i*.01, 'low': 98+i*.01,
                  'close': 100+i*.01+math.sin(i/10), 'volume': 100000+i}
                 for i in range(WORKLOAD['bars']))
    config = SearchConfiguration()
    started = time.perf_counter()
    result = search_templates(config, bars)
    return {'kind': 'F1_TEMPLATE_CALCULATION_ONLY', 'seconds': time.perf_counter()-started,
            'bars': len(bars), 'attempts': result['attempt_count'],
            'result_hash': canonical_hash(result['attempts'])}


async def capture(*, artifacts, database_url=None):
    import psutil
    data = {'contract_version': 'workflow-baseline-v1', 'workload': WORKLOAD,
            'source_revision': subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(),
            'python': platform.python_version(), 'logical_cpus': os.cpu_count(),
            'free_disk_bytes': psutil.disk_usage(Path.cwd().anchor).free,
            'artifacts': file_manifest(artifacts), 'benchmark': benchmark()}
    if database_url:
        import asyncpg
        connection = await asyncpg.connect(database_url, timeout=5, command_timeout=120)
        try:
            data['database'] = await database_manifest(connection)
        finally:
            await connection.close()
    data['manifest_hash'] = canonical_hash(data)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifacts', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--database', action='store_true', help='Read XUNTRADE_WORKFLOW_BASELINE_DATABASE_URL')
    args = parser.parse_args()
    output = args.output.resolve()
    if output.is_relative_to(args.artifacts.resolve()):
        raise ValueError('Evidence output must be outside the artifact tree')
    database_url = os.environ.get('XUNTRADE_WORKFLOW_BASELINE_DATABASE_URL') if args.database else None
    if args.database and not database_url:
        raise ValueError('Explicit baseline database configuration is required')
    data = asyncio.run(capture(artifacts=args.artifacts, database_url=database_url))
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix('.tmp')
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    temporary.replace(output)
    print(json.dumps({'state':'CAPTURED','artifact_files':len(data['artifacts']),
                      'tables':len(data.get('database',{})), 'benchmark':data['benchmark']}, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(json.dumps({'state':'FAILED','error_class':type(error).__name__}))
        raise SystemExit(1) from None
