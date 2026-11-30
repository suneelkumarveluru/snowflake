"""Explicitly opt in to running independent Snowflake labs; defaults to a dry run."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
DB, WH = 'SF_FRAMEWORKS', 'SF_FRAMEWORKS_WH'


def load_catalog(root=ROOT):
    records = json.loads((root / 'catalog.json').read_text(encoding='utf-8'))
    seen = set()
    for record in records:
        ident, slug = record['id'], record['slug']
        if not re.fullmatch(r'[0-9]{2}', ident) or not re.fullmatch(r'[a-z][a-z0-9_]+', slug):
            raise ValueError('Invalid framework identifier')
        if ident in seen:
            raise ValueError(f'Duplicate framework: {ident}')
        seen.add(ident)
        directory = root / 'frameworks' / f'{ident}_{slug}'
        for name in ['framework.sql', 'verify.sql']:
            if not (directory / name).is_file():
                raise ValueError(f'Missing {directory / name}')
        for fixture in record.get('fixtures', []):
            path = (directory / fixture['file']).resolve()
            if not path.is_relative_to(directory.resolve()) or not path.is_file():
                raise ValueError('Invalid fixture path')
            if not re.fullmatch(r'[A-Z][A-Z0-9_]*', fixture['stage']):
                raise ValueError('Invalid fixture stage')
            if not (directory / 'setup.sql').is_file():
                raise ValueError('Staged fixtures require setup.sql')
        if record.get('live_ai') and not (directory / 'live.sql').is_file():
            raise ValueError('Live AI module missing live.sql')
    return records


def select_frameworks(catalog, ids, all_requested, advanced=False):
    if all_requested:
        return [r for r in catalog if advanced or not r.get('advanced')]
    selected = [r for r in catalog if r['id'] in ids]
    if set(ids) != {r['id'] for r in selected}:
        raise ValueError('Unknown framework ID; run --list')
    if any(r.get('advanced') for r in selected) and not advanced:
        raise ValueError('Selected framework requires --include-advanced; review prerequisites')
    return selected


def schema(record):
    return f"F{record['id']}_{record['slug'].upper()}"


def execute(conn, statement):
    cursor = conn.cursor()
    try:
        cursor.execute(statement)
        return cursor.fetchall() if cursor.description else []
    finally:
        cursor.close()


def execute_script(conn, path):
    # execute_stream knows quoted strings, comments, and Snowflake $$ procedure bodies.
    with path.open(encoding='utf-8') as handle:
        for cur in conn.execute_stream(handle):
            cur.close()


def bootstrap(conn):
    execute(conn, f'CREATE DATABASE IF NOT EXISTS {DB}')
    execute(conn, f'CREATE WAREHOUSE IF NOT EXISTS {WH} WAREHOUSE_SIZE=XSMALL AUTO_SUSPEND=60 AUTO_RESUME=TRUE INITIALLY_SUSPENDED=TRUE')


def verify(conn, directory):
    rows = execute(conn, (directory / 'verify.sql').read_text(encoding='utf-8'))
    if not rows:
        raise RuntimeError('Verification returned no assertions')
    failed = []
    for test, passed in rows:
        success = passed is True
        print(f"  {'PASS' if success else 'FAIL'} {test}")
        if not success:
            failed.append(test)
    if failed:
        raise RuntimeError(f'{len(failed)} assertion(s) failed')
    return len(rows)


def run_framework(conn, record, verify_only=False, live_ai=False, root=ROOT):
    directory = root / 'frameworks' / f"{record['id']}_{record['slug']}"
    target = schema(record)
    print(f"\n{record['id']} {record['title']} [{DB}.{target}]")
    execute(conn, f'USE DATABASE {DB}')
    if not verify_only:
        execute(conn, f'CREATE SCHEMA IF NOT EXISTS {DB}.{target}')
    execute(conn, f'USE SCHEMA {DB}.{target}')
    execute(conn, f"ALTER SESSION SET QUERY_TAG='sf_frameworks_{record['id']}'")
    if not verify_only:
        if (directory / 'setup.sql').is_file():
            execute_script(conn, directory / 'setup.sql')
        for fixture in record.get('fixtures', []):
            path = (directory / fixture['file']).resolve().as_posix().replace("'", "''")
            execute(conn, f"PUT 'file://{path}' @{fixture['stage']} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
        execute_script(conn, directory / 'framework.sql')
    assertions = verify(conn, directory)
    if live_ai and record.get('live_ai'):
        try:
            execute_script(conn, directory / 'live.sql')
        finally:
            if record['id'] == '31':
                # Also clean up this lab's own service if generation fails midway.
                execute(conn, 'DROP CORTEX SEARCH SERVICE IF EXISTS RUNBOOK_SEARCH')
    return assertions


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument('--list', action='store_true')
    selection.add_argument('--framework', nargs='+', metavar='ID')
    selection.add_argument('--all', action='store_true')
    parser.add_argument('--include-advanced', action='store_true')
    parser.add_argument('--connection', help='Snowflake connections.toml profile name')
    parser.add_argument('--execute', action='store_true', help='Actually connect and run (may incur charges)')
    parser.add_argument('--confirm-lab-reset', action='store_true', help='Allow CREATE OR REPLACE in dedicated lab schemas')
    parser.add_argument('--bootstrap', action='store_true', help='Create the dedicated database/warehouse if absent')
    parser.add_argument('--verify-only', action='store_true', help='Verify previously created lab objects without replacing them')
    parser.add_argument('--live-ai', action='store_true', help='Explicitly enable billable model/search calls on approved demo data')
    parser.add_argument('--keep-going', action='store_true')
    args = parser.parse_args(argv)
    catalog = load_catalog()
    if args.list or not (args.framework or args.all):
        for r in catalog:
            print(f"{r['id']} {r['title']} [{r['category']}]" + (' *advanced' if r.get('advanced') else ''))
        return 0
    try:
        selected = select_frameworks(catalog, args.framework or [], args.all, args.include_advanced)
    except ValueError as ex:
        parser.error(str(ex))
    print(f'{"EXECUTE" if args.execute else "DRY RUN"}: {len(selected)} frameworks in {DB}')
    for r in selected:
        print(f"  {r['id']}: {schema(r)} — {r.get('requires','standard lab privileges')}")
    if not args.execute:
        print('No connection opened and no resources created.')
        return 0
    if not args.connection:
        parser.error('--execute requires --connection')
    if not args.verify_only and not args.confirm_lab_reset:
        parser.error('Execution replaces dedicated lab objects; pass --confirm-lab-reset only in your sandbox account')
    if args.verify_only and (args.live_ai or args.bootstrap):
        parser.error('--verify-only cannot bootstrap or invoke AI')
    if args.live_ai and not any(r.get('live_ai') for r in selected):
        parser.error('--live-ai requires an AI framework')
    import snowflake.connector
    failures, count = [], 0
    with snowflake.connector.connect(connection_name=args.connection, autocommit=True) as conn:
        if args.bootstrap:
            bootstrap(conn)
        execute(conn, f'USE WAREHOUSE {WH}')
        for r in selected:
            try:
                count += run_framework(conn, r, args.verify_only, args.live_ai)
            except Exception as ex:
                print(f"FAILED framework {r['id']}: {type(ex).__name__}: {ex}", file=sys.stderr)
                failures.append(r['id'])
                if not args.keep_going:
                    break
    print(f'Passed assertions: {count}; failed frameworks: {failures}')
    return 1 if failures else 0


if __name__ == '__main__':
    sys.exit(main())
