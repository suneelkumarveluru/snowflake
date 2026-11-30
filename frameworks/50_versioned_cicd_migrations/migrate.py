"""Checksum-guarded forward-only lab migration runner; DDL is auto-committing in Snowflake."""
import argparse
import hashlib
from pathlib import Path
import re


def plan(directory):
    migrations=[]
    for path in sorted(Path(directory).glob('*.sql')):
        match=re.fullmatch(r'(\d{3})__[a-z0-9_]+\.sql',path.name)
        if not match: raise ValueError(f'Invalid migration filename: {path.name}')
        migrations.append((int(match.group(1)),path,hashlib.sha256(path.read_bytes()).hexdigest()))
    versions=[i for i,_,_ in migrations]
    if versions!=sorted(set(versions)) or not versions: raise ValueError('Migration sequence must be unique and nonempty')
    return migrations


def validate_history(migrations, applied):
    expected={v:h for v,_,h in migrations}
    for version,digest in applied.items():
        if expected.get(version)!=digest: raise RuntimeError(f'Applied migration {version} has missing or changed checksum')
    if set(applied)!={v for v,_,_ in migrations[:len(applied)]}:
        raise RuntimeError('Migration history is not an ordered prefix; stop')


def apply(conn, migrations):
    with conn.cursor() as cur:
        cur.execute('USE SCHEMA SF_FRAMEWORKS.F50_VERSIONED_CICD_MIGRATIONS')
        cur.execute('CREATE TABLE IF NOT EXISTS RELEASE_LEDGER(VERSION NUMBER,FILE_NAME VARCHAR,CHECKSUM VARCHAR,APPLIED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP())')
        cur.execute('SELECT VERSION,CHECKSUM FROM RELEASE_LEDGER')
        history=cur.fetchall()
        applied=dict(history)
        if len(applied)!=len(history): raise RuntimeError('Duplicate release-ledger version; stop')
        validate_history(migrations,applied)
        for version,path,digest in migrations:
            if version in applied: continue
            with path.open(encoding='utf-8') as stream:
                for result in conn.execute_stream(stream): result.close()
            cur.execute('INSERT INTO RELEASE_LEDGER(VERSION,FILE_NAME,CHECKSUM) VALUES(%s,%s,%s)',(version,path.name,digest))
            print(f'Applied {version:03d} {path.name}')


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--connection'); p.add_argument('--execute',action='store_true'); args=p.parse_args()
    migrations=plan(Path(__file__).with_name('migrations'))
    for v,path,digest in migrations: print(f'{v:03d} {path.name} {digest}')
    if not args.execute: return
    if not args.connection: p.error('--connection is required for execution')
    import snowflake.connector
    with snowflake.connector.connect(connection_name=args.connection,autocommit=True) as conn: apply(conn,migrations)


if __name__=='__main__': main()
