"""Submit approved staged relative paths to a Snowpipe REST endpoint; dry-run by default."""
import argparse
import json
import os
import re
from uuid import uuid4


def make_request(account, paths):
    if not re.fullmatch(r'[A-Za-z0-9-]+', account):
        raise ValueError('Use the organization-account hostname prefix')
    if not 1 <= len(paths) <= 100:
        raise ValueError('Submit 1–100 immutable paths')
    if any(not re.fullmatch(r'[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*\.[A-Za-z0-9.]+', p) for p in paths):
        raise ValueError('Invalid relative staged filename')
    if len(set(paths)) != len(paths):
        raise ValueError('Duplicate staged path')
    url = f'https://{account}.snowflakecomputing.com/v1/data/pipes/SF_FRAMEWORKS.F33_SNOWPIPE_INGESTION.EVENTS_PIPE/insertFiles'
    return url, {'files': [{'path': p} for p in paths]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--account', required=True)
    parser.add_argument('paths', nargs='+')
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    url, payload = make_request(args.account, args.paths)
    if not args.execute:
        print(json.dumps({'url':url,'payload':payload}, indent=2)); return
    import requests
    token = os.environ['SNOWPIPE_JWT']
    response = requests.post(url, params={'requestId':str(uuid4()),'showSkippedFiles':'true'}, json=payload,
                             headers={'Authorization':f'Bearer {token}'}, timeout=30, allow_redirects=False)
    response.raise_for_status()
    result = response.json()
    if result.get('responseCode') != 'SUCCESS':
        raise RuntimeError('File request was not accepted')
    print('Request accepted; check COPY_HISTORY for completion.')


if __name__ == '__main__': main()
