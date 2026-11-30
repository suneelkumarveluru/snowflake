"""Named-channel SDK example; reconnect uses Snowflake's committed source offset."""
import argparse
import json
from pathlib import Path
from collections import defaultdict


def read_partitions(path):
    partitions = defaultdict(list)
    for line in Path(path).read_text(encoding='utf-8').splitlines():
        row = json.loads(line)
        for key in ('partition_id','source_offset','event_id','amount'):
            if key not in row: raise ValueError(f'Missing {key}')
        if type(row['partition_id']) is not int or type(row['source_offset']) is not int or min(row['partition_id'],row['source_offset'])<0:
            raise ValueError('Invalid partition or offset')
        partitions[row['partition_id']].append(row)
    for rows in partitions.values():
        offsets = [r['source_offset'] for r in rows]
        if offsets != sorted(set(offsets)): raise ValueError('Offsets must be strictly increasing per partition')
        if any(b!=a+1 for a,b in zip(offsets,offsets[1:])): raise ValueError('Gap in source partition; replay missing offsets first')
    return partitions


def pending_rows(rows, last_committed):
    offset = -1 if last_committed is None else int(last_committed)
    pending=[r for r in rows if r['source_offset']>offset]
    if pending and pending[0]['source_offset']!=offset+1:
        raise ValueError('Gap after last committed offset; recover source before appending')
    return pending


def ingest(client, partitions):
    for partition, rows in sorted(partitions.items()):
        channel, _ = client.open_channel(f'portfolio_p{partition}')
        try:
            pending = pending_rows(rows, channel.get_latest_committed_offset_token())
            for start in range(0,len(pending),1000):
                batch = pending[start:start+1000]
                first,last = batch[0]['source_offset'],batch[-1]['source_offset']
                channel.append_rows(batch, start_offset_token=str(first), end_offset_token=str(last))
                channel.wait_for_commit(lambda token: token is not None and int(token)>=last, timeout_seconds=120)
            print(f'Partition {partition}: committed {len(pending)} rows')
        finally:
            channel.close(drop=False,wait_for_flush=True,timeout_seconds=60)


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--input',default=str(Path(__file__).with_name('events.jsonl'))); p.add_argument('--profile'); p.add_argument('--execute',action='store_true'); args=p.parse_args()
    partitions=read_partitions(args.input)
    if not args.execute:
        print({k:len(v) for k,v in partitions.items()}); return
    if not args.profile: p.error('--profile is required for live SDK use')
    from snowflake.ingest.streaming import StreamingIngestClient
    client=StreamingIngestClient('portfolio_stream','SF_FRAMEWORKS','F34_SNOWPIPE_STREAMING','STREAM_PIPE',profile_json=args.profile)
    try: ingest(client,partitions)
    finally: client.close(wait_for_flush=True,timeout_seconds=60)


if __name__=='__main__': main()
