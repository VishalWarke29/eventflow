"""Drive the pipeline with a realistic mess: good files, bad rows, broken files, repeat deliveries and transient errors."""
import csv, io, json, sys, time, random, boto3
from moto import mock_aws
from . import handler as H
def make_file(r, n, bad_rate=0.02):
    out = io.StringIO(); w = csv.writer(out); w.writerow(H.COLUMNS); planted = 0
    for i in range(n):
        row = [f't{r.getrandbits(48):x}', f'a{r.randrange(5000)}', round(r.uniform(1, 900), 2), r.choice(list(H.RATES)), f'2026-11-{r.randrange(1, 29):02d}T{r.randrange(24):02d}:00:00']
        if r.random() < bad_rate: planted += 1; k = r.randrange(3); row[2] = -5 if k == 0 else row[2]; row[3] = 'XXX' if k == 1 else row[3]; row[0] = '' if k == 2 else row[0]
        w.writerow(row)
    return out.getvalue(), planted
def event(key, etag): return {'Records': [{'eventName': 'ObjectCreated:Put', 's3': {'bucket': {'name': H.LANDING}, 'object': {'key': key, 'eTag': etag}}}]}
@mock_aws
def main(n_files=400, rows=1000, seed=3):
    r = random.Random(seed); s3 = boto3.client('s3', region_name='us-east-1'); sqs = boto3.client('sqs', region_name='us-east-1'); ddb = boto3.client('dynamodb', region_name='us-east-1')
    dlq = H.setup(s3, sqs, ddb); rows_in = planted_rows = 0; broken = set(); flaky = {}; hard = set(); deliveries = []
    for i in range(n_files):
        key = f'in/file_{i:05d}.csv'
        if i % 50 == 7: body = 'this,is,not,the,right,header\n1,2,3,4,5,6\n'; broken.add(key)
        else:
            body, p = make_file(r, rows); rows_in += rows; planted_rows += p
            if i % 20 == 3: flaky[key] = 2                    # fails twice, then works
            if i % 100 == 11: hard.add(key)                   # fails every time
        etag = s3.put_object(Bucket=H.LANDING, Key=key, Body=body)['ETag']; deliveries.append((key, etag))
        if i % 10 == 0: deliveries.append((key, etag))        # S3 events are at-least-once: deliver some twice
    def fail(key):
        if key in hard: raise TimeoutError('downstream timeout')
        if flaky.get(key, 0) > 0: flaky[key] -= 1; raise TimeoutError('transient timeout')
    r.shuffle(deliveries); t0 = time.perf_counter(); res = []
    for key, etag in deliveries: res += H.on_object_created(event(key, etag), s3, sqs, ddb, dlq, fail)
    secs = time.perf_counter() - t0; ok = [x for x in res if x['status'] == 'ok']
    rows_hard = len(hard) * rows; out_rows = sum(x['rows_out'] for x in ok); rej = sum(x['rows_rejected'] for x in ok)
    curated = 0; tok = None
    while True:
        kw = dict(Bucket=H.CURATED); kw.update(ContinuationToken=tok) if tok else None; pg = s3.list_objects_v2(**kw)
        for o in pg.get('Contents', []): curated += s3.get_object(Bucket=H.CURATED, Key=o['Key'])['Body'].read().decode().count('\n') - 1
        tok = pg.get('NextContinuationToken')
        if not tok: break
    msgs = int(sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages'])
    out = dict(files=n_files, deliveries=len(deliveries), duplicate_deliveries_skipped=sum(x['status'] == 'duplicate_delivery' for x in res), files_ok=len(ok),
               rows_in_good_files=rows_in - rows_hard, rows_out=out_rows, rows_rejected=rej, rows_accounted_for=bool(out_rows + rej == rows_in - rows_hard), rows_in_curated_store=curated,
               no_double_writes=bool(curated == out_rows), planted_bad_rows_in_ok_files_at_least=None, broken_files=len(broken), broken_files_to_dlq=sum(x['status'] == 'bad_file' for x in res),
               files_recovered_by_retry=sum(x.get('attempts', 1) > 1 for x in ok), files_failed_after_retries=sum(x['status'] == 'failed' for x in res), dlq_messages=msgs,
               seconds=round(secs, 2), files_per_second=round(len(ok) / secs, 1), rows_per_second=round(out_rows / secs), ran_against='moto (local AWS mock), not a real AWS account')
    out.pop('planted_bad_rows_in_ok_files_at_least'); json.dump(out, open('out/results.json', 'w'), indent=1); print('\n'.join(f'{k}: {v}' for k, v in out.items())); return out
if __name__ == '__main__': main(int(sys.argv[1]) if len(sys.argv) > 1 else 400)
