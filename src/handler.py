"""Lambda-style handlers for an event-driven ETL. All AWS calls go through boto3 (S3, SQS, DynamoDB).
In this repo they run against moto, a local AWS mock. Nothing here has been deployed to a real AWS account."""
import csv, io, json, hashlib
from botocore.exceptions import ClientError
LANDING, CURATED, QUARANTINE, TABLE, DLQ = 'ef-landing', 'ef-curated', 'ef-quarantine', 'ef-processed', 'ef-dlq'
COLUMNS = ['txn_id', 'account_id', 'amount', 'currency', 'ts']
RATES = {'USD': 1.0, 'EUR': 1.1, 'INR': 0.012, 'GBP': 1.27}
MAX_ATTEMPTS = 3
class BadFile(Exception): pass
def setup(s3, sqs, ddb):
    for b in (LANDING, CURATED, QUARANTINE): s3.create_bucket(Bucket=b)
    ddb.create_table(TableName=TABLE, KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}], BillingMode='PAY_PER_REQUEST')
    return sqs.create_queue(QueueName=DLQ)['QueueUrl']
def claim(ddb, key, etag):
    """Exactly-once guard: the first delivery of an object wins a conditional write; a repeat delivery is skipped."""
    try:
        ddb.put_item(TableName=TABLE, Item={'pk': {'S': f'{key}#{etag}'}, 'state': {'S': 'started'}}, ConditionExpression='attribute_not_exists(pk)'); return True
    except ClientError as e:
        if e.response['Error']['Code'] == 'ConditionalCheckFailedException': return False
        raise
def release(ddb, key, etag): ddb.delete_item(TableName=TABLE, Key={'pk': {'S': f'{key}#{etag}'}})
def validate(row):
    if not row.get('txn_id') or not row.get('account_id'): return 'missing id'
    try: amt = float(row['amount'])
    except (TypeError, ValueError): return 'bad amount'
    if amt <= 0: return 'non-positive amount'
    if row.get('currency') not in RATES: return 'unknown currency'
    if len(row.get('ts') or '') < 10: return 'bad timestamp'
    return None
def transform(text):
    rd = csv.DictReader(io.StringIO(text))
    if rd.fieldnames != COLUMNS: raise BadFile(f'wrong header: {rd.fieldnames}')
    good, bad, seen = {}, [], set()
    for row in rd:
        why = validate(row)
        if why: bad.append({**row, 'reason': why}); continue
        if row['txn_id'] in seen: bad.append({**row, 'reason': 'duplicate txn_id'}); continue
        seen.add(row['txn_id']); day = row['ts'][:10]
        good.setdefault(day, []).append({'txn_id': row['txn_id'], 'account_id': row['account_id'], 'amount_usd': round(float(row['amount']) * RATES[row['currency']], 2), 'ts': row['ts']})
    return good, bad
def to_csv(rows):
    out = io.StringIO(); w = csv.DictWriter(out, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows); return out.getvalue()
def process(s3, key, fail=None):
    obj = s3.get_object(Bucket=LANDING, Key=key); text = obj['Body'].read().decode('utf-8')
    if fail: fail(key)                                         # test hook: a passing storm of transient errors
    good, bad = transform(text); name = hashlib.sha1(key.encode()).hexdigest()[:12]
    for day, rows in good.items(): s3.put_object(Bucket=CURATED, Key=f'date={day}/{name}.csv', Body=to_csv(rows))   # same key on a re-run: overwrite, never a second copy
    if bad: s3.put_object(Bucket=QUARANTINE, Key=f'rows/{name}.csv', Body=to_csv(bad))
    return dict(rows_out=sum(len(v) for v in good.values()), rows_rejected=len(bad))
def on_object_created(event, s3, sqs, ddb, dlq_url, fail=None):
    """Entry point, shaped like a Lambda handler for an S3 event."""
    out = []
    for rec in event['Records']:
        key, etag = rec['s3']['object']['key'], rec['s3']['object']['eTag']
        if not claim(ddb, key, etag): out.append(dict(key=key, status='duplicate_delivery')); continue
        last = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                r = process(s3, key, fail); ddb.update_item(TableName=TABLE, Key={'pk': {'S': f'{key}#{etag}'}}, UpdateExpression='SET #s = :d', ExpressionAttributeNames={'#s': 'state'}, ExpressionAttributeValues={':d': {'S': 'done'}})
                out.append(dict(key=key, status='ok', attempts=attempt, **r)); last = None; break
            except BadFile as e: last = ('bad_file', str(e)); break             # retrying will not help
            except Exception as e: last = ('failed', str(e))                    # transient: try again
        if last:
            sqs.send_message(QueueUrl=dlq_url, MessageBody=json.dumps(dict(key=key, reason=last[1])))
            s3.copy_object(Bucket=QUARANTINE, Key=f'files/{key}', CopySource={'Bucket': LANDING, 'Key': key}); release(ddb, key, etag)
            out.append(dict(key=key, status=last[0], reason=last[1]))
    return out
