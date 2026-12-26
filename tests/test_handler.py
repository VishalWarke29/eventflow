import boto3, pytest
from moto import mock_aws
from src import handler as H
from src.run import event, main
HEAD = ','.join(H.COLUMNS) + '\n'
@pytest.fixture
def aws():
    with mock_aws():
        s3 = boto3.client('s3', region_name='us-east-1'); sqs = boto3.client('sqs', region_name='us-east-1'); ddb = boto3.client('dynamodb', region_name='us-east-1')
        yield s3, sqs, ddb, H.setup(s3, sqs, ddb)
def put(s3, key, body): return s3.put_object(Bucket=H.LANDING, Key=key, Body=body)['ETag']
def test_validate_rules():
    ok = dict(txn_id='t', account_id='a', amount='5', currency='USD', ts='2026-11-01T00:00:00'); assert H.validate(ok) is None
    assert H.validate({**ok, 'amount': '-1'}) and H.validate({**ok, 'currency': 'ZZZ'}) and H.validate({**ok, 'txn_id': ''}) and H.validate({**ok, 'amount': 'x'})
def test_transform_converts_and_partitions():
    g, b = H.transform(HEAD + 't1,a,10,EUR,2026-11-01T00:00:00\nt2,a,10,USD,2026-11-02T00:00:00\n'); assert set(g) == {'2026-11-01', '2026-11-02'} and g['2026-11-01'][0]['amount_usd'] == 11.0 and not b
def test_transform_rejects_duplicates():
    g, b = H.transform(HEAD + 't1,a,10,USD,2026-11-01T00:00:00\nt1,a,10,USD,2026-11-01T00:00:00\n'); assert len(b) == 1 and b[0]['reason'] == 'duplicate txn_id'
def test_wrong_header_is_bad_file():
    with pytest.raises(H.BadFile): H.transform('a,b\n1,2\n')
def test_happy_path(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/a.csv', HEAD + 't1,a,10,USD,2026-11-01T00:00:00\n'); r = H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq)
    assert r[0]['status'] == 'ok' and r[0]['rows_out'] == 1 and s3.list_objects_v2(Bucket=H.CURATED)['KeyCount'] == 1
def test_second_delivery_is_skipped(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/a.csv', HEAD + 't1,a,10,USD,2026-11-01T00:00:00\n'); H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq)
    assert H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq)[0]['status'] == 'duplicate_delivery'
def test_transient_error_is_retried(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/a.csv', HEAD + 't1,a,10,USD,2026-11-01T00:00:00\n'); left = [2]
    def fail(k):
        if left[0]: left[0] -= 1; raise TimeoutError()
    r = H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq, fail); assert r[0]['status'] == 'ok' and r[0]['attempts'] == 3
def test_permanent_error_goes_to_dlq_and_can_be_replayed(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/a.csv', HEAD + 't1,a,10,USD,2026-11-01T00:00:00\n')
    def fail(k): raise TimeoutError()
    assert H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq, fail)[0]['status'] == 'failed'
    assert len(sqs.receive_message(QueueUrl=dlq).get('Messages', [])) == 1
    assert H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq)[0]['status'] == 'ok'          # replay after the fix works
def test_broken_file_is_not_retried(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/b.csv', 'x,y\n1,2\n'); calls = []
    r = H.on_object_created(event('in/b.csv', e), s3, sqs, ddb, dlq, lambda k: calls.append(k)); assert r[0]['status'] == 'bad_file' and len(calls) == 1
    assert s3.list_objects_v2(Bucket=H.QUARANTINE, Prefix='files/')['KeyCount'] == 1
def test_bad_rows_are_quarantined_not_dropped(aws):
    s3, sqs, ddb, dlq = aws; e = put(s3, 'in/a.csv', HEAD + 't1,a,10,USD,2026-11-01T00:00:00\nt2,a,-4,USD,2026-11-01T00:00:00\n'); r = H.on_object_created(event('in/a.csv', e), s3, sqs, ddb, dlq)
    assert r[0]['rows_out'] == 1 and r[0]['rows_rejected'] == 1 and s3.list_objects_v2(Bucket=H.QUARANTINE, Prefix='rows/')['KeyCount'] == 1
def test_end_to_end_accounts_for_every_row():
    o = main(40, 200); assert o['rows_accounted_for'] and o['no_double_writes'] and o['broken_files_to_dlq'] == o['broken_files']
