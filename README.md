# EventFlow: Event-Driven ETL Pipeline

![tests](https://github.com/VishalWarke29/eventflow/actions/workflows/tests.yml/badge.svg)

A data pipeline that starts when a file lands in storage: it checks the file, converts and partitions the rows, sets bad rows aside, retries passing errors and sends what it cannot process to a dead-letter queue. It is written as Lambda-style handlers over boto3 and tested against moto, a local stand-in for AWS.

Status: built and run on 2026-12-25. The numbers below are measured.

Stack: Python, boto3, AWS S3, SQS and DynamoDB APIs (run on a local AWS mock), pytest

## How it works

- Trigger: an S3 'object created' event calls the handler, as a Lambda would be called.
- Exactly once: the first delivery of a file wins a conditional write in DynamoDB; a repeat delivery is skipped. S3 events can arrive twice, so this matters.
- Check and convert: each row is validated (ids, amount, currency, timestamp), amounts are converted to USD, and rows are written to a folder per day.
- Set aside: bad rows go to a quarantine bucket with the reason. Nothing is dropped silently.
- Retry: a passing error is retried up to 3 times. A file with the wrong header is not retried, because retrying cannot help.
- Dead letter: a file that still fails gets a message on an SQS queue, a copy in quarantine, and can be replayed later.
- Test run: 400 files of 1,000 rows, with 8 broken files, 40 repeat deliveries, 20 files that fail twice then work, and 4 that always fail.

## Run it

1. Clone this repo and open the folder.
2. pip install boto3 moto pytest
3. Run ./run.sh. Read out/results.json. No AWS account is needed.

## Measured results (From ./run.sh on a 2-core machine, against moto (a local AWS mock), 400 files.)

| What | Result |
|---|---|
| Files and deliveries | 400 files, 440 deliveries |
| Repeat deliveries skipped | 40 of 40 |
| Files processed | 388 |
| Rows | 388,000 in; 380,395 written; 7,605 set aside with a reason; every row accounted for |
| Rows in the output store | 380,395 (no row written twice) |
| Broken files sent to the dead-letter queue | 8 of 8, each tried once |
| Files recovered by retry | 20 of 20 |
| Files that failed after 3 tries | 4, all on the dead-letter queue |
| Speed against the mock | about 16 files and 15,600 rows per second |
| Tests | 11 passed |

## Files

- `src/handler.py`: The pipeline: claim, validate, convert, write, retry, dead-letter
- `src/run.py`: Makes the files and faults, drives the pipeline, counts the results
- `tests/test_handler.py`: 11 tests

## Limits

- It has NOT run on a real AWS account. It runs on moto, a local mock. Never write 'deployed on AWS' for it.
 None of those services is used here; the handlers are shaped like Lambda handlers but were not deployed. Do not list those four for this project.
- Speed against a mock says nothing about speed on AWS.
- The data is simulated.

## Reproduce

Every number above comes from running `./run.sh`. The output of that run is in `out/`.

## License

MIT
