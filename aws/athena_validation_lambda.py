"""AWS Lambda: run the telemetry-cdc validation query in Athena and email the result via SNS.

Runs the same 10-table row-count query as reports/athena_ddl.sql against the Glue-registered
Delta tables, compares each count with the Athena-validated baseline (2026-12-15), and publishes
a summary to an SNS topic with an email subscription.

Environment variables:
  SNS_TOPIC_ARN  (required) e.g. arn:aws:sns:us-west-2:207534072608:telemetry-athena-validation
  WORKGROUP      (optional) Athena workgroup, default "primary" (Athena managed query results)

Lambda settings: Python 3.12, timeout 2 minutes (the 3-second default is too short).
"""
import os
import time

import boto3

athena = boto3.client("athena")
sns = boto3.client("sns")

WORKGROUP = os.environ.get("WORKGROUP", "primary")

# (table, Glue database, baseline rows validated in Athena on 2026-12-15)
TABLES = [
    ("devices_raw", "telemetry_bronze", 31),
    ("readings_raw", "telemetry_bronze", 739),
    ("dim_device", "telemetry_silver", 28),
    ("dim_device_auto", "telemetry_silver", 30),
    ("readings", "telemetry_silver", 732),
    ("readings_clean", "telemetry_silver", 737),
    ("readings_quarantine", "telemetry_silver", 4),
    ("device_features", "telemetry_gold", 720),
    ("device_health", "telemetry_gold", 21),
    ("incident_outbox", "telemetry_gold", 3),
]

# Append-only tables: a lower count than the baseline means data was lost.
MUST_NOT_SHRINK = {"devices_raw", "readings_raw", "readings"}

QUERY = " UNION ALL ".join(
    f"SELECT '{t}' AS t, count(*) AS n FROM {db}.{t}" for t, db, _ in TABLES
)


def run_query(sql):
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=WORKGROUP)["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(
            f"Athena query {qid} {status['State']}: {status.get('StateChangeReason', '')}"
        )
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"][1:]  # skip header
    return qid, {r["Data"][0]["VarCharValue"]: int(r["Data"][1]["VarCharValue"]) for r in rows}


def evaluate(counts):
    """Return (overall_status, report_lines) for the counts Athena returned."""
    lines, problems, changed = [], [], False
    for t, db, base in TABLES:
        cur = counts.get(t)
        if cur is None:
            status = "MISSING"
            problems.append(t)
        elif cur == 0:
            status = "EMPTY"
            problems.append(t)
        elif cur == base:
            status = "match"
        elif cur > base:
            status = "grew since validation"
            changed = True
        elif t in MUST_NOT_SHRINK:
            status = "LOWER THAN BASELINE"
            problems.append(t)
        else:
            status = "lower (recomputed table)"
            changed = True
        shown = "-" if cur is None else cur
        name = f"{db}.{t}"
        lines.append(f"{name:<38} baseline={base:>5}  athena={shown:>5}  {status}")
    overall = "NEEDS ATTENTION" if problems else ("CHANGED" if changed else "PASS")
    return overall, lines


def lambda_handler(event, context):
    topic = os.environ["SNS_TOPIC_ARN"]
    try:
        qid, counts = run_query(QUERY)
    except Exception as e:  # report the failure by email, then fail the invocation
        sns.publish(
            TopicArn=topic,
            Subject="Athena validation: FAILED",
            Message=f"The telemetry-cdc Athena validation query failed.\n\n{e}\n\n"
            "Common causes: missing IAM permission (Athena, Glue, S3), a renamed or moved "
            "table (re-run its Glue crawler), or a Lambda timeout.",
        )
        raise

    overall, lines = evaluate(counts)
    message = (
        f"Athena validation of telemetry-cdc Delta tables on s3://telemetry-cdc-lakehouse\n"
        f"Overall: {overall}\n"
        f"Workgroup: {WORKGROUP}   Query id: {qid}\n\n"
        + "\n".join(lines)
        + "\n\nBaseline = counts validated in Athena on 2026-12-15. Growth after new data is "
        "expected. NEEDS ATTENTION means a table is missing, empty, or an append-only table shrank."
    )
    sns.publish(TopicArn=topic, Subject=f"Athena validation: {overall}", Message=message)
    return {"status": overall, "query_id": qid, "counts": counts}
