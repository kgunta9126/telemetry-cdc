"""MCP server for telemetry-cdc pipeline operations (Phase 1: read-only tools).

Hosted on Databricks Apps. Runs as the app's own service principal, which has
read-only access: CAN_VIEW on the S3 job, CAN_USE on the SQL warehouse, and
SELECT on telemetry_ext.silver / telemetry_ext.gold.

Tools:
  get_pipeline_health     latest job run + data-integrity checks
  get_failed_task_error   root-cause error lines of a failed run's tasks
  list_pending_incidents  unsent ServiceNow incidents + devices not OK
"""
import datetime as dt
import os
import re

from databricks.sdk import WorkspaceClient
from mcp.server.fastmcp import FastMCP

JOB_ID = int(os.environ.get("JOB_ID", "1002323786838530"))  # telemetry-cdc-s3-prod
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "101c7c8160261bb1")
CATALOG = os.environ.get("CATALOG", "telemetry_ext")

w = WorkspaceClient()  # app service principal credentials are injected by Databricks Apps
mcp = FastMCP(
    "telemetry-ops",
    host="0.0.0.0",
    port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")),
    stateless_http=True,
)


def _sql(query):
    r = w.statement_execution.execute_statement(
        statement=query, warehouse_id=WAREHOUSE_ID, wait_timeout="30s"
    )
    if r.status.state.value != "SUCCEEDED":
        msg = r.status.error.message if r.status.error else ""
        raise RuntimeError(f"SQL {r.status.state.value}: {msg}")
    cols = [c.name for c in r.manifest.schema.columns]
    return [dict(zip(cols, row)) for row in (r.result.data_array or [])]


def _state(s):
    return s.result_state.value if s.result_state else s.life_cycle_state.value


def _run_summary(run):
    start = (
        dt.datetime.fromtimestamp(run.start_time / 1000, dt.timezone.utc).isoformat()
        if run.start_time
        else None
    )
    return {
        "run_id": run.run_id,
        "start_utc": start,
        "result": _state(run.state),
        "tasks": {t.task_key: _state(t.state) for t in (run.tasks or [])},
    }


@mcp.tool()
def get_pipeline_health() -> dict:
    """Check the telemetry-cdc-s3-prod job and its data. Returns the latest run's
    result per task plus integrity checks (duplicate readings, SCD2 rows with more
    than one current version, unsent ServiceNow incidents, devices not OK) and an
    overall HEALTHY / NEEDS ATTENTION status. Read-only."""
    latest = next(iter(w.jobs.list_runs(job_id=JOB_ID, limit=1, expand_tasks=True)), None)
    run = _run_summary(latest) if latest else None
    c = CATALOG
    checks = _sql(f"""
      SELECT
        (SELECT count(*) FROM (SELECT device_id, event_ts FROM {c}.silver.readings
                               GROUP BY 1, 2 HAVING count(*) > 1)) AS duplicate_readings,
        (SELECT count(*) FROM (SELECT device_id FROM {c}.silver.dim_device WHERE is_current
                               GROUP BY 1 HAVING count(*) > 1)) AS devices_with_multiple_current_rows,
        (SELECT count(*) FROM {c}.gold.incident_outbox WHERE send_status <> 'SENT') AS unsent_incidents,
        (SELECT count(*) FROM {c}.gold.device_health WHERE health_status <> 'OK') AS non_ok_devices
    """)[0]
    checks = {k: int(v) for k, v in checks.items()}

    problems = []
    if not run:
        problems.append("no job runs found")
    elif run["result"] != "SUCCESS":
        problems.append(f"latest run {run['run_id']} is {run['result']}")
    if checks["duplicate_readings"]:
        problems.append("duplicate readings in silver.readings")
    if checks["devices_with_multiple_current_rows"]:
        problems.append("dim_device has devices with more than one current row")
    if checks["unsent_incidents"]:
        problems.append(f"{checks['unsent_incidents']} incidents not yet sent to ServiceNow")
    return {
        "status": "NEEDS ATTENTION" if problems else "HEALTHY",
        "problems": problems,
        "latest_run": run,
        "checks": checks,
        "note": "non_ok_devices is informational: those devices already have incidents unless unsent_incidents > 0",
    }


@mcp.tool()
def get_failed_task_error(run_id: int | None = None) -> dict:
    """Explain why a telemetry-cdc-s3-prod run failed. For each failed task attempt,
    returns the task's error and the key error lines from its logs (for example
    a dbt 'Database Error' or PERMISSION_DENIED). If run_id is omitted, uses the
    most recent failed run. Read-only."""
    if run_id is None:
        failed = next(
            (r for r in w.jobs.list_runs(job_id=JOB_ID, limit=25)
             if r.state.result_state and r.state.result_state.value != "SUCCESS"),
            None,
        )
        if not failed:
            return {"message": "no failed runs among the last 25 runs"}
        run_id = failed.run_id

    run = w.jobs.get_run(run_id)
    failed_tasks = []
    for t in run.tasks or []:
        if t.state.result_state and t.state.result_state.value not in ("SUCCESS", "EXCLUDED"):
            out = w.jobs.get_run_output(t.run_id)
            lines = [
                re.sub(r"\x1b\[[0-9;]*m", "", line).strip()
                for line in (out.logs or "").splitlines()
                if re.search(r"Database Error|PERMISSION_DENIED|Exception|Error:|ERROR", line)
            ]
            failed_tasks.append({
                "task": t.task_key,
                "attempt_run_id": t.run_id,
                "error": out.error,
                "key_log_lines": lines[-6:],
            })
    return {"run_id": run_id, "run_result": _state(run.state), "failed_tasks": failed_tasks}


@mcp.tool()
def list_pending_incidents() -> dict:
    """List incidents in the outbox that have not been sent to ServiceNow, and the
    devices whose current health is not OK (AT_RISK or NO_SIGNAL). Read-only."""
    c = CATALOG
    pending = _sql(f"""
      SELECT incident_key, device_id, store_id, health_status, short_description, send_status,
             CAST(created_ts AS STRING) AS created_ts
      FROM {c}.gold.incident_outbox WHERE send_status <> 'SENT' ORDER BY created_ts""")
    non_ok = _sql(f"""
      SELECT device_id, store_id, equipment_type, health_status,
             CAST(last_seen AS STRING) AS last_seen, max_temp, errors_last_hour
      FROM {c}.gold.device_health WHERE health_status <> 'OK' ORDER BY device_id""")
    return {"pending_incidents": pending, "non_ok_devices": non_ok}


if __name__ == "__main__":
    mcp.run(transport="streamable-http")  # serves the MCP endpoint at /mcp
