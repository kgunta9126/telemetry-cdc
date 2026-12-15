# MCP server, Phase 1 results: read-only pipeline-ops tools

Date: 2026-12-15

Phase 1 of the pipeline-operator agent: an MCP server that gives an agent
read-only tools for checking and diagnosing the `telemetry-cdc-s3-prod` job.
Code: [mcp/app.py](../mcp/app.py).

## 1. What was built

| Item | Value |
|---|---|
| App | `mcp-telemetry-ops` on Databricks Apps, Medium size |
| Server | FastMCP, Streamable HTTP, endpoint `/mcp` |
| Runs as | the app's own service principal (`app-whgk1r mcp-telemetry-ops`) |
| Data access | SQL on the Serverless Starter Warehouse; jobs API via the Databricks SDK |
| Security scan | clean on deployment |

| Tool | Returns |
|---|---|
| `get_pipeline_health` | latest run and per-task results, plus checks: duplicate readings, devices with more than one current SCD2 row, unsent incidents, non-OK devices; overall HEALTHY / NEEDS ATTENTION |
| `get_failed_task_error` | for a failed run (or the latest failed one), each failed task's error and its key log lines |
| `list_pending_incidents` | outbox incidents not yet SENT, and devices whose health is not OK |

## 2. Permissions (all read-only)

| Object | Permission |
|---|---|
| Job `telemetry-cdc-s3-prod` | CAN_VIEW |
| SQL warehouse (Serverless Starter) | CAN_USE |
| Catalog `telemetry_ext` | USE CATALOG |
| Schemas `telemetry_ext.silver`, `telemetry_ext.gold` | USE SCHEMA, SELECT |

The app cannot run, change or delete anything. Phase 2 will add a job run
permission for the approval-gated repair action.

## 3. How it was tested

1. **Local:** the same server ran as a local process in a Databricks session and
   was called with a real MCP client over Streamable HTTP.
2. **Live:** after deployment, a test script on a Windows laptop (VS Code,
   Databricks CLI v1.30.0, MCP Python client) called the deployed endpoint with
   an OAuth token from `databricks auth token`. Each tool queried data as the
   app's own service principal, which also tested the permissions in section 2.

Expected answers were taken beforehand from direct queries in Databricks.

## 4. Live test results

All 3 tools were listed and none returned an error.

| Tool | Live result | Expected | Match |
|---|---|---|---|
| `get_pipeline_health` | HEALTHY; latest run 1493667954476, all 7 tasks SUCCESS (bronze, silver_devices, silver_readings, gold, outbox, send_servicenow, dbt_build); duplicate readings 0, multiple current rows 0, unsent incidents 0, non-OK devices 2 | same | yes |
| `list_pending_incidents` | no pending incidents; non-OK devices D010 (cooler, S01, AT_RISK, 3 errors in the last hour) and D011 (freezer, S02, NO_SIGNAL) | same | yes |
| `get_failed_task_error` (run 621359585883649) | 2 failed `dbt_build` attempts; key log line `PERMISSION_DENIED: Principal 'telemetry-cicd' does not have MANAGE on Table 'telemetry_ext.dbt_staging.stg_devices'` | the known root cause of that run | yes |

The last check shows the value of the tool: the task's own error is only dbt's
generic "returned non-zero exit status 1", while the tool surfaces the actual
permission error from the logs.

## 5. Gotchas

1. Databricks Apps accept **OAuth tokens only**. A personal access token or a
   notebook session token gets `401 Unauthorized`. Use `databricks auth login`,
   then `databricks auth token`.
2. An app runs as **its own service principal**, created with the app, not as
   the CI service principal. Grant it permissions separately.
3. Keep tokens out of chat and files: set them in an environment variable in
   the terminal, for example
   `$env:DATABRICKS_TOKEN = (databricks auth token --host <workspace-url> | ConvertFrom-Json).access_token`.

## 6. Cost and operation

- A Medium app uses 0.5 DBU/hour while running (about $0.20/hour at list
  price). The app is kept **stopped** and started only for demos; this test
  session cost a few cents.
- Restart without redeploying: `databricks apps start mcp-telemetry-ops`.

## 7. Next: Phase 2

An agent with a chat UI that uses these tools, plus one action, repair or
re-run the S3 job, which runs only after the user approves it in chat.
