# ServiceNow Integration: Account Setup, Secrets, and End-to-End Job Run

Completed 2026-12-13. This documents the final step of the telemetry-cdc README walkthrough: wiring the ServiceNow send into the production job so device health incidents are automatically posted as ServiceNow tickets.

## Why ServiceNow integration is a separate step

The outbox pattern in notebook `06_outbox` writes `PENDING` rows to `telemetry.gold.incident_outbox` and stops there. The actual send to ServiceNow (`07_send_servicenow`) is intentionally decoupled from the core pipeline so that a ServiceNow outage or misconfiguration never causes the data job to fail. Incidents queue up in the outbox and are sent when the external system is available.

## Step 1 — Get a ServiceNow Personal Developer Instance (PDI)

A free PDI is available at [developer.servicenow.com](https://developer.servicenow.com):

1. Click **Sign In** > **Get a ServiceNow ID**, fill in name, email, country, password, accept terms.
2. Verify your email via the welcome email.
3. Once signed in, click **Request Instance** in the site header.
4. Select a release version and click **Request** (provisioning takes 5–10 minutes).
5. When the **"Your instance is ready!"** dialog appears, note:
   * **Instance URL**: `https://devXXXXX.service-now.com`
   * **Admin password**: copy immediately — shown only once at this point.
6. Click **Open Instance** to verify login works.

> **PDI hibernation**: PDIs hibernate after inactivity. Sign back into the Developer Site and click **Start Building** to wake one. ServiceNow can reclaim instances that have been inactive for a long time.

## Step 2 — Store credentials in Databricks Secrets

Credentials must never appear in notebook widgets, job parameters, or source code. They are stored in a Databricks workspace secret scope:

```bash
# Create the scope (one-time)
databricks secrets create-scope servicenow

# Store the two secrets
databricks secrets put-secret servicenow url      --string-value "https://devXXXXX.service-now.com"
databricks secrets put-secret servicenow password --string-value "<your-pdi-admin-password>"

# Verify keys exist (values are always masked)
databricks secrets list-secrets servicenow
```

Expected output:
```
key       last_updated_timestamp
password  ...
url       ...
```

### Grant the CI service principal read access

The `telemetry-cicd` SP (`134c652a-8eab-4427-a63a-ecb363b2c143`) runs the production job, so it must be able to read the secret scope:

```bash
databricks secrets put-acl servicenow 134c652a-8eab-4427-a63a-ecb363b2c143 READ
```

## Step 3 — Update notebook 07 to use Databricks Secrets

The original notebook used plain-text widget parameters for the URL and password. Updated to read from the secret scope:

```python
# Before (insecure — password visible in job parameters)
dbutils.widgets.text("sn_password", "")
SN_PWD = dbutils.widgets.get("sn_password")

# After (secure — value encrypted at rest, masked in logs)
SN_URL = dbutils.secrets.get("servicenow", "url")
SN_PWD = dbutils.secrets.get("servicenow", "password")
```

The notebook reads all PENDING rows from `telemetry.gold.incident_outbox`, posts each as a ServiceNow incident via the Table API (`POST /api/now/table/incident`), and updates `send_status` to `SENT` or `FAILED_<http_status>` accordingly.

## Step 4 — Add send_servicenow as a job task

`resources/job.yml` was updated to append a 6th task after `outbox`:

```yaml
- task_key: send_servicenow
  depends_on: [{ task_key: outbox }]
  notebook_task: { notebook_path: ../src/07_send_servicenow.py }
```

The full task dependency graph is now:

```
bronze (02)
  ├── silver_devices (03)  ─┐
  └── silver_readings (04) ─┴── gold (05) ── outbox (06) ── send_servicenow (07)
```

The change was pushed to `main`, which triggered CI (test → validate → deploy). The updated 6-task job was deployed to the workspace automatically by the `telemetry-cicd` service principal.

## Job run DAG

The 6-task production job DAG for `telemetry-cdc-prod` (run id `1000912264868722`, 132s):

```mermaid
flowchart LR
    B([bronze\n02_bronze_autoloader\n✓ 32s])
    SD([silver_devices\n03_silver_scd2\n✓ 27s])
    SR([silver_readings\n04_silver_readings\n✓ 19s])
    G([gold\n05_gold_health\n✓ 19s])
    O([outbox\n06_outbox\n✓ 10s])
    SN([send_servicenow\n07_send_servicenow\n✓ 10s])

    B --> SD
    B --> SR
    SD & SR --> G
    G --> O
    O --> SN
```

![telemetry-cdc-prod run DAG](../docs/images/job_run_dag.png)

## Step 5 — Production job run results

**Run ID**: `1000912264868722`  
**Job**: `telemetry-cdc-prod` (job id `741130942371808`)  
**Total duration**: 132 seconds  
**Result**: SUCCESS (all 6 tasks)

| Task | Notebook | Result |
| --- | --- | --- |
| bronze | 02_bronze_autoloader | SUCCESS |
| silver_devices | 03_silver_scd2 | SUCCESS |
| silver_readings | 04_silver_readings | SUCCESS |
| gold | 05_gold_health | SUCCESS |
| outbox | 06_outbox | SUCCESS |
| send_servicenow | 07_send_servicenow | SUCCESS |

## Step 6 — Verification

After the run, `telemetry.gold.incident_outbox` confirmed all 3 incidents were sent:

| device_id | short_description | send_status |
| --- | --- | --- |
| D005 | cooler D005 at store S01: NO_SIGNAL | SENT |
| D010 | cooler D010 at store S01: AT_RISK | SENT |
| D011 | freezer D011 at store S02: NO_SIGNAL | SENT |

The 3 corresponding incident tickets are visible in the ServiceNow PDI under **Incidents** (`https://dev519424.service-now.com`).

## Gotchas and lessons learned

* **Never put credentials in widget parameters** — job parameters appear in run logs. Use `dbutils.secrets.get()` and store values in a secret scope.
* **Secret scopes are invisible in the Catalog UI** — use `databricks secrets list-scopes` / `databricks secrets list-secrets <scope>` to inspect them. Values are always masked (`[REDACTED]` in notebook output).
* **The CI service principal needs READ on the scope** — without this grant, the deployed job fails with a permission error when it tries to read the secret at runtime, even though interactive users can read it fine.
* **The outbox pattern protects the pipeline** — `send_servicenow` is the last task in the DAG. If ServiceNow is unreachable, only that one task fails; bronze through outbox succeed and data is not lost. Rows remain `PENDING` and are picked up on the next run.
