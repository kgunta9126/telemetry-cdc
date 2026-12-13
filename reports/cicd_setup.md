# CI/CD Setup: Service Principal, GitHub Actions, and Access Grants

Set up 2026-12-13. This documents the CI/CD step of the README walkthrough: how the `telemetry-cicd` service principal was created, what access it was granted, how the GitHub Actions workflow authenticates, and the gotchas hit along the way.

## What the CI/CD pipeline does

`.github/workflows/deploy.yml` (test-and-deploy):

* On every pull request: installs dev requirements, runs `pytest -q`, then `databricks bundle validate -t prod`.
* On push to `main`: additionally runs `databricks bundle deploy -t prod`, which deploys the `telemetry-cdc-prod` job (bronze -> silver devices/readings -> gold -> outbox, serverless compute, notebooks synced from `src/`).
* The tests need JDK 17: ubuntu-latest now ships a JDK too new for PySpark 3.5.1 (local SparkSession fails with `UnsupportedOperationException: getSubject is not supported`), so the workflow sets up Temurin 17 via `actions/setup-java` before `pytest`.

Authentication is machine-to-machine OAuth: the three repo secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` identify the `telemetry-cicd` service principal.

## Bundle configuration

`databricks.yml` targets were updated from the template placeholder to this workspace: `https://dbc-a3dc1b5a-bb53.cloud.databricks.com` (both `dev` and `prod`). The prod target is `mode: production` with `root_path: /Workspace/Shared/.bundle/telemetry-cdc/prod`.

`databricks bundle validate -t prod` passes with the real host: it resolves the job, task dependency graph, and all notebook paths.

## Service principal

* Name: `telemetry-cicd`, application ID (client ID) `134c652a-8eab-4427-a63a-ecb363b2c143`.
* Created via Settings > Identity and access > Service principals (workspace UI; API/CLI creation is blocked for on-behalf-of tokens).
* OAuth secret generated on the SP's Secrets tab; the secret value lives only in the GitHub repo secret `DATABRICKS_CLIENT_SECRET` (never in the repo).

### Known pitfall: duplicate service principals

Three SPs ended up named `telemetry-cicd` (the UI's SP list lags, so "Add new" was clicked repeatedly). With duplicate display names, `GRANT ... TO `telemetry-cicd`` fails with `PRINCIPAL_DOES_NOT_EXIST` because Unity Catalog cannot resolve the name. The fix: **grant by the SP's application UUID instead of its display name** — `GRANT ... TO `134c652a-8eab-4427-a63a-ecb363b2c143`` works and is unambiguous. The two unused duplicates (application IDs `6e9da824-756c-48e2-8586-38320f9474ce` and `98afbc53-38b2-4f31-957b-c18a2917c1a6`) are safe to delete in the UI.

### Known pitfall: OAuth secret scope

When generating the OAuth secret, the scope selector must include the APIs the workflow calls. A secret scoped only to access management is not enough — `bundle deploy` needs jobs, workspace files, and Unity Catalog APIs. For this demo the secret is scoped to **all APIs** (minimal alternative: the `jobs` and `workspace` scopes). Scopes are fixed at generation time; changing them means generating a new secret and updating `DATABRICKS_CLIENT_SECRET` in GitHub. Client ID stays the same across secret regeneration.

## Access granted to telemetry-cicd

Entitlements (via SCIM):

* `workspace-access` (can use the workspace and run jobs)
* `databricks-sql-access`

Unity Catalog (granted by application UUID, verified via `information_schema`):

* `USE CATALOG` on catalog `telemetry`.
* `USE SCHEMA`, `SELECT`, `MODIFY`, `CREATE TABLE` on schemas `telemetry.raw`, `telemetry.bronze`, `telemetry.silver`, `telemetry.gold` (16 schema grants verified).
* `READ VOLUME`, `WRITE VOLUME` on `telemetry.raw.landing` and `telemetry.raw.checkpoints` (Auto Loader input and streaming checkpoints).

Deploy folder:

* The `/Workspace/Shared` root cannot take direct permission changes, so `/Workspace/Shared/.bundle/telemetry-cdc/prod` was pre-created and the SP was granted `CAN MANAGE` on it. `bundle deploy -t prod` writes its `files/`, `state/`, and `artifacts/` folders there.

## GitHub repo secrets

Added under Settings > Secrets and variables > Actions:

| Secret | Value |
| --- | --- |
| `DATABRICKS_HOST` | `https://dbc-a3dc1b5a-bb53.cloud.databricks.com` |
| `DATABRICKS_CLIENT_ID` | `134c652a-8eab-4427-a63a-ecb363b2c143` |
| `DATABRICKS_CLIENT_SECRET` | (the generated OAuth secret; not stored anywhere in the repo) |

## Runbook

1. Make a change on a branch, open a PR: workflow runs unit tests + `bundle validate -t prod`.
2. Merge to `main`: workflow additionally runs `bundle deploy -t prod`; the `telemetry-cdc-prod` job appears in the Jobs UI under `/Workspace/Shared/.bundle/telemetry-cdc/prod`.
3. Run the job from the Jobs UI to execute the batch flow on the deployed notebooks.
4. If auth fails with a scope/insufficient-permission error: regenerate the SP OAuth secret with broader scope and update `DATABRICKS_CLIENT_SECRET`.
5. If a grant fails with `PRINCIPAL_DOES_NOT_EXIST` despite the SP existing: check for duplicate display names and grant by application UUID.

## Remaining hygiene items

* Delete the two duplicate `telemetry-cicd` service principals listed above (UI only; API deletion is a blocked destructive operation).
* The `/Workspace/Shared` deploy location is readable by all workspace users (the CLI warns about this on every deploy). Fine for a demo; for anything real, move `root_path` to a restricted folder.
