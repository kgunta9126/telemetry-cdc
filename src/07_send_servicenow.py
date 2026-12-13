# Databricks notebook source
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Post PENDING outbox rows to a ServiceNow Personal Developer Instance.
# Credentials are read from the 'servicenow' Databricks secret scope (never hardcoded).
# Requires outbound internet from the workspace.

import requests

SN_URL  = dbutils.secrets.get("servicenow", "url")
SN_USER = "admin"
SN_PWD  = dbutils.secrets.get("servicenow", "password")

pending = spark.table(f"{catalog}.gold.incident_outbox").filter("send_status = 'PENDING'").collect()
for row in pending:
    resp = requests.post(f"{SN_URL}/api/now/table/incident", auth=(SN_USER, SN_PWD),
                         headers={"Accept": "application/json"},
                         json={"short_description": row.short_description,
                               "urgency": "2", "correlation_id": row.incident_key},
                         timeout=30)
    status = "SENT" if resp.status_code == 201 else f"FAILED_{resp.status_code}"
    spark.sql(f"UPDATE {catalog}.gold.incident_outbox SET send_status = :s WHERE incident_key = :k",
              args={"s": status, "k": row.incident_key})
    print(row.device_id, status)
