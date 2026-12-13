# Databricks notebook source
# Optional: post PENDING outbox rows to a ServiceNow Personal Developer Instance.
# Not part of the job. Requires outbound internet from the workspace.

import requests

dbutils.widgets.text("sn_url", "https://<your-instance>.service-now.com")
dbutils.widgets.text("sn_user", "admin")
dbutils.widgets.text("sn_password", "")   # better: dbutils.secrets.get("servicenow", "password")

SN_URL = dbutils.widgets.get("sn_url")
SN_USER = dbutils.widgets.get("sn_user")
SN_PWD = dbutils.widgets.get("sn_password")

pending = spark.table("telemetry.gold.incident_outbox").filter("send_status = 'PENDING'").collect()
for row in pending:
    resp = requests.post(f"{SN_URL}/api/now/table/incident", auth=(SN_USER, SN_PWD),
                         headers={"Accept": "application/json"},
                         json={"short_description": row.short_description,
                               "urgency": "2", "correlation_id": row.incident_key},
                         timeout=30)
    status = "SENT" if resp.status_code == 201 else f"FAILED_{resp.status_code}"
    spark.sql("UPDATE telemetry.gold.incident_outbox SET send_status = :s WHERE incident_key = :k",
              args={"s": status, "k": row.incident_key})
    print(row.device_id, status)
