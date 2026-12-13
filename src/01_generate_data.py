# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Generates 3 batches of device (CDC) and sensor readings JSON into the landing volume.
# Run with batch = 1, then 2, then 3, running the pipeline after each.

import json, random
from datetime import datetime, timedelta

dbutils.widgets.text("batch", "1")
BATCH = int(dbutils.widgets.get("batch"))
BASE = "/Volumes/telemetry/raw/landing"
random.seed(BATCH)

EQUIP = ["cooler", "freezer", "coffee", "fountain", "hvac"]
NORMAL = {"cooler": (3, 0.5), "freezer": (-18, 1), "coffee": (88, 2),
          "fountain": (3, 0.5), "hvac": (22, 1)}
DAY = {1: datetime(2026, 12, 1, 8), 2: datetime(2026, 12, 2, 8), 3: datetime(2026, 12, 3, 8)}
fmt = lambda ts: ts.strftime("%Y-%m-%d %H:%M:%S")
etype = lambda did: EQUIP[int(did[1:]) % 5]


def dev(did, ts, op="I", firmware="1.0", status="active"):
    i = int(did[1:])
    return {"device_id": did, "store_id": f"S{i % 5 + 1:02d}", "equipment_type": etype(did),
            "firmware": firmware, "status": status, "op": op, "updated_ts": fmt(ts)}


def readings(day, device_ids, skip=(), anomaly=None):
    rows = []
    for did in device_ids:
        if did in skip:
            continue
        mu, sd = NORMAL[etype(did)]
        for k in range(12):  # 12 readings, every 5 minutes
            temp = round(3 + k * 0.8, 2) if did == anomaly else round(random.gauss(mu, sd), 2)
            rows.append({"device_id": did, "event_ts": fmt(day + timedelta(minutes=5 * k)),
                         "temp_c": temp, "compressor_on": random.random() < 0.6,
                         "door_open": random.random() < 0.1,
                         "error_code": "E42" if did == anomaly and k > 8 else None})
    return rows


all20 = [f"D{i:03d}" for i in range(1, 21)]
t = DAY[BATCH]

if BATCH == 1:  # initial load
    devices = [dev(d, t) for d in all20]
    reads = readings(t, all20)
elif BATCH == 2:  # updates, duplicate change, inserts, delete
    devices = [dev(f"D{i:03d}", t, "U", firmware="1.1") for i in range(1, 6)]
    devices.append(dev("D003", t + timedelta(minutes=5), "U", firmware="1.2"))  # 2nd change, same batch
    devices += [dev("D021", t), dev("D022", t), dev("D020", t, "D")]
    live = [d for d in all20 if d != "D020"] + ["D021", "D022"]
    reads = readings(t, live, skip={"D005"})  # D005 readings arrive late, in batch 3
    reads += reads[:5]  # exact duplicates
    reads += [{**reads[0], "event_ts": fmt(t + timedelta(hours=2)), "temp_c": None},
              {**reads[1], "event_ts": fmt(t + timedelta(minutes=125)), "temp_c": 999.0}]  # bad rows
else:  # late update, real update, anomaly, silent device
    devices = [dev("D001", DAY[1] + timedelta(minutes=30), "U", firmware="0.9"),  # older than batch 2
               dev("D002", t, "U", firmware="1.1", status="maintenance")]
    live = [d for d in all20 if d != "D020"] + ["D021", "D022"]
    reads = readings(t, live, skip={"D011"}, anomaly="D010")
    reads += readings(DAY[2], ["D005"])  # late readings from yesterday

put = lambda path, rows: dbutils.fs.put(path, "\n".join(json.dumps(r) for r in rows), overwrite=True)
put(f"{BASE}/devices/devices_batch_{BATCH}.json", devices)
put(f"{BASE}/readings/readings_batch_{BATCH}.json", reads)
print(f"batch {BATCH}: {len(devices)} device rows, {len(reads)} readings")
