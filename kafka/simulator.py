"""
Simulates IoT patient monitors by producing random vital-sign readings
to the Kafka 'vitals' and 'alerts' topics every few seconds.
"""
import json
import os
import random
import time
import logging

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("simulator")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

# Thresholds for generating alerts
THRESHOLDS = {
    "heart_rate":        {"warning": (50, 100), "critical": (40, 130)},
    "spo2":              {"warning": (94, 100), "critical": (90, 100)},
    "systolic_bp":       {"warning": (90, 140), "critical": (80, 180)},
    "temperature":       {"warning": (36.0, 37.5), "critical": (35.0, 39.5)},
    "respiratory_rate":  {"warning": (12, 20),  "critical": (8, 30)},
}


def connect():
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            log.info("Connected to Kafka.")
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/30)…", attempt + 1)
            time.sleep(3)
    raise RuntimeError("Cannot connect to Kafka")


def get_patient_ids():
    """Fetch active patient IDs from Postgres."""
    try:
        import psycopg2
        conn = psycopg2.connect(os.environ.get("DATABASE_URL"))
        cur  = conn.cursor()
        cur.execute("SELECT id FROM patients WHERE active = TRUE")
        ids = [row[0] for row in cur.fetchall()]
        cur.close()
        conn.close()
        return ids
    except Exception as exc:
        log.warning("Could not fetch patients: %s — using defaults [1..5]", exc)
        return list(range(1, 6))


def generate_vitals(patient_id: int) -> dict:
    hr  = round(random.gauss(75, 12), 1)
    sp  = round(random.gauss(97, 2),  1)
    sbp = int(random.gauss(120, 15))
    dbp = int(random.gauss(80, 10))
    tmp = round(random.gauss(37.0, 0.5), 1)
    rr  = int(random.gauss(16, 3))

    condition = "stable"
    for name, val in [("heart_rate", hr), ("spo2", sp),
                      ("systolic_bp", sbp), ("temperature", tmp), ("respiratory_rate", rr)]:
        lo_c, hi_c = THRESHOLDS[name]["critical"]
        lo_w, hi_w = THRESHOLDS[name]["warning"]
        if not (lo_c <= val <= hi_c):
            condition = "critical"
            break
        if not (lo_w <= val <= hi_w):
            if condition != "critical":
                condition = "warning"

    return {
        "patient_id":       patient_id,
        "heart_rate":       max(20, hr),
        "spo2":             min(100, max(70, sp)),
        "systolic_bp":      sbp,
        "diastolic_bp":     dbp,
        "temperature":      tmp,
        "respiratory_rate": max(4, rr),
        "condition":        condition,
    }


def maybe_alert(vitals: dict) -> dict | None:
    if vitals["condition"] == "stable":
        return None

    issues = []
    hr = vitals["heart_rate"]
    if hr < 50 or hr > 120:
        issues.append(f"Heart rate {hr} bpm")
    sp = vitals["spo2"]
    if sp < 94:
        issues.append(f"SpO₂ {sp}%")
    sbp = vitals["systolic_bp"]
    if sbp < 90 or sbp > 160:
        issues.append(f"BP {sbp}/{vitals['diastolic_bp']} mmHg")
    tmp = vitals["temperature"]
    if tmp < 35.5 or tmp > 38.5:
        issues.append(f"Temp {tmp}°C")

    if not issues:
        return None

    return {
        "patient_id": vitals["patient_id"],
        "alert_type": "vitals_threshold",
        "severity":   vitals["condition"],
        "message":    "Abnormal readings: " + "; ".join(issues),
    }


def main():
    producer   = connect()
    patient_ids = []

    while True:
        # Refresh patient list every 60 s
        if not patient_ids:
            patient_ids = get_patient_ids()
            log.info("Monitoring %d patients", len(patient_ids))

        for pid in patient_ids:
            vitals = generate_vitals(pid)
            producer.send("vitals", value=vitals)

            alert = maybe_alert(vitals)
            if alert:
                producer.send("alerts", value=alert)
                log.info("ALERT patient %d [%s]: %s", pid, alert["severity"], alert["message"])
            else:
                log.debug("Vitals patient %d: HR=%.1f SpO2=%.1f", pid,
                          vitals["heart_rate"], vitals["spo2"])

        producer.flush()
        time.sleep(random.uniform(2, 5))


if __name__ == "__main__":
    main()
