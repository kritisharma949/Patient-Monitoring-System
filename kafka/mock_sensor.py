"""
mock_sensor.py — Simulates real IoT patient monitor sensors
Produces realistic vitals to Kafka with gradual drift, spikes, and deterioration patterns.

Usage:
    # Monitor all patients in DB
    python mock_sensor.py

    # Monitor specific patients
    python mock_sensor.py --patients 1 2 3

    # Custom interval
    python mock_sensor.py --interval 5

    # Simulate a deteriorating patient
    python mock_sensor.py --patients 1 --scenario deteriorate

    # Available scenarios: normal, deteriorate, recover, cardiac, hypoxia, fever
    python mock_sensor.py --patients 2 --scenario cardiac --interval 3
"""

import argparse
import json
import logging
import math
import os
import random
import time
from dataclasses import dataclass, field
from typing import Optional

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("sensor")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://pmuser:pmpassword@localhost:5432/patient_monitor")


# ── Patient state ─────────────────────────────────────────────────────────────
@dataclass
class PatientState:
    patient_id: int
    scenario: str = "normal"

    # Baseline vitals (personalised per patient)
    base_hr:   float = field(default_factory=lambda: random.uniform(65, 80))
    base_spo2: float = field(default_factory=lambda: random.uniform(96, 99))
    base_sbp:  float = field(default_factory=lambda: random.uniform(110, 130))
    base_dbp:  float = field(default_factory=lambda: random.uniform(70, 85))
    base_temp: float = field(default_factory=lambda: random.uniform(36.4, 37.2))
    base_rr:   float = field(default_factory=lambda: random.uniform(13, 17))

    # Current values (drift from baseline)
    hr:   float = 0.0
    spo2: float = 0.0
    sbp:  float = 0.0
    dbp:  float = 0.0
    temp: float = 0.0
    rr:   float = 0.0

    tick: int = 0          # reading counter
    phase: float = 0.0     # sine wave phase for natural oscillation

    def __post_init__(self):
        # Start at baseline
        self.hr   = self.base_hr
        self.spo2 = self.base_spo2
        self.sbp  = self.base_sbp
        self.dbp  = self.base_dbp
        self.temp = self.base_temp
        self.rr   = self.base_rr


# ── Vital sign generators ─────────────────────────────────────────────────────

def _clamp(val, lo, hi):
    return max(lo, min(hi, val))


def _noise(scale=1.0):
    """Small random noise."""
    return random.gauss(0, scale)


def _sine(tick, period=60, amplitude=1.0):
    """Slow sinusoidal drift — mimics natural body rhythms."""
    return amplitude * math.sin(2 * math.pi * tick / period)


def generate_normal(state: PatientState) -> dict:
    """Healthy patient with natural variation."""
    t = state.tick
    hr   = state.base_hr   + _sine(t, 40, 3)  + _noise(1.5)
    spo2 = state.base_spo2 + _sine(t, 80, 0.5) + _noise(0.3)
    sbp  = state.base_sbp  + _sine(t, 50, 4)  + _noise(2)
    dbp  = state.base_dbp  + _sine(t, 50, 2)  + _noise(1.5)
    temp = state.base_temp + _sine(t, 120, 0.1) + _noise(0.05)
    rr   = state.base_rr   + _sine(t, 30, 1)  + _noise(0.5)

    return dict(
        heart_rate       = _clamp(hr,   40, 120),
        spo2             = _clamp(spo2, 93, 100),
        systolic_bp      = int(_clamp(sbp, 90, 150)),
        diastolic_bp     = int(_clamp(dbp, 55, 100)),
        temperature      = round(_clamp(temp, 36.0, 37.8), 1),
        respiratory_rate = int(_clamp(rr, 10, 22)),
    )


def generate_deteriorate(state: PatientState) -> dict:
    """Patient slowly getting worse over time."""
    t = state.tick
    # Gradual deterioration over ~100 ticks
    factor = min(t / 100.0, 1.0)

    hr   = state.base_hr   + factor * 35  + _noise(2)    # tachycardia
    spo2 = state.base_spo2 - factor * 8   + _noise(0.5)  # dropping O2
    sbp  = state.base_sbp  - factor * 25  + _noise(3)    # hypotension
    dbp  = state.base_dbp  - factor * 10  + _noise(2)
    temp = state.base_temp + factor * 2.5 + _noise(0.1)  # fever
    rr   = state.base_rr   + factor * 10  + _noise(1)    # tachypnea

    return dict(
        heart_rate       = _clamp(hr,   30, 180),
        spo2             = _clamp(spo2, 70, 100),
        systolic_bp      = int(_clamp(sbp, 60, 180)),
        diastolic_bp     = int(_clamp(dbp, 40, 120)),
        temperature      = round(_clamp(temp, 35.0, 41.0), 1),
        respiratory_rate = int(_clamp(rr, 6, 40)),
    )


def generate_recover(state: PatientState) -> dict:
    """Patient recovering — vitals improving toward normal."""
    t = state.tick
    # Start bad, improve over ~80 ticks
    factor = max(1.0 - t / 80.0, 0.0)

    hr   = state.base_hr   + factor * 30  + _noise(1.5)
    spo2 = state.base_spo2 - factor * 6   + _noise(0.4)
    sbp  = state.base_sbp  - factor * 20  + _noise(2)
    dbp  = state.base_dbp  - factor * 8   + _noise(1.5)
    temp = state.base_temp + factor * 1.8 + _noise(0.08)
    rr   = state.base_rr   + factor * 8   + _noise(0.8)

    return dict(
        heart_rate       = _clamp(hr,   50, 160),
        spo2             = _clamp(spo2, 82, 100),
        systolic_bp      = int(_clamp(sbp, 75, 160)),
        diastolic_bp     = int(_clamp(dbp, 50, 105)),
        temperature      = round(_clamp(temp, 35.5, 40.0), 1),
        respiratory_rate = int(_clamp(rr, 8, 32)),
    )


def generate_cardiac(state: PatientState) -> dict:
    """Cardiac event — irregular, high HR with BP crash."""
    t = state.tick
    # Random spikes in HR (arrhythmia simulation)
    spike = 40 if random.random() < 0.15 else 0
    hr   = state.base_hr + 45 + spike + _noise(8)
    spo2 = state.base_spo2 - 4 + _noise(1)
    sbp  = state.base_sbp  - 30 + _noise(6)   # BP crashing
    dbp  = state.base_dbp  - 15 + _noise(4)
    temp = state.base_temp + 0.8 + _noise(0.1)
    rr   = state.base_rr   + 8   + _noise(2)

    return dict(
        heart_rate       = _clamp(hr,   30, 220),
        spo2             = _clamp(spo2, 82, 100),
        systolic_bp      = int(_clamp(sbp, 60, 170)),
        diastolic_bp     = int(_clamp(dbp, 35, 110)),
        temperature      = round(_clamp(temp, 36.0, 38.5), 1),
        respiratory_rate = int(_clamp(rr, 10, 35)),
    )


def generate_hypoxia(state: PatientState) -> dict:
    """Low oxygen — SpO2 dropping, compensatory tachycardia."""
    t = state.tick
    drop = min(t / 60.0, 1.0) * 12   # SpO2 drops over time
    hr   = state.base_hr   + drop * 2.5 + _noise(2)   # compensatory HR rise
    spo2 = state.base_spo2 - drop       + _noise(0.8)
    sbp  = state.base_sbp  + _noise(3)
    dbp  = state.base_dbp  + _noise(2)
    temp = state.base_temp + 0.4 + _noise(0.05)
    rr   = state.base_rr   + drop * 1.2 + _noise(1)   # breathing faster

    return dict(
        heart_rate       = _clamp(hr,   50, 160),
        spo2             = _clamp(spo2, 72, 100),
        systolic_bp      = int(_clamp(sbp, 85, 155)),
        diastolic_bp     = int(_clamp(dbp, 55, 100)),
        temperature      = round(_clamp(temp, 36.2, 38.0), 1),
        respiratory_rate = int(_clamp(rr, 12, 38)),
    )


def generate_fever(state: PatientState) -> dict:
    """High fever — elevated temp, tachycardia, low BP."""
    t = state.tick
    peak = _sine(t, 100, 1.5) + 1.5   # fever oscillates
    hr   = state.base_hr   + peak * 10 + _noise(2)
    spo2 = state.base_spo2 - peak * 0.5 + _noise(0.4)
    sbp  = state.base_sbp  - peak * 4  + _noise(3)
    dbp  = state.base_dbp  - peak * 2  + _noise(2)
    temp = state.base_temp + 2.5 + peak * 0.5 + _noise(0.15)
    rr   = state.base_rr   + peak * 3  + _noise(1)

    return dict(
        heart_rate       = _clamp(hr,   55, 145),
        spo2             = _clamp(spo2, 91, 100),
        systolic_bp      = int(_clamp(sbp, 85, 155)),
        diastolic_bp     = int(_clamp(dbp, 50, 100)),
        temperature      = round(_clamp(temp, 37.5, 41.5), 1),
        respiratory_rate = int(_clamp(rr, 12, 30)),
    )


SCENARIO_MAP = {
    "normal":      generate_normal,
    "deteriorate": generate_deteriorate,
    "recover":     generate_recover,
    "cardiac":     generate_cardiac,
    "hypoxia":     generate_hypoxia,
    "fever":       generate_fever,
}


# ── Condition classifier ──────────────────────────────────────────────────────

def classify_condition(v: dict) -> str:
    hr  = v["heart_rate"]
    sp  = v["spo2"]
    sbp = v["systolic_bp"]
    tmp = v["temperature"]
    rr  = v["respiratory_rate"]

    if (hr < 40 or hr > 130 or sp < 90 or sbp < 80
            or sbp > 180 or tmp < 35 or tmp > 39.5 or rr < 8 or rr > 30):
        return "critical"
    if (hr < 50 or hr > 100 or sp < 94 or sbp < 90
            or sbp > 140 or tmp < 36 or tmp > 37.5 or rr < 12 or rr > 20):
        return "warning"
    return "stable"


# ── Kafka ─────────────────────────────────────────────────────────────────────

def connect_kafka() -> KafkaProducer:
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
            )
            log.info("✓ Connected to Kafka at %s", BOOTSTRAP)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/30) — retrying in 3s…", attempt + 1)
            time.sleep(3)
    raise RuntimeError("Cannot connect to Kafka after 30 attempts")


# ── Patient IDs from DB ───────────────────────────────────────────────────────

def fetch_patient_ids() -> list:
    try:
        import psycopg2
        conn = psycopg2.connect(DATABASE_URL)
        cur  = conn.cursor()
        cur.execute("SELECT id, name FROM patients WHERE active = TRUE ORDER BY id")
        rows = cur.fetchall()
        cur.close(); conn.close()
        log.info("Found %d active patients in DB: %s",
                 len(rows), ", ".join(f"{r[1]} (id={r[0]})" for r in rows))
        return [r[0] for r in rows]
    except Exception as exc:
        log.warning("DB unavailable (%s) — defaulting to patients 1–5", exc)
        return list(range(1, 6))


# ── Pretty print ──────────────────────────────────────────────────────────────

CONDITION_COLOUR = {
    "stable":   "\033[32m",   # green
    "warning":  "\033[33m",   # yellow
    "critical": "\033[31m",   # red
}
RESET = "\033[0m"


def log_reading(pid: int, vitals: dict, condition: str, scenario: str, tick: int):
    col = CONDITION_COLOUR.get(condition, "")
    log.info(
        "Patient %-3d [tick %3d] [%-11s] %s%-8s%s | "
        "HR=%-5.1f SpO2=%-5.1f BP=%d/%d Temp=%-4.1f RR=%d",
        pid, tick, scenario, col, condition, RESET,
        vitals["heart_rate"], vitals["spo2"],
        vitals["systolic_bp"], vitals["diastolic_bp"],
        vitals["temperature"], vitals["respiratory_rate"],
    )


# ── Main loop ─────────────────────────────────────────────────────────────────

def run(patient_ids: list, scenario: str, interval: float, mixed: bool):
    producer = connect_kafka()

    # Create one state object per patient
    states: dict[int, PatientState] = {}
    for pid in patient_ids:
        sc = random.choice(list(SCENARIO_MAP)) if mixed else scenario
        states[pid] = PatientState(patient_id=pid, scenario=sc)
        log.info("Patient %d → scenario: %s", pid, sc)

    log.info("Sending vitals every %.1fs. Press Ctrl+C to stop.\n", interval)

    try:
        while True:
            for pid, state in states.items():
                generator = SCENARIO_MAP[state.scenario]
                vitals    = generator(state)
                condition = classify_condition(vitals)

                payload = {
                    "patient_id": pid,
                    "condition":  condition,
                    **vitals,
                }

                producer.send("vitals", value=payload)

                # Also send alert if condition is not stable
                if condition in ("warning", "critical"):
                    issues = []
                    if vitals["heart_rate"] < 50 or vitals["heart_rate"] > 100:
                        issues.append(f"HR {vitals['heart_rate']:.1f} bpm")
                    if vitals["spo2"] < 94:
                        issues.append(f"SpO2 {vitals['spo2']:.1f}%")
                    if vitals["systolic_bp"] < 90 or vitals["systolic_bp"] > 140:
                        issues.append(f"BP {vitals['systolic_bp']}/{vitals['diastolic_bp']} mmHg")
                    if vitals["temperature"] < 36 or vitals["temperature"] > 37.5:
                        issues.append(f"Temp {vitals['temperature']}°C")
                    if vitals["respiratory_rate"] < 12 or vitals["respiratory_rate"] > 20:
                        issues.append(f"RR {vitals['respiratory_rate']} br/min")

                    if issues:
                        producer.send("alerts", value={
                            "patient_id": pid,
                            "alert_type": "vitals_threshold",
                            "severity":   condition,
                            "message":    "Abnormal: " + ", ".join(issues),
                        })

                log_reading(pid, vitals, condition, state.scenario, state.tick)
                state.tick += 1

            producer.flush()
            time.sleep(interval)

    except KeyboardInterrupt:
        log.info("\nStopped by user.")
    finally:
        producer.close()
        log.info("Kafka producer closed.")


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Mock IoT sensor — streams patient vitals to Kafka"
    )
    parser.add_argument(
        "--patients", type=int, nargs="+", default=None,
        help="Patient IDs to simulate (default: all from DB)",
    )
    parser.add_argument(
        "--scenario", type=str, default="normal",
        choices=list(SCENARIO_MAP.keys()),
        help="Vital signs pattern to simulate (default: normal)",
    )
    parser.add_argument(
        "--interval", type=float, default=5.0,
        help="Seconds between readings (default: 5)",
    )
    parser.add_argument(
        "--mixed", action="store_true",
        help="Assign a random scenario to each patient",
    )

    args = parser.parse_args()

    patient_ids = args.patients or fetch_patient_ids()
    if not patient_ids:
        log.error("No patients found. Add patients first via the web UI.")
        return

    log.info("=" * 60)
    log.info("  MedWatch Mock Sensor")
    log.info("  Patients : %s", patient_ids)
    log.info("  Scenario : %s", "mixed" if args.mixed else args.scenario)
    log.info("  Interval : %.1fs", args.interval)
    log.info("  Kafka    : %s", BOOTSTRAP)
    log.info("=" * 60)

    run(patient_ids, args.scenario, args.interval, args.mixed)


if __name__ == "__main__":
    main()
