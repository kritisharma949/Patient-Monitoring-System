"""
Background thread: Kafka → PostgreSQL → Socket.IO → Browser
"""
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone

log = logging.getLogger(__name__)


def _listener_thread(app):
    from kafka import KafkaConsumer
    from kafka.errors import NoBrokersAvailable

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                "vitals",
                "alerts",
                bootstrap_servers=bootstrap,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="flask-ui-group",
                consumer_timeout_ms=500,
            )
            log.info("✓ Kafka listener connected to %s", bootstrap)
            break
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/30) — retrying in 3s…", attempt + 1)
            time.sleep(3)

    if consumer is None:
        log.error("Could not connect to Kafka. Live UI updates disabled.")
        return

    from app import db, socketio
    from app.models import Vitals, Alert, Patient

    log.info("Kafka listener active — waiting for messages…")

    while True:
        try:
            for message in consumer:
                with app.app_context():
                    topic = message.topic
                    data  = message.value
                    if topic == "vitals":
                        _handle_vitals(data, db, socketio, Patient, Vitals)
                    elif topic == "alerts":
                        _handle_alert(data, db, socketio, Alert)
        except Exception as exc:
            log.exception("Listener error: %s — restarting in 2s", exc)
            time.sleep(2)


def _handle_vitals(data, db, socketio, Patient, Vitals):
    try:
        # ✅ FIX 2: capture exact server timestamp so frontend gets same time as terminal
        now = datetime.now()

        v = Vitals(
            patient_id       = data["patient_id"],
            heart_rate       = data.get("heart_rate"),
            spo2             = data.get("spo2"),
            systolic_bp      = data.get("systolic_bp"),
            diastolic_bp     = data.get("diastolic_bp"),
            temperature      = data.get("temperature"),
            respiratory_rate = data.get("respiratory_rate"),
            recorded_at      = now,
        )
        db.session.add(v)

        patient = Patient.query.get(data["patient_id"])
        if patient:
            patient.condition = data.get("condition", patient.condition)

        db.session.commit()

        # Send ISO timestamp to browser — browser converts to LOCAL time correctly
        payload = {
            "patient_id":       data["patient_id"],
            "heart_rate":       float(data.get("heart_rate", 0)),
            "spo2":             float(data.get("spo2", 0)),
            "systolic_bp":      data.get("systolic_bp"),
            "diastolic_bp":     data.get("diastolic_bp"),
            "temperature":      float(data.get("temperature", 0)),
            "respiratory_rate": data.get("respiratory_rate"),
            "condition":        data.get("condition", "stable"),
            "vitals_id":        v.id,
            "timestamp":        now.isoformat(),   # ← ISO string, parsed correctly by JS
        }

        # ✅ FIX 3: emit with namespace and broadcast=True for threading mode
        socketio.emit("vitals_update", payload, namespace="/", broadcast=True)

        log.info(
            "→ EMIT vitals patient=%d HR=%.1f SpO2=%.1f BP=%s/%s Temp=%.1f [%s] at %s",
            data["patient_id"],
            float(data.get("heart_rate", 0)),
            float(data.get("spo2", 0)),
            data.get("systolic_bp"),
            data.get("diastolic_bp"),
            float(data.get("temperature", 0)),
            data.get("condition", "stable"),
            now.strftime("%H:%M:%S"),
        )

    except Exception as exc:
        db.session.rollback()
        log.exception("Error saving vitals: %s", exc)


def _handle_alert(data, db, socketio, Alert):
    try:
        now = datetime.now(timezone.utc)

        a = Alert(
            patient_id  = data["patient_id"],
            alert_type  = data.get("alert_type", "vitals_threshold"),
            severity    = data.get("severity", "warning"),
            message     = data.get("message", ""),
            created_at  = now,
        )
        db.session.add(a)
        db.session.commit()

        socketio.emit("new_alert", {
            "alert_id":   a.id,
            "patient_id": data["patient_id"],
            "alert_type": a.alert_type,
            "severity":   a.severity,
            "message":    a.message,
            "timestamp":  now.isoformat(),
        }, namespace="/", broadcast=True)

        log.info("→ EMIT alert patient=%d [%s]: %s at %s",
                 data["patient_id"], a.severity, a.message, now.strftime("%H:%M:%S"))

    except Exception as exc:
        db.session.rollback()
        log.exception("Error saving alert: %s", exc)


def start_listener(app):
    t = threading.Thread(target=_listener_thread, args=(app,), daemon=True)
    t.start()
    log.info("Kafka listener thread started.")
