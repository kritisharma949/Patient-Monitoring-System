"""
Standalone Kafka consumer — stores every message to Postgres directly.
Useful for running as a separate worker without the Flask app.
"""
import json
import logging
import os
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")

BOOTSTRAP   = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://pmuser:pmpassword@localhost:5432/patient_monitor")


def get_db():
    for _ in range(20):
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError:
            log.warning("Postgres not ready, retrying…")
            time.sleep(3)
    raise RuntimeError("Cannot connect to Postgres")


def get_consumer():
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                "vitals",
                "alerts",
                bootstrap_servers=BOOTSTRAP,
                value_deserializer=lambda m: json.loads(m.decode()),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="standalone-consumer-group",
            )
            log.info("Kafka consumer ready.")
            return consumer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (%d/30)…", attempt + 1)
            time.sleep(3)
    raise RuntimeError("Cannot connect to Kafka")


def handle_vitals(cur, data: dict):
    cur.execute(
        """
        INSERT INTO vitals (patient_id, heart_rate, spo2, systolic_bp, diastolic_bp,
                            temperature, respiratory_rate)
        VALUES (%(patient_id)s, %(heart_rate)s, %(spo2)s, %(systolic_bp)s,
                %(diastolic_bp)s, %(temperature)s, %(respiratory_rate)s)
        """,
        data,
    )
    # Update patient condition
    cur.execute(
        "UPDATE patients SET condition = %(condition)s WHERE id = %(patient_id)s",
        {"condition": data.get("condition", "stable"), "patient_id": data["patient_id"]},
    )


def handle_alert(cur, data: dict):
    cur.execute(
        """
        INSERT INTO alerts (patient_id, alert_type, severity, message)
        VALUES (%(patient_id)s, %(alert_type)s, %(severity)s, %(message)s)
        """,
        data,
    )


def main():
    db       = get_db()
    consumer = get_consumer()
    cur      = db.cursor()

    log.info("Listening for messages…")
    for message in consumer:
        topic = message.topic
        data  = message.value
        try:
            if topic == "vitals":
                handle_vitals(cur, data)
            elif topic == "alerts":
                handle_alert(cur, data)
            db.commit()
        except Exception as exc:
            db.rollback()
            log.exception("Error processing message: %s", exc)


if __name__ == "__main__":
    main()
