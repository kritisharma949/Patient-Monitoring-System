# MedWatch — Patient Monitoring System

Real-time patient vitals monitoring built with **Flask + PostgreSQL + Apache Kafka**, all containerised with Docker Compose.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     Docker Network                       │
│                                                          │
│  ┌──────────┐    vitals/alerts    ┌──────────────────┐  │
│  │Simulator │ ──── Kafka ──────── │ Flask (web)       │  │
│  │(producer)│                     │  + SocketIO       │  │
│  └──────────┘   ┌──────────┐      │  + Kafka listener │  │
│                 │Consumer  │      └──────┬───────────┘  │
│                 │(worker)  │             │ SQL           │
│                 └────┬─────┘      ┌─────▼───────────┐  │
│                      │ SQL        │   PostgreSQL 16   │  │
│                      └────────────►                   │  │
│                                   └───────────────────┘  │
└─────────────────────────────────────────────────────────┘
```

### Services
| Service | Description |
|---------|-------------|
| `postgres` | Stores patients, vitals history, alerts, users |
| `zookeeper` | Required by Kafka |
| `kafka` | Message broker — topics: `vitals`, `alerts` |
| `web` | Flask app with Socket.IO (real-time push to browser) |
| `simulator` | Generates random vital readings every 2–5 s per patient |
| `consumer` | Standalone worker that persists Kafka messages to Postgres |

## Quick Start

```bash
# 1 — Clone / copy project
git clone <repo>
cd patient-monitoring-system

# 2 — Start everything
docker compose up --build

# 3 — Open browser
open http://localhost:5000

# Login: admin / admin123
```

## First-time Setup

The `migrations/init.sql` script runs automatically on first Postgres startup.  
It creates all tables and seeds 5 demo patients plus an admin user.

**Change the default password** before deploying anywhere:

```bash
docker compose exec web python - <<'EOF'
from app import create_app, db
from app.models import User
app = create_app()
with app.app_context():
    u = User.query.filter_by(username='admin').first()
    u.set_password('YourNewPassword')
    db.session.commit()
    print('Password updated.')
EOF
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql://pmuser:pmpassword@postgres:5432/patient_monitor` | Postgres DSN |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `SECRET_KEY` | `dev-secret-change-me` | Flask session key — **always override in prod** |

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/patients` | List all active patients with latest vitals |
| POST | `/api/patients` | Admit a new patient |
| GET | `/api/patients/<id>/vitals` | Vitals history (`?limit=20`) |
| POST | `/api/alerts/<id>/acknowledge` | Acknowledge an alert |
| GET | `/api/stats` | Dashboard counts |

## Kafka Topics

| Topic | Producer | Consumer | Payload fields |
|-------|----------|----------|---------------|
| `vitals` | simulator | flask app, consumer | `patient_id`, `heart_rate`, `spo2`, `systolic_bp`, `diastolic_bp`, `temperature`, `respiratory_rate`, `condition` |
| `alerts` | simulator | flask app, consumer | `patient_id`, `alert_type`, `severity`, `message` |

## Development (without Docker)

```bash
# Start Postgres + Kafka only
docker compose up postgres zookeeper kafka

# Install dependencies
pip install -r requirements.txt

# Set env vars
export DATABASE_URL=postgresql://pmuser:pmpassword@localhost:5432/patient_monitor
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092

# Run Flask
python app.py

# In another terminal, run the simulator
python kafka/simulator.py
```

## Project Structure

```
patient-monitor/
├── app/
│   ├── __init__.py          # App factory, extensions
│   ├── models.py            # SQLAlchemy models
│   ├── routes.py            # Flask routes + REST API
│   ├── kafka_listener.py    # Background Kafka → SocketIO bridge
│   ├── static/
│   │   ├── css/main.css
│   │   └── js/app.js
│   └── templates/
│       ├── base.html
│       ├── login.html
│       ├── dashboard.html
│       ├── patient_detail.html
│       └── alerts.html
├── kafka/
│   ├── simulator.py         # Kafka producer (mock IoT devices)
│   └── consumer.py          # Standalone Kafka consumer
├── migrations/
│   └── init.sql             # DB schema + seed data
├── app.py                   # Entry point
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```
