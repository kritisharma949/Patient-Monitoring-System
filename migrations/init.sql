-- Patient Monitoring System Schema

CREATE TABLE IF NOT EXISTS patients (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(120) NOT NULL,
    age         INT NOT NULL,
    ward        VARCHAR(60) NOT NULL,
    bed_number  VARCHAR(20) NOT NULL,
    condition   VARCHAR(20) NOT NULL DEFAULT 'stable',  -- stable | warning | critical
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    active      BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS vitals (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      INT NOT NULL REFERENCES patients(id) ON DELETE CASCADE,
    heart_rate      NUMERIC(5,1),   -- bpm
    spo2            NUMERIC(4,1),   -- %
    systolic_bp     INT,            -- mmHg
    diastolic_bp    INT,            -- mmHg
    temperature     NUMERIC(4,1),   -- °C
    respiratory_rate INT,           -- breaths/min
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    id          BIGSERIAL PRIMARY KEY,
    patient_id  INT NOT NULL REFERENCES patients(id) ON DELETE CASCADE,
    alert_type  VARCHAR(60) NOT NULL,
    severity    VARCHAR(20) NOT NULL,   -- warning | critical
    message     TEXT NOT NULL,
    acknowledged BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    id            SERIAL PRIMARY KEY,
    username      VARCHAR(80) UNIQUE NOT NULL,
    password_hash VARCHAR(256) NOT NULL,
    role          VARCHAR(20) NOT NULL DEFAULT 'nurse'  -- admin | nurse | doctor
);

-- Indexes for fast queries
CREATE INDEX IF NOT EXISTS idx_vitals_patient_time ON vitals(patient_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_patient      ON alerts(patient_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_ack          ON alerts(acknowledged) WHERE acknowledged = FALSE;

-- Seed demo patients
INSERT INTO patients (name, age, ward, bed_number, condition) VALUES
    ('Alice Johnson',   45, 'ICU',      'A-01', 'critical'),
    ('Bob Martinez',    62, 'Cardiology','B-03', 'warning'),
    ('Carol Lee',       38, 'General',  'C-07', 'stable'),
    ('David Kim',       71, 'ICU',      'A-04', 'stable'),
    ('Emma Wilson',     55, 'Neurology','D-02', 'warning')
ON CONFLICT DO NOTHING;

-- Seed default admin user  (password: admin123 — change in prod)
INSERT INTO users (username, password_hash, role) VALUES
    ('admin', 'pbkdf2:sha256:600000$salt$hashedvalue', 'admin')
ON CONFLICT DO NOTHING;
