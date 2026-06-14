from datetime import datetime, timezone
from flask_login import UserMixin
from werkzeug.security import generate_password_hash, check_password_hash
from app import db


class Patient(db.Model):
    __tablename__ = "patients"

    id          = db.Column(db.Integer, primary_key=True)
    name        = db.Column(db.String(120), nullable=False)
    age         = db.Column(db.Integer, nullable=False)
    ward        = db.Column(db.String(60), nullable=False)
    bed_number  = db.Column(db.String(20), nullable=False)
    condition   = db.Column(db.String(20), nullable=False, default="stable")
    admitted_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    active      = db.Column(db.Boolean, nullable=False, default=True)

    vitals = db.relationship("Vitals", back_populates="patient", lazy="dynamic",
                             cascade="all, delete-orphan")
    alerts = db.relationship("Alert", back_populates="patient", lazy="dynamic",
                             cascade="all, delete-orphan")

    def latest_vitals(self):
        return self.vitals.order_by(Vitals.recorded_at.desc()).first()

    def to_dict(self):
        lv = self.latest_vitals()
        return {
            "id":         self.id,
            "name":       self.name,
            "age":        self.age,
            "ward":       self.ward,
            "bed_number": self.bed_number,
            "condition":  self.condition,
            "vitals":     lv.to_dict() if lv else None,
        }


class Vitals(db.Model):
    __tablename__ = "vitals"

    id               = db.Column(db.BigInteger, primary_key=True)
    patient_id       = db.Column(db.Integer, db.ForeignKey("patients.id"), nullable=False)
    heart_rate       = db.Column(db.Numeric(5, 1))
    spo2             = db.Column(db.Numeric(4, 1))
    systolic_bp      = db.Column(db.Integer)
    diastolic_bp     = db.Column(db.Integer)
    temperature      = db.Column(db.Numeric(4, 1))
    respiratory_rate = db.Column(db.Integer)
    recorded_at      = db.Column(db.DateTime(timezone=True),
                                 default=lambda: datetime.now())

    patient = db.relationship("Patient", back_populates="vitals")

    def to_dict(self):
        return {
            "id":               self.id,
            "patient_id":       self.patient_id,
            "heart_rate":       float(self.heart_rate)       if self.heart_rate       else None,
            "spo2":             float(self.spo2)             if self.spo2             else None,
            "systolic_bp":      self.systolic_bp,
            "diastolic_bp":     self.diastolic_bp,
            "temperature":      float(self.temperature)      if self.temperature      else None,
            "respiratory_rate": self.respiratory_rate,
            "recorded_at":      self.recorded_at.isoformat() if self.recorded_at      else None,
        }


class Alert(db.Model):
    __tablename__ = "alerts"

    id           = db.Column(db.BigInteger, primary_key=True)
    patient_id   = db.Column(db.Integer, db.ForeignKey("patients.id"), nullable=False)
    alert_type   = db.Column(db.String(60), nullable=False)
    severity     = db.Column(db.String(20), nullable=False)
    message      = db.Column(db.Text, nullable=False)
    acknowledged = db.Column(db.Boolean, nullable=False, default=False)
    created_at   = db.Column(db.DateTime(timezone=True),
                             default=lambda: datetime.now(timezone.utc))

    patient = db.relationship("Patient", back_populates="alerts")

    def to_dict(self):
        return {
            "id":           self.id,
            "patient_id":   self.patient_id,
            "patient_name": self.patient.name if self.patient else "Unknown",
            "alert_type":   self.alert_type,
            "severity":     self.severity,
            "message":      self.message,
            "acknowledged": self.acknowledged,
            "created_at":   self.created_at.isoformat() if self.created_at else None,
        }


class User(UserMixin, db.Model):
    __tablename__ = "users"

    id            = db.Column(db.Integer, primary_key=True)
    username      = db.Column(db.String(80), unique=True, nullable=False)
    password_hash = db.Column(db.String(256), nullable=False)
    role          = db.Column(db.String(20), nullable=False, default="nurse")

    def set_password(self, password):
        self.password_hash = generate_password_hash(password)

    def check_password(self, password):
        return check_password_hash(self.password_hash, password)
