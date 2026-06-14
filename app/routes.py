from flask import Blueprint, render_template, request, jsonify, redirect, url_for, flash
from flask_login import login_user, logout_user, login_required, current_user
from app import db
from app.models import Patient, Vitals, Alert, User
from zoneinfo import ZoneInfo

nepal_tz = ZoneInfo("Asia/Kathmandu")

main = Blueprint("main", __name__)


# ─── Auth ────────────────────────────────────────────────────────────────────

@main.route("/login", methods=["GET", "POST"])
def login():
    if current_user.is_authenticated:
        return redirect(url_for("main.dashboard"))
    if request.method == "POST":
        user = User.query.filter_by(username=request.form["username"]).first()
        if user and user.check_password(request.form["password"]):
            login_user(user)
            return redirect(url_for("main.dashboard"))
        flash("Invalid credentials", "error")
    return render_template("login.html")


@main.route("/logout")
@login_required
def logout():
    logout_user()
    return redirect(url_for("main.login"))


# ─── Pages ───────────────────────────────────────────────────────────────────

@main.route("/")
@login_required
def dashboard():
    patients = Patient.query.filter_by(active=True).order_by(Patient.condition).all()
    unacked_alerts = Alert.query.filter_by(acknowledged=False).count()
    return render_template("dashboard.html", patients=patients, unacked_alerts=unacked_alerts)


@main.route("/patient/<int:patient_id>")
@login_required
def patient_detail(patient_id):
    patient = Patient.query.get_or_404(patient_id)

    recent_vitals = (
        patient.vitals
        .order_by(Vitals.recorded_at.desc())
        .limit(50)
        .all()
    )

    recent_alerts = (
        patient.alerts
        .order_by(Alert.created_at.desc())
        .limit(20)
        .all()
    )

    for v in recent_vitals:
        if v.recorded_at:
            v.local_time = v.recorded_at.astimezone(
                ZoneInfo("Asia/Kathmandu")
            )

    return render_template(
        "patient_detail.html",
        patient=patient,
        recent_vitals=recent_vitals,
        recent_alerts=recent_alerts
    )

@main.route("/alerts")
@login_required
def alerts_page():
    alerts = (Alert.query
              .order_by(Alert.created_at.desc())
              .limit(100).all())
    return render_template("alerts.html", alerts=alerts)


# ─── REST API ─────────────────────────────────────────────────────────────────

@main.route("/api/patients")
@login_required
def api_patients():
    patients = Patient.query.filter_by(active=True).all()
    return jsonify([p.to_dict() for p in patients])


@main.route("/api/patients", methods=["POST"])
@login_required
def api_add_patient():
    data = request.get_json()
    p = Patient(
        name=data["name"],
        age=int(data["age"]),
        ward=data["ward"],
        bed_number=data["bed_number"],
    )
    db.session.add(p)
    db.session.commit()
    return jsonify(p.to_dict()), 201


@main.route("/api/patients/<int:pid>/vitals")
@login_required
def api_patient_vitals(pid):
    patient = Patient.query.get_or_404(pid)
    limit = int(request.args.get("limit", 20))
    vitals = (patient.vitals
              .order_by(Vitals.recorded_at.desc())
              .limit(limit).all())
    return jsonify([v.to_dict() for v in reversed(vitals)])


@main.route("/api/alerts/<int:alert_id>/acknowledge", methods=["POST"])
@login_required
def api_acknowledge_alert(alert_id):
    alert = Alert.query.get_or_404(alert_id)
    alert.acknowledged = True
    db.session.commit()
    return jsonify({"status": "ok"})


@main.route("/api/stats")
@login_required
def api_stats():
    return jsonify({
        "total_patients":    Patient.query.filter_by(active=True).count(),
        "critical_count":    Patient.query.filter_by(active=True, condition="critical").count(),
        "warning_count":     Patient.query.filter_by(active=True, condition="warning").count(),
        "stable_count":      Patient.query.filter_by(active=True, condition="stable").count(),
        "unacked_alerts":    Alert.query.filter_by(acknowledged=False).count(),
    })
