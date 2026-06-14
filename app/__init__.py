import os
from flask import Flask
from flask_sqlalchemy import SQLAlchemy
from flask_socketio import SocketIO
import eventlet

from flask_login import LoginManager

db = SQLAlchemy()
socketio = SocketIO()
login_manager = LoginManager()

eventlet.monkey_patch()
def create_app():
    app = Flask(__name__, template_folder="templates", static_folder="static")

    app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "dev-secret-change-me")
    app.config["SQLALCHEMY_DATABASE_URI"] = os.environ.get(
        "DATABASE_URL", "postgresql://pmuser:pmpassword@localhost:5432/patient_monitor"
    )
    app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
    app.config["KAFKA_BOOTSTRAP_SERVERS"] = os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"
    )

    db.init_app(app)
    socketio.init_app(app, cors_allowed_origins="*", async_mode="eventlet")
    login_manager.init_app(app)
    login_manager.login_view = "main.login"

    from app.models import User

    @login_manager.user_loader
    def load_user(user_id):
        return User.query.get(int(user_id))

    from app.routes import main as main_blueprint
    app.register_blueprint(main_blueprint)

    # Start Kafka listener in background
    with app.app_context():
        from app.kafka_listener import start_listener
        start_listener(app)

    return app
