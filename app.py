from app import create_app, socketio

app = create_app()

if __name__ == "__main__":
    # ✅ FIX: use_reloader=False is critical — reloader starts the app twice
    # which creates two Kafka listener threads and breaks Socket.IO emission
    socketio.run(app, host="0.0.0.0", port=5001, debug=True, use_reloader=False, log_output=True)
