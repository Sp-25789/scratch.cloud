
from flask import Flask, jsonify
import os
import scratchattach as sa
import threading
import time

app = Flask(__name__)

PROJECT_ID = "1451874048"
CLOUD_VARIABLE = "待機"

processing = False
cloud = None
lock = threading.Lock()


def connect_scratch():
    global cloud

    username = os.environ["SCRATCH_USERNAME"]
    password = os.environ["SCRATCH_PASSWORD"]

    session = sa.login(username, password)
    cloud = session.connect_cloud(PROJECT_ID)

    return cloud


@app.route("/")
def home():
    return "Scratch OCR Server is running!"


@app.route("/health")
def health():
    return jsonify({"status": "ready"})


@app.route("/start", methods=["POST"])
def start():
    global processing

    with lock:
        if processing:
            return jsonify({"status": "busy"}), 409
        processing = True

    try:
        connect_scratch()

        cloud.set_var(CLOUD_VARIABLE, "1")

        time.sleep(1)

        value = cloud.get_var(CLOUD_VARIABLE)

        return jsonify({
            "status": "started",
            "message": "Scratch connection successful",
            "cloud_value": value
        })

    except Exception as e:
        processing = False

        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


@app.route("/finish", methods=["POST"])
def finish():
    global processing

    with lock:
        processing = False

    return jsonify({"status": "finished"})


if __name__ == "__main__":
    app.run()
