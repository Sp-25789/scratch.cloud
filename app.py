
from flask import Flask, jsonify
import os
import scratchattach as sa
import threading
import time

app = Flask(__name__)

PROJECT_ID = "1451874048"
CLOUD_VARIABLE = "待機"
DATA_VARIABLES = ["通信1", "通信2", "通信3", "通信4", "通信5"]

processing = False
completed = False
cloud = None
session = None
events = None

received_data = []
data_lock = threading.Lock()
state_lock = threading.Lock()


@app.route("/")
def home():
    return "Scratch OCR Server is running!"


@app.route("/health")
def health():
    return jsonify({"status": "ready"})


@app.route("/start", methods=["POST"])
def start():
    global processing, completed
    global session, cloud, events, received_data

    with state_lock:
        if processing:
            return jsonify({"status": "busy"}), 409
        processing = True
        completed = False

    with data_lock:
        received_data = []

    try:
        username = os.environ["SCRATCH_USERNAME"]
        password = os.environ["SCRATCH_PASSWORD"]

        session = sa.login(username, password)
        cloud = session.connect_cloud(PROJECT_ID)

        # 古い監視を停止
        if events is not None:
            try:
                events.stop()
            except Exception:
                pass

        events = cloud.events()
        listener_ready = threading.Event()

        @events.event(thread=False)
        def on_ready():
            listener_ready.set()

        @events.event(thread=False)
        def on_set(activity):
            global processing, completed

            variable = activity.var
            value = str(activity.value)

            if variable in DATA_VARIABLES:
                with data_lock:
                    received_data.append({
                        "variable": variable,
                        "value": value,
                        "timestamp": activity.timestamp
                    })

            elif variable == CLOUD_VARIABLE and value == "2":
                with state_lock:
                    completed = True
                    processing = False

        events.start()

        if not listener_ready.wait(timeout=10):
            raise TimeoutError("Cloud event listener did not start")

        # 接続直後のイベント無視時間を避ける
        time.sleep(0.7)

        cloud.set_var(CLOUD_VARIABLE, "1")

        return jsonify({
            "status": "started",
            "message": "Receiver is ready"
        })

    except Exception as e:
        with state_lock:
            processing = False

        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


@app.route("/status")
def status():
    with data_lock:
        count = len(received_data)

    with state_lock:
        return jsonify({
            "processing": processing,
            "completed": completed,
            "received_count": count
        })


@app.route("/finish", methods=["POST"])
def finish():
    global processing

    with state_lock:
        processing = False

    if events is not None:
        try:
            events.stop()
        except Exception:
            pass

    return jsonify({"status": "finished"})


if __name__ == "__main__":
    app.run()
