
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


def connect_scratch():
    global session, cloud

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


@app.route("/set_waiting", methods=["POST"])
def set_waiting():
    global cloud

    try:
        if cloud is None:
            connect_scratch()

        current = cloud.get_var(CLOUD_VARIABLE)

        if str(current) == "0":
            cloud.set_var(CLOUD_VARIABLE, "1")

            return jsonify({
                "status": "changed",
                "value": "1"
            })

        return jsonify({
            "status": "unchanged",
            "value": str(current)
        })

    except Exception as e:
        print("SET WAITING ERROR:", repr(e), flush=True)

        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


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
        print("Connecting to Scratch...", flush=True)

        connect_scratch()

        if events is not None:
            try:
                events.stop()
            except Exception:
                pass

        events = cloud.events()
        listener_ready = threading.Event()

        @events.event(thread=False)
        def on_ready():
            print("CLOUD LISTENER READY", flush=True)
            listener_ready.set()

        @events.event(thread=False)
        def on_set(activity):
            global processing, completed

            variable = activity.var
            value = str(activity.value)

            print(
                "VARIABLE:", variable,
                "VALUE:", value,
                flush=True
            )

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

                print("RECEIVING COMPLETED", flush=True)

        events.start()

        if not listener_ready.wait(timeout=10):
            raise TimeoutError(
                "Cloud event listener did not start"
            )

        print("CLOUD LISTENER READY", flush=True)

        # 待機が0になるまで確認
        print("Waiting for cloud variable 0...", flush=True)

        wait_timeout = 60
        start_time = time.time()

        while str(cloud.get_var(CLOUD_VARIABLE)) != "0":
            if time.time() - start_time > wait_timeout:
                raise TimeoutError(
                    "Waiting variable did not become 0 within 60 seconds"
                )

            time.sleep(0.05)

        print("WAITING VALUE IS 0", flush=True)

        # 0になってから0.1秒待機
        time.sleep(0.1)

        # 送信開始指示
        cloud.set_var(CLOUD_VARIABLE, "1")

        print("WAITING SET TO 1", flush=True)
        print("RECEIVER STARTED", flush=True)

        return jsonify({
            "status": "started",
            "message": "Receiver is ready"
        })

    except Exception as e:
        print("START ERROR:", repr(e), flush=True)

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


@app.route("/data")
def data():
    with data_lock:
        return jsonify({
            "count": len(received_data),
            "data": received_data
        })


@app.route("/finish", methods=["POST"])
def finish():
    global processing, events

    with state_lock:
        processing = False

    if events is not None:
        try:
            events.stop()
        except Exception:
            pass

    return jsonify({
        "status": "finished"
    })


if __name__ == "__main__":
    app.run()
