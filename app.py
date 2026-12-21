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
listener_ready_state = False
last_error = None

session = None
control_cloud = None
event_cloud = None
events = None
receiver_thread = None

received_data = []
latest_data = {}
combined_data = ""
binary_data = ""
binary_error = None

data_lock = threading.Lock()
state_lock = threading.Lock()
connection_lock = threading.Lock()
stop_event = threading.Event()
waiting_acknowledged = False


# ==============================
# Scratch接続（セッションID方式）
# ==============================

def connect_scratch():
    global session, control_cloud, event_cloud

    with connection_lock:
        session_id = os.environ.get("SCRATCH_SESSION_ID")
        username = os.environ.get("SCRATCH_USERNAME")

        if not session_id:
            raise RuntimeError("SCRATCH_SESSION_ID is not configured")
        if not username:
            raise RuntimeError("SCRATCH_USERNAME is not configured")

        session = sa.login_by_id(session_id, username=username)
        control_cloud = session.connect_cloud(PROJECT_ID)
        event_cloud = session.connect_cloud(PROJECT_ID)

    print("SCRATCH LOGIN BY SESSION ID: SUCCESS", flush=True)
    return control_cloud, event_cloud


def stop_events():
    global events, event_cloud

    current_events = events
    events = None

    if current_events is not None:
        try:
            current_events.stop()
        except Exception as e:
            print("EVENT STOP ERROR:", repr(e), flush=True)

    event_cloud = None


# ==============================
# 16進数 → 2進数変換
# ==============================

def hex_to_binary(hex_string):
    result = []

    for character in hex_string:
        try:
            result.append(format(int(character, 16), "04b"))
        except ValueError:
            raise ValueError(f"16進数ではない文字を検出: {character}")

    return "".join(result)


# ==============================
# 受信データ連結・変換
# ==============================

def combine_received_data():
    global combined_data, binary_data, binary_error

    with data_lock:
        parts = []
        for index, variable in enumerate(DATA_VARIABLES):
            value = latest_data.get(variable, "")
            if index > 0 and value == "":
                value = "1"
            parts.append(value)

        combined_data = "".join(parts)

        try:
            binary_data = hex_to_binary(combined_data)
            binary_error = None
        except ValueError as e:
            binary_data = ""
            binary_error = str(e)

        result = combined_data
        converted_result = binary_data
        error_result = binary_error

    print("COMBINED DATA:", result, flush=True)
    print("COMBINED LENGTH:", len(result), flush=True)
    if error_result is None:
        print("BINARY LENGTH:", len(converted_result), flush=True)
    else:
        print("BINARY CONVERSION ERROR:", error_result, flush=True)

    return result


# ==============================
# (18)を基準にしたイベント受信処理
# ==============================

def receiver_worker(startup_event):
    global processing, completed
    global listener_ready_state, last_error, events
    global waiting_acknowledged

    try:
        print("Connecting to Scratch...", flush=True)
        connect_scratch()

        if stop_event.is_set():
            startup_event.set()
            return

        print("Creating event listener...", flush=True)
        events = event_cloud.events()
        listener_ready = threading.Event()

        @events.event(thread=False)
        def on_ready():
            global listener_ready_state
            print("CLOUD LISTENER READY", flush=True)
            with state_lock:
                listener_ready_state = True
            listener_ready.set()
            startup_event.set()

        @events.event(thread=False)
        def on_set(activity):
            global processing, completed, waiting_acknowledged

            variable = str(activity.var).removeprefix("☁ ").strip()
            value = str(activity.value)

            print("VARIABLE:", variable, "VALUE:", value, flush=True)

            # 待機=0 はポーリングせず、クラウド変更イベントで検出する。
            if variable == CLOUD_VARIABLE and value == "0":
                with state_lock:
                    should_acknowledge = not waiting_acknowledged
                    if should_acknowledge:
                        waiting_acknowledged = True

                if should_acknowledge:
                    print("WAITING EVENT DETECTED: 0", flush=True)
                    try:
                        control_cloud.set_var(CLOUD_VARIABLE, "1")
                        print("WAITING SET TO 1", flush=True)
                        print("RECEIVER STARTED", flush=True)
                    except Exception as e:
                        print("WAITING ACK ERROR:", repr(e), flush=True)
                        with state_lock:
                            last_error = str(e)
                            processing = False
                return

            if variable in DATA_VARIABLES:
                with data_lock:
                    received_data.append({
                        "variable": variable,
                        "value": value,
                        "timestamp": activity.timestamp
                    })
                    latest_data[variable] = value

                print("DATA SAVED:", variable, "LENGTH:", len(value), flush=True)

            elif variable == CLOUD_VARIABLE and value == "2":
                combine_received_data()
                with state_lock:
                    completed = True
                    processing = False
                print("RECEIVING COMPLETED", flush=True)

        events.start()

        if not listener_ready.wait(timeout=10):
            raise TimeoutError("Cloud event listener did not start")

        print("Waiting for cloud variable 0 event...", flush=True)
        # 以後は on_set() が待機=0 と通信データ、待機=2 を処理する。
        # get_var() によるポーリングは行わない。

    except Exception as e:
        print("RECEIVER WORKER ERROR:", repr(e), flush=True)
        with state_lock:
            last_error = str(e)
            processing = False
            listener_ready_state = False
        startup_event.set()
        stop_events()


# ==============================
# 基本ページ・ヘルスチェック
# ==============================

@app.route("/")
def home():
    return "Scratch OCR Server is running!"


@app.route("/health")
def health():
    with state_lock:
        return jsonify({
            "status": "ready",
            "processing": processing,
            "listener_ready": listener_ready_state,
            "error": last_error
        })


# ==============================
# 待機変数操作（手動用）
# ==============================

@app.route("/set_waiting", methods=["POST"])
def set_waiting():
    global control_cloud

    try:
        if control_cloud is None:
            connect_scratch()

        current = control_cloud.get_var(CLOUD_VARIABLE)
        if str(current) == "0":
            control_cloud.set_var(CLOUD_VARIABLE, "1")
            return jsonify({"status": "changed", "value": "1"})

        return jsonify({"status": "unchanged", "value": str(current)})

    except Exception as e:
        print("SET WAITING ERROR:", repr(e), flush=True)
        return jsonify({"status": "error", "message": str(e)}), 500


# ==============================
# 受信開始
# ==============================

@app.route("/start", methods=["POST"])
def start():
    global processing, completed, listener_ready_state, last_error
    global received_data, latest_data, combined_data, binary_data, binary_error
    global receiver_thread, waiting_acknowledged

    with state_lock:
        if processing:
            return jsonify({
                "status": "busy",
                "message": "Receiver is already running"
            }), 409

        processing = True
        completed = False
        listener_ready_state = False
        last_error = None
        waiting_acknowledged = False

    stop_event.set()
    stop_events()
    old_thread = receiver_thread
    if old_thread is not None and old_thread.is_alive():
        old_thread.join(timeout=2)
    stop_event.clear()

    with data_lock:
        received_data = []
        latest_data = {}
        combined_data = ""
        binary_data = ""
        binary_error = None

    print("Starting receiver...", flush=True)
    startup_event = threading.Event()
    receiver_thread = threading.Thread(
        target=receiver_worker,
        args=(startup_event,),
        daemon=True
    )
    receiver_thread.start()

    startup_event.wait(timeout=15)

    with state_lock:
        if last_error is not None:
            return jsonify({"status": "error", "message": last_error}), 500
        if listener_ready_state:
            return jsonify({
                "status": "started",
                "message": "Receiver is ready"
            })

    return jsonify({
        "status": "starting",
        "message": "Scratch connection is still starting"
    }), 202


# ==============================
# 状態確認
# ==============================

@app.route("/status")
def status():
    with data_lock:
        count = len(received_data)
        combined_length = len(combined_data)
        binary_length = len(binary_data)

    with state_lock:
        return jsonify({
            "processing": processing,
            "completed": completed,
            "listener_ready": listener_ready_state,
            "received_count": count,
            "combined_length": combined_length,
            "binary_length": binary_length,
            "error": last_error
        })


# ==============================
# 受信データ確認
# ==============================

@app.route("/data")
def data():
    with data_lock:
        return jsonify({
            "count": len(received_data),
            "data": received_data,
            "latest_data": latest_data,
            "combined_data": combined_data,
            "combined_length": len(combined_data),
            "binary_data": binary_data,
            "binary_length": len(binary_data),
            "binary_error": binary_error
        })


# ==============================
# 受信終了
# ==============================

@app.route("/finish", methods=["POST"])
def finish():
    global processing, listener_ready_state

    stop_event.set()
    with state_lock:
        processing = False
        listener_ready_state = False

    stop_events()
    print("RECEIVER FINISHED", flush=True)
    return jsonify({"status": "finished"})


if __name__ == "__main__":
    app.run()
