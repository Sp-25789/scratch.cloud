
from flask import Flask, jsonify
import os
import scratchattach as sa
import threading
import time
import psutil

app = Flask(__name__)

PROJECT_ID = "1451874048"
CLOUD_VARIABLE = "待機"
DATA_VARIABLES = ["通信1", "通信2", "通信3", "通信4", "通信5"]

processing = False
completed = False

session = None
control_cloud = None
event_cloud = None
events = None

received_data = []
latest_data = {}
combined_data = ""
binary_data = ""
binary_error = None

data_lock = threading.Lock()
state_lock = threading.Lock()
connection_lock = threading.Lock()


# ==============================
# メモリ監視
# ==============================

def get_memory_usage():
    process = psutil.Process(os.getpid())
    memory = process.memory_info().rss
    return round(memory / 1024 / 1024, 2)


def memory_monitor():
    while True:
        try:
            memory = get_memory_usage()
            print(
                f"MEMORY USAGE: {memory} MB "
                f"(PID: {os.getpid()})",
                flush=True
            )
        except Exception as e:
            print("MEMORY MONITOR ERROR:", repr(e), flush=True)

        time.sleep(30)


memory_thread = threading.Thread(
    target=memory_monitor,
    daemon=True
)
memory_thread.start()


# ==============================
# Scratch接続
# ==============================

def connect_scratch():
    global session, control_cloud, event_cloud

    with connection_lock:
        session_id = os.environ.get("SCRATCH_SESSION_ID")
        username = os.environ.get("SCRATCH_USERNAME")

        if not session_id:
            raise RuntimeError(
                "SCRATCH_SESSION_ID is not configured"
            )

        if not username:
            raise RuntimeError(
                "SCRATCH_USERNAME is not configured"
            )

        # 既存セッションIDでログイン
        session = sa.login_by_id(
            session_id,
            username=username
        )

        # 変数操作用の接続
        control_cloud = session.connect_cloud(PROJECT_ID)

        # イベント監視用の接続
        event_cloud = session.connect_cloud(PROJECT_ID)

    print("SCRATCH LOGIN BY SESSION ID: SUCCESS", flush=True)

    return control_cloud, event_cloud


def stop_events():
    global events, event_cloud

    if events is not None:
        try:
            events.stop()
        except Exception as e:
            print("EVENT STOP ERROR:", repr(e), flush=True)

    events = None
    event_cloud = None


# ==============================
# 16進数 → 2進数変換
# ==============================

def hex_to_binary(hex_string):
    result = []

    for character in hex_string:
        try:
            number = int(character, 16)
            binary = format(number, "04b")
            result.append(binary)

        except ValueError:
            raise ValueError(
                f"16進数ではない文字を検出: {character}"
            )

    return "".join(result)


# ==============================
# 受信データ連結・変換
# ==============================

def combine_received_data():
    global combined_data
    global binary_data
    global binary_error

    with data_lock:
        combined_data = "".join(
            latest_data.get(variable, "")
            for variable in DATA_VARIABLES
        )

        result = combined_data

        try:
            binary_data = hex_to_binary(combined_data)
            binary_error = None

        except ValueError as e:
            binary_data = ""
            binary_error = str(e)

        converted_result = binary_data
        error_result = binary_error

    print("COMBINED DATA:", result, flush=True)
    print("COMBINED LENGTH:", len(result), flush=True)

    if error_result is None:
        print("BINARY DATA:", converted_result, flush=True)
        print("BINARY LENGTH:", len(converted_result), flush=True)
    else:
        print("BINARY CONVERSION ERROR:", error_result, flush=True)

    return result


# ==============================
# 基本ページ
# ==============================

@app.route("/")
def home():
    return "Scratch OCR Server is running!"


@app.route("/health")
def health():
    return jsonify({
        "status": "ready",
        "memory_mb": get_memory_usage(),
        "pid": os.getpid()
    })


# ==============================
# 待機変数操作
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


# ==============================
# 受信開始
# ==============================

@app.route("/start", methods=["POST"])
def start():
    global processing, completed
    global session, control_cloud, event_cloud
    global events, received_data, latest_data
    global combined_data, binary_data, binary_error

    with state_lock:
        if processing:
            return jsonify({"status": "busy"}), 409

        processing = True
        completed = False

    with data_lock:
        received_data = []
        latest_data = {}
        combined_data = ""
        binary_data = ""
        binary_error = None

    try:
        print("Stopping old events...", flush=True)
        stop_events()

        print("Connecting to Scratch...", flush=True)
        connect_scratch()

        print("Creating event listener...", flush=True)

        events = event_cloud.events()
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

                    latest_data[variable] = value

                    print(
                        "DATA SAVED:",
                        variable,
                        "LENGTH:",
                        len(value),
                        flush=True
                    )

            elif variable == CLOUD_VARIABLE and value == "2":
                combine_received_data()

                with state_lock:
                    completed = True
                    processing = False

                print("RECEIVING COMPLETED", flush=True)

        events.start()

        if not listener_ready.wait(timeout=10):
            raise TimeoutError(
                "Cloud event listener did not start"
            )

        print("Waiting for cloud variable 0...", flush=True)

        wait_timeout = 60
        start_time = time.time()

        while str(control_cloud.get_var(CLOUD_VARIABLE)) != "0":
            if time.time() - start_time > wait_timeout:
                raise TimeoutError(
                    "Waiting variable did not become 0 within 60 seconds"
                )

            time.sleep(0.05)

        print("WAITING VALUE IS 0", flush=True)

        # 0になってから0.1秒待機
        time.sleep(0.1)

        # 送信開始指示
        control_cloud.set_var(CLOUD_VARIABLE, "1")

        print("WAITING SET TO 1", flush=True)
        print("RECEIVER STARTED", flush=True)

        return jsonify({
            "status": "started",
            "message": "Receiver is ready"
        })

    except Exception as e:
        print("START ERROR:", repr(e), flush=True)

        stop_events()

        with state_lock:
            processing = False

        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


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
            "received_count": count,
            "combined_length": combined_length,
            "binary_length": binary_length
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
    global processing

    with state_lock:
        processing = False

    stop_events()

    return jsonify({
        "status": "finished"
    })


if __name__ == "__main__":
    app.run()
