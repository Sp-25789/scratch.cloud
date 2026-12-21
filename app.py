
from flask import Flask, jsonify
import os
import scratchattach as sa
import threading
import time
import psutil
from importlib.metadata import version, PackageNotFoundError

try:
    print("SCRATCHATTACH VERSION:", version("scratchattach"), flush=True)
except PackageNotFoundError:
    print("SCRATCHATTACH VERSION: unknown", flush=True)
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
cloud_write_lock = threading.Lock()
last_write_result = None

stop_event = threading.Event()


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

        session = sa.login_by_id(
            session_id,
            username=username
        )

        control_cloud = session.connect_cloud(PROJECT_ID)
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
# 旧コードと同じ方式でクラウド変数を書き込む
# ==============================

def write_cloud_variable(variable, value, verify_timeout=5):
    """set_var()で送信し、クラウド履歴で反映を確認する。"""
    global control_cloud, last_write_result

    value = str(value)

    with cloud_write_lock:
        if control_cloud is None:
            connect_scratch()

        before_timestamp = 0
        history_before_error = None

        try:
            before_logs = control_cloud.logs(
                filter_by_var_named=variable,
                limit=20
            )
            if isinstance(before_logs, list):
                before_timestamp = max(
                    (log.timestamp for log in before_logs),
                    default=0
                )
            else:
                history_before_error = repr(before_logs)
        except Exception as e:
            history_before_error = repr(e)

        # 重要：旧コードと同じ scratchattach の set_var() を使用する。
        print(
            "CLOUD WRITE: calling set_var",
            "variable=", repr(variable),
            "value=", repr(value),
            flush=True
        )
        set_result = control_cloud.set_var(variable, value)
        print("CLOUD WRITE: set_var returned:", repr(set_result), flush=True)

        deadline = time.time() + verify_timeout
        confirmed_activity = None
        history_check_error = None

        while history_before_error is None and time.time() < deadline:
            try:
                logs = control_cloud.logs(
                    filter_by_var_named=variable,
                    limit=20
                )
                if not isinstance(logs, list):
                    history_check_error = repr(logs)
                else:
                    for activity in logs:
                        if (
                            str(activity.value) == value
                            and activity.timestamp > before_timestamp
                        ):
                            confirmed_activity = activity
                            break
                    if confirmed_activity is not None:
                        break
            except Exception as e:
                history_check_error = repr(e)

            time.sleep(0.5)

        result = {
            "variable": variable,
            "value": value,
            "set_var_return": repr(set_result),
            "history_confirmed": confirmed_activity is not None,
            "previous_timestamp": before_timestamp,
            "history_before_error": history_before_error,
            "history_check_error": history_check_error
        }

        if confirmed_activity is not None:
            result.update({
                "history_value": str(confirmed_activity.value),
                "history_username": confirmed_activity.username,
                "history_timestamp": confirmed_activity.timestamp
            })
            print("CLOUD WRITE: CONFIRMED IN HISTORY", flush=True)
        else:
            print("CLOUD WRITE: SENT BUT NOT CONFIRMED IN HISTORY", flush=True)

        last_write_result = result
        return result


# ==============================
# 16進数 → 2進数変換
# ==============================

def hex_to_binary(hex_string):
    result = []

    for character in hex_string:
        try:
            number = int(character, 16)
            result.append(format(number, "04b"))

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
        print("BINARY DATA:", converted_result, flush=True)
        print("BINARY LENGTH:", len(converted_result), flush=True)
    else:
        print("BINARY CONVERSION ERROR:", error_result, flush=True)

    return result


# ==============================
# バックグラウンド受信処理
# ==============================

def receiver_worker(startup_event):
    global processing, completed
    global listener_ready_state, last_error
    global events

    try:
        print("Connecting to Scratch...", flush=True)

        connect_scratch()

        if stop_event.is_set():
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
            global processing, completed

            variable = activity.var
            value = str(activity.value)

            print(
                "VARIABLE:", variable,
                "VALUE:", value,
                flush=True
            )

            if variable in DATA_VARIABLES:
                # 通信2〜通信5の空文字は仕様どおり "1" として扱う。
                if variable in DATA_VARIABLES[1:] and value == "":
                    value = "1"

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

        if not listener_ready.wait(timeout=15):
            raise TimeoutError(
                "Cloud event listener did not start within 15 seconds"
            )

        print("Waiting for cloud variable 0...", flush=True)

        while not stop_event.is_set():

            with state_lock:
                if completed:
                    break

            current = control_cloud.get_var(CLOUD_VARIABLE)

            print(
                "WAITING CHECK:",
                repr(current),
                flush=True
            )

            if str(current) == "0":
                print("WAITING VALUE IS 0", flush=True)

                time.sleep(0.1)

                if stop_event.is_set():
                    break

                write_result = write_cloud_variable(
                    CLOUD_VARIABLE,
                    "1",
                    verify_timeout=5
                )

                if write_result["history_confirmed"]:
                    print("WAITING SET TO 1: CONFIRMED", flush=True)
                else:
                    print(
                        "WAITING SET TO 1: SENT, HISTORY NOT CONFIRMED",
                        flush=True
                    )

                print("RECEIVER STARTED", flush=True)
                break

            time.sleep(0.05)

    except Exception as e:
        print("RECEIVER WORKER ERROR:", repr(e), flush=True)

        with state_lock:
            last_error = str(e)
            processing = False
            listener_ready_state = False

        startup_event.set()

        stop_events()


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
# Scratchログイン状態確認
# ==============================

@app.route("/check_session", methods=["GET"])
def check_session():
    try:
        if session is None:
            connect_scratch()

        expected_username = os.environ.get("SCRATCH_USERNAME")

        print("SESSION CHECK: connecting linked user", flush=True)

        linked_user = session.connect_linked_user()
        update_result = linked_user.update()
        actual_username = getattr(linked_user, "username", None)

        username_matches = (
            actual_username == expected_username
            if actual_username and expected_username
            else False
        )

        print("SESSION CHECK: user update result:", repr(update_result), flush=True)
        print("SESSION CHECK: linked username:", repr(actual_username), flush=True)
        print("SESSION CHECK: username matches:", username_matches, flush=True)

        return jsonify({
            "status": "authenticated" if username_matches else "not_authenticated",
            "update_result": update_result,
            "expected_username": expected_username,
            "actual_username": actual_username,
            "username_matches": username_matches
        })

    except Exception as e:
        print("SESSION CHECK ERROR:", repr(e), flush=True)

        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


# ==============================
# クラウド書き込みテスト
# ==============================

@app.route("/test_write", methods=["POST"])
def test_write():
    """旧方式のset_var()で待機=0を送信し、履歴で確認する。"""
    try:
        result = write_cloud_variable(
            CLOUD_VARIABLE,
            "0",
            verify_timeout=5
        )

        if result["history_confirmed"]:
            return jsonify({
                "status": "success",
                "written": "0",
                **result
            })

        # set_var()は呼び出したが、履歴に現れなかった状態。
        # 送信失敗と断定せず、未確認として返す。
        return jsonify({
            "status": "sent_unconfirmed",
            "written": "0",
            "message": "set_var was called, but no new cloud history entry was confirmed",
            **result
        }), 202

    except Exception as e:
        print("TEST WRITE ERROR:", repr(e), flush=True)
        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


# ==============================
# 待機変数操作
# ==============================

@app.route("/set_waiting", methods=["POST"])
def set_waiting():
    try:
        if control_cloud is None:
            connect_scratch()

        current = control_cloud.get_var(CLOUD_VARIABLE)

        if str(current) != "0":
            return jsonify({
                "status": "unchanged",
                "value": str(current)
            })

        result = write_cloud_variable(
            CLOUD_VARIABLE,
            "1",
            verify_timeout=5
        )

        if result["history_confirmed"]:
            return jsonify({
                "status": "changed",
                "value": "1",
                **result
            })

        return jsonify({
            "status": "sent_unconfirmed",
            "value": "1",
            "message": "set_var was called, but cloud history did not confirm the change",
            **result
        }), 202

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
    global listener_ready_state, last_error
    global received_data, latest_data
    global combined_data, binary_data, binary_error
    global receiver_thread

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

    stop_event.clear()

    with data_lock:
        received_data = []
        latest_data = {}
        combined_data = ""
        binary_data = ""
        binary_error = None

    print("Starting receiver in background...", flush=True)

    stop_events()

    startup_event = threading.Event()

    receiver_thread = threading.Thread(
        target=receiver_worker,
        args=(startup_event,),
        daemon=True
    )

    receiver_thread.start()

    startup_event.wait(timeout=20)

    with state_lock:
        if last_error is not None:
            return jsonify({
                "status": "error",
                "message": last_error
            }), 500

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
            "error": last_error,
            "last_write": last_write_result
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

    return jsonify({
        "status": "finished"
    })


if __name__ == "__main__":
    app.run()
