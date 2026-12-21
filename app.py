
from flask import Flask, jsonify
import os
import scratchattach as sa
import threading
import time
import psutil
import inspect
import requests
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

                control_cloud.set_var(CLOUD_VARIABLE, "1")

                print("WAITING SET TO 1", flush=True)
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
    diagnostic_events = None
    event_ready = threading.Event()
    write_event = threading.Event()
    received_activity = {}
    send_result = None
    websocket_connected = None
    websocket_send_info = {
        "called": False,
        "completed": False,
        "return_value": None,
        "error": None,
        "payload_length": None
    }

    try:
        if control_cloud is None:
            connect_scratch()

        print("TEST WRITE: checking previous history", flush=True)

        before_logs = control_cloud.logs(
            filter_by_var_named=CLOUD_VARIABLE,
            limit=20
        )

        if not isinstance(before_logs, list):
            raise RuntimeError(
                f"Could not read previous cloud logs: {before_logs}"
            )

        before_timestamp = max(
            (log.timestamp for log in before_logs),
            default=0
        )

        print("TEST WRITE: previous timestamp:", repr(before_timestamp), flush=True)
        print("TEST WRITE: cloud class:", type(control_cloud).__name__, flush=True)
        print("TEST WRITE: project id:", repr(control_cloud.project_id), flush=True)
        print("TEST WRITE: cloud host:", repr(control_cloud.cloud_host), flush=True)
        print("TEST WRITE: username:", repr(getattr(control_cloud, "username", None)), flush=True)
        print("TEST WRITE: session attached:", control_cloud._session is not None, flush=True)

        # 送信とは別のWebSocketで、Scratchから返ってくる更新イベントを監視する
        print("TEST WRITE: starting temporary cloud event listener", flush=True)
        diagnostic_events = control_cloud.events()

        @diagnostic_events.event(thread=False)
        def on_ready():
            print("TEST WRITE EVENT: listener ready", flush=True)
            event_ready.set()

        @diagnostic_events.event(thread=False)
        def on_set(activity):
            variable = str(activity.var)
            value = str(activity.value)
            print(
                "TEST WRITE EVENT: received",
                "variable=", repr(variable),
                "value=", repr(value),
                "timestamp=", repr(activity.timestamp),
                flush=True
            )
            if variable.removeprefix("☁ ") == CLOUD_VARIABLE and value == "0":
                received_activity["variable"] = variable
                received_activity["value"] = value
                received_activity["timestamp"] = activity.timestamp
                write_event.set()

        diagnostic_events.start()

        if not event_ready.wait(timeout=15):
            raise TimeoutError("Temporary cloud event listener did not become ready")

        print("TEST WRITE: sending 0", flush=True)

        # set_var() が実際に送るパケットを記録する。
        # セッションIDやCookieは記録しない。
        sent_packets = []
        original_send_packet = control_cloud._send_packet
        active_websocket = getattr(control_cloud, "websocket", None)
        original_websocket_send = None
        websocket_send_wrapped = False

        if active_websocket is not None:
            try:
                original_websocket_send = active_websocket.send

                def capture_websocket_send(data, *args, **kwargs):
                    websocket_send_info["called"] = True
                    try:
                        websocket_send_info["payload_length"] = (
                            len(data) if hasattr(data, "__len__") else None
                        )
                    except Exception:
                        websocket_send_info["payload_length"] = None

                    print(
                        "TEST WRITE: RAW WEBSOCKET SEND CALLED",
                        "payload_length=", websocket_send_info["payload_length"],
                        flush=True
                    )

                    try:
                        result = original_websocket_send(data, *args, **kwargs)
                        websocket_send_info["completed"] = True
                        websocket_send_info["return_value"] = repr(result)
                        print(
                            "TEST WRITE: RAW WEBSOCKET SEND COMPLETED:",
                            repr(result),
                            flush=True
                        )
                        return result
                    except Exception as send_error:
                        websocket_send_info["error"] = repr(send_error)
                        print(
                            "TEST WRITE: RAW WEBSOCKET SEND ERROR:",
                            repr(send_error),
                            flush=True
                        )
                        raise

                active_websocket.send = capture_websocket_send
                websocket_send_wrapped = True
            except Exception as wrap_error:
                websocket_send_info["error"] = (
                    "Could not wrap websocket.send: " + repr(wrap_error)
                )
                print(
                    "TEST WRITE: COULD NOT WRAP WEBSOCKET SEND:",
                    repr(wrap_error),
                    flush=True
                )
        else:
            websocket_send_info["error"] = "control_cloud.websocket is unavailable"

        def capture_send_packet(packet):
            sent_packets.append(dict(packet))
            print(
                "TEST WRITE: OUTGOING PACKET:",
                repr({
                    "method": packet.get("method"),
                    "name": packet.get("name"),
                    "value": packet.get("value"),
                    "user": packet.get("user"),
                    "project_id": packet.get("project_id")
                }),
                flush=True
            )
            return original_send_packet(packet)

        control_cloud._send_packet = capture_send_packet
        try:
            send_result = control_cloud.set_var(CLOUD_VARIABLE, "0")
        finally:
            control_cloud._send_packet = original_send_packet
            if websocket_send_wrapped:
                try:
                    active_websocket.send = original_websocket_send
                except Exception as restore_error:
                    print(
                        "TEST WRITE: WEBSOCKET SEND RESTORE ERROR:",
                        repr(restore_error),
                        flush=True
                    )

        websocket_connected = getattr(
            getattr(control_cloud, "websocket", None),
            "connected",
            None
        )

        print("TEST WRITE: set_var return:", repr(send_result), flush=True)
        print("TEST WRITE: active connection:", repr(control_cloud.active_connection), flush=True)
        print("TEST WRITE: websocket connected:", repr(websocket_connected), flush=True)
        print("TEST WRITE: last_var_set:", repr(getattr(control_cloud, "last_var_set", None)), flush=True)
        print("TEST WRITE: waiting up to 10 seconds for echoed cloud event", flush=True)

        event_confirmed = write_event.wait(timeout=10)
        print("TEST WRITE: websocket event confirmed:", event_confirmed, flush=True)

        confirmed_activity = None
        for attempt in range(10):
            time.sleep(1)
            logs = control_cloud.logs(
                filter_by_var_named=CLOUD_VARIABLE,
                limit=20
            )

            if not isinstance(logs, list):
                raise RuntimeError(f"Could not read cloud logs: {logs}")

            for activity in logs:
                if (
                    str(activity.value) == "0"
                    and activity.timestamp > before_timestamp
                ):
                    confirmed_activity = activity
                    break

            if confirmed_activity is not None:
                break

            print("TEST WRITE: no new 0 found", attempt + 1, "/ 10", flush=True)

        if confirmed_activity is not None:
            print("TEST WRITE: NEW 0 CONFIRMED IN HISTORY", flush=True)
            return jsonify({
                "status": "success",
                "written": "0",
                "history_confirmed": True,
                "websocket_event_confirmed": event_confirmed,
                "websocket_event": received_activity,
                "history_value": str(confirmed_activity.value),
                "history_username": confirmed_activity.username,
                "history_timestamp": confirmed_activity.timestamp,
                "previous_timestamp": before_timestamp,
                "set_var_return": repr(send_result),
                "outgoing_packet": sent_packets[-1] if sent_packets else None,
                "active_connection": bool(control_cloud.active_connection),
                "websocket_connected": websocket_connected,
                "websocket_send": websocket_send_info
            })

        print("TEST WRITE: NEW 0 NOT CONFIRMED IN HISTORY", flush=True)
        return jsonify({
            "status": "failed",
            "written": "0",
            "history_confirmed": False,
            "websocket_event_confirmed": event_confirmed,
            "websocket_event": received_activity,
            "set_var_return": repr(send_result),
            "outgoing_packet": sent_packets[-1] if sent_packets else None,
            "active_connection": bool(control_cloud.active_connection),
            "websocket_connected": websocket_connected,
            "websocket_send": websocket_send_info,
            "message": "No new cloud history entry for 0"
        }), 500

    except Exception as e:
        print("TEST WRITE ERROR:", repr(e), flush=True)
        return jsonify({
            "status": "error",
            "message": str(e),
            "websocket_event_confirmed": write_event.is_set(),
            "websocket_event": received_activity,
            "websocket_send": websocket_send_info
        }), 500

    finally:
        if diagnostic_events is not None:
            try:
                diagnostic_events.stop()
                print("TEST WRITE: temporary event listener stopped", flush=True)
            except Exception as stop_error:
                print("TEST WRITE: event listener stop error:", repr(stop_error), flush=True)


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

    return jsonify({
        "status": "finished"
    })


if __name__ == "__main__":
    app.run()
