from flask import Flask, jsonify
import os
import sys
import threading
import time
import traceback

import scratchattach as sa
from scratchattach.eventhandlers.cloud_events import CloudEvents
from scratchattach.site.cloud_activity import CloudActivity


app = Flask(__name__)

PROJECT_ID = "1451874048"
CLOUD_VARIABLE = "待機"
DATA_VARIABLES = ["通信1", "通信2", "通信3", "通信4", "通信5"]

MAX_DIAGNOSTIC_PACKET_CHARS = 1200
RECEIVER_STOP_TIMEOUT = 2

SCRATCHATTACH_TRACE_CODE_LABELS = {
    CloudEvents._updater.__code__: "CloudEvents._updater",
    CloudActivity._update_from_dict.__code__: "CloudActivity._update_from_dict",
}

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


def diagnostic_repr(value):
    text = repr(value)
    if len(text) > MAX_DIAGNOSTIC_PACKET_CHARS:
        return text[:MAX_DIAGNOSTIC_PACKET_CHARS] + "... [truncated]"
    return text


def scratchattach_trace(frame, event, arg):
    """Trace only selected scratchattach 2.2.7 frames."""
    code = frame.f_code
    label = SCRATCHATTACH_TRACE_CODE_LABELS.get(code)

    if event == "call":
        if label is None:
            return None

        # Exception and return events are enough; avoid line-by-line tracing.
        frame.f_trace_lines = False
        return scratchattach_trace

    if label is None:
        return None

    if event == "exception":
        exc_type, exc_value, exc_tb = arg

        # _update_from_dict probes optional keys and catches KeyError by design.
        # Report other parser errors; validate required fields when it returns.
        if (
            label == "CloudEvents._updater"
            or not issubclass(exc_type, KeyError)
        ):
            print(
                "SCRATCHATTACH INTERNAL EXCEPTION:",
                label,
                "line=",
                frame.f_lineno,
                "type=",
                exc_type.__name__,
                "value=",
                repr(exc_value),
                flush=True
            )
            traceback.print_exception(exc_type, exc_value, exc_tb)

    elif (
        event == "return"
        and label == "CloudActivity._update_from_dict"
    ):
        activity = frame.f_locals.get("self")
        if activity is not None:
            missing = []
            if not hasattr(activity, "var"):
                missing.append("var")
            if not getattr(activity, "type", None):
                missing.append("type")
            if (
                getattr(activity, "type", None) == "set"
                and not hasattr(activity, "value")
            ):
                missing.append("value")

            if missing:
                print(
                    "SCRATCHATTACH ACTIVITY MISSING FIELDS:",
                    missing,
                    flush=True
                )

    return scratchattach_trace


def install_websocket_diagnostics(
    event_handler,
    websocket_connected,
    websocket_state_lock
):
    stream = event_handler.source_stream
    source_cloud = stream.source_cloud

    initial_connected = bool(
        getattr(source_cloud, "active_connection", False)
    )
    with websocket_state_lock:
        if initial_connected:
            websocket_connected.set()
        else:
            websocket_connected.clear()

    print(
        "WEBSOCKET INITIAL STATE:",
        "connected=",
        initial_connected,
        "host=",
        getattr(source_cloud, "cloud_host", None),
        flush=True
    )

    original_connect = source_cloud.connect
    original_disconnect = source_cloud.disconnect
    original_reconnect = source_cloud.reconnect

    def logged_connect(*args, **kwargs):
        print("WEBSOCKET CONNECTING", flush=True)
        try:
            with websocket_state_lock:
                result = original_connect(*args, **kwargs)
                connected = bool(
                    getattr(source_cloud, "active_connection", False)
                )
                if connected:
                    websocket_connected.set()
                else:
                    websocket_connected.clear()
        except Exception:
            with websocket_state_lock:
                websocket_connected.clear()
            print("WEBSOCKET CONNECT ERROR", flush=True)
            traceback.print_exc()
            raise

        print("WEBSOCKET CONNECTED:", connected, flush=True)
        return result

    def logged_disconnect(*args, **kwargs):
        print("WEBSOCKET DISCONNECTING", flush=True)
        try:
            with websocket_state_lock:
                result = original_disconnect(*args, **kwargs)
                websocket_connected.clear()
        except Exception:
            print("WEBSOCKET DISCONNECT ERROR", flush=True)
            traceback.print_exc()
            raise

        print("WEBSOCKET DISCONNECTED", flush=True)
        return result

    def logged_reconnect(*args, **kwargs):
        print("WEBSOCKET RECONNECTING", flush=True)
        try:
            result = original_reconnect(*args, **kwargs)
        except Exception:
            print("WEBSOCKET RECONNECT ERROR", flush=True)
            traceback.print_exc()
            raise

        print(
            "WEBSOCKET RECONNECTED:",
            getattr(source_cloud, "active_connection", None),
            flush=True
        )
        return result

    # In scratchattach 2.2.7, WebSocketEventStream.read() calls
    # source_cloud.reconnect(), which calls connect()/disconnect().
    source_cloud.connect = logged_connect
    source_cloud.disconnect = logged_disconnect
    source_cloud.reconnect = logged_reconnect

    original_receive_new = stream.receive_new

    def logged_receive_new(*args, **kwargs):
        packets_before = len(stream.packets_left)
        try:
            result = original_receive_new(*args, **kwargs)
        except Exception:
            print("WEBSOCKET RECEIVE ERROR", flush=True)
            traceback.print_exc()
            raise

        for packet in stream.packets_left[packets_before:]:
            print(
                "WEBSOCKET RAW PACKET:",
                diagnostic_repr(packet),
                flush=True
            )
        return result

    stream.receive_new = logged_receive_new

    original_read = stream.read

    def logged_read(*args, **kwargs):
        try:
            for packet in original_read(*args, **kwargs):
                print(
                    "WEBSOCKET DECODED PACKET:",
                    diagnostic_repr(packet),
                    flush=True
                )
                yield packet
        except Exception:
            print("WEBSOCKET STREAM READ ERROR", flush=True)
            traceback.print_exc()
            raise

    stream.read = logged_read

    original_call_event = event_handler.call_event

    def logged_call_event(event_name, args=None):
        if args is None:
            args = []

        details = ""
        if args:
            activity = args[0]
            if hasattr(activity, "var"):
                details = (
                    f" var={getattr(activity, 'var', None)!r}"
                    f" value={getattr(activity, 'value', None)!r}"
                    f" type={getattr(activity, 'type', None)!r}"
                )

        print("EVENT DISPATCH:", event_name, details, flush=True)

        try:
            return original_call_event(event_name, args)
        except Exception:
            print("EVENT DISPATCH ERROR:", event_name, flush=True)
            traceback.print_exc()
            raise

    event_handler.call_event = logged_call_event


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
    global events, event_cloud, receiver_thread

    current_events = events
    current_worker = receiver_thread
    events = None

    if current_events is not None:
        try:
            current_events.stop(wait_call_threads=False)
        except Exception:
            print("EVENT STOP ERROR", flush=True)
            traceback.print_exc()

        try:
            current_events.disconnect()
        except Exception:
            print("EVENT DISCONNECT ERROR", flush=True)
            traceback.print_exc()

    worker_stopped = True
    if (
        current_worker is not None
        and current_worker is not threading.current_thread()
        and current_worker.is_alive()
    ):
        current_worker.join(timeout=RECEIVER_STOP_TIMEOUT)
        worker_stopped = not current_worker.is_alive()

        if not worker_stopped:
            print(
                "WARNING: receiver worker did not stop within "
                f"{RECEIVER_STOP_TIMEOUT} seconds",
                flush=True
            )

        # A reconnect may have completed while the worker was exiting.
        if current_events is not None:
            try:
                current_events.disconnect()
            except Exception:
                print("FINAL EVENT DISCONNECT ERROR", flush=True)
                traceback.print_exc()

    event_cloud = None
    return worker_stopped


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
# 標準CloudEventsによる受信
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

        print("WEBSOCKET INITIAL CONNECTING", flush=True)

        # Uses the standard scratchattach CloudEvents implementation.
        event_handler = event_cloud.events()
        events = event_handler

        websocket_connected = threading.Event()
        websocket_state_lock = threading.Lock()
        install_websocket_diagnostics(
            event_handler,
            websocket_connected,
            websocket_state_lock
        )

        listener_ready = threading.Event()

        @event_handler.event(thread=True)
        def on_ready():
            global listener_ready_state

            # Wait for both an active connection and the startup filter window.
            while not stop_event.is_set():
                if not websocket_connected.wait(timeout=0.1):
                    continue

                remaining_ms = (
                    event_handler.startup_time + 550 - time.time() * 1000
                )
                if remaining_ms > 0:
                    time.sleep(min(remaining_ms / 1000, 0.05))
                    continue

                with websocket_state_lock:
                    connected = (
                        websocket_connected.is_set()
                        and bool(
                            getattr(
                                event_handler.source_stream.source_cloud,
                                "active_connection",
                                False
                            )
                        )
                    )

                    if not connected or stop_event.is_set():
                        continue

                    with state_lock:
                        listener_ready_state = True

                print(
                    "CLOUD LISTENER READY: WebSocket connected "
                    "and startup filter window elapsed",
                    flush=True
                )
                listener_ready.set()
                startup_event.set()
                return

        @event_handler.event(thread=False)
        def on_reconnect():
            print("CLOUD EVENT HANDLER RECONNECT NOTIFICATION", flush=True)

        @event_handler.event(thread=False)
        def on_set(activity):
            global processing, completed, waiting_acknowledged

            if not hasattr(activity, "var") or not hasattr(activity, "value"):
                raise ValueError("on_set activity is missing var or value")

            variable = str(activity.var).removeprefix("☁ ").strip()
            value = str(activity.value)

            print(
                "ON_SET RECEIVED:",
                "var=", repr(activity.var),
                "normalized_var=", repr(variable),
                "value=", repr(activity.value),
                "type=", repr(activity.type),
                "timestamp=", repr(activity.timestamp),
                "username=", repr(activity.username),
                flush=True
            )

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
                    except Exception:
                        print("WAITING ACK ERROR", flush=True)
                        traceback.print_exc()
                        with state_lock:
                            waiting_acknowledged = False
                            last_error = "Failed to acknowledge waiting variable"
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

        # Run the standard updater in this dedicated worker thread so that
        # sys.settrace() is scoped to that thread only.
        sys.settrace(scratchattach_trace)
        try:
            event_handler.start(thread=False)
        finally:
            sys.settrace(None)

    except Exception as e:
        print("RECEIVER WORKER ERROR:", repr(e), flush=True)
        traceback.print_exc()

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
        traceback.print_exc()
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
    if not stop_events():
        with state_lock:
            processing = False
        return jsonify({
            "status": "error",
            "message": "Previous receiver worker did not stop"
        }), 503

    stop_event.clear()

    with data_lock:
        received_data = []
        latest_data = {}
        combined_data = ""
        binary_data = ""
        binary_error = None

    print("Starting diagnostic receiver...", flush=True)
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
                "message": "Diagnostic WebSocket receiver is ready"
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

    worker_stopped = stop_events()
    print("RECEIVER FINISHED", flush=True)

    response = {"status": "finished"}
    if not worker_stopped:
        response["warning"] = "Receiver worker is still stopping"
    return jsonify(response)


if __name__ == "__main__":
    app.run()
