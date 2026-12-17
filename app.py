from flask import Flask, jsonify
import os
import scratchattach as sa
import threading

app = Flask(__name__)

PROJECT_ID = "1451874048"
CLOUD_VARIABLE = "待機"

processing = False
cloud = None
session = None
lock = threading.Lock()


@app.route("/")
def home():
    return "Scratch OCR Server is running!"


@app.route("/health")
def health():
    return jsonify({"status": "ready"})


@app.route("/test", methods=["GET"])
def test():
    global session, cloud

    result = {}

    # 1. Scratchログイン確認
    try:
        username = os.environ["SCRATCH_USERNAME"]
        password = os.environ["SCRATCH_PASSWORD"]

        session = sa.login(username, password)
        result["login"] = "success"

    except Exception as e:
        result["login"] = "failed"
        result["login_error"] = str(e)
        return jsonify(result), 500

    # 2. クラウド接続確認
    try:
        cloud = session.connect_cloud(PROJECT_ID)
        result["cloud_connection"] = "success"

    except Exception as e:
        result["cloud_connection"] = "failed"
        result["cloud_error"] = str(e)
        return jsonify(result), 500

    # 3. クラウド変数読み取り確認
    try:
        value = cloud.get_var(CLOUD_VARIABLE)
        result["variable_read"] = "success"
        result["current_value"] = value

    except Exception as e:
        result["variable_read"] = "failed"
        result["read_error"] = str(e)

    # 4. クラウド変数書き込み確認
    try:
        cloud.set_var(CLOUD_VARIABLE, "1")
        result["variable_write"] = "command_sent"

    except Exception as e:
        result["variable_write"] = "failed"
        result["write_error"] = str(e)

    return jsonify(result)


@app.route("/start", methods=["POST"])
def start():
    global processing, session, cloud

    with lock:
        if processing:
            return jsonify({"status": "busy"}), 409

        processing = True

    try:
        username = os.environ["SCRATCH_USERNAME"]
        password = os.environ["SCRATCH_PASSWORD"]

        session = sa.login(username, password)
        cloud = session.connect_cloud(PROJECT_ID)

        cloud.set_var(CLOUD_VARIABLE, "1")

        return jsonify({
            "status": "started",
            "message": "Scratch connection successful"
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
