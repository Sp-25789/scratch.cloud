
from flask import Flask, jsonify
import threading
import time

app = Flask(__name__)

server_ready = True
processing = False

@app.route("/")
def home():
    return "Scratch OCR Server is running!"

@app.route("/health")
def health():
    return jsonify({"status": "ready"})

@app.route("/start", methods=["POST"])
def start():
    global processing

    if processing:
        return jsonify({
            "status": "busy"
        }), 409

    processing = True

    return jsonify({
        "status": "started",
        "message": "Scratch OCR session started"
    })

@app.route("/finish", methods=["POST"])
def finish():
    global processing
    processing = False

    return jsonify({
        "status": "finished"
    })

if __name__ == "__main__":
    app.run()
