"""Minimal HTTP server so n8n can trigger JobBeacon via HTTP Request node."""
import os
from dotenv import load_dotenv
load_dotenv()  # loads .env if present (local dev); in Docker, env vars come from compose
from flask import Flask, jsonify
import radar

app = Flask(__name__)


@app.route("/run", methods=["POST"])
def run():
    try:
        result = radar.main()
        return jsonify({"status": "ok", **result})
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({"status": "error", "error": str(e)}), 500


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    app.run(host="0.0.0.0", port=port)
