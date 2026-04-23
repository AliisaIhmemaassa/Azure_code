from flask import Flask, request, render_template, jsonify, Response, stream_with_context
import sqlite3
import json
import threading

app = Flask(__name__)

condition = threading.Condition()
uusi_mittaus = None


# ======================================================
# TIETOKANTA (LUODAAN KÄYNNISTYKSESSÄ)
# ======================================================
def init_db():
    yhteys = sqlite3.connect("events.db3")
    kursori = yhteys.cursor()
    kursori.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            start_time TEXT,
            end_time TEXT,
            faces_detected INTEGER,
            person_recognized INTEGER,
            person_name TEXT,
            confidence REAL,
            device_id TEXT
        )
    """)
    yhteys.commit()
    yhteys.close()


init_db()


# ======================================================
# ETUSIVU – DATA + KÄYRÄ
# ======================================================
@app.route("/", methods=["GET"])
def index():
    yhteys = sqlite3.connect("events.db3")
    kursori = yhteys.cursor()
    kursori.execute("""
        SELECT start_time, faces_detected, person_recognized,
               person_name, confidence
        FROM events
        ORDER BY start_time ASC
    """)
    tapahtumat = kursori.fetchall()
    yhteys.close()

    return render_template("index.html", tapahtumat=tapahtumat)


# ======================================================
# POST-PÄÄTEPISTE RASPBERRY PI:LLE
# ======================================================
@app.route("/add", methods=["POST"])
def add_event():
    global uusi_mittaus

    data = request.get_json(force=True)

    uusi_mittaus = {
        "timestamp": data.get("timestamp"),
        "endTime": data.get("endTime"),
        "facesDetected": int(data.get("facesDetected", False)),
        "personRecognized": int(data.get("personRecognized", False)),
        "personName": data.get("personName"),
        "recognitionConfidence": data.get("recognitionConfidence"),
        "deviceId": data.get("deviceId"),
    }

    yhteys = sqlite3.connect("events.db3")
    kursori = yhteys.cursor()
    kursori.execute(
        """
        INSERT INTO events (
            start_time,
            end_time,
            faces_detected,
            person_recognized,
            person_name,
            confidence,
            device_id
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            uusi_mittaus["timestamp"],
            uusi_mittaus["endTime"],
            uusi_mittaus["facesDetected"],
            uusi_mittaus["personRecognized"],
            uusi_mittaus["personName"],
            uusi_mittaus["recognitionConfidence"],
            uusi_mittaus["deviceId"],
        ),
    )
    yhteys.commit()
    yhteys.close()

    # 🔑 Notify stream listeners
    with condition:
        condition.notify_all()

    return jsonify({"status": "ok"}), 200

# ======================================================
# SIVUN AUTOMAATTINEN PÄIVITTÄMINEN (SSE)
# ======================================================
@app.route("/stream")
def stream():
    def event_stream():
        while True:
            with condition:
                condition.wait(timeout=15)

                if uusi_mittaus is None:
                    yield ": keep-alive\n\n"
                    continue

                data = uusi_mittaus

            yield f"data: {json.dumps(data)}\n\n"


    return Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )


if __name__ == "__main__":
    app.run(debug=True)