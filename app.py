from flask import Flask, request, render_template, jsonify, Response, stream_with_context
import sqlite3
import json
import threading

app = Flask(__name__)

condition = threading.Condition()
latest_event = None


# ======================================================
# TIETOKANTA (luodaan käynnistyksen yhteydessä)
# ======================================================
def init_db():
    conn = sqlite3.connect("events.db3")
    cur = conn.cursor()

    cur.execute("""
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

    conn.commit()
    conn.close()

init_db()

# ======================================================
# ROUTET
# ======================================================
@app.route("/")
def index():
    return render_template("index.html")


########## API: HAE KAIKKI EVENTIT ##########
# ===========================================
@app.route("/api/events")
def get_events():
    conn = sqlite3.connect("events.db3")
    cur = conn.cursor()

    cur.execute("""
    SELECT id, start_time, person_name, confidence
    FROM events
    ORDER BY id ASC
    """)

    rows = cur.fetchall()
    conn.close()

    data = []
    for r in rows:
        data.append({
            "id": r[0],
            "time": r[1],
            "name": r[2] if r[2] else "Ei havaintoa",
            "confidence": r[3]
        })

    return jsonify(data)


########## POST: VASTAANOTA DATA ##########
# =========================================
@app.route("/add", methods=["POST"])
def add_event():
    global latest_event

    data = request.json

    # parsitaan data
    start_time = data.get("timestamp")
    faces_detected = int(data.get("facesDetected", False))
    person_recognized = int(data.get("personRecognized", False))
    person_name = data.get("personName")
    confidence = data.get("bestConfidence")

    # logiikka nimeämistä varten
    if not faces_detected:
        person_name = "Ei havaintoa"
    elif not person_recognized:
        person_name = "Tuntematon"

    # debug
    print("✅ Received:", data)

    # tallennus
    conn = sqlite3.connect("events.db3", timeout=10)
    cur = conn.cursor()

    cur.execute("""
    INSERT INTO events (start_time, end_time, faces_detected,
                        person_recognized, person_name,
                        confidence, device_id)
    VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (
        start_time,
        start_time,  # ei erillistä endTimea
        faces_detected,
        person_recognized,
        person_name,
        confidence,
        "device-1"
    ))

    event_id = cur.lastrowid

    conn.commit()
    conn.close()

    # SSE-eventti, lähetetään vain yksi uusi event
    latest_event = {
        "id": event_id,
        "time": start_time,
        "name": person_name,
        "confidence": confidence
    }

    with condition:
        condition.notify_all()

    return jsonify({"status": "ok"}), 200


########## SIVUN AUTOMAATTINEN PÄIVITTÄMINEN (SSE) ##########
# ===========================================================
@app.route("/stream")
def stream():
    def event_stream():
        global latest_event

        while True:
            with condition:
                condition.wait()

                data = latest_event

            #if data is None:
            #    continue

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
    app.run()