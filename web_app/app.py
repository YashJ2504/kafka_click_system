import json
import logging
import sys
from datetime import datetime

import psycopg2
import psycopg2.extras
from flask import Flask, jsonify, render_template, request
from kafka import KafkaProducer
from kafka.errors import KafkaError

sys.path.append('..')
import config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("producer-app")

app = Flask(__name__)

#----kafka producer setup----
producer = KafkaProducer(
    bootstrap_servers=config.KAFKA__BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer= lambda k: k.encode('utf-8') if k else None,
    acks="all",
    retries=5,
)

TOPIC_BY_CLICK_TYPE={
    "left": config.TOPIC_LEFT_CLICK,
    "right": config.TOPIC_RIGHT_CLICK
}


def get_pg_connection():
    return psycopg2.connect(config.get_pg_dsn())


@app.route('/')
def index():
    return render_template('index.html')

@app.route('/click', methods=['POST'])
def click():
    payload = request.get_json(silent=True) or {}

    x = payload.get("x")
    y = payload.get("y")
    click_type = payload.get("click_type")

    if click_type not in TOPIC_BY_CLICK_TYPE:
        return jsonify({"error": "click_type must be 'left' or 'right'"}), 400
    if not isinstance(x, (int, float)) or not isinstance(y, (int, float)):
        return jsonify({"error": "x and y must be numbers"}), 400

    message = {
        "x": int(x),
        "y": int(y),
        "click_type": click_type,
        "page_url": payload.get("page_url"),
        "client_ts": payload.get("client_ts") or datetime.utcnow().isoformat()
    }

    topic = TOPIC_BY_CLICK_TYPE[click_type]

    try:
        future = producer.send(topic, key=click_type, value=message)
        future.get(timeout=10)  # Wait for the send to complete
    except KafkaError as e:
        logger.exception("Failed to publish message to Kafka")
        return jsonify({"error": f"Kafka publish failed: {e}"}), 502
    
    return jsonify({"status": "sent", "topic": topic, "message": message}), 200


@app.route("/api/coordinates", methods=["GET"])
def get_cooedinates():
    click_type = request.args.get("click_type")
    limit = request.args.get("limit", 10, type=int)

    query = "SELECT x, y, click_type, page_url, client_ts FROM coordinates"
    params = []

    if click_type in ("left", "right"):
        query += " WHERE click_type = %s"
        params.append(click_type)

    query += " ORDER BY created_at DESC"

    if limit:
        query += " LIMIT %s"    
        params.append(limit)

    try:
        conn = get_pg_connection()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()
        conn.close()
    except psycopg2.Error as e:
        logger.exception("Database query failed")
        return jsonify({"error": f"Database query failed: {e}"}), 500
    
    results = []
    for row in rows:
        row = dict(row)
        for field in ("client_ts", "created_at"):
            if row.get(field) is not None:
                row[field] = row[field].isoformat()
            results.append(row)

    return jsonify({"count": len(results), "coordinates": results}), 200


@app.route("/health")
def health():
    return jsonify({"status": "ok"}), 200

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)