# Kafka Click Coordinate Tracker

Captures left/right click coordinates from a web page, streams them through
Kafka, persists them in Postgres, and exposes an API to fetch them.

## Architecture

```
Browser (index.html)
    | click / right-click (x, y)
    v
Flask web_app (POST /click)
    | publishes to Kafka
    v
Kafka topics:
    - left-click-coordinates
    - right-click-coordinates
    | consumed by
    v
consumer.py  --> INSERT INTO coordinates ... --> Postgres

Flask web_app (GET /api/coordinates) <-- reads --> Postgres
```

- **web_app/app.py** — Flask app. Serves the page, acts as the Kafka
  *producer* (`POST /click`), and serves the *read API*
  (`GET /api/coordinates`).
- **consumer/consumer.py** — standalone Kafka *consumer* process. Subscribes
  to both topics and writes every message to Postgres.
- **config.py** — shared settings (topic names, Kafka/Postgres connection
  info), overridable via environment variables.
- **db/init.sql** — creates the `coordinates` table on Postgres startup.

## Run with Docker Compose (recommended)

```bash
docker compose up --build
```

This starts Kafka (KRaft mode, no Zookeeper needed), Postgres, the web app,
and the consumer. Once it's up:

- Open the page: http://localhost:5000
- Click anywhere on the page (left click) or right-click anywhere — both are
  sent to Kafka and saved to Postgres.
- Fetch all saved coordinates: http://localhost:5000/api/coordinates

## Run locally without Docker

1. Start a Kafka broker and Postgres yourself (or run just those two
   services from Docker Compose: `docker compose up kafka postgres`).
2. Create the table: `psql -f db/init.sql` against your Postgres instance
   (Docker Compose does this automatically via `init.sql`).
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. In one terminal, start the web app:
   ```bash
   cd web_app
   python app.py
   ```
5. In another terminal, start the consumer:
   ```bash
   cd consumer
   python consumer.py
   ```
6. Open http://localhost:5000 and start clicking.

## API Reference

### `POST /click`
Publishes a coordinate to Kafka (called automatically by the page's JS).

Request body:
```json
{
  "x": 120,
  "y": 340,
  "click_type": "left",
  "page_url": "http://localhost:5000/",
  "client_ts": "2026-07-01T10:15:00.000Z"
}
```

### `GET /api/coordinates`
Returns all coordinates saved in Postgres.

Optional query params:
- `click_type=left|right` — filter by click type
- `limit=100` — limit number of rows returned (most recent first)

Example:
```bash
curl "http://localhost:5000/api/coordinates?click_type=right&limit=50"
```

Response:
```json
{
  "count": 2,
  "coordinates": [
    {
      "id": 2,
      "x": 400,
      "y": 220,
      "click_type": "right",
      "page_url": "http://localhost:5000/",
      "client_ts": "2026-07-01T10:16:02.123000+00:00",
      "created_at": "2026-07-01T10:16:02.456000+00:00"
    },
    {
      "id": 1,
      "x": 120,
      "y": 340,
      "click_type": "left",
      "page_url": "http://localhost:5000/",
      "client_ts": "2026-07-01T10:15:00.000000+00:00",
      "created_at": "2026-07-01T10:15:00.230000+00:00"
    }
  ]
}
```

### `GET /health`
Basic health check for the web app.

## Notes / production considerations

- The web app blocks on `producer.send(...).get(timeout=10)` for a simple
  request/response flow; for higher throughput, send asynchronously with a
  callback instead.
- The consumer uses `enable_auto_commit=True` for simplicity; for
  at-least-once/exactly-once guarantees under failure, commit offsets
  manually only after the Postgres write succeeds.
- Add a connection pool (e.g. `psycopg2.pool` or `SQLAlchemy`) instead of
  opening a new Postgres connection per API request if traffic grows.
- Kafka topics are auto-created by the broker on first publish in this
  setup; in production, pre-create them with an explicit partition count
  and replication factor.
