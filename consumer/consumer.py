import json
import logging
import sys
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

sys.path.append("..")  # allow `import config` when run from consumer/
import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("coordinates-consumer")

INSERT_SQL = """
    INSERT INTO coordinates (x, y, click_type, page_url, client_ts)
    VALUES (%s, %s, %s, %s, %s)
"""

def wait_for_kafka(max_retries=10, delay_seconds=5):
    for attempt in range(1, max_retries + 1):
        try:
            consumer = KafkaConsumer(
                config.TOPIC_LEFT_CLICK,
                config.TOPIC_RIGHT_CLICK,
                bootstrap_servers=config.KAFKA__BOOTSTRAP_SERVERS,
                group_id=config.CONSUMER_GROUP_ID,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            logger.info("Connected to Kafka on attempt %d", attempt)
            return consumer
        except NoBrokersAvailable:
            logger.warning(
                "Kafka not available yet (attempt %d/%d), retrying in %ds...",
                attempt, max_retries, delay_seconds,
            )
            time.sleep(delay_seconds)
    raise RuntimeError("Could not connect to Kafka after several retries")

def wait_for_postgres(max_retries=10, delay_seconds=5):
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(config.get_pg_dsn())
            logger.info("Connected to Postgres on attempt %d", attempt)
            return conn
        except psycopg2.OperationalError:
            logger.warning(
                "Postgres not available yet (attempt %d/%d), retrying in %ds...",
                attempt, max_retries, delay_seconds,
            )
            time.sleep(delay_seconds)
    raise RuntimeError("Could not connect to Postgres after several retries")


def save_coordinate(conn, message: dict):
    with conn.cursor() as cur:
        cur.execute(
            INSERT_SQL,
            (
                message.get("x"),
                message.get("y"),
                message.get("click_type"),
                message.get("page_url"),
                message.get("client_ts"),
            ),
        )
    conn.commit()


def main():
    consumer = wait_for_kafka()
    conn = wait_for_postgres()

    logger.info(
        "Listening on topics: %s, %s",
        config.TOPIC_LEFT_CLICK,
        config.TOPIC_RIGHT_CLICK,
    )

    try:
        for record in consumer:
            message = record.value

            try:
                save_coordinate(conn, message)
            except psycopg2.Error:
                logger.exception("Failed to save coordinate to Postgres, rolling back")
                conn.rollback()

    except KeyboardInterrupt:
        logger.info("Shutting down consumer...")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()

