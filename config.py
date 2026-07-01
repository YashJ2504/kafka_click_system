import os

KAFKA__BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

TOPIC_LEFT_CLICK = os.getenv('TOPIC_LEFT_CLICK', 'left_click_topic')
TOPIC_RIGHT_CLICK = os.getenv('TOPIC_RIGHT_CLICK', 'right_click_topic')

CONSUMER_GROUP_ID = os.getenv('CONSUMER_GROUP_ID', 'click_consumer_group')

# --- Postgres ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "coordinates_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "kafka_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "kafka_pass")


def get_pg_dsn() -> str:
    return (
        f"host={POSTGRES_HOST} port={POSTGRES_PORT} "
        f"dbname={POSTGRES_DB} user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
    )
