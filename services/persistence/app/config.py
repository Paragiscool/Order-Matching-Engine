import os


class Settings:
    kafka_bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    postgres_dsn: str = os.environ.get(
        "POSTGRES_DSN", "postgresql://matching:matching@postgres:5432/matching_engine"
    )
    log_level: str = os.environ.get("LOG_LEVEL", "INFO")


settings = Settings()
