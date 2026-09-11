import os


class Settings:
    kafka_bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    log_level: str = os.environ.get("LOG_LEVEL", "INFO")


settings = Settings()
