import os


class Settings:
    kafka_bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    redis_url: str = os.environ.get("REDIS_URL", "redis://redis:6379/0")
    rate_limit_per_sec: float = float(os.environ.get("INGESTION_RATE_LIMIT_PER_SEC", "20"))
    rate_limit_burst: float = float(os.environ.get("INGESTION_RATE_LIMIT_BURST", "40"))
    symbols: set = set(os.environ.get("SYMBOLS", "BTC-USD,ETH-USD,AAPL").split(","))
    log_level: str = os.environ.get("LOG_LEVEL", "INFO")


settings = Settings()
