"""Consumer configuration"""

from pydantic_settings import BaseSettings


class ConsumerConfig(BaseSettings):
    """Consumer configuration from environment variables"""
    
    # Kafka settings
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "ecommerce_events"
    kafka_group_id: str = "clickhouse_consumer_group"
    
    # Consumer performance settings
    max_poll_records: int = 5000
    auto_offset_reset: str = "latest"
    enable_auto_commit: bool = False
    
    # ClickHouse settings
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123  # HTTP port
    clickhouse_database: str = "analytics"
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse123"
    
    # Batch processing settings
    batch_size: int = 10000
    flush_interval_sec: float = 1.0
    connection_pool_size: int = 5
    
    # Retry settings
    max_retries: int = 3
    retry_backoff_ms: int = 1000
    
    # Metrics
    prometheus_port: int = 8001
    
    class Config:
        env_file = ".env"
        env_prefix = ""
        extra = "ignore"  # Ignore extra fields from .env


# Global config instance
config = ConsumerConfig()
