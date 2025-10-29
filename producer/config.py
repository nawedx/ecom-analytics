"""Producer configuration"""

from pydantic_settings import BaseSettings
from typing import Optional


class ProducerConfig(BaseSettings):
    """Producer configuration from environment variables"""
    
    # Kafka settings
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "ecommerce_events"
    
    # Producer performance settings
    events_per_second: int = 5000
    batch_size: int = 1000
    linger_ms: int = 50
    compression_type: str = "snappy"
    acks: str = "all"  # Required for idempotent producer
    
    # Event generation settings
    num_users: int = 10000
    num_products: int = 1000
    num_categories: int = 20
    
    # Event distribution (percentages)
    page_view_pct: float = 0.60
    product_view_pct: float = 0.30
    add_to_cart_pct: float = 0.08
    purchase_pct: float = 0.02
    
    # Metrics
    prometheus_port: int = 8000
    
    class Config:
        env_file = ".env"
        env_prefix = ""
        extra = "ignore"  # Ignore extra fields from .env


# Global config instance
config = ProducerConfig()
