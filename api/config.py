"""API configuration"""

from pydantic_settings import BaseSettings


class APIConfig(BaseSettings):
    """API configuration from environment variables"""
    
    # API settings
    api_host: str = "0.0.0.0"
    api_port: int = 8002
    api_title: str = "E-Commerce Real-Time Analytics API"
    api_version: str = "1.0.0"
    
    # ClickHouse settings
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123  # HTTP port
    clickhouse_database: str = "analytics"
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse123"
    
    # Connection pool settings
    connection_pool_size: int = 10
    query_timeout_sec: int = 30
    
    # CORS settings
    cors_origins: list[str] = ["*"]
    
    # Metrics
    prometheus_port: int = 8002  # Same as API port, served on /metrics
    
    class Config:
        env_file = ".env"
        env_prefix = ""
        extra = "ignore"  # Ignore extra fields from .env


# Global config instance
config = APIConfig()
