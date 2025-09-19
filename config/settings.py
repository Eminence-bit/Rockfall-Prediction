"""
Configuration settings for the rockfall prediction system.
"""
from pydantic_settings import BaseSettings
from typing import List, Dict


class DatabaseSettings(BaseSettings):
    """Database configuration."""
    postgres_url: str = "postgresql://rockfall_user:rockfall_pass@localhost:5432/rockfall_db"
    influxdb_url: str = "http://localhost:8086"
    influxdb_token: str = ""
    influxdb_org: str = "rockfall_org"
    influxdb_bucket: str = "sensor_data"
    redis_url: str = "redis://localhost:6379"


class MLSettings(BaseSettings):
    """Machine learning configuration."""
    model_path: str = "./models"
    batch_size: int = 32
    prediction_interval: int = 300  # seconds
    confidence_threshold: float = 0.7
    ensemble_weights: Dict[str, float] = {
        "cnn": 0.3,
        "lstm": 0.4,
        "xgboost": 0.3
    }


class AlertSettings(BaseSettings):
    """Alert system configuration."""
    risk_thresholds: Dict[str, float] = {
        "low": 10.0,
        "medium": 40.0,
        "high": 70.0,
        "critical": 90.0
    }
    escalation_timeout: int = 1800  # seconds
    max_alerts_per_hour: int = 10
    notification_channels: List[str] = ["email", "sms", "push"]


class APISettings(BaseSettings):
    """API configuration."""
    host: str = "0.0.0.0"
    port: int = 8000
    debug: bool = True
    cors_origins: List[str] = ["http://localhost:3000"]
    rate_limit: str = "100/minute"


class KafkaSettings(BaseSettings):
    """Kafka configuration."""
    bootstrap_servers: List[str] = ["localhost:9092"]
    topics: Dict[str, str] = {
        "sensor_data": "sensor-readings",
        "predictions": "risk-predictions",
        "alerts": "alert-notifications"
    }
    consumer_group: str = "rockfall-prediction"


class Settings(BaseSettings):
    """Main application settings."""
    app_name: str = "Rockfall Prediction System"
    version: str = "1.0.0"
    
    database: DatabaseSettings = DatabaseSettings()
    ml: MLSettings = MLSettings()
    alerts: AlertSettings = AlertSettings()
    api: APISettings = APISettings()
    kafka: KafkaSettings = KafkaSettings()
    
    # Data directories
    data_dir: str = "./data"
    dem_dir: str = "./data/dem"
    imagery_dir: str = "./data/imagery"
    models_dir: str = "./models"
    
    class Config:
        env_file = ".env"
        env_nested_delimiter = "__"


# Global settings instance
settings = Settings()