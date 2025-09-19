"""
Core data models for the rockfall prediction system.
"""
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Optional
from enum import Enum


@dataclass
class Coordinate:
    """Represents a geographic coordinate with optional elevation."""
    latitude: float
    longitude: float
    elevation: Optional[float] = None


@dataclass
class SensorReading:
    """Represents a reading from a geotechnical sensor."""
    sensor_id: str
    timestamp: datetime
    location: Coordinate
    measurement_type: str  # displacement, strain, pore_pressure
    value: float
    unit: str
    quality_score: float


@dataclass
class WeatherData:
    """Represents environmental/weather data."""
    timestamp: datetime
    location: Coordinate
    rainfall: Optional[float] = None
    temperature: Optional[float] = None
    vibration: Optional[float] = None
    wind_speed: Optional[float] = None
    humidity: Optional[float] = None


@dataclass
class RiskPrediction:
    """Represents a rockfall risk prediction."""
    location: Coordinate
    probability: float  # 0-1
    confidence: float   # 0-1
    contributing_factors: Dict[str, float]
    prediction_timestamp: datetime
    model_version: str


class AlertSeverity(Enum):
    """Alert severity levels."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class Alert:
    """Represents a rockfall alert."""
    alert_id: str
    severity: AlertSeverity
    location: Coordinate
    risk_score: float
    message: str
    recommended_actions: List[str]
    created_at: datetime
    expires_at: datetime


@dataclass
class FeatureVector:
    """Represents processed features for ML models."""
    features: Dict[str, float]
    timestamp: datetime
    location: Coordinate
    source_data_ids: List[str]


@dataclass
class RiskScore:
    """Represents calculated risk score with metadata."""
    score: float  # 0-100
    confidence: float  # 0-1
    location: Coordinate
    timestamp: datetime
    contributing_factors: Dict[str, float]


@dataclass
class SiteContext:
    """Represents contextual information about a mine site."""
    site_id: str
    name: str
    boundaries: List[Coordinate]
    operational_zones: Dict[str, List[Coordinate]]
    active_sensors: List[str]
    risk_thresholds: Dict[AlertSeverity, float]