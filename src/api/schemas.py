"""
API schemas for the rockfall prediction system.
"""
from pydantic import BaseModel, Field
from typing import List, Dict, Optional
from datetime import datetime
from enum import Enum


class CoordinateSchema(BaseModel):
    """Schema for geographic coordinates."""
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)
    elevation: Optional[float] = None


class SensorReadingSchema(BaseModel):
    """Schema for sensor readings."""
    sensor_id: str
    timestamp: datetime
    location: CoordinateSchema
    measurement_type: str
    value: float
    unit: str
    quality_score: float = Field(..., ge=0, le=1)


class RiskPredictionSchema(BaseModel):
    """Schema for risk predictions."""
    location: CoordinateSchema
    probability: float = Field(..., ge=0, le=1)
    confidence: float = Field(..., ge=0, le=1)
    contributing_factors: Dict[str, float]
    prediction_timestamp: datetime
    model_version: str


class AlertSeverityEnum(str, Enum):
    """Alert severity enumeration."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class AlertSchema(BaseModel):
    """Schema for alerts."""
    alert_id: str
    severity: AlertSeverityEnum
    location: CoordinateSchema
    risk_score: float = Field(..., ge=0, le=100)
    message: str
    recommended_actions: List[str]
    created_at: datetime
    expires_at: datetime


class RiskMapRequest(BaseModel):
    """Schema for risk map requests."""
    site_bounds: List[CoordinateSchema]
    time_horizon: Optional[str] = "1h"  # 1h, 24h, 7d


class RiskMapResponse(BaseModel):
    """Schema for risk map responses."""
    risk_zones: List[Dict[str, any]]
    generated_at: datetime
    time_horizon: str


class AlertConfigSchema(BaseModel):
    """Schema for alert configuration."""
    site_id: str
    thresholds: Dict[AlertSeverityEnum, float]
    notification_channels: List[str]
    escalation_rules: Dict[str, any]


class SystemStatusSchema(BaseModel):
    """Schema for system status."""
    status: str
    services: Dict[str, str]
    last_prediction: Optional[datetime]
    active_alerts: int
    data_quality_score: float = Field(..., ge=0, le=1)