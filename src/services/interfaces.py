"""
Core service interfaces for the rockfall prediction system.
"""
from abc import ABC, abstractmethod
from typing import List, Dict, Optional
from datetime import datetime, timedelta

from ..models.core import (
    SensorReading, WeatherData, RiskPrediction, Alert, FeatureVector,
    RiskScore, SiteContext, Coordinate, AlertSeverity
)


class DataIngestionServiceInterface(ABC):
    """Interface for data ingestion service."""
    
    @abstractmethod
    def ingest_dem_data(self, file_path: str, metadata: dict) -> bool:
        """Ingest Digital Elevation Model data."""
        pass
    
    @abstractmethod
    def ingest_drone_imagery(self, images: List[bytes], coordinates: List[Coordinate]) -> bool:
        """Ingest drone imagery with coordinates."""
        pass
    
    @abstractmethod
    def ingest_sensor_data(self, sensor_readings: List[SensorReading]) -> bool:
        """Ingest sensor readings."""
        pass
    
    @abstractmethod
    def ingest_environmental_data(self, weather_data: WeatherData) -> bool:
        """Ingest environmental/weather data."""
        pass


class RockfallPredictorInterface(ABC):
    """Interface for rockfall prediction ML models."""
    
    @abstractmethod
    def predict_risk(self, features: FeatureVector, location: Coordinate) -> RiskPrediction:
        """Generate risk prediction for a specific location."""
        pass
    
    @abstractmethod
    def batch_predict(self, feature_batch: List[FeatureVector]) -> List[RiskPrediction]:
        """Generate batch predictions."""
        pass
    
    @abstractmethod
    def update_model(self, new_data: List[Dict]) -> Dict[str, float]:
        """Update model with new training data."""
        pass
    
    @abstractmethod
    def get_feature_importance(self) -> Dict[str, float]:
        """Get feature importance scores."""
        pass


class RiskAssessmentInterface(ABC):
    """Interface for risk assessment engine."""
    
    @abstractmethod
    def calculate_risk_score(self, prediction: RiskPrediction, context: SiteContext) -> RiskScore:
        """Calculate risk score from prediction and site context."""
        pass
    
    @abstractmethod
    def generate_risk_map(self, site_bounds: List[Coordinate]) -> Dict[str, RiskScore]:
        """Generate risk map for site boundaries."""
        pass
    
    @abstractmethod
    def forecast_risk_trends(self, location: Coordinate, horizon: timedelta) -> List[RiskScore]:
        """Forecast risk trends for specified time horizon."""
        pass
    
    @abstractmethod
    def validate_thresholds(self, historical_data: List[Dict]) -> Dict[str, float]:
        """Validate alert thresholds against historical data."""
        pass


class AlertManagerInterface(ABC):
    """Interface for alert management system."""
    
    @abstractmethod
    def evaluate_alert_conditions(self, risk_scores: List[RiskScore]) -> List[Alert]:
        """Evaluate if alerts should be generated."""
        pass
    
    @abstractmethod
    def send_alert(self, alert: Alert, recipients: List[str]) -> Dict[str, bool]:
        """Send alert to recipients via multiple channels."""
        pass
    
    @abstractmethod
    def manage_alert_escalation(self, unacknowledged_alerts: List[Alert]) -> None:
        """Handle escalation of unacknowledged alerts."""
        pass
    
    @abstractmethod
    def track_alert_effectiveness(self, alert_id: str, outcome: Dict) -> None:
        """Track effectiveness of alerts."""
        pass


class DatabaseInterface(ABC):
    """Interface for database operations."""
    
    @abstractmethod
    def store_sensor_data(self, readings: List[SensorReading]) -> bool:
        """Store sensor readings in time-series database."""
        pass
    
    @abstractmethod
    def store_predictions(self, predictions: List[RiskPrediction]) -> bool:
        """Store risk predictions."""
        pass
    
    @abstractmethod
    def get_historical_data(self, location: Coordinate, start_time: datetime, end_time: datetime) -> List[Dict]:
        """Retrieve historical data for location and time range."""
        pass
    
    @abstractmethod
    def store_site_context(self, context: SiteContext) -> bool:
        """Store site configuration and context."""
        pass