"""
Environmental data processor with correlation analysis and temporal alignment.
Processes weather data and correlates it with sensor readings for risk assessment.
"""
import numpy as np
import pandas as pd
from scipy import stats
from scipy.signal import correlate
import logging
from typing import Dict, List, Optional, Tuple, Any
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import asyncio
from collections import defaultdict

from ..models.core import WeatherData, SensorReading, Coordinate
from .weather_api_clients import WeatherAPIManager, WeatherAPIResponse


class CorrelationType(Enum):
    """Types of correlation analysis."""
    PEARSON = "pearson"
    SPEARMAN = "spearman"
    KENDALL = "kendall"
    CROSS_CORRELATION = "cross_correlation"


@dataclass
class CorrelationResult:
    """Result of correlation analysis."""
    correlation_type: CorrelationType
    coefficient: float
    p_value: float
    significance_level: float
    is_significant: bool
    lag: Optional[int] = None  # For cross-correlation
    confidence_interval: Optional[Tuple[float, float]] = None


@dataclass
class EnvironmentalCorrelation:
    """Environmental factor correlation with sensor data."""
    environmental_factor: str  # rainfall, temperature, etc.
    sensor_type: str  # displacement, strain, etc.
    location: Coordinate
    time_window: timedelta
    correlations: Dict[CorrelationType, CorrelationResult] = field(default_factory=dict)
    sample_size: int = 0
    data_quality_score: float = 0.0


@dataclass
class ProcessedEnvironmentalData:
    """Processed environmental data with derived features."""
    original_data: WeatherData
    derived_features: Dict[str, float] = field(default_factory=dict)
    quality_metrics: Dict[str, float] = field(default_factory=dict)
    temporal_features: Dict[str, float] = field(default_factory=dict)


class EnvironmentalDataProcessor:
    """Processor for environmental data with correlation analysis capabilities."""
    
    def __init__(self, 
                 weather_manager: WeatherAPIManager,
                 logger: Optional[logging.Logger] = None):
        self.weather_manager = weather_manager
        self.logger = logger or logging.getLogger(__name__)
        
        # Configuration
        self.correlation_window = timedelta(hours=24)  # Default correlation window
        self.min_samples_for_correlation = 10
        self.significance_level = 0.05
        
        # Data storage for correlation analysis
        self.environmental_history: List[WeatherData] = []
        self.sensor_history: List[SensorReading] = []
        
        # Cached correlations
        self.correlation_cache: Dict[str, EnvironmentalCorrelation] = {}
        self.cache_expiry = timedelta(hours=6)
        self.last_cache_update = datetime.now()
    
    async def process_environmental_data(
        self, 
        location: Coordinate,
        time_range: Optional[Tuple[datetime, datetime]] = None
    ) -> List[ProcessedEnvironmentalData]:
        """Process environmental data for a location and time range."""
        try:
            if time_range:
                start_time, end_time = time_range
            else:
                # Default to last 24 hours
                end_time = datetime.now()
                start_time = end_time - timedelta(hours=24)
            
            self.logger.info(f"Processing environmental data for {location} from {start_time} to {end_time}")
            
            # Get weather data
            weather_responses = await self.weather_manager.get_historical_weather(
                location, start_time, end_time
            )
            
            processed_data = []
            for response in weather_responses:
                if response.success and response.data:
                    processed = await self._process_single_weather_data(response.data)
                    processed_data.append(processed)
            
            self.logger.info(f"Processed {len(processed_data)} environmental data points")
            return processed_data
            
        except Exception as e:
            self.logger.error(f"Environmental data processing failed: {str(e)}")
            return []
    
    async def _process_single_weather_data(self, weather_data: WeatherData) -> ProcessedEnvironmentalData:
        """Process a single weather data point."""
        derived_features = {}
        quality_metrics = {}
        temporal_features = {}
        
        # Calculate derived features
        if weather_data.temperature is not None and weather_data.humidity is not None:
            # Heat index calculation
            derived_features['heat_index'] = self._calculate_heat_index(
                weather_data.temperature, weather_data.humidity
            )
            
            # Dew point calculation
            derived_features['dew_point'] = self._calculate_dew_point(
                weather_data.temperature, weather_data.humidity
            )
        
        # Rainfall intensity classification
        if weather_data.rainfall is not None:
            derived_features['rainfall_intensity'] = self._classify_rainfall_intensity(weather_data.rainfall)
        
        # Wind chill calculation
        if weather_data.temperature is not None and weather_data.wind_speed is not None:
            derived_features['wind_chill'] = self._calculate_wind_chill(
                weather_data.temperature, weather_data.wind_speed
            )
        
        # Calculate quality metrics
        quality_metrics['completeness'] = self._calculate_data_completeness(weather_data)
        quality_metrics['consistency'] = self._check_data_consistency(weather_data)
        
        # Calculate temporal features
        temporal_features['hour_of_day'] = weather_data.timestamp.hour
        temporal_features['day_of_week'] = weather_data.timestamp.weekday()
        temporal_features['season'] = self._get_season(weather_data.timestamp)
        
        return ProcessedEnvironmentalData(
            original_data=weather_data,
            derived_features=derived_features,
            quality_metrics=quality_metrics,
            temporal_features=temporal_features
        )
    
    def add_sensor_data(self, sensor_readings: List[SensorReading]) -> None:
        """Add sensor data for correlation analysis."""
        self.sensor_history.extend(sensor_readings)
        
        # Keep only recent data (last 30 days)
        cutoff_time = datetime.now() - timedelta(days=30)
        self.sensor_history = [
            reading for reading in self.sensor_history 
            if reading.timestamp >= cutoff_time
        ]
        
        self.logger.debug(f"Added {len(sensor_readings)} sensor readings, total: {len(self.sensor_history)}")
    
    def add_environmental_data(self, weather_data_list: List[WeatherData]) -> None:
        """Add environmental data for correlation analysis."""
        self.environmental_history.extend(weather_data_list)
        
        # Keep only recent data (last 30 days)
        cutoff_time = datetime.now() - timedelta(days=30)
        self.environmental_history = [
            data for data in self.environmental_history 
            if data.timestamp >= cutoff_time
        ]
        
        self.logger.debug(f"Added {len(weather_data_list)} weather records, total: {len(self.environmental_history)}")
    
    async def calculate_environmental_correlations(
        self, 
        location: Coordinate,
        correlation_types: List[CorrelationType] = None
    ) -> List[EnvironmentalCorrelation]:
        """Calculate correlations between environmental factors and sensor data."""
        if correlation_types is None:
            correlation_types = [CorrelationType.PEARSON, CorrelationType.SPEARMAN]
        
        try:
            # Check cache first
            cache_key = f"{location.latitude}_{location.longitude}"
            if (cache_key in self.correlation_cache and 
                datetime.now() - self.last_cache_update < self.cache_expiry):
                self.logger.debug("Using cached correlation results")
                return [self.correlation_cache[cache_key]]
            
            correlations = []
            
            # Get data within correlation window
            end_time = datetime.now()
            start_time = end_time - self.correlation_window
            
            # Filter data by location and time
            nearby_weather = self._filter_nearby_weather_data(location, start_time, end_time)
            nearby_sensors = self._filter_nearby_sensor_data(location, start_time, end_time)
            
            if len(nearby_weather) < self.min_samples_for_correlation:
                self.logger.warning(f"Insufficient weather data for correlation: {len(nearby_weather)} samples")
                return []
            
            if len(nearby_sensors) < self.min_samples_for_correlation:
                self.logger.warning(f"Insufficient sensor data for correlation: {len(nearby_sensors)} samples")
                return []
            
            # Group sensor data by type
            sensor_groups = defaultdict(list)
            for reading in nearby_sensors:
                sensor_groups[reading.measurement_type].append(reading)
            
            # Calculate correlations for each environmental factor vs sensor type
            environmental_factors = ['rainfall', 'temperature', 'humidity', 'wind_speed', 'vibration']
            
            for env_factor in environmental_factors:
                for sensor_type, sensor_readings in sensor_groups.items():
                    correlation = await self._calculate_factor_correlation(
                        env_factor, sensor_type, nearby_weather, sensor_readings, 
                        correlation_types, location
                    )
                    if correlation:
                        correlations.append(correlation)
            
            # Cache results
            if correlations:
                self.correlation_cache[cache_key] = correlations[0]  # Cache first result
                self.last_cache_update = datetime.now()
            
            return correlations
            
        except Exception as e:
            self.logger.error(f"Correlation calculation failed: {str(e)}")
            return []
    
    async def _calculate_factor_correlation(
        self,
        env_factor: str,
        sensor_type: str,
        weather_data: List[WeatherData],
        sensor_readings: List[SensorReading],
        correlation_types: List[CorrelationType],
        location: Coordinate
    ) -> Optional[EnvironmentalCorrelation]:
        """Calculate correlation between an environmental factor and sensor type."""
        try:
            # Extract environmental values
            env_values = []
            env_timestamps = []
            
            for weather in weather_data:
                value = getattr(weather, env_factor, None)
                if value is not None:
                    env_values.append(value)
                    env_timestamps.append(weather.timestamp)
            
            if len(env_values) < self.min_samples_for_correlation:
                return None
            
            # Extract sensor values
            sensor_values = [reading.value for reading in sensor_readings]
            sensor_timestamps = [reading.timestamp for reading in sensor_readings]
            
            if len(sensor_values) < self.min_samples_for_correlation:
                return None
            
            # Align data temporally
            aligned_env, aligned_sensor = self._align_temporal_data(
                env_values, env_timestamps, sensor_values, sensor_timestamps
            )
            
            if len(aligned_env) < self.min_samples_for_correlation:
                return None
            
            # Calculate correlations
            correlation_results = {}
            
            for corr_type in correlation_types:
                if corr_type == CorrelationType.PEARSON:
                    coeff, p_value = stats.pearsonr(aligned_env, aligned_sensor)
                elif corr_type == CorrelationType.SPEARMAN:
                    coeff, p_value = stats.spearmanr(aligned_env, aligned_sensor)
                elif corr_type == CorrelationType.KENDALL:
                    coeff, p_value = stats.kendalltau(aligned_env, aligned_sensor)
                elif corr_type == CorrelationType.CROSS_CORRELATION:
                    coeff, lag = self._calculate_cross_correlation(aligned_env, aligned_sensor)
                    p_value = 0.0  # Cross-correlation doesn't provide p-value directly
                else:
                    continue
                
                # Calculate confidence interval for Pearson correlation
                confidence_interval = None
                if corr_type == CorrelationType.PEARSON and len(aligned_env) > 3:
                    confidence_interval = self._calculate_correlation_confidence_interval(
                        coeff, len(aligned_env)
                    )
                
                correlation_results[corr_type] = CorrelationResult(
                    correlation_type=corr_type,
                    coefficient=coeff,
                    p_value=p_value,
                    significance_level=self.significance_level,
                    is_significant=p_value < self.significance_level if corr_type != CorrelationType.CROSS_CORRELATION else abs(coeff) > 0.3,
                    lag=lag if corr_type == CorrelationType.CROSS_CORRELATION else None,
                    confidence_interval=confidence_interval
                )
            
            # Calculate data quality score
            quality_score = self._calculate_correlation_quality_score(
                aligned_env, aligned_sensor, len(weather_data), len(sensor_readings)
            )
            
            return EnvironmentalCorrelation(
                environmental_factor=env_factor,
                sensor_type=sensor_type,
                location=location,
                time_window=self.correlation_window,
                correlations=correlation_results,
                sample_size=len(aligned_env),
                data_quality_score=quality_score
            )
            
        except Exception as e:
            self.logger.error(f"Factor correlation calculation failed for {env_factor}-{sensor_type}: {str(e)}")
            return None
    
    def _align_temporal_data(
        self,
        env_values: List[float],
        env_timestamps: List[datetime],
        sensor_values: List[float],
        sensor_timestamps: List[datetime]
    ) -> Tuple[List[float], List[float]]:
        """Align environmental and sensor data temporally."""
        # Create DataFrames for easier alignment
        env_df = pd.DataFrame({
            'timestamp': env_timestamps,
            'value': env_values
        }).set_index('timestamp').sort_index()
        
        sensor_df = pd.DataFrame({
            'timestamp': sensor_timestamps,
            'value': sensor_values
        }).set_index('timestamp').sort_index()
        
        # Resample to common time grid (hourly)
        common_freq = '1H'
        env_resampled = env_df.resample(common_freq).mean()
        sensor_resampled = sensor_df.resample(common_freq).mean()
        
        # Align and drop NaN values
        aligned = pd.concat([env_resampled, sensor_resampled], axis=1, keys=['env', 'sensor'])
        aligned = aligned.dropna()
        
        return aligned['env'].tolist(), aligned['sensor'].tolist()
    
    def _calculate_cross_correlation(self, x: List[float], y: List[float]) -> Tuple[float, int]:
        """Calculate cross-correlation and find optimal lag."""
        correlation = correlate(x, y, mode='full')
        lags = np.arange(-len(y) + 1, len(x))
        
        # Find lag with maximum correlation
        max_corr_idx = np.argmax(np.abs(correlation))
        max_correlation = correlation[max_corr_idx]
        optimal_lag = lags[max_corr_idx]
        
        # Normalize correlation
        max_correlation = max_correlation / (np.linalg.norm(x) * np.linalg.norm(y))
        
        return float(max_correlation), int(optimal_lag)
    
    def _calculate_correlation_confidence_interval(
        self, 
        correlation: float, 
        sample_size: int, 
        confidence_level: float = 0.95
    ) -> Tuple[float, float]:
        """Calculate confidence interval for correlation coefficient."""
        # Fisher's z-transformation
        z = np.arctanh(correlation)
        z_critical = stats.norm.ppf((1 + confidence_level) / 2)
        margin_error = z_critical / np.sqrt(sample_size - 3)
        
        # Transform back to correlation scale
        lower = np.tanh(z - margin_error)
        upper = np.tanh(z + margin_error)
        
        return (float(lower), float(upper))
    
    def _calculate_correlation_quality_score(
        self,
        aligned_env: List[float],
        aligned_sensor: List[float],
        original_env_count: int,
        original_sensor_count: int
    ) -> float:
        """Calculate quality score for correlation analysis."""
        # Factors affecting quality:
        # 1. Sample size
        # 2. Data completeness (alignment success rate)
        # 3. Data variance (avoid constant values)
        
        sample_size_score = min(1.0, len(aligned_env) / 100)  # Normalize to 100 samples
        
        alignment_rate = len(aligned_env) / max(original_env_count, original_sensor_count)
        
        env_variance = np.var(aligned_env) if len(aligned_env) > 1 else 0
        sensor_variance = np.var(aligned_sensor) if len(aligned_sensor) > 1 else 0
        variance_score = 1.0 if env_variance > 0 and sensor_variance > 0 else 0.5
        
        quality_score = (sample_size_score + alignment_rate + variance_score) / 3
        return min(1.0, quality_score)
    
    def _filter_nearby_weather_data(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime,
        max_distance_km: float = 10.0
    ) -> List[WeatherData]:
        """Filter weather data by location and time."""
        filtered_data = []
        
        for weather in self.environmental_history:
            # Check time range
            if not (start_time <= weather.timestamp <= end_time):
                continue
            
            # Check distance
            distance = self._calculate_distance(location, weather.location)
            if distance <= max_distance_km:
                filtered_data.append(weather)
        
        return filtered_data
    
    def _filter_nearby_sensor_data(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime,
        max_distance_km: float = 5.0
    ) -> List[SensorReading]:
        """Filter sensor data by location and time."""
        filtered_data = []
        
        for reading in self.sensor_history:
            # Check time range
            if not (start_time <= reading.timestamp <= end_time):
                continue
            
            # Check distance
            distance = self._calculate_distance(location, reading.location)
            if distance <= max_distance_km:
                filtered_data.append(reading)
        
        return filtered_data
    
    def _calculate_distance(self, coord1: Coordinate, coord2: Coordinate) -> float:
        """Calculate distance between two coordinates in kilometers."""
        # Haversine formula
        R = 6371  # Earth's radius in kilometers
        
        lat1, lon1 = np.radians(coord1.latitude), np.radians(coord1.longitude)
        lat2, lon2 = np.radians(coord2.latitude), np.radians(coord2.longitude)
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        
        a = np.sin(dlat/2)**2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon/2)**2
        c = 2 * np.arcsin(np.sqrt(a))
        
        return R * c
    
    # Utility methods for derived feature calculations
    
    def _calculate_heat_index(self, temperature: float, humidity: float) -> float:
        """Calculate heat index from temperature and humidity."""
        if temperature < 27:  # Heat index only meaningful above 27°C
            return temperature
        
        T = temperature
        H = humidity
        
        # Rothfusz regression
        heat_index = (
            -8.78469475556 +
            1.61139411 * T +
            2.33854883889 * H +
            -0.14611605 * T * H +
            -0.012308094 * T**2 +
            -0.0164248277778 * H**2 +
            0.002211732 * T**2 * H +
            0.00072546 * T * H**2 +
            -0.000003582 * T**2 * H**2
        )
        
        return heat_index
    
    def _calculate_dew_point(self, temperature: float, humidity: float) -> float:
        """Calculate dew point from temperature and humidity."""
        a = 17.27
        b = 237.7
        
        alpha = ((a * temperature) / (b + temperature)) + np.log(humidity / 100.0)
        dew_point = (b * alpha) / (a - alpha)
        
        return dew_point
    
    def _classify_rainfall_intensity(self, rainfall: float) -> float:
        """Classify rainfall intensity (0-4 scale)."""
        if rainfall == 0:
            return 0  # No rain
        elif rainfall < 2.5:
            return 1  # Light rain
        elif rainfall < 10:
            return 2  # Moderate rain
        elif rainfall < 50:
            return 3  # Heavy rain
        else:
            return 4  # Very heavy rain
    
    def _calculate_wind_chill(self, temperature: float, wind_speed: float) -> float:
        """Calculate wind chill from temperature and wind speed."""
        if temperature > 10 or wind_speed < 4.8:  # Wind chill only applies in cold, windy conditions
            return temperature
        
        # Convert wind speed from km/h to m/s if needed
        if wind_speed > 50:  # Assume it's in km/h
            wind_speed = wind_speed / 3.6
        
        wind_chill = (
            13.12 + 0.6215 * temperature - 
            11.37 * (wind_speed ** 0.16) + 
            0.3965 * temperature * (wind_speed ** 0.16)
        )
        
        return wind_chill
    
    def _calculate_data_completeness(self, weather_data: WeatherData) -> float:
        """Calculate completeness score for weather data."""
        fields = [
            weather_data.rainfall,
            weather_data.temperature,
            weather_data.humidity,
            weather_data.wind_speed,
            weather_data.vibration
        ]
        
        non_null_count = sum(1 for field in fields if field is not None)
        return non_null_count / len(fields)
    
    def _check_data_consistency(self, weather_data: WeatherData) -> float:
        """Check data consistency and return consistency score."""
        consistency_score = 1.0
        
        # Check for impossible combinations
        if (weather_data.temperature is not None and weather_data.humidity is not None):
            # Very high humidity with very high temperature is suspicious
            if weather_data.temperature > 40 and weather_data.humidity > 90:
                consistency_score -= 0.2
        
        # Check for negative values where they shouldn't be
        if weather_data.rainfall is not None and weather_data.rainfall < 0:
            consistency_score -= 0.3
        
        if weather_data.humidity is not None and (weather_data.humidity < 0 or weather_data.humidity > 100):
            consistency_score -= 0.3
        
        if weather_data.wind_speed is not None and weather_data.wind_speed < 0:
            consistency_score -= 0.2
        
        return max(0.0, consistency_score)
    
    def _get_season(self, timestamp: datetime) -> float:
        """Get season as numeric value (0-3)."""
        month = timestamp.month
        if month in [12, 1, 2]:
            return 0  # Winter
        elif month in [3, 4, 5]:
            return 1  # Spring
        elif month in [6, 7, 8]:
            return 2  # Summer
        else:
            return 3  # Autumn
    
    def get_correlation_summary(self) -> Dict[str, Any]:
        """Get summary of all calculated correlations."""
        summary = {
            'total_correlations': len(self.correlation_cache),
            'significant_correlations': 0,
            'average_quality_score': 0.0,
            'correlation_by_factor': defaultdict(list),
            'last_update': self.last_cache_update
        }
        
        if not self.correlation_cache:
            return summary
        
        quality_scores = []
        for correlation in self.correlation_cache.values():
            quality_scores.append(correlation.data_quality_score)
            
            # Count significant correlations
            for corr_result in correlation.correlations.values():
                if corr_result.is_significant:
                    summary['significant_correlations'] += 1
                
                # Group by environmental factor
                summary['correlation_by_factor'][correlation.environmental_factor].append({
                    'sensor_type': correlation.sensor_type,
                    'coefficient': corr_result.coefficient,
                    'significant': corr_result.is_significant
                })
        
        if quality_scores:
            summary['average_quality_score'] = sum(quality_scores) / len(quality_scores)
        
        return summary