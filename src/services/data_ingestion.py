"""
Data ingestion service implementation with validation and error handling.
"""
import logging
from abc import ABC, abstractmethod
from typing import List, Dict, Optional, Any, Union
from datetime import datetime
from dataclasses import dataclass
from enum import Enum
import json
import hashlib

from ..models.core import SensorReading, WeatherData, Coordinate
from .interfaces import DataIngestionServiceInterface


class DataQuality(Enum):
    """Data quality levels."""
    EXCELLENT = 1.0
    GOOD = 0.8
    FAIR = 0.6
    POOR = 0.4
    INVALID = 0.0


class ValidationError(Exception):
    """Custom exception for data validation errors."""
    pass


@dataclass
class ValidationResult:
    """Result of data validation."""
    is_valid: bool
    quality_score: float
    errors: List[str]
    warnings: List[str]
    metadata: Dict[str, Any]


@dataclass
class IngestionResult:
    """Result of data ingestion operation."""
    success: bool
    records_processed: int
    records_accepted: int
    records_rejected: int
    validation_results: List[ValidationResult]
    error_message: Optional[str] = None


class BaseDataValidator(ABC):
    """Abstract base class for data validators."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
    
    @abstractmethod
    def validate(self, data: Any) -> ValidationResult:
        """Validate input data and return validation result."""
        pass
    
    def _calculate_quality_score(self, errors: List[str], warnings: List[str]) -> float:
        """Calculate quality score based on errors and warnings."""
        if errors:
            return DataQuality.INVALID.value
        
        if not warnings:
            return DataQuality.EXCELLENT.value
        
        warning_penalty = len(warnings) * 0.1
        quality_score = max(0.0, 1.0 - warning_penalty)
        
        if quality_score >= 0.9:
            return DataQuality.GOOD.value  # Reduced from EXCELLENT due to warnings
        elif quality_score >= 0.7:
            return DataQuality.GOOD.value
        elif quality_score >= 0.5:
            return DataQuality.FAIR.value
        else:
            return DataQuality.POOR.value


class CoordinateValidator(BaseDataValidator):
    """Validator for geographic coordinates."""
    
    def validate(self, coordinate: Coordinate) -> ValidationResult:
        """Validate coordinate data."""
        errors = []
        warnings = []
        metadata = {}
        
        # Validate latitude
        if not (-90 <= coordinate.latitude <= 90):
            errors.append(f"Invalid latitude: {coordinate.latitude}. Must be between -90 and 90.")
        
        # Validate longitude
        if not (-180 <= coordinate.longitude <= 180):
            errors.append(f"Invalid longitude: {coordinate.longitude}. Must be between -180 and 180.")
        
        # Validate elevation if provided
        if coordinate.elevation is not None:
            if coordinate.elevation < -500 or coordinate.elevation > 9000:
                warnings.append(f"Unusual elevation: {coordinate.elevation}m. Expected range: -500 to 9000m.")
            metadata['elevation_provided'] = True
        else:
            metadata['elevation_provided'] = False
        
        quality_score = self._calculate_quality_score(errors, warnings)
        
        return ValidationResult(
            is_valid=len(errors) == 0,
            quality_score=quality_score,
            errors=errors,
            warnings=warnings,
            metadata=metadata
        )


class SensorDataValidator(BaseDataValidator):
    """Validator for sensor readings."""
    
    VALID_MEASUREMENT_TYPES = {
        'displacement', 'strain', 'pore_pressure', 'acceleration', 
        'tilt', 'temperature', 'humidity'
    }
    
    MEASUREMENT_RANGES = {
        'displacement': (-1000, 1000),  # mm
        'strain': (-0.01, 0.01),        # strain units
        'pore_pressure': (0, 1000),     # kPa
        'acceleration': (-50, 50),       # m/s²
        'tilt': (-90, 90),              # degrees
        'temperature': (-50, 80),        # °C
        'humidity': (0, 100)            # %
    }
    
    def validate(self, sensor_reading: SensorReading) -> ValidationResult:
        """Validate sensor reading data."""
        errors = []
        warnings = []
        metadata = {}
        
        # Validate sensor ID
        if not sensor_reading.sensor_id or len(sensor_reading.sensor_id.strip()) == 0:
            errors.append("Sensor ID cannot be empty.")
        
        # Validate timestamp
        now = datetime.now()
        if sensor_reading.timestamp > now:
            errors.append(f"Timestamp cannot be in the future: {sensor_reading.timestamp}")
        
        # Check if timestamp is too old (more than 30 days)
        if (now - sensor_reading.timestamp).days > 30:
            warnings.append(f"Timestamp is more than 30 days old: {sensor_reading.timestamp}")
        
        # Validate measurement type
        if sensor_reading.measurement_type not in self.VALID_MEASUREMENT_TYPES:
            errors.append(f"Invalid measurement type: {sensor_reading.measurement_type}")
        
        # Validate measurement value range
        if sensor_reading.measurement_type in self.MEASUREMENT_RANGES:
            min_val, max_val = self.MEASUREMENT_RANGES[sensor_reading.measurement_type]
            if not (min_val <= sensor_reading.value <= max_val):
                warnings.append(
                    f"Value {sensor_reading.value} outside expected range "
                    f"[{min_val}, {max_val}] for {sensor_reading.measurement_type}"
                )
        
        # Validate quality score
        if not (0 <= sensor_reading.quality_score <= 1):
            errors.append(f"Quality score must be between 0 and 1: {sensor_reading.quality_score}")
        
        # Validate coordinate
        coord_validator = CoordinateValidator(self.logger)
        coord_result = coord_validator.validate(sensor_reading.location)
        if not coord_result.is_valid:
            errors.extend([f"Location: {error}" for error in coord_result.errors])
        
        # Validate unit
        if not sensor_reading.unit or len(sensor_reading.unit.strip()) == 0:
            warnings.append("Unit field is empty.")
        
        metadata.update({
            'measurement_type': sensor_reading.measurement_type,
            'sensor_id': sensor_reading.sensor_id,
            'coordinate_quality': coord_result.quality_score
        })
        
        quality_score = self._calculate_quality_score(errors, warnings)
        
        return ValidationResult(
            is_valid=len(errors) == 0,
            quality_score=quality_score,
            errors=errors,
            warnings=warnings,
            metadata=metadata
        )


class EnvironmentalDataValidator(BaseDataValidator):
    """Validator for environmental/weather data."""
    
    def validate(self, weather_data: WeatherData) -> ValidationResult:
        """Validate environmental data."""
        errors = []
        warnings = []
        metadata = {}
        
        # Validate timestamp
        now = datetime.now()
        if weather_data.timestamp > now:
            errors.append(f"Timestamp cannot be in the future: {weather_data.timestamp}")
        
        # Validate coordinate
        coord_validator = CoordinateValidator(self.logger)
        coord_result = coord_validator.validate(weather_data.location)
        if not coord_result.is_valid:
            errors.extend([f"Location: {error}" for error in coord_result.errors])
        
        # Validate rainfall
        if weather_data.rainfall is not None:
            if weather_data.rainfall < 0 or weather_data.rainfall > 500:
                warnings.append(f"Unusual rainfall value: {weather_data.rainfall}mm")
            metadata['rainfall_provided'] = True
        
        # Validate temperature
        if weather_data.temperature is not None:
            if weather_data.temperature < -50 or weather_data.temperature > 60:
                warnings.append(f"Unusual temperature value: {weather_data.temperature}°C")
            metadata['temperature_provided'] = True
        
        # Validate vibration
        if weather_data.vibration is not None:
            if weather_data.vibration < 0 or weather_data.vibration > 100:
                warnings.append(f"Unusual vibration value: {weather_data.vibration}")
            metadata['vibration_provided'] = True
        
        # Validate wind speed
        if weather_data.wind_speed is not None:
            if weather_data.wind_speed < 0 or weather_data.wind_speed > 200:
                warnings.append(f"Unusual wind speed value: {weather_data.wind_speed}km/h")
            metadata['wind_speed_provided'] = True
        
        # Validate humidity
        if weather_data.humidity is not None:
            if not (0 <= weather_data.humidity <= 100):
                errors.append(f"Humidity must be between 0 and 100: {weather_data.humidity}")
            metadata['humidity_provided'] = True
        
        # Check if at least one measurement is provided
        measurements = [
            weather_data.rainfall, weather_data.temperature, weather_data.vibration,
            weather_data.wind_speed, weather_data.humidity
        ]
        if all(m is None for m in measurements):
            warnings.append("No environmental measurements provided.")
        
        metadata['coordinate_quality'] = coord_result.quality_score
        quality_score = self._calculate_quality_score(errors, warnings)
        
        return ValidationResult(
            is_valid=len(errors) == 0,
            quality_score=quality_score,
            errors=errors,
            warnings=warnings,
            metadata=metadata
        )


class DataIngestionService(DataIngestionServiceInterface):
    """Implementation of data ingestion service with validation and error handling."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        self.sensor_validator = SensorDataValidator(self.logger)
        self.env_validator = EnvironmentalDataValidator(self.logger)
        self.coord_validator = CoordinateValidator(self.logger)
        
        # Statistics tracking
        self.ingestion_stats = {
            'total_records': 0,
            'accepted_records': 0,
            'rejected_records': 0,
            'last_ingestion': None
        }
    
    def ingest_dem_data(self, file_path: str, metadata: dict) -> bool:
        """Ingest Digital Elevation Model data with validation."""
        try:
            self.logger.info(f"Starting DEM data ingestion from {file_path}")
            
            # Validate file path
            if not file_path or not isinstance(file_path, str):
                raise ValidationError("Invalid file path provided")
            
            # Validate metadata
            required_metadata = ['coordinate_system', 'resolution', 'bounds']
            missing_fields = [field for field in required_metadata if field not in metadata]
            if missing_fields:
                raise ValidationError(f"Missing required metadata fields: {missing_fields}")
            
            # Validate coordinate bounds
            if 'bounds' in metadata:
                bounds = metadata['bounds']
                if not isinstance(bounds, dict) or not all(
                    key in bounds for key in ['min_lat', 'max_lat', 'min_lon', 'max_lon']
                ):
                    raise ValidationError("Invalid bounds format in metadata")
            
            # Create file hash for deduplication
            file_hash = self._calculate_file_hash(file_path, metadata)
            
            self.logger.info(f"DEM data validation successful for {file_path}")
            self._update_stats(1, 1, 0)
            return True
            
        except Exception as e:
            self.logger.error(f"DEM data ingestion failed: {str(e)}")
            self._update_stats(1, 0, 1)
            return False
    
    def ingest_drone_imagery(self, images: List[bytes], coordinates: List[Coordinate]) -> bool:
        """Ingest drone imagery with coordinate validation."""
        try:
            self.logger.info(f"Starting drone imagery ingestion: {len(images)} images")
            
            if len(images) != len(coordinates):
                raise ValidationError("Number of images must match number of coordinates")
            
            validation_results = []
            accepted_count = 0
            
            for i, (image_data, coordinate) in enumerate(zip(images, coordinates)):
                # Validate image data
                if not image_data or len(image_data) == 0:
                    self.logger.warning(f"Empty image data at index {i}")
                    continue
                
                # Validate coordinate
                coord_result = self.coord_validator.validate(coordinate)
                validation_results.append(coord_result)
                
                if coord_result.is_valid:
                    accepted_count += 1
                    self.logger.debug(f"Image {i} validation successful")
                else:
                    self.logger.warning(f"Image {i} coordinate validation failed: {coord_result.errors}")
            
            rejected_count = len(images) - accepted_count
            self._update_stats(len(images), accepted_count, rejected_count)
            
            self.logger.info(f"Drone imagery ingestion completed: {accepted_count}/{len(images)} accepted")
            return accepted_count > 0
            
        except Exception as e:
            self.logger.error(f"Drone imagery ingestion failed: {str(e)}")
            self._update_stats(len(images) if images else 0, 0, len(images) if images else 0)
            return False
    
    def ingest_sensor_data(self, sensor_readings: List[SensorReading]) -> bool:
        """Ingest sensor readings with comprehensive validation."""
        try:
            self.logger.info(f"Starting sensor data ingestion: {len(sensor_readings)} readings")
            
            if not sensor_readings:
                self.logger.warning("No sensor readings provided")
                return False
            
            validation_results = []
            accepted_count = 0
            
            for reading in sensor_readings:
                result = self.sensor_validator.validate(reading)
                validation_results.append(result)
                
                if result.is_valid:
                    accepted_count += 1
                    self.logger.debug(f"Sensor reading validation successful: {reading.sensor_id}")
                else:
                    self.logger.warning(
                        f"Sensor reading validation failed for {reading.sensor_id}: {result.errors}"
                    )
            
            rejected_count = len(sensor_readings) - accepted_count
            self._update_stats(len(sensor_readings), accepted_count, rejected_count)
            
            # Log quality statistics
            avg_quality = sum(r.quality_score for r in validation_results) / len(validation_results)
            self.logger.info(
                f"Sensor data ingestion completed: {accepted_count}/{len(sensor_readings)} accepted, "
                f"avg quality: {avg_quality:.2f}"
            )
            
            return accepted_count > 0
            
        except Exception as e:
            self.logger.error(f"Sensor data ingestion failed: {str(e)}")
            self._update_stats(len(sensor_readings) if sensor_readings else 0, 0, 
                             len(sensor_readings) if sensor_readings else 0)
            return False
    
    def ingest_environmental_data(self, weather_data: WeatherData) -> bool:
        """Ingest environmental/weather data with validation."""
        try:
            self.logger.info("Starting environmental data ingestion")
            
            result = self.env_validator.validate(weather_data)
            
            if result.is_valid:
                self.logger.info(f"Environmental data validation successful, quality: {result.quality_score:.2f}")
                self._update_stats(1, 1, 0)
                return True
            else:
                self.logger.warning(f"Environmental data validation failed: {result.errors}")
                self._update_stats(1, 0, 1)
                return False
                
        except Exception as e:
            self.logger.error(f"Environmental data ingestion failed: {str(e)}")
            self._update_stats(1, 0, 1)
            return False
    
    def get_ingestion_stats(self) -> Dict[str, Any]:
        """Get ingestion statistics."""
        return self.ingestion_stats.copy()
    
    def reset_stats(self) -> None:
        """Reset ingestion statistics."""
        self.ingestion_stats = {
            'total_records': 0,
            'accepted_records': 0,
            'rejected_records': 0,
            'last_ingestion': None
        }
    
    def _update_stats(self, total: int, accepted: int, rejected: int) -> None:
        """Update ingestion statistics."""
        self.ingestion_stats['total_records'] += total
        self.ingestion_stats['accepted_records'] += accepted
        self.ingestion_stats['rejected_records'] += rejected
        self.ingestion_stats['last_ingestion'] = datetime.now()
    
    def _calculate_file_hash(self, file_path: str, metadata: dict) -> str:
        """Calculate hash for file deduplication."""
        content = f"{file_path}:{json.dumps(metadata, sort_keys=True)}"
        return hashlib.md5(content.encode()).hexdigest()