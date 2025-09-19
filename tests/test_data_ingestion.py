"""
Unit tests for data ingestion service and validators.
"""
import pytest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch
import logging

from src.models.core import SensorReading, WeatherData, Coordinate
from src.services.data_ingestion import (
    DataIngestionService, CoordinateValidator, SensorDataValidator,
    EnvironmentalDataValidator, ValidationError, DataQuality
)


class TestCoordinateValidator:
    """Test cases for coordinate validation."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.validator = CoordinateValidator()
    
    def test_valid_coordinate(self):
        """Test validation of valid coordinates."""
        coord = Coordinate(latitude=45.0, longitude=-122.0, elevation=100.0)
        result = self.validator.validate(coord)
        
        assert result.is_valid
        assert result.quality_score == DataQuality.EXCELLENT.value
        assert len(result.errors) == 0
        assert result.metadata['elevation_provided'] is True
    
    def test_valid_coordinate_without_elevation(self):
        """Test validation of coordinates without elevation."""
        coord = Coordinate(latitude=45.0, longitude=-122.0)
        result = self.validator.validate(coord)
        
        assert result.is_valid
        assert result.quality_score == DataQuality.EXCELLENT.value
        assert len(result.errors) == 0
        assert result.metadata['elevation_provided'] is False
    
    def test_invalid_latitude(self):
        """Test validation with invalid latitude."""
        coord = Coordinate(latitude=95.0, longitude=-122.0)
        result = self.validator.validate(coord)
        
        assert not result.is_valid
        assert result.quality_score == DataQuality.INVALID.value
        assert any("Invalid latitude" in error for error in result.errors)
    
    def test_invalid_longitude(self):
        """Test validation with invalid longitude."""
        coord = Coordinate(latitude=45.0, longitude=185.0)
        result = self.validator.validate(coord)
        
        assert not result.is_valid
        assert result.quality_score == DataQuality.INVALID.value
        assert any("Invalid longitude" in error for error in result.errors)
    
    def test_unusual_elevation_warning(self):
        """Test warning for unusual elevation values."""
        coord = Coordinate(latitude=45.0, longitude=-122.0, elevation=10000.0)
        result = self.validator.validate(coord)
        
        assert result.is_valid
        assert result.quality_score < DataQuality.EXCELLENT.value
        assert any("Unusual elevation" in warning for warning in result.warnings)


class TestSensorDataValidator:
    """Test cases for sensor data validation."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.validator = SensorDataValidator()
        self.valid_coordinate = Coordinate(latitude=45.0, longitude=-122.0, elevation=100.0)
    
    def test_valid_sensor_reading(self):
        """Test validation of valid sensor reading."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now() - timedelta(minutes=5),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert result.is_valid
        assert result.quality_score == DataQuality.EXCELLENT.value
        assert len(result.errors) == 0
        assert result.metadata['measurement_type'] == "displacement"
    
    def test_empty_sensor_id(self):
        """Test validation with empty sensor ID."""
        reading = SensorReading(
            sensor_id="",
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert not result.is_valid
        assert any("Sensor ID cannot be empty" in error for error in result.errors)
    
    def test_future_timestamp(self):
        """Test validation with future timestamp."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now() + timedelta(hours=1),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert not result.is_valid
        assert any("cannot be in the future" in error for error in result.errors)
    
    def test_old_timestamp_warning(self):
        """Test warning for old timestamps."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now() - timedelta(days=35),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert result.is_valid
        assert result.quality_score < DataQuality.EXCELLENT.value
        assert any("more than 30 days old" in warning for warning in result.warnings)
    
    def test_invalid_measurement_type(self):
        """Test validation with invalid measurement type."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            measurement_type="invalid_type",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert not result.is_valid
        assert any("Invalid measurement type" in error for error in result.errors)
    
    def test_value_out_of_range_warning(self):
        """Test warning for values outside expected range."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=2000.0,  # Outside expected range
            unit="mm",
            quality_score=0.95
        )
        result = self.validator.validate(reading)
        
        assert result.is_valid
        assert result.quality_score < DataQuality.EXCELLENT.value
        assert any("outside expected range" in warning for warning in result.warnings)
    
    def test_invalid_quality_score(self):
        """Test validation with invalid quality score."""
        reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=1.5  # Invalid range
        )
        result = self.validator.validate(reading)
        
        assert not result.is_valid
        assert any("Quality score must be between 0 and 1" in error for error in result.errors)


class TestEnvironmentalDataValidator:
    """Test cases for environmental data validation."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.validator = EnvironmentalDataValidator()
        self.valid_coordinate = Coordinate(latitude=45.0, longitude=-122.0)
    
    def test_valid_weather_data(self):
        """Test validation of valid weather data."""
        weather = WeatherData(
            timestamp=datetime.now() - timedelta(minutes=5),
            location=self.valid_coordinate,
            rainfall=10.5,
            temperature=22.0,
            vibration=2.1,
            wind_speed=15.0,
            humidity=65.0
        )
        result = self.validator.validate(weather)
        
        assert result.is_valid
        assert result.quality_score == DataQuality.EXCELLENT.value
        assert len(result.errors) == 0
        assert result.metadata['rainfall_provided'] is True
        assert result.metadata['temperature_provided'] is True
    
    def test_future_timestamp(self):
        """Test validation with future timestamp."""
        weather = WeatherData(
            timestamp=datetime.now() + timedelta(hours=1),
            location=self.valid_coordinate,
            rainfall=10.5
        )
        result = self.validator.validate(weather)
        
        assert not result.is_valid
        assert any("cannot be in the future" in error for error in result.errors)
    
    def test_invalid_humidity(self):
        """Test validation with invalid humidity."""
        weather = WeatherData(
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            humidity=150.0  # Invalid range
        )
        result = self.validator.validate(weather)
        
        assert not result.is_valid
        assert any("Humidity must be between 0 and 100" in error for error in result.errors)
    
    def test_unusual_values_warnings(self):
        """Test warnings for unusual but valid values."""
        weather = WeatherData(
            timestamp=datetime.now(),
            location=self.valid_coordinate,
            rainfall=600.0,  # Unusual
            temperature=70.0,  # Unusual
            wind_speed=250.0  # Unusual
        )
        result = self.validator.validate(weather)
        
        assert result.is_valid
        assert result.quality_score < DataQuality.EXCELLENT.value
        assert len(result.warnings) >= 3
    
    def test_no_measurements_warning(self):
        """Test warning when no measurements are provided."""
        weather = WeatherData(
            timestamp=datetime.now(),
            location=self.valid_coordinate
        )
        result = self.validator.validate(weather)
        
        assert result.is_valid
        assert any("No environmental measurements provided" in warning for warning in result.warnings)


class TestDataIngestionService:
    """Test cases for data ingestion service."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.logger = Mock(spec=logging.Logger)
        self.service = DataIngestionService(self.logger)
        self.valid_coordinate = Coordinate(latitude=45.0, longitude=-122.0, elevation=100.0)
    
    def test_ingest_dem_data_success(self):
        """Test successful DEM data ingestion."""
        metadata = {
            'coordinate_system': 'WGS84',
            'resolution': 1.0,
            'bounds': {
                'min_lat': 44.0,
                'max_lat': 46.0,
                'min_lon': -123.0,
                'max_lon': -121.0
            }
        }
        
        result = self.service.ingest_dem_data("/path/to/dem.tif", metadata)
        
        assert result is True
        stats = self.service.get_ingestion_stats()
        assert stats['accepted_records'] == 1
        assert stats['rejected_records'] == 0
    
    def test_ingest_dem_data_invalid_metadata(self):
        """Test DEM data ingestion with invalid metadata."""
        metadata = {'coordinate_system': 'WGS84'}  # Missing required fields
        
        result = self.service.ingest_dem_data("/path/to/dem.tif", metadata)
        
        assert result is False
        stats = self.service.get_ingestion_stats()
        assert stats['rejected_records'] == 1
    
    def test_ingest_drone_imagery_success(self):
        """Test successful drone imagery ingestion."""
        images = [b"fake_image_data_1", b"fake_image_data_2"]
        coordinates = [
            Coordinate(45.0, -122.0),
            Coordinate(45.1, -122.1)
        ]
        
        result = self.service.ingest_drone_imagery(images, coordinates)
        
        assert result is True
        stats = self.service.get_ingestion_stats()
        assert stats['accepted_records'] == 2
    
    def test_ingest_drone_imagery_mismatched_count(self):
        """Test drone imagery ingestion with mismatched image/coordinate count."""
        images = [b"fake_image_data_1"]
        coordinates = [
            Coordinate(45.0, -122.0),
            Coordinate(45.1, -122.1)
        ]
        
        result = self.service.ingest_drone_imagery(images, coordinates)
        
        assert result is False
    
    def test_ingest_sensor_data_success(self):
        """Test successful sensor data ingestion."""
        readings = [
            SensorReading(
                sensor_id="SENSOR_001",
                timestamp=datetime.now() - timedelta(minutes=5),
                location=self.valid_coordinate,
                measurement_type="displacement",
                value=5.2,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="SENSOR_002",
                timestamp=datetime.now() - timedelta(minutes=3),
                location=self.valid_coordinate,
                measurement_type="strain",
                value=0.001,
                unit="strain",
                quality_score=0.88
            )
        ]
        
        result = self.service.ingest_sensor_data(readings)
        
        assert result is True
        stats = self.service.get_ingestion_stats()
        assert stats['accepted_records'] == 2
        assert stats['rejected_records'] == 0
    
    def test_ingest_sensor_data_mixed_validity(self):
        """Test sensor data ingestion with mixed valid/invalid readings."""
        readings = [
            SensorReading(
                sensor_id="SENSOR_001",
                timestamp=datetime.now() - timedelta(minutes=5),
                location=self.valid_coordinate,
                measurement_type="displacement",
                value=5.2,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="",  # Invalid empty ID
                timestamp=datetime.now(),
                location=self.valid_coordinate,
                measurement_type="displacement",
                value=5.2,
                unit="mm",
                quality_score=0.95
            )
        ]
        
        result = self.service.ingest_sensor_data(readings)
        
        assert result is True  # Should succeed if at least one record is valid
        stats = self.service.get_ingestion_stats()
        assert stats['accepted_records'] == 1
        assert stats['rejected_records'] == 1
    
    def test_ingest_environmental_data_success(self):
        """Test successful environmental data ingestion."""
        weather = WeatherData(
            timestamp=datetime.now() - timedelta(minutes=5),
            location=self.valid_coordinate,
            rainfall=10.5,
            temperature=22.0,
            humidity=65.0
        )
        
        result = self.service.ingest_environmental_data(weather)
        
        assert result is True
        stats = self.service.get_ingestion_stats()
        assert stats['accepted_records'] == 1
    
    def test_ingest_environmental_data_invalid(self):
        """Test environmental data ingestion with invalid data."""
        weather = WeatherData(
            timestamp=datetime.now() + timedelta(hours=1),  # Future timestamp
            location=self.valid_coordinate,
            humidity=150.0  # Invalid humidity
        )
        
        result = self.service.ingest_environmental_data(weather)
        
        assert result is False
        stats = self.service.get_ingestion_stats()
        assert stats['rejected_records'] == 1
    
    def test_get_ingestion_stats(self):
        """Test ingestion statistics tracking."""
        initial_stats = self.service.get_ingestion_stats()
        assert initial_stats['total_records'] == 0
        
        # Perform some ingestions
        self.service.ingest_dem_data("/path/to/dem.tif", {
            'coordinate_system': 'WGS84',
            'resolution': 1.0,
            'bounds': {'min_lat': 44.0, 'max_lat': 46.0, 'min_lon': -123.0, 'max_lon': -121.0}
        })
        
        stats = self.service.get_ingestion_stats()
        assert stats['total_records'] == 1
        assert stats['accepted_records'] == 1
        assert stats['last_ingestion'] is not None
    
    def test_reset_stats(self):
        """Test statistics reset functionality."""
        # Perform ingestion to generate stats
        self.service.ingest_dem_data("/path/to/dem.tif", {
            'coordinate_system': 'WGS84',
            'resolution': 1.0,
            'bounds': {'min_lat': 44.0, 'max_lat': 46.0, 'min_lon': -123.0, 'max_lon': -121.0}
        })
        
        # Reset stats
        self.service.reset_stats()
        
        stats = self.service.get_ingestion_stats()
        assert stats['total_records'] == 0
        assert stats['accepted_records'] == 0
        assert stats['rejected_records'] == 0
        assert stats['last_ingestion'] is None


if __name__ == "__main__":
    pytest.main([__file__])