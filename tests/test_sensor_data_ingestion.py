"""
Unit tests for sensor data ingestion pipeline.
"""
import pytest
import asyncio
from datetime import datetime, timedelta
from unittest.mock import Mock, AsyncMock, patch
from typing import List

from src.models.core import SensorReading, Coordinate
from src.services.sensor_data_collector import (
    HTTPSensorCollector, MQTTSensorCollector, CollectorConfig, ConnectionStatus
)
from src.services.sensor_data_processors import (
    DisplacementProcessor, StrainProcessor, PorePressureProcessor, ProcessingStatus
)
from src.services.timeseries_storage import (
    TimeSeriesValidator, InMemoryTimeSeriesStorage, SensorDataPipeline,
    TimeSeriesQuery, StorageStatus
)


class TestSensorDataCollector:
    """Test cases for sensor data collectors."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.config = CollectorConfig(
            collector_id="test_collector",
            enabled=True,
            retry_attempts=2,
            retry_delay=0.1,
            timeout=5.0,
            buffer_size=100,
            batch_size=10,
            flush_interval=1.0
        )
        
        self.sample_readings = [
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0, elevation=1000.0),
                measurement_type="displacement",
                value=5.2,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="sensor_002",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.1, longitude=-120.1, elevation=1010.0),
                measurement_type="strain",
                value=0.0005,
                unit="strain",
                quality_score=0.88
            )
        ]
    
    @pytest.mark.asyncio
    async def test_http_collector_initialization(self):
        """Test HTTP collector initialization."""
        endpoints = ["http://localhost:8080/sensors"]
        collector = HTTPSensorCollector(
            config=self.config,
            endpoints=endpoints
        )
        
        assert collector.config.collector_id == "test_collector"
        assert collector.endpoints == endpoints
        assert collector.get_status() == ConnectionStatus.DISCONNECTED
    
    @pytest.mark.asyncio
    async def test_http_collector_start_stop(self):
        """Test HTTP collector start and stop operations."""
        endpoints = ["http://localhost:8080/sensors"]
        collector = HTTPSensorCollector(
            config=self.config,
            endpoints=endpoints
        )
        
        # Mock aiohttp session
        with patch('aiohttp.ClientSession') as mock_session:
            mock_session.return_value.__aenter__ = AsyncMock()
            mock_session.return_value.__aexit__ = AsyncMock()
            
            # Test start
            result = await collector.start()
            assert result is True
            assert collector.get_status() == ConnectionStatus.CONNECTED
            
            # Test stop
            result = await collector.stop()
            assert result is True
            assert collector.get_status() == ConnectionStatus.DISCONNECTED
    
    def test_mqtt_collector_initialization(self):
        """Test MQTT collector initialization."""
        collector = MQTTSensorCollector(
            config=self.config,
            broker_host="localhost",
            broker_port=1883,
            topics=["sensors/+/data"]
        )
        
        assert collector.config.collector_id == "test_collector"
        assert collector.broker_host == "localhost"
        assert collector.broker_port == 1883
        assert collector.topics == ["sensors/+/data"]
    
    def test_http_collector_parse_sensor_data(self):
        """Test HTTP data parsing."""
        endpoints = ["http://localhost:8080/sensors"]
        collector = HTTPSensorCollector(
            config=self.config,
            endpoints=endpoints
        )
        
        # Test sensor array format
        data = {
            "sensors": [
                {
                    "id": "sensor_001",
                    "readings": [
                        {
                            "timestamp": "2023-01-01T12:00:00Z",
                            "location": {"latitude": 45.0, "longitude": -120.0},
                            "type": "displacement",
                            "value": 5.2,
                            "unit": "mm",
                            "quality": 0.95
                        }
                    ]
                }
            ]
        }
        
        readings = collector._parse_sensor_data(data, "test_source")
        assert len(readings) == 1
        assert readings[0].sensor_id == "sensor_001"
        assert readings[0].measurement_type == "displacement"
        assert readings[0].value == 5.2
    
    def test_mqtt_collector_parse_message(self):
        """Test MQTT message parsing."""
        collector = MQTTSensorCollector(
            config=self.config,
            broker_host="localhost"
        )
        
        # Test single reading format
        data = {
            "timestamp": "2023-01-01T12:00:00Z",
            "location": {"lat": 45.0, "lon": -120.0},
            "type": "strain",
            "value": 0.0005,
            "unit": "strain",
            "quality": 0.88
        }
        
        readings = collector._parse_mqtt_message("sensors/sensor_002/data", data)
        assert len(readings) == 1
        assert readings[0].sensor_id == "sensor_002"
        assert readings[0].measurement_type == "strain"
        assert readings[0].value == 0.0005


class TestSensorDataProcessors:
    """Test cases for sensor data processors."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.displacement_readings = [
            SensorReading(
                sensor_id="disp_001",
                timestamp=datetime.now() - timedelta(minutes=10),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=0.0,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="disp_001",
                timestamp=datetime.now() - timedelta(minutes=5),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=2.5,
                unit="mm",
                quality_score=0.92
            ),
            SensorReading(
                sensor_id="disp_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=5.0,
                unit="mm",
                quality_score=0.90
            )
        ]
        
        self.strain_readings = [
            SensorReading(
                sensor_id="strain_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="strain",
                value=0.0005,
                unit="strain",
                quality_score=0.88
            )
        ]
        
        self.pressure_readings = [
            SensorReading(
                sensor_id="pressure_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="pore_pressure",
                value=250.0,
                unit="kPa",
                quality_score=0.93
            )
        ]
    
    def test_displacement_processor_initialization(self):
        """Test displacement processor initialization."""
        processor = DisplacementProcessor(
            window_size=50,
            trend_threshold=10.0,
            velocity_threshold=2.0,
            acceleration_threshold=1.0
        )
        
        assert processor.get_processor_type() == "displacement"
        assert processor.validate_configuration() is True
        assert processor.window_size == 50
        assert processor.trend_threshold == 10.0
    
    def test_displacement_processor_process_readings(self):
        """Test displacement processing."""
        processor = DisplacementProcessor()
        
        result = processor.process_readings(self.displacement_readings)
        
        assert result.status in [ProcessingStatus.SUCCESS, ProcessingStatus.WARNING]
        assert len(result.processed_readings) == 3
        assert "disp_001_displacement_mean" in result.derived_metrics
        assert "disp_001_velocity" in result.derived_metrics
        assert result.quality_score > 0.0
    
    def test_displacement_processor_trend_calculation(self):
        """Test displacement trend calculation."""
        processor = DisplacementProcessor(velocity_threshold=0.1)  # Low threshold for testing
        
        result = processor.process_readings(self.displacement_readings)
        
        # Should detect velocity since displacement increases from 0 to 5mm over 10 minutes
        assert len(result.alerts) > 0
        assert any("velocity" in alert.lower() for alert in result.alerts)
    
    def test_strain_processor_initialization(self):
        """Test strain processor initialization."""
        processor = StrainProcessor(
            window_size=100,
            strain_threshold=0.002,
            rate_threshold=0.0002
        )
        
        assert processor.get_processor_type() == "strain"
        assert processor.validate_configuration() is True
    
    def test_strain_processor_process_readings(self):
        """Test strain processing."""
        processor = StrainProcessor()
        
        result = processor.process_readings(self.strain_readings)
        
        assert result.status == ProcessingStatus.SUCCESS
        assert len(result.processed_readings) == 1
        assert "strain_001_strain_mean" in result.derived_metrics
    
    def test_pore_pressure_processor_initialization(self):
        """Test pore pressure processor initialization."""
        processor = PorePressureProcessor(
            window_size=100,
            pressure_threshold=600.0,
            gradient_threshold=100.0
        )
        
        assert processor.get_processor_type() == "pore_pressure"
        assert processor.validate_configuration() is True
    
    def test_pore_pressure_processor_process_readings(self):
        """Test pore pressure processing."""
        processor = PorePressureProcessor()
        
        result = processor.process_readings(self.pressure_readings)
        
        assert result.status == ProcessingStatus.SUCCESS
        assert len(result.processed_readings) == 1
        assert "pressure_001_pressure_mean" in result.derived_metrics
    
    def test_processor_empty_readings(self):
        """Test processors with empty readings."""
        displacement_processor = DisplacementProcessor()
        strain_processor = StrainProcessor()
        pressure_processor = PorePressureProcessor()
        
        for processor in [displacement_processor, strain_processor, pressure_processor]:
            result = processor.process_readings([])
            assert result.status == ProcessingStatus.INSUFFICIENT_DATA
            assert len(result.processed_readings) == 0
    
    def test_processor_invalid_measurement_type(self):
        """Test processors with invalid measurement types."""
        invalid_reading = SensorReading(
            sensor_id="invalid_001",
            timestamp=datetime.now(),
            location=Coordinate(latitude=45.0, longitude=-120.0),
            measurement_type="temperature",  # Wrong type for displacement processor
            value=25.0,
            unit="°C",
            quality_score=0.95
        )
        
        processor = DisplacementProcessor()
        result = processor.process_readings([invalid_reading])
        
        assert result.status == ProcessingStatus.INSUFFICIENT_DATA
        assert "No displacement readings found" in result.alerts


class TestTimeSeriesStorage:
    """Test cases for time-series storage and validation."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.sample_readings = [
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now() - timedelta(minutes=10),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now() - timedelta(minutes=5),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=2.0,
                unit="mm",
                quality_score=0.92
            ),
            SensorReading(
                sensor_id="sensor_002",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.1, longitude=-120.1),
                measurement_type="strain",
                value=0.0005,
                unit="strain",
                quality_score=0.88
            )
        ]
    
    def test_timeseries_validator_initialization(self):
        """Test time-series validator initialization."""
        validator = TimeSeriesValidator(
            max_time_gap=timedelta(hours=2),
            max_future_time=timedelta(minutes=10),
            duplicate_tolerance=timedelta(seconds=5)
        )
        
        assert validator.max_time_gap == timedelta(hours=2)
        assert validator.max_future_time == timedelta(minutes=10)
        assert validator.duplicate_tolerance == timedelta(seconds=5)
    
    def test_timeseries_validator_batch_validation(self):
        """Test batch validation."""
        validator = TimeSeriesValidator()
        
        result = validator.validate_batch(self.sample_readings)
        
        assert len(result['valid_readings']) == 3
        assert len(result['invalid_readings']) == 0
        assert result['statistics']['validation_rate'] == 1.0
        assert result['statistics']['total_readings'] == 3
    
    def test_timeseries_validator_invalid_readings(self):
        """Test validation with invalid readings."""
        validator = TimeSeriesValidator()
        
        invalid_readings = [
            SensorReading(
                sensor_id="",  # Empty sensor ID
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now() + timedelta(hours=1),  # Future timestamp
                location=Coordinate(latitude=200.0, longitude=-120.0),  # Invalid latitude
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=1.5  # Invalid quality score
            )
        ]
        
        result = validator.validate_batch(invalid_readings)
        
        assert len(result['valid_readings']) == 0
        assert len(result['invalid_readings']) == 2
        assert result['statistics']['validation_rate'] == 0.0
    
    def test_timeseries_validator_temporal_consistency(self):
        """Test temporal consistency validation."""
        validator = TimeSeriesValidator(duplicate_tolerance=timedelta(seconds=1))
        
        # Create readings with duplicates
        duplicate_readings = [
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now(),  # Same timestamp
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.1,
                unit="mm",
                quality_score=0.95
            )
        ]
        
        result = validator.validate_temporal_consistency(duplicate_readings)
        
        assert result['consistent'] is False
        assert len(result['duplicates']) > 0
    
    @pytest.mark.asyncio
    async def test_inmemory_storage_store_readings(self):
        """Test in-memory storage operations."""
        storage = InMemoryTimeSeriesStorage()
        
        result = await storage.store_readings(self.sample_readings)
        
        assert result.status == StorageStatus.SUCCESS
        assert result.records_stored == 3
        assert result.records_failed == 0
    
    @pytest.mark.asyncio
    async def test_inmemory_storage_query_readings(self):
        """Test querying stored readings."""
        storage = InMemoryTimeSeriesStorage()
        
        # Store readings first
        await storage.store_readings(self.sample_readings)
        
        # Query all readings
        query = TimeSeriesQuery()
        results = await storage.query_readings(query)
        
        assert len(results) == 3
        
        # Query by sensor ID
        query = TimeSeriesQuery(sensor_ids=["sensor_001"])
        results = await storage.query_readings(query)
        
        assert len(results) == 2
        assert all(r.sensor_id == "sensor_001" for r in results)
        
        # Query by measurement type
        query = TimeSeriesQuery(measurement_types=["strain"])
        results = await storage.query_readings(query)
        
        assert len(results) == 1
        assert results[0].measurement_type == "strain"
    
    @pytest.mark.asyncio
    async def test_inmemory_storage_delete_readings(self):
        """Test deleting readings."""
        storage = InMemoryTimeSeriesStorage()
        
        # Store readings first
        await storage.store_readings(self.sample_readings)
        
        # Delete readings for sensor_001
        start_time = datetime.now() - timedelta(hours=1)
        end_time = datetime.now() + timedelta(hours=1)
        
        result = await storage.delete_readings(["sensor_001"], start_time, end_time)
        
        assert result is True
        
        # Verify deletion
        query = TimeSeriesQuery()
        remaining_readings = await storage.query_readings(query)
        
        assert len(remaining_readings) == 1
        assert remaining_readings[0].sensor_id == "sensor_002"
    
    @pytest.mark.asyncio
    async def test_inmemory_storage_stats(self):
        """Test storage statistics."""
        storage = InMemoryTimeSeriesStorage()
        
        # Store readings
        await storage.store_readings(self.sample_readings)
        
        stats = await storage.get_storage_stats()
        
        assert stats['current_count'] == 3
        assert stats['total_stored'] == 3
        assert stats['unique_sensors'] == 2
        assert 'sensor_001' in stats['sensor_counts']
        assert 'sensor_002' in stats['sensor_counts']


class TestSensorDataPipeline:
    """Test cases for complete sensor data pipeline."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.validator = TimeSeriesValidator()
        self.storage = InMemoryTimeSeriesStorage()
        self.pipeline = SensorDataPipeline(self.validator, self.storage)
        
        self.sample_readings = [
            SensorReading(
                sensor_id="sensor_001",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="sensor_002",
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.1, longitude=-120.1),
                measurement_type="strain",
                value=0.0005,
                unit="strain",
                quality_score=0.88
            )
        ]
    
    @pytest.mark.asyncio
    async def test_pipeline_process_valid_batch(self):
        """Test processing valid sensor batch."""
        result = await self.pipeline.process_sensor_batch(self.sample_readings)
        
        assert result['success'] is True
        assert result['validation_result'] is not None
        assert result['consistency_result'] is not None
        assert result['storage_result'] is not None
        assert result['storage_result'].status == StorageStatus.SUCCESS
        assert result['storage_result'].records_stored == 2
    
    @pytest.mark.asyncio
    async def test_pipeline_process_invalid_batch(self):
        """Test processing invalid sensor batch."""
        invalid_readings = [
            SensorReading(
                sensor_id="",  # Invalid sensor ID
                timestamp=datetime.now(),
                location=Coordinate(latitude=45.0, longitude=-120.0),
                measurement_type="displacement",
                value=1.0,
                unit="mm",
                quality_score=0.95
            )
        ]
        
        result = await self.pipeline.process_sensor_batch(invalid_readings)
        
        assert result['success'] is False
        assert result['validation_result'] is not None
        assert len(result['validation_result']['valid_readings']) == 0
    
    @pytest.mark.asyncio
    async def test_pipeline_empty_batch(self):
        """Test processing empty batch."""
        result = await self.pipeline.process_sensor_batch([])
        
        assert result['success'] is False
        assert result['validation_result'] is not None
        assert len(result['validation_result']['valid_readings']) == 0
    
    def test_pipeline_stats(self):
        """Test pipeline statistics."""
        stats = self.pipeline.get_pipeline_stats()
        
        assert 'batches_processed' in stats
        assert 'total_readings' in stats
        assert 'valid_readings' in stats
        assert 'stored_readings' in stats
        assert stats['batches_processed'] == 0  # No batches processed yet


if __name__ == "__main__":
    pytest.main([__file__])