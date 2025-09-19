"""
Unit tests for environmental data processing, weather API clients, and data synchronization.
"""
import pytest
import asyncio
import numpy as np
from datetime import datetime, timedelta
from unittest.mock import Mock, AsyncMock, patch, MagicMock
import aiohttp
from collections import deque

from src.models.core import WeatherData, SensorReading, Coordinate
from src.services.weather_api_clients import (
    OpenWeatherMapClient, WeatherAPIClient, LocalStationClient, MockWeatherClient,
    WeatherAPIManager, DataSource, WeatherAPIResponse, WeatherAPIError
)
from src.services.environmental_data_processor import (
    EnvironmentalDataProcessor, CorrelationType, CorrelationResult,
    EnvironmentalCorrelation, ProcessedEnvironmentalData
)
from src.services.data_synchronization import (
    DataSynchronizer, DataStream, SynchronizationConfig, SynchronizedDataPoint,
    SynchronizationMethod, ResamplingFrequency, SynchronizationResult
)


class TestWeatherAPIClients:
    """Test cases for weather API clients."""
    
    @pytest.fixture
    def sample_coordinate(self):
        """Sample coordinate for testing."""
        return Coordinate(latitude=45.0, longitude=-122.0, elevation=100.0)
    
    @pytest.fixture
    def mock_session(self):
        """Mock aiohttp session."""
        session = AsyncMock()
        response = AsyncMock()
        response.status = 200
        response.json = AsyncMock(return_value={
            "main": {"temp": 20.0, "humidity": 65.0},
            "wind": {"speed": 10.0},
            "rain": {"1h": 2.5}
        })
        session.get.return_value.__aenter__.return_value = response
        return session
    
    @pytest.mark.asyncio
    async def test_openweather_client_current_weather(self, sample_coordinate, mock_session):
        """Test OpenWeatherMap current weather request."""
        client = OpenWeatherMapClient("test_api_key")
        client.session = mock_session
        
        response = await client.get_current_weather(sample_coordinate)
        
        assert response.success
        assert response.data is not None
        assert response.source == DataSource.OPENWEATHER
        assert response.data.temperature == 20.0
        assert response.data.humidity == 65.0
        assert response.data.wind_speed == 10.0
        assert response.data.rainfall == 2.5
    
    @pytest.mark.asyncio
    async def test_openweather_client_api_error(self, sample_coordinate):
        """Test OpenWeatherMap API error handling."""
        client = OpenWeatherMapClient("invalid_key")
        
        # Mock session with error response
        session = AsyncMock()
        response = AsyncMock()
        response.status = 401
        response.text = AsyncMock(return_value="Invalid API key")
        session.get.return_value.__aenter__.return_value = response
        client.session = session
        
        response = await client.get_current_weather(sample_coordinate)
        
        assert not response.success
        assert "API request failed" in response.error_message
        assert response.source == DataSource.OPENWEATHER
    
    @pytest.mark.asyncio
    async def test_weatherapi_client_current_weather(self, sample_coordinate, mock_session):
        """Test WeatherAPI.com current weather request."""
        mock_session.get.return_value.__aenter__.return_value.json = AsyncMock(return_value={
            "current": {
                "temp_c": 18.5,
                "humidity": 70.0,
                "wind_kph": 15.0,
                "precip_mm": 1.2
            }
        })
        
        client = WeatherAPIClient("test_api_key")
        client.session = mock_session
        
        response = await client.get_current_weather(sample_coordinate)
        
        assert response.success
        assert response.data.temperature == 18.5
        assert response.data.humidity == 70.0
        assert response.data.wind_speed == 15.0
        assert response.data.rainfall == 1.2
        assert response.source == DataSource.WEATHERAPI
    
    @pytest.mark.asyncio
    async def test_local_station_client(self, sample_coordinate):
        """Test local weather station client."""
        session = AsyncMock()
        response = AsyncMock()
        response.status = 200
        response.json = AsyncMock(return_value={
            "timestamp": "2023-01-01T12:00:00",
            "temperature": 22.0,
            "humidity": 60.0,
            "rainfall": 0.0,
            "wind_speed": 8.0,
            "vibration": 3.2
        })
        session.get.return_value.__aenter__.return_value = response
        
        client = LocalStationClient("http://localhost:8080")
        client.session = session
        
        response = await client.get_current_weather(sample_coordinate)
        
        assert response.success
        assert response.data.temperature == 22.0
        assert response.data.vibration == 3.2  # Only local stations provide vibration
        assert response.source == DataSource.LOCAL_STATION
    
    @pytest.mark.asyncio
    async def test_mock_weather_client(self, sample_coordinate):
        """Test mock weather client."""
        client = MockWeatherClient()
        
        response = await client.get_current_weather(sample_coordinate)
        
        assert response.success
        assert response.data is not None
        assert response.source == DataSource.MOCK
        assert response.data.temperature is not None
        assert response.data.vibration is not None
    
    @pytest.mark.asyncio
    async def test_weather_api_manager_fallback(self, sample_coordinate):
        """Test weather API manager with fallback support."""
        manager = WeatherAPIManager()
        
        # Add mock clients
        primary_client = AsyncMock()
        primary_client.get_current_weather = AsyncMock(return_value=WeatherAPIResponse(
            success=False, error_message="Primary failed"
        ))
        
        fallback_client = MockWeatherClient()
        
        manager.add_client(DataSource.OPENWEATHER, primary_client)
        manager.add_client(DataSource.MOCK, fallback_client)
        manager.set_primary_source(DataSource.OPENWEATHER)
        manager.set_fallback_sources([DataSource.MOCK])
        
        response = await manager.get_current_weather(sample_coordinate)
        
        assert response.success
        assert response.source == DataSource.MOCK
    
    @pytest.mark.asyncio
    async def test_rate_limiting(self, sample_coordinate):
        """Test API rate limiting functionality."""
        client = MockWeatherClient()
        client.credentials.rate_limit = 2  # Very low limit for testing
        
        # Make requests rapidly
        responses = []
        for _ in range(3):
            response = await client.get_current_weather(sample_coordinate)
            responses.append(response)
        
        # All should succeed (mock client doesn't enforce real rate limiting)
        assert all(r.success for r in responses)


class TestEnvironmentalDataProcessor:
    """Test cases for environmental data processor."""
    
    @pytest.fixture
    def sample_weather_data(self):
        """Sample weather data for testing."""
        return [
            WeatherData(
                timestamp=datetime.now() - timedelta(hours=2),
                location=Coordinate(45.0, -122.0),
                temperature=20.0,
                humidity=65.0,
                rainfall=2.5,
                wind_speed=10.0,
                vibration=1.5
            ),
            WeatherData(
                timestamp=datetime.now() - timedelta(hours=1),
                location=Coordinate(45.0, -122.0),
                temperature=22.0,
                humidity=60.0,
                rainfall=0.0,
                wind_speed=12.0,
                vibration=2.1
            )
        ]
    
    @pytest.fixture
    def sample_sensor_data(self):
        """Sample sensor data for testing."""
        return [
            SensorReading(
                sensor_id="SENSOR_001",
                timestamp=datetime.now() - timedelta(hours=2),
                location=Coordinate(45.0, -122.0),
                measurement_type="displacement",
                value=5.2,
                unit="mm",
                quality_score=0.95
            ),
            SensorReading(
                sensor_id="SENSOR_001",
                timestamp=datetime.now() - timedelta(hours=1),
                location=Coordinate(45.0, -122.0),
                measurement_type="displacement",
                value=6.1,
                unit="mm",
                quality_score=0.92
            )
        ]
    
    @pytest.fixture
    def weather_manager(self):
        """Mock weather API manager."""
        manager = Mock()
        manager.get_historical_weather = AsyncMock(return_value=[
            WeatherAPIResponse(success=True, data=WeatherData(
                timestamp=datetime.now(),
                location=Coordinate(45.0, -122.0),
                temperature=20.0,
                humidity=65.0
            ))
        ])
        return manager
    
    def test_processor_initialization(self, weather_manager):
        """Test processor initialization."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        assert processor.weather_manager == weather_manager
        assert processor.correlation_window == timedelta(hours=24)
        assert processor.min_samples_for_correlation == 10
        assert len(processor.environmental_history) == 0
        assert len(processor.sensor_history) == 0
    
    @pytest.mark.asyncio
    async def test_process_environmental_data(self, weather_manager):
        """Test environmental data processing."""
        processor = EnvironmentalDataProcessor(weather_manager)
        location = Coordinate(45.0, -122.0)
        
        processed_data = await processor.process_environmental_data(location)
        
        assert len(processed_data) == 1
        assert isinstance(processed_data[0], ProcessedEnvironmentalData)
        assert processed_data[0].original_data.temperature == 20.0
    
    @pytest.mark.asyncio
    async def test_derived_feature_calculation(self, weather_manager):
        """Test calculation of derived environmental features."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        weather_data = WeatherData(
            timestamp=datetime.now(),
            location=Coordinate(45.0, -122.0),
            temperature=30.0,
            humidity=80.0,
            rainfall=5.0,
            wind_speed=15.0
        )
        
        processed = await processor._process_single_weather_data(weather_data)
        
        assert 'heat_index' in processed.derived_features
        assert 'dew_point' in processed.derived_features
        assert 'rainfall_intensity' in processed.derived_features
        assert 'wind_chill' in processed.derived_features
        assert processed.derived_features['rainfall_intensity'] == 2  # Moderate rain
    
    def test_add_sensor_data(self, weather_manager, sample_sensor_data):
        """Test adding sensor data for correlation analysis."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        processor.add_sensor_data(sample_sensor_data)
        
        assert len(processor.sensor_history) == 2
        assert processor.sensor_history[0].sensor_id == "SENSOR_001"
    
    def test_add_environmental_data(self, weather_manager, sample_weather_data):
        """Test adding environmental data for correlation analysis."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        processor.add_environmental_data(sample_weather_data)
        
        assert len(processor.environmental_history) == 2
        assert processor.environmental_history[0].temperature == 20.0
    
    @pytest.mark.asyncio
    async def test_correlation_calculation_insufficient_data(self, weather_manager):
        """Test correlation calculation with insufficient data."""
        processor = EnvironmentalDataProcessor(weather_manager)
        location = Coordinate(45.0, -122.0)
        
        # Add minimal data (below threshold)
        processor.add_environmental_data([WeatherData(
            timestamp=datetime.now(),
            location=location,
            temperature=20.0
        )])
        
        correlations = await processor.calculate_environmental_correlations(location)
        
        assert len(correlations) == 0  # Insufficient data
    
    def test_temporal_data_alignment(self, weather_manager):
        """Test temporal alignment of environmental and sensor data."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        env_values = [20.0, 22.0, 24.0]
        env_timestamps = [
            datetime.now() - timedelta(hours=3),
            datetime.now() - timedelta(hours=2),
            datetime.now() - timedelta(hours=1)
        ]
        
        sensor_values = [5.0, 6.0, 7.0]
        sensor_timestamps = [
            datetime.now() - timedelta(hours=3, minutes=15),
            datetime.now() - timedelta(hours=2, minutes=10),
            datetime.now() - timedelta(hours=1, minutes=5)
        ]
        
        aligned_env, aligned_sensor = processor._align_temporal_data(
            env_values, env_timestamps, sensor_values, sensor_timestamps
        )
        
        assert len(aligned_env) == len(aligned_sensor)
        assert len(aligned_env) > 0
    
    def test_cross_correlation_calculation(self, weather_manager):
        """Test cross-correlation calculation."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        x = [1, 2, 3, 4, 5]
        y = [2, 3, 4, 5, 6]  # y is x shifted by +1
        
        correlation, lag = processor._calculate_cross_correlation(x, y)
        
        assert abs(correlation) > 0.8  # Strong correlation
        assert isinstance(lag, int)
    
    def test_correlation_confidence_interval(self, weather_manager):
        """Test correlation confidence interval calculation."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        correlation = 0.8
        sample_size = 50
        
        lower, upper = processor._calculate_correlation_confidence_interval(
            correlation, sample_size
        )
        
        assert lower < correlation < upper
        assert 0 <= lower <= 1
        assert 0 <= upper <= 1
    
    def test_distance_calculation(self, weather_manager):
        """Test geographic distance calculation."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        coord1 = Coordinate(45.0, -122.0)
        coord2 = Coordinate(45.1, -122.1)
        
        distance = processor._calculate_distance(coord1, coord2)
        
        assert distance > 0
        assert distance < 20  # Should be reasonable distance in km
    
    def test_heat_index_calculation(self, weather_manager):
        """Test heat index calculation."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        # Test normal temperature (below threshold)
        heat_index = processor._calculate_heat_index(25.0, 70.0)
        assert heat_index == 25.0  # Should return original temperature
        
        # Test high temperature
        heat_index = processor._calculate_heat_index(35.0, 80.0)
        assert heat_index > 35.0  # Should be higher than original temperature
    
    def test_rainfall_intensity_classification(self, weather_manager):
        """Test rainfall intensity classification."""
        processor = EnvironmentalDataProcessor(weather_manager)
        
        assert processor._classify_rainfall_intensity(0.0) == 0  # No rain
        assert processor._classify_rainfall_intensity(1.0) == 1  # Light rain
        assert processor._classify_rainfall_intensity(5.0) == 2  # Moderate rain
        assert processor._classify_rainfall_intensity(25.0) == 3  # Heavy rain
        assert processor._classify_rainfall_intensity(75.0) == 4  # Very heavy rain


class TestDataSynchronization:
    """Test cases for data synchronization service."""
    
    @pytest.fixture
    def sync_config(self):
        """Sample synchronization configuration."""
        return SynchronizationConfig(
            target_frequency=ResamplingFrequency.HOUR,
            synchronization_method=SynchronizationMethod.LINEAR_INTERPOLATION,
            max_gap_duration=timedelta(hours=2),
            min_data_points=2
        )
    
    @pytest.fixture
    def sample_data_stream(self):
        """Sample data stream for testing."""
        return DataStream(
            stream_id="weather_station_1",
            data_type="weather",
            location=Coordinate(45.0, -122.0),
            sampling_rate=timedelta(minutes=30),
            last_update=datetime.now()
        )
    
    def test_synchronizer_initialization(self, sync_config):
        """Test data synchronizer initialization."""
        synchronizer = DataSynchronizer(sync_config)
        
        assert synchronizer.config == sync_config
        assert len(synchronizer.data_streams) == 0
        assert synchronizer.sync_statistics['total_synchronizations'] == 0
    
    def test_register_data_stream(self, sync_config, sample_data_stream):
        """Test data stream registration."""
        synchronizer = DataSynchronizer(sync_config)
        
        synchronizer.register_data_stream(sample_data_stream)
        
        assert len(synchronizer.data_streams) == 1
        assert "weather_station_1" in synchronizer.data_streams
    
    def test_unregister_data_stream(self, sync_config, sample_data_stream):
        """Test data stream unregistration."""
        synchronizer = DataSynchronizer(sync_config)
        synchronizer.register_data_stream(sample_data_stream)
        
        synchronizer.unregister_data_stream("weather_station_1")
        
        assert len(synchronizer.data_streams) == 0
    
    def test_add_weather_data(self, sync_config, sample_data_stream):
        """Test adding weather data to stream."""
        synchronizer = DataSynchronizer(sync_config)
        synchronizer.register_data_stream(sample_data_stream)
        
        weather_data = WeatherData(
            timestamp=datetime.now(),
            location=Coordinate(45.0, -122.0),
            temperature=20.0
        )
        
        synchronizer.add_weather_data("weather_station_1", weather_data)
        
        stream = synchronizer.data_streams["weather_station_1"]
        assert len(stream.data_buffer) == 1
        assert stream.data_buffer[0] == weather_data
    
    def test_add_sensor_data(self, sync_config, sample_data_stream):
        """Test adding sensor data to stream."""
        synchronizer = DataSynchronizer(sync_config)
        sample_data_stream.data_type = "sensor"
        synchronizer.register_data_stream(sample_data_stream)
        
        sensor_reading = SensorReading(
            sensor_id="SENSOR_001",
            timestamp=datetime.now(),
            location=Coordinate(45.0, -122.0),
            measurement_type="displacement",
            value=5.2,
            unit="mm",
            quality_score=0.95
        )
        
        synchronizer.add_sensor_data("weather_station_1", sensor_reading)
        
        stream = synchronizer.data_streams["weather_station_1"]
        assert len(stream.data_buffer) == 1
        assert stream.data_buffer[0] == sensor_reading
    
    def test_filter_streams_by_location(self, sync_config):
        """Test filtering streams by location proximity."""
        synchronizer = DataSynchronizer(sync_config)
        
        # Add streams at different locations
        stream1 = DataStream("stream1", "weather", Coordinate(45.0, -122.0), timedelta(hours=1), datetime.now())
        stream2 = DataStream("stream2", "weather", Coordinate(45.5, -122.5), timedelta(hours=1), datetime.now())  # Far away
        stream3 = DataStream("stream3", "weather", Coordinate(45.001, -122.001), timedelta(hours=1), datetime.now())  # Close
        
        synchronizer.register_data_stream(stream1)
        synchronizer.register_data_stream(stream2)
        synchronizer.register_data_stream(stream3)
        
        target_location = Coordinate(45.0, -122.0)
        relevant_streams = synchronizer._filter_streams_by_location(
            target_location, ["stream1", "stream2", "stream3"]
        )
        
        assert "stream1" in relevant_streams
        assert "stream3" in relevant_streams
        assert "stream2" not in relevant_streams  # Too far away
    
    def test_create_time_grid(self, sync_config):
        """Test time grid creation."""
        synchronizer = DataSynchronizer(sync_config)
        
        start_time = datetime(2023, 1, 1, 0, 0, 0)
        end_time = datetime(2023, 1, 1, 3, 0, 0)
        
        time_grid = synchronizer._create_time_grid(start_time, end_time)
        
        assert len(time_grid) == 4  # 0, 1, 2, 3 hours
        assert time_grid[0] == start_time
        assert time_grid[-1] == end_time
        assert time_grid[1] == start_time + timedelta(hours=1)
    
    def test_find_closest_points(self, sync_config):
        """Test finding closest data points."""
        synchronizer = DataSynchronizer(sync_config)
        
        target_time = datetime(2023, 1, 1, 12, 30, 0)
        
        data_points = [
            WeatherData(datetime(2023, 1, 1, 12, 0, 0), Coordinate(45.0, -122.0), temperature=20.0),
            WeatherData(datetime(2023, 1, 1, 13, 0, 0), Coordinate(45.0, -122.0), temperature=22.0),
            WeatherData(datetime(2023, 1, 1, 11, 0, 0), Coordinate(45.0, -122.0), temperature=18.0)
        ]
        
        before_point, after_point = synchronizer._find_closest_points(data_points, target_time)
        
        assert before_point.timestamp == datetime(2023, 1, 1, 12, 0, 0)
        assert after_point.timestamp == datetime(2023, 1, 1, 13, 0, 0)
    
    def test_linear_interpolate_weather(self, sync_config):
        """Test linear interpolation of weather data."""
        synchronizer = DataSynchronizer(sync_config)
        
        before = WeatherData(
            datetime(2023, 1, 1, 12, 0, 0),
            Coordinate(45.0, -122.0),
            temperature=20.0,
            humidity=60.0
        )
        
        after = WeatherData(
            datetime(2023, 1, 1, 14, 0, 0),
            Coordinate(45.0, -122.0),
            temperature=24.0,
            humidity=80.0
        )
        
        target_time = datetime(2023, 1, 1, 13, 0, 0)  # Midpoint
        location = Coordinate(45.0, -122.0)
        
        interpolated = synchronizer._linear_interpolate_weather(before, after, target_time, location)
        
        assert interpolated.temperature == 22.0  # Midpoint between 20 and 24
        assert interpolated.humidity == 70.0  # Midpoint between 60 and 80
        assert interpolated.timestamp == target_time
    
    def test_linear_interpolate_sensor(self, sync_config):
        """Test linear interpolation of sensor data."""
        synchronizer = DataSynchronizer(sync_config)
        
        before = SensorReading(
            "SENSOR_001",
            datetime(2023, 1, 1, 12, 0, 0),
            Coordinate(45.0, -122.0),
            "displacement",
            5.0,
            "mm",
            0.95
        )
        
        after = SensorReading(
            "SENSOR_001",
            datetime(2023, 1, 1, 14, 0, 0),
            Coordinate(45.0, -122.0),
            "displacement",
            9.0,
            "mm",
            0.90
        )
        
        target_time = datetime(2023, 1, 1, 13, 0, 0)  # Midpoint
        
        interpolated = synchronizer._linear_interpolate_sensor(before, after, target_time)
        
        assert interpolated.value == 7.0  # Midpoint between 5 and 9
        assert interpolated.timestamp == target_time
        assert interpolated.quality_score < min(before.quality_score, after.quality_score)  # Reduced quality
    
    @pytest.mark.asyncio
    async def test_synchronize_data_empty_streams(self, sync_config):
        """Test synchronization with empty data streams."""
        synchronizer = DataSynchronizer(sync_config)
        
        location = Coordinate(45.0, -122.0)
        time_range = (datetime.now() - timedelta(hours=2), datetime.now())
        
        result = await synchronizer.synchronize_data(location, time_range)
        
        assert isinstance(result, SynchronizationResult)
        assert result.total_points == 0
        assert len(result.synchronized_data) == 0
        assert len(result.missing_data_gaps) == 1  # Entire range is a gap
    
    def test_calculate_point_quality(self, sync_config):
        """Test quality calculation for synchronized points."""
        synchronizer = DataSynchronizer(sync_config)
        
        # Add some streams for completeness calculation
        stream1 = DataStream("stream1", "weather", Coordinate(45.0, -122.0), timedelta(hours=1), datetime.now())
        stream2 = DataStream("stream2", "sensor", Coordinate(45.0, -122.0), timedelta(hours=1), datetime.now())
        synchronizer.register_data_stream(stream1)
        synchronizer.register_data_stream(stream2)
        
        sync_point = SynchronizedDataPoint(
            timestamp=datetime.now(),
            location=Coordinate(45.0, -122.0),
            weather_data=WeatherData(datetime.now(), Coordinate(45.0, -122.0), temperature=20.0),
            sensor_readings={"displacement": SensorReading("S1", datetime.now(), Coordinate(45.0, -122.0), "displacement", 5.0, "mm", 0.95)},
            interpolation_flags={"weather": False, "sensor": True}
        )
        
        quality_metrics = synchronizer._calculate_point_quality(sync_point)
        
        assert 'completeness' in quality_metrics
        assert 'interpolation_ratio' in quality_metrics
        assert 'overall' in quality_metrics
        assert 0 <= quality_metrics['overall'] <= 1
    
    def test_cleanup_old_data(self, sync_config, sample_data_stream):
        """Test cleanup of old data from stream buffers."""
        synchronizer = DataSynchronizer(sync_config)
        synchronizer.register_data_stream(sample_data_stream)
        
        # Add old and new data
        old_weather = WeatherData(
            datetime.now() - timedelta(days=10),
            Coordinate(45.0, -122.0),
            temperature=20.0
        )
        new_weather = WeatherData(
            datetime.now() - timedelta(hours=1),
            Coordinate(45.0, -122.0),
            temperature=22.0
        )
        
        synchronizer.add_weather_data("weather_station_1", old_weather)
        synchronizer.add_weather_data("weather_station_1", new_weather)
        
        assert len(synchronizer.data_streams["weather_station_1"].data_buffer) == 2
        
        # Cleanup old data (older than 7 days)
        synchronizer.cleanup_old_data(timedelta(days=7))
        
        # Only new data should remain
        assert len(synchronizer.data_streams["weather_station_1"].data_buffer) == 1
        remaining_data = synchronizer.data_streams["weather_station_1"].data_buffer[0]
        assert remaining_data.temperature == 22.0
    
    def test_synchronization_statistics(self, sync_config):
        """Test synchronization statistics tracking."""
        synchronizer = DataSynchronizer(sync_config)
        
        # Simulate some synchronizations
        synchronizer._update_sync_statistics(1.5, True)
        synchronizer._update_sync_statistics(2.0, True)
        synchronizer._update_sync_statistics(3.0, False)
        
        stats = synchronizer.get_synchronization_statistics()
        
        assert stats['total_synchronizations'] == 3
        assert stats['successful_synchronizations'] == 2
        assert stats['success_rate'] == 2/3
        assert stats['average_processing_time'] == (1.5 + 2.0 + 3.0) / 3
        assert stats['last_sync_duration'] == 3.0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])