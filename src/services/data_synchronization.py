"""
Data synchronization and temporal alignment service.
Handles synchronization of multi-source data streams with different sampling rates and timestamps.
"""
import asyncio
import pandas as pd
import numpy as np
from typing import Dict, List, Optional, Tuple, Any, Union, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import logging
from collections import defaultdict, deque
import threading
from concurrent.futures import ThreadPoolExecutor

from ..models.core import WeatherData, SensorReading, Coordinate


class SynchronizationMethod(Enum):
    """Methods for data synchronization."""
    NEAREST_NEIGHBOR = "nearest_neighbor"
    LINEAR_INTERPOLATION = "linear_interpolation"
    FORWARD_FILL = "forward_fill"
    BACKWARD_FILL = "backward_fill"
    MEAN_AGGREGATION = "mean_aggregation"
    MEDIAN_AGGREGATION = "median_aggregation"


class ResamplingFrequency(Enum):
    """Resampling frequencies for temporal alignment."""
    MINUTE = "1T"
    FIVE_MINUTES = "5T"
    FIFTEEN_MINUTES = "15T"
    THIRTY_MINUTES = "30T"
    HOUR = "1H"
    SIX_HOURS = "6H"
    DAY = "1D"


@dataclass
class DataStream:
    """Represents a data stream with metadata."""
    stream_id: str
    data_type: str  # 'weather', 'sensor', 'imagery'
    location: Coordinate
    sampling_rate: timedelta
    last_update: datetime
    data_buffer: deque = field(default_factory=lambda: deque(maxlen=1000))
    quality_score: float = 1.0
    is_active: bool = True


@dataclass
class SynchronizationConfig:
    """Configuration for data synchronization."""
    target_frequency: ResamplingFrequency = ResamplingFrequency.HOUR
    synchronization_method: SynchronizationMethod = SynchronizationMethod.LINEAR_INTERPOLATION
    max_gap_duration: timedelta = timedelta(hours=6)
    min_data_points: int = 3
    quality_threshold: float = 0.5
    location_tolerance_km: float = 1.0
    time_tolerance: timedelta = timedelta(minutes=30)


@dataclass
class SynchronizedDataPoint:
    """A synchronized data point from multiple sources."""
    timestamp: datetime
    location: Coordinate
    weather_data: Optional[WeatherData] = None
    sensor_readings: Dict[str, SensorReading] = field(default_factory=dict)
    quality_metrics: Dict[str, float] = field(default_factory=dict)
    interpolation_flags: Dict[str, bool] = field(default_factory=dict)


@dataclass
class SynchronizationResult:
    """Result of data synchronization operation."""
    synchronized_data: List[SynchronizedDataPoint]
    time_range: Tuple[datetime, datetime]
    total_points: int
    interpolated_points: int
    missing_data_gaps: List[Tuple[datetime, datetime]]
    quality_summary: Dict[str, float]
    processing_time: float


class DataSynchronizer:
    """Service for synchronizing and temporally aligning multi-source data."""
    
    def __init__(self, 
                 config: Optional[SynchronizationConfig] = None,
                 logger: Optional[logging.Logger] = None):
        self.config = config or SynchronizationConfig()
        self.logger = logger or logging.getLogger(__name__)
        
        # Data streams registry
        self.data_streams: Dict[str, DataStream] = {}
        self.stream_lock = threading.RLock()
        
        # Synchronization state
        self.last_sync_time = datetime.now()
        self.sync_statistics = {
            'total_synchronizations': 0,
            'successful_synchronizations': 0,
            'average_processing_time': 0.0,
            'last_sync_duration': 0.0
        }
        
        # Thread pool for parallel processing
        self.executor = ThreadPoolExecutor(max_workers=4)
    
    def register_data_stream(self, stream: DataStream) -> None:
        """Register a new data stream for synchronization."""
        with self.stream_lock:
            self.data_streams[stream.stream_id] = stream
            self.logger.info(f"Registered data stream: {stream.stream_id} ({stream.data_type})")
    
    def unregister_data_stream(self, stream_id: str) -> None:
        """Unregister a data stream."""
        with self.stream_lock:
            if stream_id in self.data_streams:
                del self.data_streams[stream_id]
                self.logger.info(f"Unregistered data stream: {stream_id}")
    
    def add_weather_data(self, stream_id: str, weather_data: WeatherData) -> None:
        """Add weather data to a stream."""
        with self.stream_lock:
            if stream_id in self.data_streams:
                stream = self.data_streams[stream_id]
                stream.data_buffer.append(weather_data)
                stream.last_update = datetime.now()
                self.logger.debug(f"Added weather data to stream {stream_id}")
    
    def add_sensor_data(self, stream_id: str, sensor_reading: SensorReading) -> None:
        """Add sensor data to a stream."""
        with self.stream_lock:
            if stream_id in self.data_streams:
                stream = self.data_streams[stream_id]
                stream.data_buffer.append(sensor_reading)
                stream.last_update = datetime.now()
                self.logger.debug(f"Added sensor data to stream {stream_id}")
    
    async def synchronize_data(
        self, 
        location: Coordinate,
        time_range: Tuple[datetime, datetime],
        stream_ids: Optional[List[str]] = None
    ) -> SynchronizationResult:
        """Synchronize data from multiple streams for a location and time range."""
        start_time = datetime.now()
        
        try:
            start_timestamp, end_timestamp = time_range
            self.logger.info(f"Starting data synchronization for {location} from {start_timestamp} to {end_timestamp}")
            
            # Select streams to synchronize
            if stream_ids is None:
                stream_ids = list(self.data_streams.keys())
            
            # Filter streams by location proximity
            relevant_streams = self._filter_streams_by_location(location, stream_ids)
            
            if not relevant_streams:
                self.logger.warning("No relevant data streams found for synchronization")
                return self._create_empty_result(time_range, start_time)
            
            # Extract data from streams
            stream_data = await self._extract_stream_data(relevant_streams, time_range)
            
            # Create common time grid
            time_grid = self._create_time_grid(start_timestamp, end_timestamp)
            
            # Synchronize data to common grid
            synchronized_points = await self._synchronize_to_grid(stream_data, time_grid, location)
            
            # Calculate quality metrics
            quality_summary = self._calculate_quality_summary(synchronized_points, stream_data)
            
            # Identify missing data gaps
            missing_gaps = self._identify_missing_gaps(synchronized_points, time_grid)
            
            processing_time = (datetime.now() - start_time).total_seconds()
            
            # Update statistics
            self._update_sync_statistics(processing_time, True)
            
            result = SynchronizationResult(
                synchronized_data=synchronized_points,
                time_range=time_range,
                total_points=len(synchronized_points),
                interpolated_points=sum(1 for p in synchronized_points if any(p.interpolation_flags.values())),
                missing_data_gaps=missing_gaps,
                quality_summary=quality_summary,
                processing_time=processing_time
            )
            
            self.logger.info(f"Synchronization completed: {len(synchronized_points)} points in {processing_time:.2f}s")
            return result
            
        except Exception as e:
            processing_time = (datetime.now() - start_time).total_seconds()
            self._update_sync_statistics(processing_time, False)
            self.logger.error(f"Data synchronization failed: {str(e)}")
            return self._create_empty_result(time_range, start_time)
    
    def _filter_streams_by_location(self, location: Coordinate, stream_ids: List[str]) -> List[str]:
        """Filter streams by location proximity."""
        relevant_streams = []
        
        with self.stream_lock:
            for stream_id in stream_ids:
                if stream_id not in self.data_streams:
                    continue
                
                stream = self.data_streams[stream_id]
                if not stream.is_active:
                    continue
                
                distance = self._calculate_distance(location, stream.location)
                if distance <= self.config.location_tolerance_km:
                    relevant_streams.append(stream_id)
        
        return relevant_streams
    
    async def _extract_stream_data(
        self, 
        stream_ids: List[str], 
        time_range: Tuple[datetime, datetime]
    ) -> Dict[str, List[Union[WeatherData, SensorReading]]]:
        """Extract data from streams within time range."""
        start_time, end_time = time_range
        stream_data = {}
        
        with self.stream_lock:
            for stream_id in stream_ids:
                if stream_id not in self.data_streams:
                    continue
                
                stream = self.data_streams[stream_id]
                filtered_data = []
                
                for data_point in stream.data_buffer:
                    timestamp = data_point.timestamp
                    if start_time <= timestamp <= end_time:
                        filtered_data.append(data_point)
                
                if filtered_data:
                    stream_data[stream_id] = filtered_data
        
        return stream_data
    
    def _create_time_grid(self, start_time: datetime, end_time: datetime) -> List[datetime]:
        """Create a regular time grid for synchronization."""
        frequency_map = {
            ResamplingFrequency.MINUTE: timedelta(minutes=1),
            ResamplingFrequency.FIVE_MINUTES: timedelta(minutes=5),
            ResamplingFrequency.FIFTEEN_MINUTES: timedelta(minutes=15),
            ResamplingFrequency.THIRTY_MINUTES: timedelta(minutes=30),
            ResamplingFrequency.HOUR: timedelta(hours=1),
            ResamplingFrequency.SIX_HOURS: timedelta(hours=6),
            ResamplingFrequency.DAY: timedelta(days=1)
        }
        
        interval = frequency_map[self.config.target_frequency]
        time_grid = []
        
        current_time = start_time
        while current_time <= end_time:
            time_grid.append(current_time)
            current_time += interval
        
        return time_grid
    
    async def _synchronize_to_grid(
        self, 
        stream_data: Dict[str, List[Union[WeatherData, SensorReading]]], 
        time_grid: List[datetime],
        location: Coordinate
    ) -> List[SynchronizedDataPoint]:
        """Synchronize all stream data to the common time grid."""
        synchronized_points = []
        
        for target_time in time_grid:
            sync_point = SynchronizedDataPoint(
                timestamp=target_time,
                location=location
            )
            
            # Process each stream
            for stream_id, data_points in stream_data.items():
                await self._synchronize_stream_to_point(sync_point, stream_id, data_points, target_time)
            
            # Calculate quality metrics for this point
            sync_point.quality_metrics = self._calculate_point_quality(sync_point)
            
            synchronized_points.append(sync_point)
        
        return synchronized_points
    
    async def _synchronize_stream_to_point(
        self, 
        sync_point: SynchronizedDataPoint,
        stream_id: str,
        data_points: List[Union[WeatherData, SensorReading]],
        target_time: datetime
    ) -> None:
        """Synchronize a single stream to a target time point."""
        if not data_points:
            return
        
        # Find closest data points
        closest_before, closest_after = self._find_closest_points(data_points, target_time)
        
        if isinstance(data_points[0], WeatherData):
            weather_data = await self._interpolate_weather_data(
                closest_before, closest_after, target_time, sync_point.location
            )
            if weather_data:
                sync_point.weather_data = weather_data
                sync_point.interpolation_flags[f'weather_{stream_id}'] = (
                    closest_before != closest_after and 
                    self.config.synchronization_method in [
                        SynchronizationMethod.LINEAR_INTERPOLATION,
                        SynchronizationMethod.MEAN_AGGREGATION,
                        SynchronizationMethod.MEDIAN_AGGREGATION
                    ]
                )
        
        elif isinstance(data_points[0], SensorReading):
            sensor_reading = await self._interpolate_sensor_data(
                closest_before, closest_after, target_time, sync_point.location
            )
            if sensor_reading:
                sync_point.sensor_readings[f'{sensor_reading.measurement_type}_{stream_id}'] = sensor_reading
                sync_point.interpolation_flags[f'sensor_{stream_id}'] = (
                    closest_before != closest_after and 
                    self.config.synchronization_method in [
                        SynchronizationMethod.LINEAR_INTERPOLATION,
                        SynchronizationMethod.MEAN_AGGREGATION,
                        SynchronizationMethod.MEDIAN_AGGREGATION
                    ]
                )
    
    def _find_closest_points(
        self, 
        data_points: List[Union[WeatherData, SensorReading]], 
        target_time: datetime
    ) -> Tuple[Optional[Union[WeatherData, SensorReading]], Optional[Union[WeatherData, SensorReading]]]:
        """Find the closest data points before and after target time."""
        before_point = None
        after_point = None
        
        for point in data_points:
            if point.timestamp <= target_time:
                if before_point is None or point.timestamp > before_point.timestamp:
                    before_point = point
            elif point.timestamp > target_time:
                if after_point is None or point.timestamp < after_point.timestamp:
                    after_point = point
        
        return before_point, after_point
    
    async def _interpolate_weather_data(
        self,
        before_point: Optional[WeatherData],
        after_point: Optional[WeatherData],
        target_time: datetime,
        location: Coordinate
    ) -> Optional[WeatherData]:
        """Interpolate weather data to target time."""
        if before_point is None and after_point is None:
            return None
        
        # Use single point if only one is available
        if before_point is None:
            return self._apply_single_point_method(after_point, target_time, location)
        if after_point is None:
            return self._apply_single_point_method(before_point, target_time, location)
        
        # Check if gap is too large
        gap_duration = after_point.timestamp - before_point.timestamp
        if gap_duration > self.config.max_gap_duration:
            return self._apply_single_point_method(before_point, target_time, location)
        
        # Apply interpolation method
        if self.config.synchronization_method == SynchronizationMethod.NEAREST_NEIGHBOR:
            time_to_before = abs((target_time - before_point.timestamp).total_seconds())
            time_to_after = abs((after_point.timestamp - target_time).total_seconds())
            return before_point if time_to_before <= time_to_after else after_point
        
        elif self.config.synchronization_method == SynchronizationMethod.LINEAR_INTERPOLATION:
            return self._linear_interpolate_weather(before_point, after_point, target_time, location)
        
        elif self.config.synchronization_method == SynchronizationMethod.FORWARD_FILL:
            return self._apply_single_point_method(before_point, target_time, location)
        
        elif self.config.synchronization_method == SynchronizationMethod.BACKWARD_FILL:
            return self._apply_single_point_method(after_point, target_time, location)
        
        elif self.config.synchronization_method in [SynchronizationMethod.MEAN_AGGREGATION, SynchronizationMethod.MEDIAN_AGGREGATION]:
            return self._aggregate_weather_data([before_point, after_point], target_time, location)
        
        return before_point  # Default fallback
    
    async def _interpolate_sensor_data(
        self,
        before_point: Optional[SensorReading],
        after_point: Optional[SensorReading],
        target_time: datetime,
        location: Coordinate
    ) -> Optional[SensorReading]:
        """Interpolate sensor data to target time."""
        if before_point is None and after_point is None:
            return None
        
        # Use single point if only one is available
        if before_point is None:
            return self._apply_single_sensor_method(after_point, target_time)
        if after_point is None:
            return self._apply_single_sensor_method(before_point, target_time)
        
        # Check if gap is too large
        gap_duration = after_point.timestamp - before_point.timestamp
        if gap_duration > self.config.max_gap_duration:
            return self._apply_single_sensor_method(before_point, target_time)
        
        # Apply interpolation method
        if self.config.synchronization_method == SynchronizationMethod.NEAREST_NEIGHBOR:
            time_to_before = abs((target_time - before_point.timestamp).total_seconds())
            time_to_after = abs((after_point.timestamp - target_time).total_seconds())
            return before_point if time_to_before <= time_to_after else after_point
        
        elif self.config.synchronization_method == SynchronizationMethod.LINEAR_INTERPOLATION:
            return self._linear_interpolate_sensor(before_point, after_point, target_time)
        
        elif self.config.synchronization_method == SynchronizationMethod.FORWARD_FILL:
            return self._apply_single_sensor_method(before_point, target_time)
        
        elif self.config.synchronization_method == SynchronizationMethod.BACKWARD_FILL:
            return self._apply_single_sensor_method(after_point, target_time)
        
        elif self.config.synchronization_method in [SynchronizationMethod.MEAN_AGGREGATION, SynchronizationMethod.MEDIAN_AGGREGATION]:
            return self._aggregate_sensor_data([before_point, after_point], target_time)
        
        return before_point  # Default fallback
    
    def _linear_interpolate_weather(
        self, 
        before: WeatherData, 
        after: WeatherData, 
        target_time: datetime,
        location: Coordinate
    ) -> WeatherData:
        """Perform linear interpolation for weather data."""
        total_duration = (after.timestamp - before.timestamp).total_seconds()
        target_duration = (target_time - before.timestamp).total_seconds()
        weight = target_duration / total_duration if total_duration > 0 else 0
        
        def interpolate_value(val_before, val_after):
            if val_before is None or val_after is None:
                return val_before or val_after
            return val_before + weight * (val_after - val_before)
        
        return WeatherData(
            timestamp=target_time,
            location=location,
            rainfall=interpolate_value(before.rainfall, after.rainfall),
            temperature=interpolate_value(before.temperature, after.temperature),
            vibration=interpolate_value(before.vibration, after.vibration),
            wind_speed=interpolate_value(before.wind_speed, after.wind_speed),
            humidity=interpolate_value(before.humidity, after.humidity)
        )
    
    def _linear_interpolate_sensor(
        self, 
        before: SensorReading, 
        after: SensorReading, 
        target_time: datetime
    ) -> SensorReading:
        """Perform linear interpolation for sensor data."""
        total_duration = (after.timestamp - before.timestamp).total_seconds()
        target_duration = (target_time - before.timestamp).total_seconds()
        weight = target_duration / total_duration if total_duration > 0 else 0
        
        interpolated_value = before.value + weight * (after.value - before.value)
        interpolated_quality = min(before.quality_score, after.quality_score) * 0.9  # Reduce quality for interpolated data
        
        return SensorReading(
            sensor_id=before.sensor_id,
            timestamp=target_time,
            location=before.location,
            measurement_type=before.measurement_type,
            value=interpolated_value,
            unit=before.unit,
            quality_score=interpolated_quality
        )
    
    def _apply_single_point_method(self, point: WeatherData, target_time: datetime, location: Coordinate) -> WeatherData:
        """Apply single point method for weather data."""
        return WeatherData(
            timestamp=target_time,
            location=location,
            rainfall=point.rainfall,
            temperature=point.temperature,
            vibration=point.vibration,
            wind_speed=point.wind_speed,
            humidity=point.humidity
        )
    
    def _apply_single_sensor_method(self, point: SensorReading, target_time: datetime) -> SensorReading:
        """Apply single point method for sensor data."""
        return SensorReading(
            sensor_id=point.sensor_id,
            timestamp=target_time,
            location=point.location,
            measurement_type=point.measurement_type,
            value=point.value,
            unit=point.unit,
            quality_score=point.quality_score * 0.95  # Slight quality reduction for time shift
        )
    
    def _aggregate_weather_data(
        self, 
        points: List[WeatherData], 
        target_time: datetime, 
        location: Coordinate
    ) -> WeatherData:
        """Aggregate multiple weather data points."""
        def aggregate_values(values, method):
            valid_values = [v for v in values if v is not None]
            if not valid_values:
                return None
            if method == SynchronizationMethod.MEAN_AGGREGATION:
                return sum(valid_values) / len(valid_values)
            else:  # MEDIAN_AGGREGATION
                return np.median(valid_values)
        
        rainfall_values = [p.rainfall for p in points]
        temperature_values = [p.temperature for p in points]
        vibration_values = [p.vibration for p in points]
        wind_speed_values = [p.wind_speed for p in points]
        humidity_values = [p.humidity for p in points]
        
        return WeatherData(
            timestamp=target_time,
            location=location,
            rainfall=aggregate_values(rainfall_values, self.config.synchronization_method),
            temperature=aggregate_values(temperature_values, self.config.synchronization_method),
            vibration=aggregate_values(vibration_values, self.config.synchronization_method),
            wind_speed=aggregate_values(wind_speed_values, self.config.synchronization_method),
            humidity=aggregate_values(humidity_values, self.config.synchronization_method)
        )
    
    def _aggregate_sensor_data(self, points: List[SensorReading], target_time: datetime) -> SensorReading:
        """Aggregate multiple sensor data points."""
        if not points:
            return None
        
        values = [p.value for p in points]
        quality_scores = [p.quality_score for p in points]
        
        if self.config.synchronization_method == SynchronizationMethod.MEAN_AGGREGATION:
            aggregated_value = sum(values) / len(values)
        else:  # MEDIAN_AGGREGATION
            aggregated_value = np.median(values)
        
        aggregated_quality = sum(quality_scores) / len(quality_scores)
        
        return SensorReading(
            sensor_id=points[0].sensor_id,
            timestamp=target_time,
            location=points[0].location,
            measurement_type=points[0].measurement_type,
            value=aggregated_value,
            unit=points[0].unit,
            quality_score=aggregated_quality
        )
    
    def _calculate_point_quality(self, sync_point: SynchronizedDataPoint) -> Dict[str, float]:
        """Calculate quality metrics for a synchronized point."""
        quality_metrics = {}
        
        # Data completeness
        total_expected_sources = len(self.data_streams)
        actual_sources = 0
        if sync_point.weather_data:
            actual_sources += 1
        actual_sources += len(sync_point.sensor_readings)
        
        quality_metrics['completeness'] = actual_sources / max(1, total_expected_sources)
        
        # Interpolation penalty
        interpolated_count = sum(1 for flag in sync_point.interpolation_flags.values() if flag)
        total_flags = len(sync_point.interpolation_flags)
        quality_metrics['interpolation_ratio'] = interpolated_count / max(1, total_flags)
        
        # Overall quality
        quality_metrics['overall'] = (
            quality_metrics['completeness'] * 0.7 + 
            (1 - quality_metrics['interpolation_ratio']) * 0.3
        )
        
        return quality_metrics
    
    def _calculate_quality_summary(
        self, 
        synchronized_points: List[SynchronizedDataPoint],
        stream_data: Dict[str, List[Union[WeatherData, SensorReading]]]
    ) -> Dict[str, float]:
        """Calculate overall quality summary for synchronization result."""
        if not synchronized_points:
            return {'overall': 0.0, 'completeness': 0.0, 'interpolation_ratio': 1.0}
        
        completeness_scores = []
        interpolation_ratios = []
        
        for point in synchronized_points:
            if point.quality_metrics:
                completeness_scores.append(point.quality_metrics.get('completeness', 0.0))
                interpolation_ratios.append(point.quality_metrics.get('interpolation_ratio', 1.0))
        
        avg_completeness = sum(completeness_scores) / len(completeness_scores) if completeness_scores else 0.0
        avg_interpolation = sum(interpolation_ratios) / len(interpolation_ratios) if interpolation_ratios else 1.0
        
        return {
            'overall': avg_completeness * 0.7 + (1 - avg_interpolation) * 0.3,
            'completeness': avg_completeness,
            'interpolation_ratio': avg_interpolation,
            'data_coverage': len([p for p in synchronized_points if p.weather_data or p.sensor_readings]) / len(synchronized_points)
        }
    
    def _identify_missing_gaps(
        self, 
        synchronized_points: List[SynchronizedDataPoint],
        time_grid: List[datetime]
    ) -> List[Tuple[datetime, datetime]]:
        """Identify gaps in synchronized data."""
        gaps = []
        gap_start = None
        
        for i, point in enumerate(synchronized_points):
            has_data = point.weather_data is not None or len(point.sensor_readings) > 0
            
            if not has_data:
                if gap_start is None:
                    gap_start = point.timestamp
            else:
                if gap_start is not None:
                    gaps.append((gap_start, point.timestamp))
                    gap_start = None
        
        # Handle gap at the end
        if gap_start is not None and synchronized_points:
            gaps.append((gap_start, synchronized_points[-1].timestamp))
        
        return gaps
    
    def _calculate_distance(self, coord1: Coordinate, coord2: Coordinate) -> float:
        """Calculate distance between coordinates in kilometers."""
        # Haversine formula
        R = 6371  # Earth's radius in kilometers
        
        lat1, lon1 = np.radians(coord1.latitude), np.radians(coord1.longitude)
        lat2, lon2 = np.radians(coord2.latitude), np.radians(coord2.longitude)
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        
        a = np.sin(dlat/2)**2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon/2)**2
        c = 2 * np.arcsin(np.sqrt(a))
        
        return R * c
    
    def _create_empty_result(self, time_range: Tuple[datetime, datetime], start_time: datetime) -> SynchronizationResult:
        """Create empty synchronization result for error cases."""
        processing_time = (datetime.now() - start_time).total_seconds()
        
        return SynchronizationResult(
            synchronized_data=[],
            time_range=time_range,
            total_points=0,
            interpolated_points=0,
            missing_data_gaps=[time_range],
            quality_summary={'overall': 0.0, 'completeness': 0.0, 'interpolation_ratio': 1.0},
            processing_time=processing_time
        )
    
    def _update_sync_statistics(self, processing_time: float, success: bool) -> None:
        """Update synchronization statistics."""
        self.sync_statistics['total_synchronizations'] += 1
        if success:
            self.sync_statistics['successful_synchronizations'] += 1
        
        # Update average processing time
        total_syncs = self.sync_statistics['total_synchronizations']
        current_avg = self.sync_statistics['average_processing_time']
        self.sync_statistics['average_processing_time'] = (
            (current_avg * (total_syncs - 1) + processing_time) / total_syncs
        )
        
        self.sync_statistics['last_sync_duration'] = processing_time
        self.last_sync_time = datetime.now()
    
    def get_synchronization_statistics(self) -> Dict[str, Any]:
        """Get synchronization statistics."""
        stats = self.sync_statistics.copy()
        stats['success_rate'] = (
            stats['successful_synchronizations'] / max(1, stats['total_synchronizations'])
        )
        stats['active_streams'] = len([s for s in self.data_streams.values() if s.is_active])
        stats['total_streams'] = len(self.data_streams)
        stats['last_sync_time'] = self.last_sync_time
        
        return stats
    
    def cleanup_old_data(self, max_age: timedelta = timedelta(days=7)) -> None:
        """Clean up old data from stream buffers."""
        cutoff_time = datetime.now() - max_age
        cleaned_count = 0
        
        with self.stream_lock:
            for stream in self.data_streams.values():
                original_size = len(stream.data_buffer)
                
                # Filter out old data
                filtered_data = deque(
                    [data for data in stream.data_buffer if data.timestamp >= cutoff_time],
                    maxlen=stream.data_buffer.maxlen
                )
                
                stream.data_buffer = filtered_data
                cleaned_count += original_size - len(filtered_data)
        
        self.logger.info(f"Cleaned up {cleaned_count} old data points from stream buffers")
    
    def __del__(self):
        """Cleanup resources."""
        if hasattr(self, 'executor'):
            self.executor.shutdown(wait=False)