"""
Time-series data validation and storage mechanisms for sensor data.
"""
import logging
from abc import ABC, abstractmethod
from typing import List, Dict, Optional, Any, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from enum import Enum
import json
import asyncio
from concurrent.futures import ThreadPoolExecutor

from ..models.core import SensorReading, Coordinate


class StorageStatus(Enum):
    """Status of storage operations."""
    SUCCESS = "success"
    PARTIAL_SUCCESS = "partial_success"
    FAILURE = "failure"
    VALIDATION_ERROR = "validation_error"


@dataclass
class StorageResult:
    """Result of storage operation."""
    status: StorageStatus
    records_stored: int
    records_failed: int
    error_messages: List[str]
    storage_timestamp: datetime
    batch_id: Optional[str] = None


@dataclass
class TimeSeriesQuery:
    """Query parameters for time-series data retrieval."""
    sensor_ids: Optional[List[str]] = None
    measurement_types: Optional[List[str]] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    location_bounds: Optional[Tuple[Coordinate, Coordinate]] = None
    quality_threshold: float = 0.0
    limit: Optional[int] = None
    aggregation: Optional[str] = None  # 'mean', 'max', 'min', 'count'
    interval: Optional[str] = None     # '1m', '5m', '1h', '1d'


class TimeSeriesValidatorInterface(ABC):
    """Interface for time-series data validation."""
    
    @abstractmethod
    def validate_batch(self, readings: List[SensorReading]) -> Dict[str, Any]:
        """Validate a batch of sensor readings."""
        pass
    
    @abstractmethod
    def validate_temporal_consistency(self, readings: List[SensorReading]) -> Dict[str, Any]:
        """Validate temporal consistency of readings."""
        pass


class TimeSeriesStorageInterface(ABC):
    """Interface for time-series data storage."""
    
    @abstractmethod
    async def store_readings(self, readings: List[SensorReading]) -> StorageResult:
        """Store sensor readings in time-series database."""
        pass
    
    @abstractmethod
    async def query_readings(self, query: TimeSeriesQuery) -> List[SensorReading]:
        """Query sensor readings from time-series database."""
        pass
    
    @abstractmethod
    async def delete_readings(self, sensor_ids: List[str], start_time: datetime, end_time: datetime) -> bool:
        """Delete sensor readings within time range."""
        pass
    
    @abstractmethod
    async def get_storage_stats(self) -> Dict[str, Any]:
        """Get storage statistics."""
        pass


class TimeSeriesValidator(TimeSeriesValidatorInterface):
    """Validator for time-series sensor data."""
    
    def __init__(
        self,
        max_time_gap: timedelta = timedelta(hours=1),
        max_future_time: timedelta = timedelta(minutes=5),
        duplicate_tolerance: timedelta = timedelta(seconds=1),
        logger: Optional[logging.Logger] = None
    ):
        self.max_time_gap = max_time_gap
        self.max_future_time = max_future_time
        self.duplicate_tolerance = duplicate_tolerance
        self.logger = logger or logging.getLogger(__name__)
    
    def validate_batch(self, readings: List[SensorReading]) -> Dict[str, Any]:
        """Validate a batch of sensor readings."""
        validation_result = {
            'valid_readings': [],
            'invalid_readings': [],
            'warnings': [],
            'errors': [],
            'statistics': {}
        }
        
        try:
            if not readings:
                validation_result['errors'].append("No readings provided for validation")
                return validation_result
            
            current_time = datetime.now()
            
            for reading in readings:
                reading_errors = []
                reading_warnings = []
                
                # Validate timestamp
                if reading.timestamp > current_time + self.max_future_time:
                    reading_errors.append(f"Timestamp too far in future: {reading.timestamp}")
                
                # Validate sensor ID
                if not reading.sensor_id or len(reading.sensor_id.strip()) == 0:
                    reading_errors.append("Empty sensor ID")
                
                # Validate measurement type
                if not reading.measurement_type or len(reading.measurement_type.strip()) == 0:
                    reading_errors.append("Empty measurement type")
                
                # Validate quality score
                if not (0 <= reading.quality_score <= 1):
                    reading_errors.append(f"Invalid quality score: {reading.quality_score}")
                
                # Validate coordinate
                if not (-90 <= reading.location.latitude <= 90):
                    reading_errors.append(f"Invalid latitude: {reading.location.latitude}")
                
                if not (-180 <= reading.location.longitude <= 180):
                    reading_errors.append(f"Invalid longitude: {reading.location.longitude}")
                
                # Check for reasonable values based on measurement type
                value_warnings = self._validate_measurement_value(reading)
                reading_warnings.extend(value_warnings)
                
                # Categorize reading
                if reading_errors:
                    validation_result['invalid_readings'].append({
                        'reading': reading,
                        'errors': reading_errors
                    })
                    validation_result['errors'].extend(reading_errors)
                else:
                    validation_result['valid_readings'].append(reading)
                    if reading_warnings:
                        validation_result['warnings'].extend(reading_warnings)
            
            # Calculate statistics
            total_readings = len(readings)
            valid_count = len(validation_result['valid_readings'])
            invalid_count = len(validation_result['invalid_readings'])
            
            validation_result['statistics'] = {
                'total_readings': total_readings,
                'valid_readings': valid_count,
                'invalid_readings': invalid_count,
                'validation_rate': valid_count / total_readings if total_readings > 0 else 0.0,
                'average_quality': sum(r.quality_score for r in validation_result['valid_readings']) / valid_count if valid_count > 0 else 0.0
            }
            
        except Exception as e:
            self.logger.error(f"Error during batch validation: {str(e)}")
            validation_result['errors'].append(f"Validation error: {str(e)}")
        
        return validation_result
    
    def validate_temporal_consistency(self, readings: List[SensorReading]) -> Dict[str, Any]:
        """Validate temporal consistency of readings."""
        consistency_result = {
            'consistent': True,
            'issues': [],
            'statistics': {},
            'duplicates': [],
            'gaps': []
        }
        
        try:
            if len(readings) < 2:
                return consistency_result
            
            # Group by sensor ID
            sensor_groups = {}
            for reading in readings:
                if reading.sensor_id not in sensor_groups:
                    sensor_groups[reading.sensor_id] = []
                sensor_groups[reading.sensor_id].append(reading)
            
            total_duplicates = 0
            total_gaps = 0
            
            for sensor_id, sensor_readings in sensor_groups.items():
                # Sort by timestamp
                sorted_readings = sorted(sensor_readings, key=lambda r: r.timestamp)
                
                # Check for duplicates
                duplicates = self._find_duplicates(sorted_readings)
                if duplicates:
                    consistency_result['duplicates'].extend(duplicates)
                    total_duplicates += len(duplicates)
                    consistency_result['consistent'] = False
                
                # Check for time gaps
                gaps = self._find_time_gaps(sorted_readings)
                if gaps:
                    consistency_result['gaps'].extend(gaps)
                    total_gaps += len(gaps)
                    consistency_result['issues'].append(f"Time gaps detected for sensor {sensor_id}")
                
                # Check for out-of-order timestamps
                for i in range(1, len(sorted_readings)):
                    if sorted_readings[i].timestamp < sorted_readings[i-1].timestamp:
                        consistency_result['issues'].append(
                            f"Out-of-order timestamp for sensor {sensor_id}: {sorted_readings[i].timestamp}"
                        )
                        consistency_result['consistent'] = False
            
            consistency_result['statistics'] = {
                'total_sensors': len(sensor_groups),
                'total_duplicates': total_duplicates,
                'total_gaps': total_gaps,
                'consistency_score': 1.0 - (total_duplicates + total_gaps) / len(readings) if readings else 1.0
            }
            
        except Exception as e:
            self.logger.error(f"Error during temporal consistency validation: {str(e)}")
            consistency_result['issues'].append(f"Consistency validation error: {str(e)}")
            consistency_result['consistent'] = False
        
        return consistency_result
    
    def _validate_measurement_value(self, reading: SensorReading) -> List[str]:
        """Validate measurement value based on type."""
        warnings = []
        
        value_ranges = {
            'displacement': (-1000, 1000),    # mm
            'strain': (-0.01, 0.01),          # strain units
            'pore_pressure': (0, 2000),       # kPa
            'acceleration': (-100, 100),       # m/s²
            'tilt': (-90, 90),                # degrees
            'temperature': (-50, 80),          # °C
            'humidity': (0, 100)              # %
        }
        
        if reading.measurement_type in value_ranges:
            min_val, max_val = value_ranges[reading.measurement_type]
            if not (min_val <= reading.value <= max_val):
                warnings.append(
                    f"Value {reading.value} outside expected range [{min_val}, {max_val}] "
                    f"for {reading.measurement_type}"
                )
        
        return warnings
    
    def _find_duplicates(self, sorted_readings: List[SensorReading]) -> List[Dict[str, Any]]:
        """Find duplicate readings within tolerance."""
        duplicates = []
        
        for i in range(1, len(sorted_readings)):
            time_diff = abs((sorted_readings[i].timestamp - sorted_readings[i-1].timestamp).total_seconds())
            
            if time_diff <= self.duplicate_tolerance.total_seconds():
                duplicates.append({
                    'sensor_id': sorted_readings[i].sensor_id,
                    'timestamp1': sorted_readings[i-1].timestamp,
                    'timestamp2': sorted_readings[i].timestamp,
                    'time_difference': time_diff
                })
        
        return duplicates
    
    def _find_time_gaps(self, sorted_readings: List[SensorReading]) -> List[Dict[str, Any]]:
        """Find significant time gaps in readings."""
        gaps = []
        
        for i in range(1, len(sorted_readings)):
            time_diff = sorted_readings[i].timestamp - sorted_readings[i-1].timestamp
            
            if time_diff > self.max_time_gap:
                gaps.append({
                    'sensor_id': sorted_readings[i].sensor_id,
                    'gap_start': sorted_readings[i-1].timestamp,
                    'gap_end': sorted_readings[i].timestamp,
                    'gap_duration': time_diff.total_seconds()
                })
        
        return gaps


class InMemoryTimeSeriesStorage(TimeSeriesStorageInterface):
    """In-memory implementation of time-series storage for testing."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        self.readings_store: List[SensorReading] = []
        self.storage_stats = {
            'total_stored': 0,
            'total_queries': 0,
            'last_storage': None,
            'last_query': None
        }
        self._lock = asyncio.Lock()
    
    async def store_readings(self, readings: List[SensorReading]) -> StorageResult:
        """Store readings in memory."""
        async with self._lock:
            try:
                self.logger.debug(f"Storing {len(readings)} readings in memory")
                
                stored_count = 0
                failed_count = 0
                errors = []
                
                for reading in readings:
                    try:
                        # Simple validation
                        if reading.sensor_id and reading.timestamp:
                            self.readings_store.append(reading)
                            stored_count += 1
                        else:
                            failed_count += 1
                            errors.append(f"Invalid reading: missing sensor_id or timestamp")
                    
                    except Exception as e:
                        failed_count += 1
                        errors.append(f"Storage error: {str(e)}")
                
                # Update statistics
                self.storage_stats['total_stored'] += stored_count
                self.storage_stats['last_storage'] = datetime.now()
                
                # Determine status
                if stored_count == len(readings):
                    status = StorageStatus.SUCCESS
                elif stored_count > 0:
                    status = StorageStatus.PARTIAL_SUCCESS
                else:
                    status = StorageStatus.FAILURE
                
                return StorageResult(
                    status=status,
                    records_stored=stored_count,
                    records_failed=failed_count,
                    error_messages=errors,
                    storage_timestamp=datetime.now(),
                    batch_id=f"batch_{datetime.now().timestamp()}"
                )
                
            except Exception as e:
                self.logger.error(f"Error storing readings: {str(e)}")
                return StorageResult(
                    status=StorageStatus.FAILURE,
                    records_stored=0,
                    records_failed=len(readings),
                    error_messages=[f"Storage error: {str(e)}"],
                    storage_timestamp=datetime.now()
                )
    
    async def query_readings(self, query: TimeSeriesQuery) -> List[SensorReading]:
        """Query readings from memory."""
        async with self._lock:
            try:
                self.logger.debug(f"Querying readings with filters")
                
                filtered_readings = self.readings_store.copy()
                
                # Apply filters
                if query.sensor_ids:
                    filtered_readings = [r for r in filtered_readings if r.sensor_id in query.sensor_ids]
                
                if query.measurement_types:
                    filtered_readings = [r for r in filtered_readings if r.measurement_type in query.measurement_types]
                
                if query.start_time:
                    filtered_readings = [r for r in filtered_readings if r.timestamp >= query.start_time]
                
                if query.end_time:
                    filtered_readings = [r for r in filtered_readings if r.timestamp <= query.end_time]
                
                if query.quality_threshold > 0:
                    filtered_readings = [r for r in filtered_readings if r.quality_score >= query.quality_threshold]
                
                # Apply location bounds if specified
                if query.location_bounds:
                    min_coord, max_coord = query.location_bounds
                    filtered_readings = [
                        r for r in filtered_readings
                        if (min_coord.latitude <= r.location.latitude <= max_coord.latitude and
                            min_coord.longitude <= r.location.longitude <= max_coord.longitude)
                    ]
                
                # Sort by timestamp
                filtered_readings.sort(key=lambda r: r.timestamp)
                
                # Apply limit
                if query.limit:
                    filtered_readings = filtered_readings[:query.limit]
                
                # Update statistics
                self.storage_stats['total_queries'] += 1
                self.storage_stats['last_query'] = datetime.now()
                
                self.logger.debug(f"Query returned {len(filtered_readings)} readings")
                return filtered_readings
                
            except Exception as e:
                self.logger.error(f"Error querying readings: {str(e)}")
                return []
    
    async def delete_readings(self, sensor_ids: List[str], start_time: datetime, end_time: datetime) -> bool:
        """Delete readings from memory."""
        async with self._lock:
            try:
                initial_count = len(self.readings_store)
                
                self.readings_store = [
                    r for r in self.readings_store
                    if not (r.sensor_id in sensor_ids and start_time <= r.timestamp <= end_time)
                ]
                
                deleted_count = initial_count - len(self.readings_store)
                self.logger.info(f"Deleted {deleted_count} readings")
                
                return True
                
            except Exception as e:
                self.logger.error(f"Error deleting readings: {str(e)}")
                return False
    
    async def get_storage_stats(self) -> Dict[str, Any]:
        """Get storage statistics."""
        async with self._lock:
            stats = self.storage_stats.copy()
            stats['current_count'] = len(self.readings_store)
            
            # Calculate sensor statistics
            sensor_counts = {}
            measurement_counts = {}
            
            for reading in self.readings_store:
                sensor_counts[reading.sensor_id] = sensor_counts.get(reading.sensor_id, 0) + 1
                measurement_counts[reading.measurement_type] = measurement_counts.get(reading.measurement_type, 0) + 1
            
            stats['sensor_counts'] = sensor_counts
            stats['measurement_counts'] = measurement_counts
            stats['unique_sensors'] = len(sensor_counts)
            stats['unique_measurement_types'] = len(measurement_counts)
            
            return stats


class SensorDataPipeline:
    """Complete sensor data ingestion pipeline with validation and storage."""
    
    def __init__(
        self,
        validator: TimeSeriesValidatorInterface,
        storage: TimeSeriesStorageInterface,
        logger: Optional[logging.Logger] = None
    ):
        self.validator = validator
        self.storage = storage
        self.logger = logger or logging.getLogger(__name__)
        
        self.pipeline_stats = {
            'batches_processed': 0,
            'total_readings': 0,
            'valid_readings': 0,
            'stored_readings': 0,
            'last_batch': None
        }
    
    async def process_sensor_batch(self, readings: List[SensorReading]) -> Dict[str, Any]:
        """Process a batch of sensor readings through the complete pipeline."""
        try:
            self.logger.info(f"Processing sensor batch: {len(readings)} readings")
            
            batch_result = {
                'validation_result': None,
                'consistency_result': None,
                'storage_result': None,
                'pipeline_stats': {},
                'success': False
            }
            
            # Step 1: Validate batch
            validation_result = self.validator.validate_batch(readings)
            batch_result['validation_result'] = validation_result
            
            valid_readings = validation_result['valid_readings']
            
            if not valid_readings:
                self.logger.warning("No valid readings in batch")
                return batch_result
            
            # Step 2: Check temporal consistency
            consistency_result = self.validator.validate_temporal_consistency(valid_readings)
            batch_result['consistency_result'] = consistency_result
            
            # Step 3: Store valid readings
            storage_result = await self.storage.store_readings(valid_readings)
            batch_result['storage_result'] = storage_result
            
            # Update pipeline statistics
            self.pipeline_stats['batches_processed'] += 1
            self.pipeline_stats['total_readings'] += len(readings)
            self.pipeline_stats['valid_readings'] += len(valid_readings)
            self.pipeline_stats['stored_readings'] += storage_result.records_stored
            self.pipeline_stats['last_batch'] = datetime.now()
            
            batch_result['pipeline_stats'] = self.pipeline_stats.copy()
            batch_result['success'] = storage_result.status in [StorageStatus.SUCCESS, StorageStatus.PARTIAL_SUCCESS]
            
            self.logger.info(
                f"Batch processed: {len(valid_readings)}/{len(readings)} valid, "
                f"{storage_result.records_stored} stored"
            )
            
            return batch_result
            
        except Exception as e:
            self.logger.error(f"Error processing sensor batch: {str(e)}")
            return {
                'validation_result': None,
                'consistency_result': None,
                'storage_result': None,
                'pipeline_stats': self.pipeline_stats.copy(),
                'success': False,
                'error': str(e)
            }
    
    def get_pipeline_stats(self) -> Dict[str, Any]:
        """Get pipeline statistics."""
        return self.pipeline_stats.copy()