"""Time-series data repository for InfluxDB operations."""

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Union, Any, Tuple
from enum import Enum

from influxdb_client import Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.domain.retention_rule import RetentionRule

from ..connections import get_influxdb_connection, get_redis_connection
from .base import BaseRepository
from ...models.core import SensorReading, RiskPrediction, WeatherData


logger = logging.getLogger(__name__)


class AggregationFunction(Enum):
    """Supported aggregation functions for time-series data."""
    MEAN = "mean"
    MIN = "min"
    MAX = "max"
    SUM = "sum"
    COUNT = "count"
    STDDEV = "stddev"
    MEDIAN = "median"
    FIRST = "first"
    LAST = "last"


class RetentionPolicy(Enum):
    """Predefined retention policies for different data types."""
    RAW_SENSOR_DATA = timedelta(days=90)  # 3 months for raw sensor data
    AGGREGATED_HOURLY = timedelta(days=365)  # 1 year for hourly aggregates
    AGGREGATED_DAILY = timedelta(days=1825)  # 5 years for daily aggregates
    PREDICTIONS = timedelta(days=730)  # 2 years for predictions
    ENVIRONMENTAL = timedelta(days=365)  # 1 year for environmental data


class TimeSeriesRepository(BaseRepository):
    """Repository for time-series data operations using InfluxDB."""
    
    def __init__(self, bucket: str = "sensor_data", org: str = "rockfall_org"):
        super().__init__()
        self.bucket = bucket
        self.org = org
        self._retention_policies = {
            "sensor_measurement": RetentionPolicy.RAW_SENSOR_DATA.value,
            "risk_prediction": RetentionPolicy.PREDICTIONS.value,
            "environmental_data": RetentionPolicy.ENVIRONMENTAL.value,
            "hourly_aggregates": RetentionPolicy.AGGREGATED_HOURLY.value,
            "daily_aggregates": RetentionPolicy.AGGREGATED_DAILY.value
        }
    
    async def write_sensor_measurement(
        self,
        sensor_id: str,
        measurement_type: str,
        value: float,
        timestamp: Optional[datetime] = None,
        location: Optional[Dict[str, float]] = None,
        quality_score: Optional[float] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> None:
        """Write a sensor measurement to InfluxDB."""
        try:
            client = await get_influxdb_connection()
            write_api = client.write_api(write_options=SYNCHRONOUS)
            
            point = Point("sensor_measurement") \
                .tag("sensor_id", sensor_id) \
                .tag("measurement_type", measurement_type) \
                .field("value", value)
            
            if timestamp:
                point = point.time(timestamp, WritePrecision.S)
            
            if location:
                point = point.tag("latitude", str(location.get("latitude", ""))) \
                            .tag("longitude", str(location.get("longitude", "")))
                if "elevation" in location:
                    point = point.field("elevation", location["elevation"])
            
            if quality_score is not None:
                point = point.field("quality_score", quality_score)
            
            if metadata:
                for key, value in metadata.items():
                    if isinstance(value, (int, float)):
                        point = point.field(f"meta_{key}", value)
                    else:
                        point = point.tag(f"meta_{key}", str(value))
            
            await write_api.write(bucket=self.bucket, org=self.org, record=point)
            
        except Exception as e:
            self.logger.error(f"Failed to write sensor measurement: {e}")
            raise
    
    async def write_prediction(
        self,
        model_name: str,
        location: Dict[str, float],
        risk_probability: float,
        confidence_score: float,
        timestamp: Optional[datetime] = None,
        contributing_factors: Optional[Dict[str, float]] = None,
        model_version: Optional[str] = None
    ) -> None:
        """Write a risk prediction to InfluxDB."""
        try:
            client = await get_influxdb_connection()
            write_api = client.write_api(write_options=SYNCHRONOUS)
            
            point = Point("risk_prediction") \
                .tag("model_name", model_name) \
                .tag("latitude", str(location.get("latitude", ""))) \
                .tag("longitude", str(location.get("longitude", ""))) \
                .field("risk_probability", risk_probability) \
                .field("confidence_score", confidence_score)
            
            if timestamp:
                point = point.time(timestamp, WritePrecision.S)
            
            if model_version:
                point = point.tag("model_version", model_version)
            
            if contributing_factors:
                for factor, weight in contributing_factors.items():
                    point = point.field(f"factor_{factor}", weight)
            
            await write_api.write(bucket=self.bucket, org=self.org, record=point)
            
        except Exception as e:
            self.logger.error(f"Failed to write prediction: {e}")
            raise
    
    async def write_environmental_data(
        self,
        data_type: str,
        location: Dict[str, float],
        measurements: Dict[str, float],
        timestamp: Optional[datetime] = None,
        source: Optional[str] = None
    ) -> None:
        """Write environmental data (weather, vibration, etc.) to InfluxDB."""
        try:
            client = await get_influxdb_connection()
            write_api = client.write_api(write_options=SYNCHRONOUS)
            
            point = Point("environmental_data") \
                .tag("data_type", data_type) \
                .tag("latitude", str(location.get("latitude", ""))) \
                .tag("longitude", str(location.get("longitude", "")))
            
            if timestamp:
                point = point.time(timestamp, WritePrecision.S)
            
            if source:
                point = point.tag("source", source)
            
            for measurement, value in measurements.items():
                point = point.field(measurement, value)
            
            await write_api.write(bucket=self.bucket, org=self.org, record=point)
            
        except Exception as e:
            self.logger.error(f"Failed to write environmental data: {e}")
            raise
    
    async def query_sensor_data(
        self,
        sensor_ids: Optional[List[str]] = None,
        measurement_types: Optional[List[str]] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        aggregation_window: Optional[str] = None,
        aggregation_function: str = "mean"
    ) -> List[Dict]:
        """Query sensor measurement data with optional aggregation."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            # Build Flux query
            query = f'from(bucket: "{self.bucket}") |> range('
            
            if start_time:
                query += f'start: {start_time.isoformat()}Z'
            else:
                query += 'start: -24h'
            
            if end_time:
                query += f', stop: {end_time.isoformat()}Z'
            
            query += ') |> filter(fn: (r) => r._measurement == "sensor_measurement")'
            
            if sensor_ids:
                sensor_filter = ' or '.join([f'r.sensor_id == "{sid}"' for sid in sensor_ids])
                query += f' |> filter(fn: (r) => {sensor_filter})'
            
            if measurement_types:
                type_filter = ' or '.join([f'r.measurement_type == "{mt}"' for mt in measurement_types])
                query += f' |> filter(fn: (r) => {type_filter})'
            
            if aggregation_window:
                query += f' |> aggregateWindow(every: {aggregation_window}, fn: {aggregation_function})'
            
            query += ' |> yield(name: "result")'
            
            tables = await query_api.query(query, org=self.org)
            
            results = []
            for table in tables:
                for record in table.records:
                    results.append({
                        "time": record.get_time(),
                        "sensor_id": record.values.get("sensor_id"),
                        "measurement_type": record.values.get("measurement_type"),
                        "value": record.get_value(),
                        "field": record.get_field()
                    })
            
            return results
            
        except Exception as e:
            self.logger.error(f"Failed to query sensor data: {e}")
            raise
    
    async def query_predictions(
        self,
        model_name: Optional[str] = None,
        location_bounds: Optional[Dict[str, float]] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        min_confidence: Optional[float] = None
    ) -> List[Dict]:
        """Query risk predictions with filtering."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            query = f'from(bucket: "{self.bucket}") |> range('
            
            if start_time:
                query += f'start: {start_time.isoformat()}Z'
            else:
                query += 'start: -24h'
            
            if end_time:
                query += f', stop: {end_time.isoformat()}Z'
            
            query += ') |> filter(fn: (r) => r._measurement == "risk_prediction")'
            
            if model_name:
                query += f' |> filter(fn: (r) => r.model_name == "{model_name}")'
            
            if min_confidence:
                query += f' |> filter(fn: (r) => r._field == "confidence_score" and r._value >= {min_confidence})'
            
            query += ' |> yield(name: "result")'
            
            tables = await query_api.query(query, org=self.org)
            
            results = []
            for table in tables:
                for record in table.records:
                    results.append({
                        "time": record.get_time(),
                        "model_name": record.values.get("model_name"),
                        "latitude": float(record.values.get("latitude", 0)),
                        "longitude": float(record.values.get("longitude", 0)),
                        "field": record.get_field(),
                        "value": record.get_value()
                    })
            
            return results
            
        except Exception as e:
            self.logger.error(f"Failed to query predictions: {e}")
            raise
    
    async def get_latest_sensor_values(
        self,
        sensor_ids: List[str],
        measurement_types: Optional[List[str]] = None
    ) -> Dict[str, Dict]:
        """Get the latest values for specified sensors."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            sensor_filter = ' or '.join([f'r.sensor_id == "{sid}"' for sid in sensor_ids])
            
            query = f'''
            from(bucket: "{self.bucket}")
            |> range(start: -24h)
            |> filter(fn: (r) => r._measurement == "sensor_measurement")
            |> filter(fn: (r) => {sensor_filter})
            '''
            
            if measurement_types:
                type_filter = ' or '.join([f'r.measurement_type == "{mt}"' for mt in measurement_types])
                query += f' |> filter(fn: (r) => {type_filter})'
            
            query += '''
            |> group(columns: ["sensor_id", "measurement_type"])
            |> last()
            |> yield(name: "result")
            '''
            
            tables = await query_api.query(query, org=self.org)
            
            results = {}
            for table in tables:
                for record in table.records:
                    sensor_id = record.values.get("sensor_id")
                    measurement_type = record.values.get("measurement_type")
                    
                    if sensor_id not in results:
                        results[sensor_id] = {}
                    
                    results[sensor_id][measurement_type] = {
                        "value": record.get_value(),
                        "time": record.get_time(),
                        "quality_score": record.values.get("quality_score")
                    }
            
            return results
            
        except Exception as e:
            self.logger.error(f"Failed to get latest sensor values: {e}")
            raise
    
    async def calculate_sensor_statistics(
        self,
        sensor_id: str,
        measurement_type: str,
        start_time: datetime,
        end_time: datetime
    ) -> Dict[str, float]:
        """Calculate statistical metrics for sensor data over a time period."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            query = f'''
            from(bucket: "{self.bucket}")
            |> range(start: {start_time.isoformat()}Z, stop: {end_time.isoformat()}Z)
            |> filter(fn: (r) => r._measurement == "sensor_measurement")
            |> filter(fn: (r) => r.sensor_id == "{sensor_id}")
            |> filter(fn: (r) => r.measurement_type == "{measurement_type}")
            |> filter(fn: (r) => r._field == "value")
            '''
            
            # Calculate multiple statistics
            stats_queries = {
                "mean": query + ' |> mean() |> yield(name: "mean")',
                "min": query + ' |> min() |> yield(name: "min")',
                "max": query + ' |> max() |> yield(name: "max")',
                "stddev": query + ' |> stddev() |> yield(name: "stddev")',
                "count": query + ' |> count() |> yield(name: "count")'
            }
            
            results = {}
            for stat_name, stat_query in stats_queries.items():
                tables = await query_api.query(stat_query, org=self.org)
                for table in tables:
                    for record in table.records:
                        results[stat_name] = record.get_value()
            
            return results
            
        except Exception as e:
            self.logger.error(f"Failed to calculate sensor statistics: {e}")
            raise
    
    async def downsample_data(
        self,
        measurement: str,
        start_time: datetime,
        end_time: datetime,
        window: str = "1h",
        aggregation_function: str = "mean"
    ) -> List[Dict]:
        """Downsample time-series data for efficient storage and querying."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            query = f'''
            from(bucket: "{self.bucket}")
            |> range(start: {start_time.isoformat()}Z, stop: {end_time.isoformat()}Z)
            |> filter(fn: (r) => r._measurement == "{measurement}")
            |> aggregateWindow(every: {window}, fn: {aggregation_function})
            |> yield(name: "downsampled")
            '''
            
            tables = await query_api.query(query, org=self.org)
            
            results = []
            for table in tables:
                for record in table.records:
                    results.append({
                        "time": record.get_time(),
                        "value": record.get_value(),
                        "field": record.get_field(),
                        **{k: v for k, v in record.values.items() 
                           if k not in ["_time", "_value", "_field", "_measurement"]}
                    })
            
            return results
            
        except Exception as e:
            self.logger.error(f"Failed to downsample data: {e}")
            raise
    
    async def setup_data_retention_policy(
        self,
        retention_period_hours: int = 8760  # 1 year default
    ) -> None:
        """Set up data retention policy for the bucket."""
        try:
            client = await get_influxdb_connection()
            buckets_api = client.buckets_api()
            
            # Get bucket
            buckets = await buckets_api.find_buckets(name=self.bucket)
            if not buckets or not buckets.buckets:
                raise ValueError(f"Bucket {self.bucket} not found")
            
            bucket = buckets.buckets[0]
            
            # Update retention policy
            bucket.retention_rules = [{
                "type": "expire",
                "everySeconds": retention_period_hours * 3600
            }]
            
            await buckets_api.update_bucket(bucket)
            self.logger.info(f"Updated retention policy for bucket {self.bucket} to {retention_period_hours} hours")
            
        except Exception as e:
            self.logger.error(f"Failed to setup retention policy: {e}")
            raise
    
    async def cache_aggregated_data(
        self,
        cache_key: str,
        data: Dict,
        expiry_seconds: int = 3600
    ) -> None:
        """Cache aggregated time-series data in Redis."""
        try:
            redis_client = await get_redis_connection()
            await redis_client.setex(cache_key, expiry_seconds, json.dumps(data))
            
        except Exception as e:
            self.logger.error(f"Failed to cache data: {e}")
            raise
    
    async def get_cached_data(self, cache_key: str) -> Optional[Dict]:
        """Retrieve cached aggregated data from Redis."""
        try:
            redis_client = await get_redis_connection()
            cached_data = await redis_client.get(cache_key)
            
            if cached_data:
                return json.loads(cached_data.decode())
            return None
            
        except Exception as e:
            self.logger.error(f"Failed to get cached data: {e}")
            return None
    
    async def delete_old_data(
        self,
        measurement: str,
        before_time: datetime
    ) -> None:
        """Delete old data before specified time (manual cleanup)."""
        try:
            client = await get_influxdb_connection()
            delete_api = client.delete_api()
            
            await delete_api.delete(
                start=datetime(1970, 1, 1),
                stop=before_time,
                predicate=f'_measurement="{measurement}"',
                bucket=self.bucket,
                org=self.org
            )
            
            self.logger.info(f"Deleted {measurement} data before {before_time}")
            
        except Exception as e:
            self.logger.error(f"Failed to delete old data: {e}")
            raise

    # Enhanced aggregation and downsampling methods
    
    async def create_aggregated_view(
        self,
        measurement: str,
        aggregation_window: str,
        aggregation_functions: List[AggregationFunction],
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        group_by_tags: Optional[List[str]] = None
    ) -> List[Dict]:
        """Create aggregated views of time-series data with multiple functions."""
        try:
            client = await get_influxdb_connection()
            query_api = client.query_api()
            
            # Build base query
            query = f'from(bucket: "{self.bucket}") |> range('
            
            if start_time:
                query += f'start: {start_time.isoformat()}Z'
            else:
                query += 'start: -24h'
            
            if end_time:
                query += f', stop: {end_time.isoformat()}Z'
            
            query += f') |> filter(fn: (r) => r._measurement == "{measurement}")'
            
            # Add grouping
            if group_by_tags:
                group_columns = ["_time", "_field"] + group_by_tags
                query += f' |> group(columns: {group_columns})'
            
            results = []
            
            # Apply aggregation window and functions
            for func in aggregation_functions:
                func_query = query + f' |> aggregateWindow(every: {aggregation_window}, fn: {func.value})'
                func_query += f' |> set(key: "_field", value: "{func.value}")'
                func_query += f' |> yield(name: "{func.value}")'
                
                tables = await query_api.query(func_query, org=self.org)
                
                for table in tables:
                    for record in table.records:
                        result = {
                            "time": record.get_time(),
                            "measurement": measurement,
                            "aggregation_function": func.value,
                            "aggregation_window": aggregation_window,
                            "value": record.get_value(),
                            "field": record.get_field()
                        }
                        
