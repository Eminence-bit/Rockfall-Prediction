"""
Specialized processors for different types of sensor data in rockfall prediction system.
"""
import logging
import numpy as np
from abc import ABC, abstractmethod
from typing import List, Dict, Optional, Tuple, Any
from datetime import datetime, timedelta
from dataclasses import dataclass
from enum import Enum
import statistics
from collections import deque

from ..models.core import SensorReading, Coordinate


class ProcessingStatus(Enum):
    """Status of data processing operations."""
    SUCCESS = "success"
    WARNING = "warning"
    ERROR = "error"
    INSUFFICIENT_DATA = "insufficient_data"


@dataclass
class ProcessingResult:
    """Result of sensor data processing."""
    status: ProcessingStatus
    processed_readings: List[SensorReading]
    derived_metrics: Dict[str, float]
    alerts: List[str]
    quality_score: float
    processing_timestamp: datetime


@dataclass
class TimeSeriesWindow:
    """Time series data window for analysis."""
    readings: List[SensorReading]
    start_time: datetime
    end_time: datetime
    sensor_id: str
    measurement_type: str


class SensorDataProcessorInterface(ABC):
    """Abstract interface for sensor data processors."""
    
    @abstractmethod
    def process_readings(self, readings: List[SensorReading]) -> ProcessingResult:
        """Process sensor readings and return results."""
        pass
    
    @abstractmethod
    def get_processor_type(self) -> str:
        """Get the type of processor."""
        pass
    
    @abstractmethod
    def validate_configuration(self) -> bool:
        """Validate processor configuration."""
        pass


class DisplacementProcessor(SensorDataProcessorInterface):
    """Processor for displacement sensor data with trend analysis."""
    
    def __init__(
        self,
        window_size: int = 100,
        trend_threshold: float = 5.0,  # mm
        velocity_threshold: float = 1.0,  # mm/hour
        acceleration_threshold: float = 0.5,  # mm/hour²
        logger: Optional[logging.Logger] = None
    ):
        self.window_size = window_size
        self.trend_threshold = trend_threshold
        self.velocity_threshold = velocity_threshold
        self.acceleration_threshold = acceleration_threshold
        self.logger = logger or logging.getLogger(__name__)
        
        # Data windows for each sensor
        self.sensor_windows: Dict[str, deque] = {}
        
    def process_readings(self, readings: List[SensorReading]) -> ProcessingResult:
        """Process displacement readings with trend analysis."""
        try:
            self.logger.debug(f"Processing {len(readings)} displacement readings")
            
            if not readings:
                return ProcessingResult(
                    status=ProcessingStatus.INSUFFICIENT_DATA,
                    processed_readings=[],
                    derived_metrics={},
                    alerts=["No displacement readings provided"],
                    quality_score=0.0,
                    processing_timestamp=datetime.now()
                )
            
            # Filter displacement readings
            displacement_readings = [
                r for r in readings 
                if r.measurement_type in ['displacement', 'displacement_x', 'displacement_y', 'displacement_z']
            ]
            
            if not displacement_readings:
                return ProcessingResult(
                    status=ProcessingStatus.INSUFFICIENT_DATA,
                    processed_readings=[],
                    derived_metrics={},
                    alerts=["No displacement readings found"],
                    quality_score=0.0,
                    processing_timestamp=datetime.now()
                )
            
            # Group readings by sensor
            sensor_groups = self._group_by_sensor(displacement_readings)
            
            processed_readings = []
            derived_metrics = {}
            alerts = []
            quality_scores = []
            
            for sensor_id, sensor_readings in sensor_groups.items():
                # Update sensor window
                self._update_sensor_window(sensor_id, sensor_readings)
                
                # Process sensor data
                sensor_result = self._process_sensor_displacement(sensor_id, sensor_readings)
                
                processed_readings.extend(sensor_result['readings'])
                derived_metrics.update(sensor_result['metrics'])
                alerts.extend(sensor_result['alerts'])
                quality_scores.append(sensor_result['quality'])
            
            # Calculate overall quality score
            avg_quality = statistics.mean(quality_scores) if quality_scores else 0.0
            
            # Determine overall status
            status = ProcessingStatus.SUCCESS
            if alerts:
                status = ProcessingStatus.WARNING
            
            return ProcessingResult(
                status=status,
                processed_readings=processed_readings,
                derived_metrics=derived_metrics,
                alerts=alerts,
                quality_score=avg_quality,
                processing_timestamp=datetime.now()
            )
            
        except Exception as e:
            self.logger.error(f"Error processing displacement readings: {str(e)}")
            return ProcessingResult(
                status=ProcessingStatus.ERROR,
                processed_readings=[],
                derived_metrics={},
                alerts=[f"Processing error: {str(e)}"],
                quality_score=0.0,
                processing_timestamp=datetime.now()
            )
    
    def _process_sensor_displacement(self, sensor_id: str, readings: List[SensorReading]) -> Dict[str, Any]:
        """Process displacement data for a single sensor."""
        result = {
            'readings': readings,
            'metrics': {},
            'alerts': [],
            'quality': 0.0
        }
        
        try:
            # Sort readings by timestamp
            sorted_readings = sorted(readings, key=lambda r: r.timestamp)
            
            # Calculate basic statistics
            values = [r.value for r in sorted_readings]
            result['metrics'][f'{sensor_id}_displacement_mean'] = statistics.mean(values)
            result['metrics'][f'{sensor_id}_displacement_std'] = statistics.stdev(values) if len(values) > 1 else 0.0
            result['metrics'][f'{sensor_id}_displacement_min'] = min(values)
            result['metrics'][f'{sensor_id}_displacement_max'] = max(values)
            result['metrics'][f'{sensor_id}_displacement_range'] = max(values) - min(values)
            
            # Calculate trend if enough data points
            if len(sorted_readings) >= 3:
                trend_metrics = self._calculate_displacement_trend(sorted_readings)
                result['metrics'].update(trend_metrics)
                
                # Check for alerts
                velocity = trend_metrics.get(f'{sensor_id}_velocity', 0.0)
                acceleration = trend_metrics.get(f'{sensor_id}_acceleration', 0.0)
                
                if abs(velocity) > self.velocity_threshold:
                    result['alerts'].append(
                        f"High displacement velocity detected for {sensor_id}: {velocity:.2f} mm/hour"
                    )
                
                if abs(acceleration) > self.acceleration_threshold:
                    result['alerts'].append(
                        f"High displacement acceleration detected for {sensor_id}: {acceleration:.2f} mm/hour²"
                    )
            
            # Check cumulative displacement
            if len(sorted_readings) >= 2:
                cumulative_displacement = abs(sorted_readings[-1].value - sorted_readings[0].value)
                result['metrics'][f'{sensor_id}_cumulative_displacement'] = cumulative_displacement
                
                if cumulative_displacement > self.trend_threshold:
                    result['alerts'].append(
                        f"Significant cumulative displacement for {sensor_id}: {cumulative_displacement:.2f} mm"
                    )
            
            # Calculate quality score based on data consistency
            quality_scores = [r.quality_score for r in readings]
            result['quality'] = statistics.mean(quality_scores)
            
        except Exception as e:
            self.logger.error(f"Error processing sensor {sensor_id}: {str(e)}")
            result['alerts'].append(f"Processing error for {sensor_id}: {str(e)}")
        
        return result
    
    def _calculate_displacement_trend(self, readings: List[SensorReading]) -> Dict[str, float]:
        """Calculate displacement trend metrics."""
        metrics = {}
        sensor_id = readings[0].sensor_id
        
        try:
            # Extract time and value arrays
            times = [(r.timestamp - readings[0].timestamp).total_seconds() / 3600 for r in readings]  # hours
            values = [r.value for r in readings]
            
            # Calculate velocity (first derivative)
            if len(readings) >= 2:
                velocities = []
                for i in range(1, len(readings)):
                    dt = (readings[i].timestamp - readings[i-1].timestamp).total_seconds() / 3600  # hours
                    if dt > 0:
                        dv = readings[i].value - readings[i-1].value
                        velocities.append(dv / dt)
                
                if velocities:
                    metrics[f'{sensor_id}_velocity'] = statistics.mean(velocities)
                    metrics[f'{sensor_id}_velocity_std'] = statistics.stdev(velocities) if len(velocities) > 1 else 0.0
            
            # Calculate acceleration (second derivative)
            if len(readings) >= 3:
                accelerations = []
                for i in range(2, len(readings)):
                    dt1 = (readings[i-1].timestamp - readings[i-2].timestamp).total_seconds() / 3600
                    dt2 = (readings[i].timestamp - readings[i-1].timestamp).total_seconds() / 3600
                    
                    if dt1 > 0 and dt2 > 0:
                        v1 = (readings[i-1].value - readings[i-2].value) / dt1
                        v2 = (readings[i].value - readings[i-1].value) / dt2
                        accelerations.append((v2 - v1) / ((dt1 + dt2) / 2))
                
                if accelerations:
                    metrics[f'{sensor_id}_acceleration'] = statistics.mean(accelerations)
            
            # Linear trend analysis using least squares
            if len(times) >= 3:
                n = len(times)
                sum_t = sum(times)
                sum_v = sum(values)
                sum_tv = sum(t * v for t, v in zip(times, values))
                sum_t2 = sum(t * t for t in times)
                
                # Linear regression slope (trend)
                denominator = n * sum_t2 - sum_t * sum_t
                if denominator != 0:
                    slope = (n * sum_tv - sum_t * sum_v) / denominator
                    metrics[f'{sensor_id}_trend_slope'] = slope
                    
                    # R-squared for trend quality
                    mean_v = sum_v / n
                    ss_tot = sum((v - mean_v) ** 2 for v in values)
                    ss_res = sum((values[i] - (slope * times[i] + (sum_v - slope * sum_t) / n)) ** 2 
                                for i in range(n))
                    
                    if ss_tot > 0:
                        r_squared = 1 - (ss_res / ss_tot)
                        metrics[f'{sensor_id}_trend_r_squared'] = r_squared
        
        except Exception as e:
            self.logger.error(f"Error calculating displacement trend: {str(e)}")
        
        return metrics
    
    def _group_by_sensor(self, readings: List[SensorReading]) -> Dict[str, List[SensorReading]]:
        """Group readings by sensor ID."""
        groups = {}
        for reading in readings:
            if reading.sensor_id not in groups:
                groups[reading.sensor_id] = []
            groups[reading.sensor_id].append(reading)
        return groups
    
    def _update_sensor_window(self, sensor_id: str, new_readings: List[SensorReading]) -> None:
        """Update the data window for a sensor."""
        if sensor_id not in self.sensor_windows:
            self.sensor_windows[sensor_id] = deque(maxlen=self.window_size)
        
        for reading in new_readings:
            self.sensor_windows[sensor_id].append(reading)
    
    def get_processor_type(self) -> str:
        """Get processor type."""
        return "displacement"
    
    def validate_configuration(self) -> bool:
        """Validate processor configuration."""
        return (
            self.window_size > 0 and
            self.trend_threshold > 0 and
            self.velocity_threshold > 0 and
            self.acceleration_threshold > 0
        )


class StrainProcessor(SensorDataProcessorInterface):
    """Processor for strain sensor data with stress analysis."""
    
    def __init__(
        self,
        window_size: int = 100,
        strain_threshold: float = 0.001,  # strain units
        rate_threshold: float = 0.0001,  # strain/hour
        logger: Optional[logging.Logger] = None
    ):
        self.window_size = window_size
        self.strain_threshold = strain_threshold
        self.rate_threshold = rate_threshold
        self.logger = logger or logging.getLogger(__name__)
        
        self.sensor_windows: Dict[str, deque] = {}
    
    def process_readings(self, readings: List[SensorReading]) -> ProcessingResult:
        """Process strain readings with stress analysis."""
        try:
            self.logger.debug(f"Processing {len(readings)} strain readings")
            
            # Filter strain readings
            strain_readings = [r for r in readings if r.measurement_type == 'strain']
            
            if not strain_readings:
                return ProcessingResult(
                    status=ProcessingStatus.INSUFFICIENT_DATA,
                    processed_readings=[],
                    derived_metrics={},
                    alerts=["No strain readings found"],
                    quality_score=0.0,
                    processing_timestamp=datetime.now()
                )
            
            # Group by sensor
            sensor_groups = self._group_by_sensor(strain_readings)
            
            processed_readings = []
            derived_metrics = {}
            alerts = []
            quality_scores = []
            
            for sensor_id, sensor_readings in sensor_groups.items():
                self._update_sensor_window(sensor_id, sensor_readings)
                
                sensor_result = self._process_sensor_strain(sensor_id, sensor_readings)
                
                processed_readings.extend(sensor_result['readings'])
                derived_metrics.update(sensor_result['metrics'])
                alerts.extend(sensor_result['alerts'])
                quality_scores.append(sensor_result['quality'])
            
            avg_quality = statistics.mean(quality_scores) if quality_scores else 0.0
            status = ProcessingStatus.WARNING if alerts else ProcessingStatus.SUCCESS
            
            return ProcessingResult(
                status=status,
                processed_readings=processed_readings,
                derived_metrics=derived_metrics,
                alerts=alerts,
                quality_score=avg_quality,
                processing_timestamp=datetime.now()
            )
            
        except Exception as e:
            self.logger.error(f"Error processing strain readings: {str(e)}")
            return ProcessingResult(
                status=ProcessingStatus.ERROR,
                processed_readings=[],
                derived_metrics={},
                alerts=[f"Processing error: {str(e)}"],
                quality_score=0.0,
                processing_timestamp=datetime.now()
            )
    
    def _process_sensor_strain(self, sensor_id: str, readings: List[SensorReading]) -> Dict[str, Any]:
        """Process strain data for a single sensor."""
        result = {
            'readings': readings,
            'metrics': {},
            'alerts': [],
            'quality': 0.0
        }
        
        try:
            sorted_readings = sorted(readings, key=lambda r: r.timestamp)
            values = [r.value for r in sorted_readings]
            
            # Basic statistics
            result['metrics'][f'{sensor_id}_strain_mean'] = statistics.mean(values)
            result['metrics'][f'{sensor_id}_strain_std'] = statistics.stdev(values) if len(values) > 1 else 0.0
            result['metrics'][f'{sensor_id}_strain_max'] = max(values)
            result['metrics'][f'{sensor_id}_strain_min'] = min(values)
            
            # Check for critical strain levels
            max_strain = max(abs(v) for v in values)
            result['metrics'][f'{sensor_id}_max_absolute_strain'] = max_strain
            
            if max_strain > self.strain_threshold:
                result['alerts'].append(
                    f"Critical strain level detected for {sensor_id}: {max_strain:.6f}"
                )
            
            # Calculate strain rate if enough data
            if len(sorted_readings) >= 2:
                strain_rates = []
                for i in range(1, len(sorted_readings)):
                    dt = (sorted_readings[i].timestamp - sorted_readings[i-1].timestamp).total_seconds() / 3600
                    if dt > 0:
                        rate = (sorted_readings[i].value - sorted_readings[i-1].value) / dt
                        strain_rates.append(rate)
                
                if strain_rates:
                    avg_rate = statistics.mean(strain_rates)
                    result['metrics'][f'{sensor_id}_strain_rate'] = avg_rate
                    
                    if abs(avg_rate) > self.rate_threshold:
                        result['alerts'].append(
                            f"High strain rate detected for {sensor_id}: {avg_rate:.6f} /hour"
                        )
            
            # Quality assessment
            quality_scores = [r.quality_score for r in readings]
            result['quality'] = statistics.mean(quality_scores)
            
        except Exception as e:
            self.logger.error(f"Error processing strain sensor {sensor_id}: {str(e)}")
            result['alerts'].append(f"Processing error for {sensor_id}: {str(e)}")
        
        return result
    
    def _group_by_sensor(self, readings: List[SensorReading]) -> Dict[str, List[SensorReading]]:
        """Group readings by sensor ID."""
        groups = {}
        for reading in readings:
            if reading.sensor_id not in groups:
                groups[reading.sensor_id] = []
            groups[reading.sensor_id].append(reading)
        return groups
    
    def _update_sensor_window(self, sensor_id: str, new_readings: List[SensorReading]) -> None:
        """Update sensor data window."""
        if sensor_id not in self.sensor_windows:
            self.sensor_windows[sensor_id] = deque(maxlen=self.window_size)
        
        for reading in new_readings:
            self.sensor_windows[sensor_id].append(reading)
    
    def get_processor_type(self) -> str:
        """Get processor type."""
        return "strain"
    
    def validate_configuration(self) -> bool:
        """Validate processor configuration."""
        return (
            self.window_size > 0 and
            self.strain_threshold > 0 and
            self.rate_threshold > 0
        )


class PorePressureProcessor(SensorDataProcessorInterface):
    """Processor for pore pressure sensor data with stability analysis."""
    
    def __init__(
        self,
        window_size: int = 100,
        pressure_threshold: float = 500.0,  # kPa
        gradient_threshold: float = 50.0,   # kPa/hour
        logger: Optional[logging.Logger] = None
    ):
        self.window_size = window_size
        self.pressure_threshold = pressure_threshold
        self.gradient_threshold = gradient_threshold
        self.logger = logger or logging.getLogger(__name__)
        
        self.sensor_windows: Dict[str, deque] = {}
    
    def process_readings(self, readings: List[SensorReading]) -> ProcessingResult:
        """Process pore pressure readings with stability analysis."""
        try:
            self.logger.debug(f"Processing {len(readings)} pore pressure readings")
            
            # Filter pore pressure readings
            pressure_readings = [r for r in readings if r.measurement_type == 'pore_pressure']
            
            if not pressure_readings:
                return ProcessingResult(
                    status=ProcessingStatus.INSUFFICIENT_DATA,
                    processed_readings=[],
                    derived_metrics={},
                    alerts=["No pore pressure readings found"],
                    quality_score=0.0,
                    processing_timestamp=datetime.now()
                )
            
            # Group by sensor
            sensor_groups = self._group_by_sensor(pressure_readings)
            
            processed_readings = []
            derived_metrics = {}
            alerts = []
            quality_scores = []
            
            for sensor_id, sensor_readings in sensor_groups.items():
                self._update_sensor_window(sensor_id, sensor_readings)
                
                sensor_result = self._process_sensor_pressure(sensor_id, sensor_readings)
                
                processed_readings.extend(sensor_result['readings'])
                derived_metrics.update(sensor_result['metrics'])
                alerts.extend(sensor_result['alerts'])
                quality_scores.append(sensor_result['quality'])
            
            avg_quality = statistics.mean(quality_scores) if quality_scores else 0.0
            status = ProcessingStatus.WARNING if alerts else ProcessingStatus.SUCCESS
            
            return ProcessingResult(
                status=status,
                processed_readings=processed_readings,
                derived_metrics=derived_metrics,
                alerts=alerts,
                quality_score=avg_quality,
                processing_timestamp=datetime.now()
            )
            
        except Exception as e:
            self.logger.error(f"Error processing pore pressure readings: {str(e)}")
            return ProcessingResult(
                status=ProcessingStatus.ERROR,
                processed_readings=[],
                derived_metrics={},
                alerts=[f"Processing error: {str(e)}"],
                quality_score=0.0,
                processing_timestamp=datetime.now()
            )
    
    def _process_sensor_pressure(self, sensor_id: str, readings: List[SensorReading]) -> Dict[str, Any]:
        """Process pore pressure data for a single sensor."""
        result = {
            'readings': readings,
            'metrics': {},
            'alerts': [],
            'quality': 0.0
        }
        
        try:
            sorted_readings = sorted(readings, key=lambda r: r.timestamp)
            values = [r.value for r in sorted_readings]
            
            # Basic statistics
            result['metrics'][f'{sensor_id}_pressure_mean'] = statistics.mean(values)
            result['metrics'][f'{sensor_id}_pressure_std'] = statistics.stdev(values) if len(values) > 1 else 0.0
            result['metrics'][f'{sensor_id}_pressure_max'] = max(values)
            result['metrics'][f'{sensor_id}_pressure_min'] = min(values)
            
            # Check for critical pressure levels
            max_pressure = max(values)
            if max_pressure > self.pressure_threshold:
                result['alerts'].append(
                    f"Critical pore pressure detected for {sensor_id}: {max_pressure:.1f} kPa"
                )
            
            # Calculate pressure gradient
            if len(sorted_readings) >= 2:
                gradients = []
                for i in range(1, len(sorted_readings)):
                    dt = (sorted_readings[i].timestamp - sorted_readings[i-1].timestamp).total_seconds() / 3600
                    if dt > 0:
                        gradient = (sorted_readings[i].value - sorted_readings[i-1].value) / dt
                        gradients.append(gradient)
                
                if gradients:
                    avg_gradient = statistics.mean(gradients)
                    result['metrics'][f'{sensor_id}_pressure_gradient'] = avg_gradient
                    
                    if abs(avg_gradient) > self.gradient_threshold:
                        result['alerts'].append(
                            f"High pressure gradient detected for {sensor_id}: {avg_gradient:.1f} kPa/hour"
                        )
            
            # Pressure stability analysis
            if len(values) >= 5:
                # Calculate coefficient of variation
                cv = (statistics.stdev(values) / statistics.mean(values)) * 100 if statistics.mean(values) > 0 else 0
                result['metrics'][f'{sensor_id}_pressure_cv'] = cv
                
                # Detect pressure spikes
                mean_val = statistics.mean(values)
                std_val = statistics.stdev(values)
                spikes = [v for v in values if abs(v - mean_val) > 2 * std_val]
                
                if spikes:
                    result['alerts'].append(
                        f"Pressure spikes detected for {sensor_id}: {len(spikes)} outliers"
                    )
            
            # Quality assessment
            quality_scores = [r.quality_score for r in readings]
            result['quality'] = statistics.mean(quality_scores)
            
        except Exception as e:
            self.logger.error(f"Error processing pressure sensor {sensor_id}: {str(e)}")
            result['alerts'].append(f"Processing error for {sensor_id}: {str(e)}")
        
        return result
    
    def _group_by_sensor(self, readings: List[SensorReading]) -> Dict[str, List[SensorReading]]:
        """Group readings by sensor ID."""
        groups = {}
        for reading in readings:
            if reading.sensor_id not in groups:
                groups[reading.sensor_id] = []
            groups[reading.sensor_id].append(reading)
        return groups
    
    def _update_sensor_window(self, sensor_id: str, new_readings: List[SensorReading]) -> None:
        """Update sensor data window."""
        if sensor_id not in self.sensor_windows:
            self.sensor_windows[sensor_id] = deque(maxlen=self.window_size)
        
        for reading in new_readings:
            self.sensor_windows[sensor_id].append(reading)
    
    def get_processor_type(self) -> str:
        """Get processor type."""
        return "pore_pressure"
    
    def validate_configuration(self) -> bool:
        """Validate processor configuration."""
        return (
            self.window_size > 0 and
            self.pressure_threshold > 0 and
            self.gradient_threshold > 0
        )