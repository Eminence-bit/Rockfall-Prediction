"""
Real-time sensor data collector with MQTT/HTTP support for rockfall prediction system.
"""
import asyncio
import json
import logging
from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Callable, Any
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from enum import Enum
import aiohttp
from concurrent.futures import ThreadPoolExecutor
import threading
import queue
import time

from ..models.core import SensorReading, Coordinate
from .data_ingestion import DataIngestionService, ValidationResult


class ConnectionStatus(Enum):
    """Connection status for data collectors."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    ERROR = "error"


@dataclass
class CollectorConfig:
    """Configuration for sensor data collectors."""
    collector_id: str
    enabled: bool = True
    retry_attempts: int = 3
    retry_delay: float = 5.0
    timeout: float = 30.0
    buffer_size: int = 1000
    batch_size: int = 50
    flush_interval: float = 10.0


@dataclass
class CollectorStats:
    """Statistics for sensor data collectors."""
    messages_received: int = 0
    messages_processed: int = 0
    messages_failed: int = 0
    last_message_time: Optional[datetime] = None
    connection_status: ConnectionStatus = ConnectionStatus.DISCONNECTED
    uptime_start: Optional[datetime] = None


class SensorDataCollectorInterface(ABC):
    """Abstract interface for sensor data collectors."""
    
    @abstractmethod
    async def start(self) -> bool:
        """Start the data collector."""
        pass
    
    @abstractmethod
    async def stop(self) -> bool:
        """Stop the data collector."""
        pass
    
    @abstractmethod
    def get_status(self) -> ConnectionStatus:
        """Get current connection status."""
        pass
    
    @abstractmethod
    def get_stats(self) -> CollectorStats:
        """Get collector statistics."""
        pass


class HTTPSensorCollector(SensorDataCollectorInterface):
    """HTTP-based sensor data collector with polling."""
    
    def __init__(
        self,
        config: CollectorConfig,
        endpoints: List[str],
        headers: Optional[Dict[str, str]] = None,
        auth: Optional[aiohttp.BasicAuth] = None,
        data_callback: Optional[Callable[[List[SensorReading]], None]] = None,
        logger: Optional[logging.Logger] = None
    ):
        self.config = config
        self.endpoints = endpoints
        self.headers = headers or {}
        self.auth = auth
        self.data_callback = data_callback
        self.logger = logger or logging.getLogger(__name__)
        
        self.stats = CollectorStats()
        self.session: Optional[aiohttp.ClientSession] = None
        self.running = False
        self.poll_task: Optional[asyncio.Task] = None
        
    async def start(self) -> bool:
        """Start HTTP polling for sensor data."""
        try:
            self.logger.info(f"Starting HTTP sensor collector: {self.config.collector_id}")
            
            if self.running:
                self.logger.warning("Collector already running")
                return True
            
            self.stats.connection_status = ConnectionStatus.CONNECTING
            self.stats.uptime_start = datetime.now()
            
            # Create HTTP session
            timeout = aiohttp.ClientTimeout(total=self.config.timeout)
            self.session = aiohttp.ClientSession(
                timeout=timeout,
                headers=self.headers,
                auth=self.auth
            )
            
            self.running = True
            self.stats.connection_status = ConnectionStatus.CONNECTED
            
            # Start polling task
            self.poll_task = asyncio.create_task(self._poll_endpoints())
            
            self.logger.info(f"HTTP sensor collector started: {self.config.collector_id}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to start HTTP collector: {str(e)}")
            self.stats.connection_status = ConnectionStatus.ERROR
            return False
    
    async def stop(self) -> bool:
        """Stop HTTP polling."""
        try:
            self.logger.info(f"Stopping HTTP sensor collector: {self.config.collector_id}")
            
            self.running = False
            
            if self.poll_task:
                self.poll_task.cancel()
                try:
                    await self.poll_task
                except asyncio.CancelledError:
                    pass
            
            if self.session:
                await self.session.close()
                self.session = None
            
            self.stats.connection_status = ConnectionStatus.DISCONNECTED
            
            self.logger.info(f"HTTP sensor collector stopped: {self.config.collector_id}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to stop HTTP collector: {str(e)}")
            return False
    
    def get_status(self) -> ConnectionStatus:
        """Get current connection status."""
        return self.stats.connection_status
    
    def get_stats(self) -> CollectorStats:
        """Get collector statistics."""
        return self.stats
    
    async def _poll_endpoints(self) -> None:
        """Poll HTTP endpoints for sensor data."""
        while self.running:
            try:
                for endpoint in self.endpoints:
                    if not self.running:
                        break
                    
                    await self._poll_single_endpoint(endpoint)
                
                # Wait before next poll cycle
                await asyncio.sleep(self.config.flush_interval)
                
            except Exception as e:
                self.logger.error(f"Error in polling loop: {str(e)}")
                await asyncio.sleep(self.config.retry_delay)
    
    async def _poll_single_endpoint(self, endpoint: str) -> None:
        """Poll a single HTTP endpoint."""
        retry_count = 0
        
        while retry_count < self.config.retry_attempts and self.running:
            try:
                async with self.session.get(endpoint) as response:
                    if response.status == 200:
                        data = await response.json()
                        await self._process_http_data(data, endpoint)
                        break
                    else:
                        self.logger.warning(f"HTTP {response.status} from {endpoint}")
                        
            except Exception as e:
                retry_count += 1
                self.logger.warning(f"HTTP poll failed (attempt {retry_count}): {str(e)}")
                
                if retry_count < self.config.retry_attempts:
                    await asyncio.sleep(self.config.retry_delay)
                else:
                    self.stats.messages_failed += 1
    
    async def _process_http_data(self, data: Dict[str, Any], endpoint: str) -> None:
        """Process HTTP response data."""
        try:
            self.stats.messages_received += 1
            self.stats.last_message_time = datetime.now()
            
            # Convert HTTP data to sensor readings
            sensor_readings = self._parse_sensor_data(data, endpoint)
            
            if sensor_readings and self.data_callback:
                self.data_callback(sensor_readings)
                self.stats.messages_processed += len(sensor_readings)
            
        except Exception as e:
            self.logger.error(f"Failed to process HTTP data: {str(e)}")
            self.stats.messages_failed += 1
    
    def _parse_sensor_data(self, data: Dict[str, Any], source: str) -> List[SensorReading]:
        """Parse HTTP response data into sensor readings."""
        readings = []
        
        try:
            # Handle different HTTP response formats
            if 'sensors' in data:
                # Format: {"sensors": [{"id": "...", "readings": [...]}]}
                for sensor in data['sensors']:
                    sensor_id = sensor.get('id', f"unknown_{source}")
                    for reading_data in sensor.get('readings', []):
                        reading = self._create_sensor_reading(reading_data, sensor_id, source)
                        if reading:
                            readings.append(reading)
            
            elif 'readings' in data:
                # Format: {"readings": [{"sensor_id": "...", ...}]}
                for reading_data in data['readings']:
                    sensor_id = reading_data.get('sensor_id', f"unknown_{source}")
                    reading = self._create_sensor_reading(reading_data, sensor_id, source)
                    if reading:
                        readings.append(reading)
            
            else:
                # Single reading format
                sensor_id = data.get('sensor_id', f"unknown_{source}")
                reading = self._create_sensor_reading(data, sensor_id, source)
                if reading:
                    readings.append(reading)
        
        except Exception as e:
            self.logger.error(f"Failed to parse sensor data: {str(e)}")
        
        return readings
    
    def _create_sensor_reading(self, data: Dict[str, Any], sensor_id: str, source: str) -> Optional[SensorReading]:
        """Create SensorReading from parsed data."""
        try:
            # Parse timestamp
            timestamp_str = data.get('timestamp')
            if timestamp_str:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            else:
                timestamp = datetime.now()
            
            # Parse location
            location_data = data.get('location', {})
            location = Coordinate(
                latitude=float(location_data.get('latitude', 0.0)),
                longitude=float(location_data.get('longitude', 0.0)),
                elevation=location_data.get('elevation')
            )
            
            # Create sensor reading
            return SensorReading(
                sensor_id=sensor_id,
                timestamp=timestamp,
                location=location,
                measurement_type=data.get('type', 'unknown'),
                value=float(data.get('value', 0.0)),
                unit=data.get('unit', ''),
                quality_score=float(data.get('quality', 1.0))
            )
            
        except Exception as e:
            self.logger.error(f"Failed to create sensor reading: {str(e)}")
            return None


class MQTTSensorCollector(SensorDataCollectorInterface):
    """MQTT-based sensor data collector."""
    
    def __init__(
        self,
        config: CollectorConfig,
        broker_host: str,
        broker_port: int = 1883,
        topics: List[str] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        data_callback: Optional[Callable[[List[SensorReading]], None]] = None,
        logger: Optional[logging.Logger] = None
    ):
        self.config = config
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.topics = topics or ["sensors/+/data"]
        self.username = username
        self.password = password
        self.data_callback = data_callback
        self.logger = logger or logging.getLogger(__name__)
        
        self.stats = CollectorStats()
        self.running = False
        self.client = None
        self.message_queue = queue.Queue(maxsize=self.config.buffer_size)
        self.processor_thread: Optional[threading.Thread] = None
        
        # Try to import paho-mqtt
        try:
            import paho.mqtt.client as mqtt
            self.mqtt = mqtt
        except ImportError:
            self.logger.error("paho-mqtt not installed. Install with: pip install paho-mqtt")
            self.mqtt = None
    
    async def start(self) -> bool:
        """Start MQTT connection and subscription."""
        if not self.mqtt:
            self.logger.error("MQTT client not available")
            return False
        
        try:
            self.logger.info(f"Starting MQTT sensor collector: {self.config.collector_id}")
            
            if self.running:
                self.logger.warning("Collector already running")
                return True
            
            self.stats.connection_status = ConnectionStatus.CONNECTING
            self.stats.uptime_start = datetime.now()
            
            # Create MQTT client
            self.client = self.mqtt.Client()
            self.client.on_connect = self._on_connect
            self.client.on_message = self._on_message
            self.client.on_disconnect = self._on_disconnect
            
            # Set authentication if provided
            if self.username and self.password:
                self.client.username_pw_set(self.username, self.password)
            
            # Connect to broker
            self.client.connect(self.broker_host, self.broker_port, 60)
            
            # Start MQTT loop in background
            self.client.loop_start()
            
            # Start message processor thread
            self.running = True
            self.processor_thread = threading.Thread(target=self._process_messages)
            self.processor_thread.start()
            
            self.logger.info(f"MQTT sensor collector started: {self.config.collector_id}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to start MQTT collector: {str(e)}")
            self.stats.connection_status = ConnectionStatus.ERROR
            return False
    
    async def stop(self) -> bool:
        """Stop MQTT connection."""
        try:
            self.logger.info(f"Stopping MQTT sensor collector: {self.config.collector_id}")
            
            self.running = False
            
            if self.client:
                self.client.loop_stop()
                self.client.disconnect()
            
            if self.processor_thread:
                self.processor_thread.join(timeout=5.0)
            
            self.stats.connection_status = ConnectionStatus.DISCONNECTED
            
            self.logger.info(f"MQTT sensor collector stopped: {self.config.collector_id}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to stop MQTT collector: {str(e)}")
            return False
    
    def get_status(self) -> ConnectionStatus:
        """Get current connection status."""
        return self.stats.connection_status
    
    def get_stats(self) -> CollectorStats:
        """Get collector statistics."""
        return self.stats
    
    def _on_connect(self, client, userdata, flags, rc):
        """MQTT connection callback."""
        if rc == 0:
            self.logger.info("MQTT connected successfully")
            self.stats.connection_status = ConnectionStatus.CONNECTED
            
            # Subscribe to topics
            for topic in self.topics:
                client.subscribe(topic)
                self.logger.info(f"Subscribed to MQTT topic: {topic}")
        else:
            self.logger.error(f"MQTT connection failed with code {rc}")
            self.stats.connection_status = ConnectionStatus.ERROR
    
    def _on_message(self, client, userdata, msg):
        """MQTT message callback."""
        try:
            self.stats.messages_received += 1
            self.stats.last_message_time = datetime.now()
            
            # Add message to processing queue
            if not self.message_queue.full():
                self.message_queue.put((msg.topic, msg.payload.decode('utf-8')))
            else:
                self.logger.warning("Message queue full, dropping message")
                self.stats.messages_failed += 1
                
        except Exception as e:
            self.logger.error(f"Error handling MQTT message: {str(e)}")
            self.stats.messages_failed += 1
    
    def _on_disconnect(self, client, userdata, rc):
        """MQTT disconnect callback."""
        self.logger.warning(f"MQTT disconnected with code {rc}")
        self.stats.connection_status = ConnectionStatus.DISCONNECTED
    
    def _process_messages(self):
        """Process MQTT messages from queue."""
        batch = []
        last_flush = time.time()
        
        while self.running:
            try:
                # Get message from queue with timeout
                try:
                    topic, payload = self.message_queue.get(timeout=1.0)
                    message_data = json.loads(payload)
                    
                    # Parse sensor data from MQTT message
                    sensor_readings = self._parse_mqtt_message(topic, message_data)
                    batch.extend(sensor_readings)
                    
                except queue.Empty:
                    pass
                except json.JSONDecodeError as e:
                    self.logger.error(f"Invalid JSON in MQTT message: {str(e)}")
                    self.stats.messages_failed += 1
                
                # Flush batch if size or time threshold reached
                current_time = time.time()
                if (len(batch) >= self.config.batch_size or 
                    current_time - last_flush >= self.config.flush_interval):
                    
                    if batch and self.data_callback:
                        self.data_callback(batch)
                        self.stats.messages_processed += len(batch)
                    
                    batch = []
                    last_flush = current_time
                
            except Exception as e:
                self.logger.error(f"Error processing MQTT messages: {str(e)}")
    
    def _parse_mqtt_message(self, topic: str, data: Dict[str, Any]) -> List[SensorReading]:
        """Parse MQTT message into sensor readings."""
        readings = []
        
        try:
            # Extract sensor ID from topic (e.g., sensors/sensor123/data -> sensor123)
            topic_parts = topic.split('/')
            sensor_id = topic_parts[1] if len(topic_parts) > 1 else "unknown"
            
            # Handle different MQTT message formats
            if isinstance(data, list):
                # Multiple readings in one message
                for reading_data in data:
                    reading = self._create_sensor_reading_from_mqtt(reading_data, sensor_id)
                    if reading:
                        readings.append(reading)
            else:
                # Single reading
                reading = self._create_sensor_reading_from_mqtt(data, sensor_id)
                if reading:
                    readings.append(reading)
        
        except Exception as e:
            self.logger.error(f"Failed to parse MQTT message: {str(e)}")
        
        return readings
    
    def _create_sensor_reading_from_mqtt(self, data: Dict[str, Any], sensor_id: str) -> Optional[SensorReading]:
        """Create SensorReading from MQTT message data."""
        try:
            # Parse timestamp
            timestamp_str = data.get('timestamp')
            if timestamp_str:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            else:
                timestamp = datetime.now()
            
            # Parse location
            location_data = data.get('location', {})
            location = Coordinate(
                latitude=float(location_data.get('lat', 0.0)),
                longitude=float(location_data.get('lon', 0.0)),
                elevation=location_data.get('elevation')
            )
            
            # Create sensor reading
            return SensorReading(
                sensor_id=sensor_id,
                timestamp=timestamp,
                location=location,
                measurement_type=data.get('type', 'unknown'),
                value=float(data.get('value', 0.0)),
                unit=data.get('unit', ''),
                quality_score=float(data.get('quality', 1.0))
            )
            
        except Exception as e:
            self.logger.error(f"Failed to create sensor reading from MQTT: {str(e)}")
            return None