"""
Example demonstrating data ingestion service usage with validation and error handling.
"""
import logging
from datetime import datetime, timedelta
from typing import List

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.models.core import SensorReading, WeatherData, Coordinate
from src.services.data_ingestion import DataIngestionService
from src.services.error_handling import ErrorHandler, ErrorSeverity


def setup_logging():
    """Set up logging configuration."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    return logging.getLogger(__name__)


def create_sample_sensor_data() -> List[SensorReading]:
    """Create sample sensor readings for demonstration."""
    base_coordinate = Coordinate(latitude=45.0, longitude=-122.0, elevation=100.0)
    
    return [
        SensorReading(
            sensor_id="DISP_001",
            timestamp=datetime.now() - timedelta(minutes=5),
            location=base_coordinate,
            measurement_type="displacement",
            value=2.5,
            unit="mm",
            quality_score=0.95
        ),
        SensorReading(
            sensor_id="STRAIN_001",
            timestamp=datetime.now() - timedelta(minutes=3),
            location=Coordinate(45.1, -122.1, 105.0),
            measurement_type="strain",
            value=0.0015,
            unit="strain",
            quality_score=0.88
        ),
        SensorReading(
            sensor_id="PORE_001",
            timestamp=datetime.now() - timedelta(minutes=1),
            location=Coordinate(45.05, -122.05, 98.0),
            measurement_type="pore_pressure",
            value=150.0,
            unit="kPa",
            quality_score=0.92
        ),
        # Invalid sensor reading for demonstration
        SensorReading(
            sensor_id="",  # Invalid empty ID
            timestamp=datetime.now() + timedelta(hours=1),  # Future timestamp
            location=base_coordinate,
            measurement_type="invalid_type",
            value=5000.0,  # Out of range
            unit="mm",
            quality_score=1.5  # Invalid quality score
        )
    ]


def create_sample_weather_data() -> WeatherData:
    """Create sample weather data for demonstration."""
    return WeatherData(
        timestamp=datetime.now() - timedelta(minutes=10),
        location=Coordinate(45.0, -122.0),
        rainfall=5.2,
        temperature=18.5,
        vibration=1.8,
        wind_speed=12.0,
        humidity=68.0
    )


def demonstrate_data_ingestion():
    """Demonstrate complete data ingestion workflow."""
    logger = setup_logging()
    logger.info("Starting data ingestion demonstration")
    
    # Initialize services
    error_handler = ErrorHandler(logger)
    ingestion_service = DataIngestionService(logger)
    
    # 1. Demonstrate DEM data ingestion
    logger.info("\n=== DEM Data Ingestion ===")
    dem_metadata = {
        'coordinate_system': 'WGS84',
        'resolution': 1.0,
        'bounds': {
            'min_lat': 44.0,
            'max_lat': 46.0,
            'min_lon': -123.0,
            'max_lon': -121.0
        }
    }
    
    success = ingestion_service.ingest_dem_data("/path/to/mine_dem.tif", dem_metadata)
    logger.info(f"DEM ingestion result: {'SUCCESS' if success else 'FAILED'}")
    
    # 2. Demonstrate drone imagery ingestion
    logger.info("\n=== Drone Imagery Ingestion ===")
    sample_images = [b"fake_image_data_1", b"fake_image_data_2", b"fake_image_data_3"]
    image_coordinates = [
        Coordinate(45.0, -122.0, 100.0),
        Coordinate(45.01, -122.01, 102.0),
        Coordinate(45.02, -122.02, 98.0)
    ]
    
    success = ingestion_service.ingest_drone_imagery(sample_images, image_coordinates)
    logger.info(f"Drone imagery ingestion result: {'SUCCESS' if success else 'FAILED'}")
    
    # 3. Demonstrate sensor data ingestion with mixed validity
    logger.info("\n=== Sensor Data Ingestion ===")
    sensor_readings = create_sample_sensor_data()
    
    success = ingestion_service.ingest_sensor_data(sensor_readings)
    logger.info(f"Sensor data ingestion result: {'SUCCESS' if success else 'FAILED'}")
    
    # 4. Demonstrate environmental data ingestion
    logger.info("\n=== Environmental Data Ingestion ===")
    weather_data = create_sample_weather_data()
    
    success = ingestion_service.ingest_environmental_data(weather_data)
    logger.info(f"Environmental data ingestion result: {'SUCCESS' if success else 'FAILED'}")
    
    # 5. Display ingestion statistics
    logger.info("\n=== Ingestion Statistics ===")
    stats = ingestion_service.get_ingestion_stats()
    logger.info(f"Total records processed: {stats['total_records']}")
    logger.info(f"Records accepted: {stats['accepted_records']}")
    logger.info(f"Records rejected: {stats['rejected_records']}")
    logger.info(f"Success rate: {stats['accepted_records']/stats['total_records']*100:.1f}%")
    logger.info(f"Last ingestion: {stats['last_ingestion']}")
    
    # 6. Display error summary
    logger.info("\n=== Error Summary ===")
    error_summary = error_handler.get_error_summary(hours=1)
    logger.info(f"Total errors in last hour: {error_summary['total_errors']}")
    logger.info(f"Errors by severity: {error_summary['by_severity']}")
    logger.info(f"Errors by type: {error_summary['by_type']}")
    logger.info(f"Unresolved errors: {error_summary['unresolved_count']}")
    
    return stats, error_summary


def demonstrate_error_handling():
    """Demonstrate error handling and recovery mechanisms."""
    logger = setup_logging()
    logger.info("\n=== Error Handling Demonstration ===")
    
    error_handler = ErrorHandler(logger)
    
    # Simulate various error scenarios
    def failing_operation():
        raise ConnectionError("Database connection failed")
    
    def intermittent_operation():
        import random
        if random.random() < 0.7:  # 70% chance of failure
            raise ValueError("Temporary service unavailable")
        return "Operation successful"
    
    # 1. Demonstrate retry mechanism
    logger.info("\n--- Retry Mechanism ---")
    try:
        result = error_handler.retry_with_policy(
            intermittent_operation, "network_error"
        )
        logger.info(f"Retry result: {result}")
    except Exception as e:
        logger.error(f"Operation failed after retries: {e}")
    
    # 2. Demonstrate circuit breaker
    logger.info("\n--- Circuit Breaker ---")
    circuit_breaker = error_handler.get_circuit_breaker("test_service")
    
    @circuit_breaker
    def unreliable_service():
        import random
        if random.random() < 0.8:  # 80% chance of failure
            raise RuntimeError("Service error")
        return "Service response"
    
    # Try the service multiple times to trigger circuit breaker
    for i in range(10):
        try:
            result = unreliable_service()
            logger.info(f"Call {i+1}: {result}")
        except Exception as e:
            logger.warning(f"Call {i+1} failed: {e}")
    
    # 3. Show final error summary
    logger.info("\n--- Final Error Summary ---")
    final_summary = error_handler.get_error_summary(hours=1)
    logger.info(f"Total errors recorded: {final_summary['total_errors']}")
    for error_type, count in final_summary['by_type'].items():
        logger.info(f"  {error_type}: {count}")


if __name__ == "__main__":
    # Run demonstrations
    print("=" * 60)
    print("ROCKFALL PREDICTION SYSTEM - DATA INGESTION DEMO")
    print("=" * 60)
    
    try:
        # Main data ingestion demonstration
        stats, error_summary = demonstrate_data_ingestion()
        
        # Error handling demonstration
        demonstrate_error_handling()
        
        print("\n" + "=" * 60)
        print("DEMONSTRATION COMPLETED SUCCESSFULLY")
        print("=" * 60)
        
    except Exception as e:
        print(f"\nDemonstration failed with error: {e}")
        import traceback
        traceback.print_exc()