"""
Unit tests for DEM and drone imagery processing services.
"""
import unittest
from unittest.mock import Mock, patch, MagicMock
import numpy as np
import tempfile
import os
from datetime import datetime
from pathlib import Path

from src.models.core import Coordinate
from src.models.geospatial import (
    DEMData, DEMMetadata, DroneImage, DroneImageMetadata, ImageFormat,
    SlopeStabilityIndicators, ChangeDetectionResult, ImagePreprocessingResult
)
from src.services.dem_processor import DEMProcessor, DEMProcessingError
from src.services.drone_imagery_processor import DroneImageryProcessor, DroneImageProcessingError


class TestDEMProcessor(unittest.TestCase):
    """Test cases for DEM processing functionality."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.processor = DEMProcessor()
        self.test_coordinate = Coordinate(latitude=45.0, longitude=-120.0, elevation=1000.0)
        
        # Create mock elevation data
        self.mock_elevation = np.random.rand(100, 100) * 1000  # 100x100 elevation grid
        
        # Create mock DEM metadata
        self.mock_metadata = DEMMetadata(
            coordinate_system="EPSG:4326",
            resolution=10.0,
            bounds={
                'min_lon': -120.5,
                'max_lon': -119.5,
                'min_lat': 44.5,
                'max_lat': 45.5
            },
            nodata_value=-9999,
            units="meters",
            creation_date=datetime.now(),
            source="test_dem.tif"
        )
    
    @patch('rasterio.open')
    def test_parse_dem_file_success(self, mock_rasterio_open):
        """Test successful DEM file parsing."""
        # Mock rasterio dataset
        mock_dataset = MagicMock()
        mock_dataset.read.return_value = self.mock_elevation
        mock_dataset.bounds = MagicMock()
        mock_dataset.bounds.left = -120.5
        mock_dataset.bounds.right = -119.5
        mock_dataset.bounds.bottom = 44.5
        mock_dataset.bounds.top = 45.5
        mock_dataset.transform = [10.0, 0, -120.5, 0, -10.0, 45.5]
        mock_dataset.crs.to_string.return_value = "EPSG:4326"
        mock_dataset.nodata = -9999
        
        mock_rasterio_open.return_value.__enter__.return_value = mock_dataset
        
        # Create temporary test file
        with tempfile.NamedTemporaryFile(suffix='.tif', delete=False) as tmp_file:
            tmp_path = tmp_file.name
        
        try:
            result = self.processor.parse_dem_file(tmp_path)
            
            self.assertIsInstance(result, DEMData)
            self.assertEqual(result.elevation_array.shape, self.mock_elevation.shape)
            self.assertEqual(result.metadata.coordinate_system, "EPSG:4326")
            self.assertEqual(result.metadata.resolution, 10.0)
            self.assertIsNotNone(result.checksum)
            
        finally:
            os.unlink(tmp_path)
    
    def test_parse_dem_file_not_found(self):
        """Test DEM file parsing with non-existent file."""
        with self.assertRaises(DEMProcessingError):
            self.processor.parse_dem_file("non_existent_file.tif")
    
    def test_extract_slope_stability_indicators(self):
        """Test extraction of slope stability indicators."""
        # Create mock DEM data
        dem_data = DEMData(
            elevation_array=self.mock_elevation,
            metadata=self.mock_metadata,
            file_path="test.tif",
            processing_timestamp=datetime.now(),
            checksum="test_checksum"
        )
        
        coordinates = [
            Coordinate(latitude=45.0, longitude=-120.0),
            Coordinate(latitude=44.8, longitude=-119.8)
        ]
        
        indicators = self.processor.extract_slope_stability_indicators(dem_data, coordinates)
        
        self.assertIsInstance(indicators, list)
        self.assertGreater(len(indicators), 0)
        
        for indicator in indicators:
            self.assertIsInstance(indicator, SlopeStabilityIndicators)
            self.assertIsInstance(indicator.slope_angle, float)
            self.assertIsInstance(indicator.aspect, float)
            self.assertIsInstance(indicator.curvature, float)
            self.assertGreaterEqual(indicator.slope_angle, 0)
            self.assertGreaterEqual(indicator.aspect, 0)
            self.assertLessEqual(indicator.aspect, 360)
    
    def test_calculate_slope_aspect(self):
        """Test slope and aspect calculation."""
        # Create simple test elevation data
        test_elevation = np.array([
            [100, 110, 120],
            [105, 115, 125],
            [110, 120, 130]
        ], dtype=float)
        
        slope, aspect = self.processor._calculate_slope_aspect(test_elevation, 10.0)
        
        self.assertEqual(slope.shape, test_elevation.shape)
        self.assertEqual(aspect.shape, test_elevation.shape)
        self.assertTrue(np.all(slope >= 0))
        self.assertTrue(np.all(aspect >= 0))
        self.assertTrue(np.all(aspect <= 360))
    
    def test_coord_to_indices(self):
        """Test coordinate to array indices conversion."""
        coord = Coordinate(latitude=45.0, longitude=-120.0)
        row, col = self.processor._coord_to_indices(coord, self.mock_metadata)
        
        self.assertIsInstance(row, int)
        self.assertIsInstance(col, int)
        self.assertGreaterEqual(row, 0)
        self.assertGreaterEqual(col, 0)
    
    def test_is_valid_index(self):
        """Test index validation."""
        shape = (100, 100)
        
        # Valid indices
        self.assertTrue(self.processor._is_valid_index(50, 50, shape))
        self.assertTrue(self.processor._is_valid_index(0, 0, shape))
        self.assertTrue(self.processor._is_valid_index(99, 99, shape))
        
        # Invalid indices
        self.assertFalse(self.processor._is_valid_index(-1, 50, shape))
        self.assertFalse(self.processor._is_valid_index(50, -1, shape))
        self.assertFalse(self.processor._is_valid_index(100, 50, shape))
        self.assertFalse(self.processor._is_valid_index(50, 100, shape))


class TestDroneImageryProcessor(unittest.TestCase):
    """Test cases for drone imagery processing functionality."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.processor = DroneImageryProcessor()
        self.test_coordinate = Coordinate(latitude=45.0, longitude=-120.0, elevation=1000.0)
        
        # Create mock image data
        self.mock_image = np.random.randint(0, 255, (1024, 1024, 3), dtype=np.uint8)
        
        # Create mock metadata
        self.mock_metadata = DroneImageMetadata(
            capture_timestamp=datetime.now(),
            location=self.test_coordinate,
            altitude=100.0,
            camera_settings={'iso': 100, 'shutter_speed': 0.001, 'aperture': 2.8},
            flight_parameters={'speed': 10.0, 'heading': 90.0},
            image_format=ImageFormat.JPEG,
            resolution=(1024, 1024),
            ground_sample_distance=2.5,
            overlap_percentage=80.0
        )
    
    @patch('cv2.imread')
    @patch('PIL.Image.open')
    def test_process_drone_image_success(self, mock_pil_open, mock_cv2_imread):
        """Test successful drone image processing."""
        # Mock OpenCV image loading
        mock_cv2_imread.return_value = self.mock_image
        
        # Mock PIL image for EXIF extraction
        mock_pil_image = MagicMock()
        mock_pil_image._getexif.return_value = {
            'DateTime': '2023:01:01 12:00:00',
            'ISOSpeedRatings': 100,
            'ExposureTime': 0.001,
            'FNumber': 2.8
        }
        mock_pil_image.size = (1024, 1024)
        mock_pil_open.return_value = mock_pil_image
        mock_pil_open.return_value.__enter__.return_value = mock_pil_image
        
        # Create temporary test file
        with tempfile.NamedTemporaryFile(suffix='.jpg', delete=False) as tmp_file:
            tmp_path = tmp_file.name
        
        try:
            result = self.processor.process_drone_image(
                tmp_path, 
                self.test_coordinate,
                {'altitude': 100.0, 'ground_sample_distance': 2.5}
            )
            
            self.assertIsInstance(result, DroneImage)
            self.assertEqual(result.image_array.shape, self.mock_image.shape)
            self.assertEqual(result.metadata.location, self.test_coordinate)
            self.assertIsNotNone(result.checksum)
            
        finally:
            os.unlink(tmp_path)
    
    def test_process_drone_image_not_found(self):
        """Test drone image processing with non-existent file."""
        with self.assertRaises(DroneImageProcessingError):
            self.processor.process_drone_image(
                "non_existent_image.jpg", 
                self.test_coordinate
            )
    
    def test_preprocess_for_ml(self):
        """Test image preprocessing for ML."""
        drone_image = DroneImage(
            image_array=self.mock_image,
            metadata=self.mock_metadata,
            file_path="test.jpg",
            processing_timestamp=datetime.now(),
            checksum="test_checksum"
        )
        
        result = self.processor.preprocess_for_ml(drone_image)
        
        self.assertIsInstance(result, ImagePreprocessingResult)
        self.assertEqual(result.processed_image.shape[:2], self.processor.target_size)
        self.assertIsInstance(result.preprocessing_steps, list)
        self.assertGreater(len(result.preprocessing_steps), 0)
        self.assertIsInstance(result.quality_metrics, dict)
        self.assertIn('sharpness', result.quality_metrics)
        self.assertIn('contrast', result.quality_metrics)
    
    @patch('cv2.SIFT_create')
    def test_extract_features(self, mock_sift_create):
        """Test feature extraction from image."""
        # Mock SIFT detector
        mock_detector = MagicMock()
        mock_keypoint = MagicMock()
        mock_keypoint.pt = (100.0, 200.0)
        mock_detector.detectAndCompute.return_value = ([mock_keypoint], np.random.rand(1, 128))
        mock_sift_create.return_value = mock_detector
        
        # Create new processor to use mocked detector
        processor = DroneImageryProcessor()
        
        descriptors, keypoints = processor._extract_features(self.mock_image)
        
        self.assertIsNotNone(descriptors)
        self.assertIsNotNone(keypoints)
        self.assertIsInstance(keypoints, list)
        self.assertEqual(len(keypoints), 1)
        self.assertEqual(keypoints[0], (100.0, 200.0))
    
    def test_calculate_quality_metrics(self):
        """Test image quality metrics calculation."""
        metrics = self.processor._calculate_quality_metrics(self.mock_image, self.mock_image)
        
        self.assertIsInstance(metrics, dict)
        self.assertIn('sharpness', metrics)
        self.assertIn('contrast', metrics)
        self.assertIn('brightness', metrics)
        self.assertIn('snr', metrics)
        
        # Check that all metrics are reasonable values
        for key, value in metrics.items():
            self.assertIsInstance(value, float)
            self.assertGreaterEqual(value, 0)
    
    def test_load_image_opencv_success(self):
        """Test image loading with OpenCV."""
        with patch('cv2.imread') as mock_imread:
            mock_imread.return_value = self.mock_image
            
            result = self.processor._load_image("test.jpg")
            
            np.testing.assert_array_equal(result, self.mock_image)
    
    @patch('cv2.imread')
    @patch('PIL.Image.open')
    def test_load_image_pil_fallback(self, mock_pil_open, mock_cv2_imread):
        """Test image loading fallback to PIL."""
        # Mock OpenCV failure
        mock_cv2_imread.return_value = None
        
        # Mock PIL success
        mock_pil_image = MagicMock()
        mock_pil_image.__array__ = lambda: self.mock_image[:, :, ::-1]  # RGB to BGR
        mock_pil_open.return_value = mock_pil_image
        
        with patch('numpy.array', return_value=self.mock_image[:, :, ::-1]):
            with patch('cv2.cvtColor', return_value=self.mock_image):
                result = self.processor._load_image("test.jpg")
                
                np.testing.assert_array_equal(result, self.mock_image)
    
    def test_extract_exif_metadata_success(self):
        """Test EXIF metadata extraction."""
        with patch('PIL.Image.open') as mock_open:
            mock_image = MagicMock()
            mock_image._getexif.return_value = {
                272: 'Test Camera',  # Model
                306: '2023:01:01 12:00:00',  # DateTime
                34855: 100  # ISOSpeedRatings
            }
            mock_open.return_value = mock_image
            
            with patch('PIL.ExifTags.TAGS', {272: 'Model', 306: 'DateTime', 34855: 'ISOSpeedRatings'}):
                result = self.processor._extract_exif_metadata("test.jpg")
                
                self.assertIsInstance(result, dict)
                self.assertEqual(result['Model'], 'Test Camera')
                self.assertEqual(result['DateTime'], '2023:01:01 12:00:00')
                self.assertEqual(result['ISOSpeedRatings'], 100)
    
    def test_extract_exif_metadata_no_exif(self):
        """Test EXIF metadata extraction when no EXIF data exists."""
        with patch('PIL.Image.open') as mock_open:
            mock_image = MagicMock()
            mock_image._getexif.return_value = None
            mock_open.return_value = mock_image
            
            result = self.processor._extract_exif_metadata("test.jpg")
            
            self.assertIsInstance(result, dict)
            self.assertEqual(len(result), 0)
    
    def test_create_image_metadata(self):
        """Test image metadata creation."""
        exif_data = {
            'DateTime': '2023:01:01 12:00:00',
            'ISOSpeedRatings': 100,
            'ExposureTime': 0.001,
            'FNumber': 2.8
        }
        
        additional_metadata = {
            'altitude': 100.0,
            'ground_sample_distance': 2.5,
            'flight_parameters': {'speed': 10.0, 'heading': 90.0}
        }
        
        with patch('PIL.Image.open') as mock_open:
            mock_image = MagicMock()
            mock_image.size = (1024, 1024)
            mock_open.return_value.__enter__.return_value = mock_image
            
            result = self.processor._create_image_metadata(
                "test.jpg", 
                self.test_coordinate, 
                exif_data, 
                additional_metadata
            )
            
            self.assertIsInstance(result, DroneImageMetadata)
            self.assertEqual(result.location, self.test_coordinate)
            self.assertEqual(result.altitude, 100.0)
            self.assertEqual(result.ground_sample_distance, 2.5)
            self.assertEqual(result.camera_settings['iso'], 100)
            self.assertEqual(result.flight_parameters['speed'], 10.0)
    
    def test_calculate_file_checksum(self):
        """Test file checksum calculation."""
        # Create temporary test file with known content
        test_content = b"test file content for checksum"
        
        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            tmp_file.write(test_content)
            tmp_path = tmp_file.name
        
        try:
            checksum = self.processor._calculate_file_checksum(tmp_path)
            
            self.assertIsInstance(checksum, str)
            self.assertEqual(len(checksum), 32)  # MD5 hash length
            
            # Verify checksum is consistent
            checksum2 = self.processor._calculate_file_checksum(tmp_path)
            self.assertEqual(checksum, checksum2)
            
        finally:
            os.unlink(tmp_path)


if __name__ == '__main__':
    unittest.main()