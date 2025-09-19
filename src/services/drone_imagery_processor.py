"""
Drone imagery processing service for change detection and surface deformation analysis.
"""
import logging
import hashlib
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any
from pathlib import Path

import numpy as np
import cv2
from PIL import Image, ExifTags
from PIL.ExifTags import TAGS

from ..models.core import Coordinate
from ..models.geospatial import (
    DroneImage, DroneImageMetadata, ImageFormat, ChangeDetectionResult,
    SurfaceDeformationAnalysis, ImagePreprocessingResult
)


class DroneImageProcessingError(Exception):
    """Custom exception for drone image processing errors."""
    pass


class DroneImageryProcessor:
    """Service for processing drone imagery and extracting surface change information."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        
        # Processing parameters
        self.target_size = (1024, 1024)  # Standard size for processing
        self.change_threshold = 0.1  # Minimum change magnitude to report
        self.feature_detector = cv2.SIFT_create()  # Feature detector for matching
        self.optical_flow_params = {
            'pyr_scale': 0.5,
            'levels': 3,
            'winsize': 15,
            'iterations': 3,
            'poly_n': 5,
            'poly_sigma': 1.2,
            'flags': 0
        } 
   
    def process_drone_image(
        self, 
        image_path: str, 
        coordinate: Coordinate,
        metadata: Optional[Dict[str, Any]] = None
    ) -> DroneImage:
        """
        Process drone image and extract metadata.
        
        Args:
            image_path: Path to drone image file
            coordinate: GPS coordinate where image was captured
            metadata: Additional metadata (optional)
            
        Returns:
            DroneImage object with processed data and metadata
            
        Raises:
            DroneImageProcessingError: If image cannot be processed
        """
        try:
            self.logger.info(f"Processing drone image: {image_path}")
            
            if not Path(image_path).exists():
                raise DroneImageProcessingError(f"Image file not found: {image_path}")
            
            # Load and process image
            image_array = self._load_image(image_path)
            
            # Extract EXIF metadata
            exif_metadata = self._extract_exif_metadata(image_path)
            
            # Create image metadata
            image_metadata = self._create_image_metadata(
                image_path, coordinate, exif_metadata, metadata
            )
            
            # Calculate file checksum
            checksum = self._calculate_file_checksum(image_path)
            
            drone_image = DroneImage(
                image_array=image_array,
                metadata=image_metadata,
                file_path=image_path,
                processing_timestamp=datetime.now(),
                checksum=checksum
            )
            
            self.logger.info(f"Image processing completed. Shape: {image_array.shape}")
            
            return drone_image
            
        except Exception as e:
            raise DroneImageProcessingError(f"Failed to process drone image: {str(e)}")    

    def preprocess_for_ml(self, drone_image: DroneImage) -> ImagePreprocessingResult:
        """
        Preprocess image for ML feature extraction.
        
        Args:
            drone_image: Processed drone image
            
        Returns:
            ImagePreprocessingResult with preprocessed data
        """
        try:
            self.logger.info("Preprocessing image for ML feature extraction")
            
            original_shape = drone_image.image_array.shape[:2]
            processed_image = drone_image.image_array.copy()
            preprocessing_steps = []
            
            # 1. Resize to target size
            if processed_image.shape[:2] != self.target_size:
                processed_image = cv2.resize(processed_image, self.target_size)
                preprocessing_steps.append("resize")
            
            # 2. Noise reduction
            processed_image = cv2.bilateralFilter(processed_image, 9, 75, 75)
            preprocessing_steps.append("bilateral_filter")
            
            # 3. Histogram equalization for better contrast
            if len(processed_image.shape) == 3:
                # Convert to LAB color space for better histogram equalization
                lab = cv2.cvtColor(processed_image, cv2.COLOR_BGR2LAB)
                lab[:, :, 0] = cv2.equalizeHist(lab[:, :, 0])
                processed_image = cv2.cvtColor(lab, cv2.COLOR_LAB2BGR)
                preprocessing_steps.append("histogram_equalization")
            else:
                processed_image = cv2.equalizeHist(processed_image)
                preprocessing_steps.append("histogram_equalization")
            
            # 4. Edge enhancement
            kernel = np.array([[-1,-1,-1], [-1,9,-1], [-1,-1,-1]])
            processed_image = cv2.filter2D(processed_image, -1, kernel)
            preprocessing_steps.append("edge_enhancement")
            
            # 5. Extract features for ML
            feature_descriptors, keypoints = self._extract_features(processed_image)
            
            # 6. Calculate quality metrics
            quality_metrics = self._calculate_quality_metrics(processed_image, drone_image.image_array)
            
            result = ImagePreprocessingResult(
                processed_image=processed_image,
                original_shape=original_shape,
                preprocessing_steps=preprocessing_steps,
                quality_metrics=quality_metrics,
                feature_descriptors=feature_descriptors,
                keypoints=keypoints
            )
            
            self.logger.info(f"ML preprocessing completed. Steps: {preprocessing_steps}")
            
            return result
            
        except Exception as e:
            raise DroneImageProcessingError(f"Failed to preprocess image for ML: {str(e)}")    

    def _load_image(self, image_path: str) -> np.ndarray:
        """Load image from file path."""
        try:
            # Try loading with OpenCV first
            image = cv2.imread(image_path)
            if image is None:
                # Fallback to PIL
                pil_image = Image.open(image_path)
                image = cv2.cvtColor(np.array(pil_image), cv2.COLOR_RGB2BGR)
            
            return image
            
        except Exception as e:
            raise DroneImageProcessingError(f"Failed to load image {image_path}: {str(e)}")
    
    def _extract_exif_metadata(self, image_path: str) -> Dict[str, Any]:
        """Extract EXIF metadata from image."""
        try:
            image = Image.open(image_path)
            exif_data = {}
            
            if hasattr(image, '_getexif'):
                exif = image._getexif()
                if exif is not None:
                    for tag_id, value in exif.items():
                        tag = TAGS.get(tag_id, tag_id)
                        exif_data[tag] = value
            
            return exif_data
            
        except Exception as e:
            self.logger.warning(f"Failed to extract EXIF data: {str(e)}")
            return {}
    
    def _create_image_metadata(
        self, 
        image_path: str, 
        coordinate: Coordinate, 
        exif_data: Dict[str, Any],
        additional_metadata: Optional[Dict[str, Any]]
    ) -> DroneImageMetadata:
        """Create image metadata from available information."""
        
        # Extract timestamp
        capture_timestamp = datetime.now()
        if 'DateTime' in exif_data:
            try:
                capture_timestamp = datetime.strptime(exif_data['DateTime'], '%Y:%m:%d %H:%M:%S')
            except:
                pass
        
        # Extract camera settings
        camera_settings = {}
        if 'ISOSpeedRatings' in exif_data:
            camera_settings['iso'] = exif_data['ISOSpeedRatings']
        if 'ExposureTime' in exif_data:
            camera_settings['shutter_speed'] = exif_data['ExposureTime']
        if 'FNumber' in exif_data:
            camera_settings['aperture'] = exif_data['FNumber']
        
        # Get image dimensions
        with Image.open(image_path) as img:
            width, height = img.size
        
        # Determine format
        image_format = ImageFormat.JPEG
        if image_path.lower().endswith('.png'):
            image_format = ImageFormat.PNG
        elif image_path.lower().endswith('.tiff') or image_path.lower().endswith('.tif'):
            image_format = ImageFormat.TIFF
        
        # Extract flight parameters from additional metadata
        flight_parameters = {}
        if additional_metadata:
            flight_parameters = additional_metadata.get('flight_parameters', {})
        
        return DroneImageMetadata(
            capture_timestamp=capture_timestamp,
            location=coordinate,
            altitude=additional_metadata.get('altitude', 0.0) if additional_metadata else 0.0,
            camera_settings=camera_settings,
            flight_parameters=flight_parameters,
            image_format=image_format,
            resolution=(width, height),
            ground_sample_distance=additional_metadata.get('ground_sample_distance') if additional_metadata else None,
            overlap_percentage=additional_metadata.get('overlap_percentage') if additional_metadata else None
        )
    
    def _extract_features(self, image: np.ndarray) -> Tuple[Optional[np.ndarray], Optional[List[Tuple[float, float]]]]:
        """Extract SIFT features from image."""
        try:
            gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY) if len(image.shape) == 3 else image
            
            keypoints, descriptors = self.feature_detector.detectAndCompute(gray, None)
            
            # Convert keypoints to coordinate tuples
            keypoint_coords = [(kp.pt[0], kp.pt[1]) for kp in keypoints] if keypoints else None
            
            return descriptors, keypoint_coords
            
        except Exception as e:
            self.logger.warning(f"Failed to extract features: {str(e)}")
            return None, None
    
    def _calculate_quality_metrics(self, processed_image: np.ndarray, original_image: np.ndarray) -> Dict[str, float]:
        """Calculate image quality metrics."""
        try:
            metrics = {}
            
            # Convert to grayscale for analysis
            if len(processed_image.shape) == 3:
                gray_processed = cv2.cvtColor(processed_image, cv2.COLOR_BGR2GRAY)
                gray_original = cv2.cvtColor(original_image, cv2.COLOR_BGR2GRAY)
            else:
                gray_processed = processed_image
                gray_original = original_image
            
            # Sharpness (Laplacian variance)
            laplacian = cv2.Laplacian(gray_processed, cv2.CV_64F)
            metrics['sharpness'] = laplacian.var() / 10000.0  # Normalized
            
            # Contrast (standard deviation)
            metrics['contrast'] = np.std(gray_processed) / 255.0
            
            # Brightness (mean intensity)
            metrics['brightness'] = np.mean(gray_processed) / 255.0
            
            # Signal-to-noise ratio approximation
            signal = np.mean(gray_processed)
            noise = np.std(gray_processed - cv2.GaussianBlur(gray_processed, (5, 5), 0))
            metrics['snr'] = signal / (noise + 1e-6)
            
            return metrics
            
        except Exception as e:
            self.logger.warning(f"Failed to calculate quality metrics: {str(e)}")
            return {'sharpness': 0.5, 'contrast': 0.5, 'brightness': 0.5, 'snr': 1.0}
    
    def _calculate_file_checksum(self, file_path: str) -> str:
        """Calculate MD5 checksum of file."""
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()