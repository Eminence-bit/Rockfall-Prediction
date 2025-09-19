"""
Geospatial data models for DEM and drone imagery processing.
"""
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any
from enum import Enum
import numpy as np

from .core import Coordinate


class DEMFormat(Enum):
    """Supported DEM file formats."""
    GEOTIFF = "geotiff"
    ASCII_GRID = "ascii_grid"
    NETCDF = "netcdf"


class ImageFormat(Enum):
    """Supported image formats."""
    JPEG = "jpeg"
    PNG = "png"
    TIFF = "tiff"


@dataclass
class DEMMetadata:
    """Metadata for Digital Elevation Model."""
    coordinate_system: str  # e.g., "EPSG:4326"
    resolution: float  # meters per pixel
    bounds: Dict[str, float]  # min_lat, max_lat, min_lon, max_lon
    nodata_value: Optional[float] = None
    units: str = "meters"
    creation_date: Optional[datetime] = None
    source: Optional[str] = None


@dataclass
class DEMData:
    """Processed Digital Elevation Model data."""
    elevation_array: np.ndarray
    metadata: DEMMetadata
    file_path: str
    processing_timestamp: datetime
    checksum: str


@dataclass
class SlopeStabilityIndicators:
    """Slope stability indicators extracted from DEM."""
    location: Coordinate
    slope_angle: float  # degrees
    aspect: float  # degrees (0-360)
    curvature: float  # plan curvature
    profile_curvature: float
    roughness: float
    elevation: float
    local_relief: float  # elevation difference in neighborhood
    slope_length: float
    convergence_index: float
    topographic_wetness_index: float


@dataclass
class DroneImageMetadata:
    """Metadata for drone imagery."""
    capture_timestamp: datetime
    location: Coordinate
    altitude: float  # meters above ground level
    camera_settings: Dict[str, Any]  # ISO, shutter speed, etc.
    flight_parameters: Dict[str, Any]  # speed, heading, etc.
    image_format: ImageFormat
    resolution: Tuple[int, int]  # width, height in pixels
    ground_sample_distance: Optional[float] = None  # cm/pixel
    overlap_percentage: Optional[float] = None


@dataclass
class DroneImage:
    """Processed drone image data."""
    image_array: np.ndarray
    metadata: DroneImageMetadata
    file_path: str
    processing_timestamp: datetime
    checksum: str


@dataclass
class ChangeDetectionResult:
    """Results from change detection analysis."""
    location: Coordinate
    change_magnitude: float  # 0-1 scale
    change_type: str  # "surface_deformation", "vegetation_change", "erosion", etc.
    confidence: float  # 0-1
    affected_area: float  # square meters
    change_vector: Tuple[float, float]  # x, y displacement in meters
    detection_timestamp: datetime
    reference_image_date: datetime
    comparison_image_date: datetime


@dataclass
class SurfaceDeformationAnalysis:
    """Surface deformation analysis results."""
    location: Coordinate
    displacement_magnitude: float  # millimeters
    displacement_direction: float  # degrees
    deformation_rate: float  # mm/day
    confidence: float  # 0-1
    analysis_method: str  # "optical_flow", "feature_matching", etc.
    temporal_baseline: float  # days between images
    spatial_coherence: float  # 0-1


@dataclass
class ImagePreprocessingResult:
    """Results from image preprocessing pipeline."""
    processed_image: np.ndarray
    original_shape: Tuple[int, int]
    preprocessing_steps: List[str]
    quality_metrics: Dict[str, float]
    feature_descriptors: Optional[np.ndarray] = None
    keypoints: Optional[List[Tuple[float, float]]] = None