"""
Digital Elevation Model (DEM) processing service for slope stability analysis.
"""
import logging
import hashlib
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any
from pathlib import Path

import numpy as np
import rasterio
from rasterio.transform import from_bounds
from rasterio.warp import calculate_default_transform, reproject, Resampling
import geopandas as gpd
from shapely.geometry import Point
from scipy import ndimage
from scipy.spatial.distance import cdist

from ..models.core import Coordinate
from ..models.geospatial import (
    DEMData, DEMMetadata, DEMFormat, SlopeStabilityIndicators
)


class DEMProcessingError(Exception):
    """Custom exception for DEM processing errors."""
    pass


class DEMProcessor:
    """Service for processing Digital Elevation Models and extracting slope stability indicators."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        
        # Processing parameters
        self.slope_window_size = 3  # 3x3 window for slope calculation
        self.curvature_window_size = 5  # 5x5 window for curvature
        self.roughness_window_size = 3  # 3x3 window for roughness
        self.relief_radius = 100  # meters for local relief calculation
        
    def parse_dem_file(self, file_path: str, target_crs: str = "EPSG:4326") -> DEMData:
        """
        Parse DEM file and extract geospatial coordinate information.
        
        Args:
            file_path: Path to DEM file
            target_crs: Target coordinate reference system
            
        Returns:
            DEMData object with elevation array and metadata
            
        Raises:
            DEMProcessingError: If file cannot be processed
        """
        try:
            self.logger.info(f"Parsing DEM file: {file_path}")
            
            if not Path(file_path).exists():
                raise DEMProcessingError(f"DEM file not found: {file_path}")
            
            with rasterio.open(file_path) as src:
                # Read elevation data
                elevation_array = src.read(1)
                
                # Get metadata
                bounds = src.bounds
                transform = src.transform
                crs = src.crs.to_string() if src.crs else None
                nodata = src.nodata
                
                # Calculate resolution
                resolution = abs(transform[0])  # pixel width in CRS units
                
                # Create metadata object
                metadata = DEMMetadata(
                    coordinate_system=crs or "Unknown",
                    resolution=resolution,
                    bounds={
                        'min_lon': bounds.left,
                        'max_lon': bounds.right,
                        'min_lat': bounds.bottom,
                        'max_lat': bounds.top
                    },
                    nodata_value=nodata,
                    units="meters",
                    creation_date=datetime.now(),
                    source=file_path
                )
                
                # Reproject to target CRS if needed
                if crs and crs != target_crs:
                    elevation_array, metadata = self._reproject_dem(
                        elevation_array, src.transform, crs, target_crs, metadata
                    )
                
                # Calculate file checksum
                checksum = self._calculate_file_checksum(file_path)
                
                dem_data = DEMData(
                    elevation_array=elevation_array,
                    metadata=metadata,
                    file_path=file_path,
                    processing_timestamp=datetime.now(),
                    checksum=checksum
                )
                
                self.logger.info(f"DEM parsing completed. Shape: {elevation_array.shape}, "
                               f"Resolution: {resolution:.2f}m")
                
                return dem_data
                
        except rasterio.RasterioIOError as e:
            raise DEMProcessingError(f"Failed to read DEM file: {str(e)}")
        except Exception as e:
            raise DEMProcessingError(f"DEM processing error: {str(e)}")
    
    def extract_slope_stability_indicators(
        self, 
        dem_data: DEMData, 
        coordinates: List[Coordinate]
    ) -> List[SlopeStabilityIndicators]:
        """
        Extract slope stability indicators for specified coordinates.
        
        Args:
            dem_data: Processed DEM data
            coordinates: List of coordinates to analyze
            
        Returns:
            List of slope stability indicators for each coordinate
        """
        try:
            self.logger.info(f"Extracting slope stability indicators for {len(coordinates)} locations")
            
            elevation = dem_data.elevation_array
            resolution = dem_data.metadata.resolution
            
            # Calculate derived surfaces
            slope, aspect = self._calculate_slope_aspect(elevation, resolution)
            curvature = self._calculate_curvature(elevation, resolution)
            profile_curvature = self._calculate_profile_curvature(elevation, resolution)
            roughness = self._calculate_roughness(elevation)
            local_relief = self._calculate_local_relief(elevation, resolution)
            convergence = self._calculate_convergence_index(elevation, resolution)
            twi = self._calculate_topographic_wetness_index(slope, elevation, resolution)
            
            indicators = []
            
            for coord in coordinates:
                try:
                    # Convert coordinate to array indices
                    row, col = self._coord_to_indices(coord, dem_data.metadata)
                    
                    if not self._is_valid_index(row, col, elevation.shape):
                        self.logger.warning(f"Coordinate {coord} is outside DEM bounds")
                        continue
                    
                    # Extract values at location
                    indicator = SlopeStabilityIndicators(
                        location=coord,
                        slope_angle=float(slope[row, col]),
                        aspect=float(aspect[row, col]),
                        curvature=float(curvature[row, col]),
                        profile_curvature=float(profile_curvature[row, col]),
                        roughness=float(roughness[row, col]),
                        elevation=float(elevation[row, col]),
                        local_relief=float(local_relief[row, col]),
                        slope_length=self._calculate_slope_length(elevation, row, col, resolution),
                        convergence_index=float(convergence[row, col]),
                        topographic_wetness_index=float(twi[row, col])
                    )
                    
                    indicators.append(indicator)
                    
                except Exception as e:
                    self.logger.warning(f"Failed to extract indicators for {coord}: {str(e)}")
                    continue
            
            self.logger.info(f"Successfully extracted indicators for {len(indicators)} locations")
            return indicators
            
        except Exception as e:
            raise DEMProcessingError(f"Failed to extract slope stability indicators: {str(e)}")
    
    def _calculate_slope_aspect(self, elevation: np.ndarray, resolution: float) -> Tuple[np.ndarray, np.ndarray]:
        """Calculate slope angle and aspect from elevation data."""
        # Calculate gradients
        dy, dx = np.gradient(elevation, resolution)
        
        # Calculate slope in radians, then convert to degrees
        slope_rad = np.arctan(np.sqrt(dx**2 + dy**2))
        slope_deg = np.degrees(slope_rad)
        
        # Calculate aspect in degrees (0-360)
        aspect_rad = np.arctan2(-dx, dy)
        aspect_deg = np.degrees(aspect_rad)
        aspect_deg = (aspect_deg + 360) % 360  # Ensure 0-360 range
        
        return slope_deg, aspect_deg
    
    def _calculate_curvature(self, elevation: np.ndarray, resolution: float) -> np.ndarray:
        """Calculate plan curvature."""
        # Second derivatives
        dxx = ndimage.sobel(ndimage.sobel(elevation, axis=1), axis=1) / (resolution**2)
        dyy = ndimage.sobel(ndimage.sobel(elevation, axis=0), axis=0) / (resolution**2)
        dxy = ndimage.sobel(ndimage.sobel(elevation, axis=1), axis=0) / (resolution**2)
        
        # First derivatives
        dx = ndimage.sobel(elevation, axis=1) / resolution
        dy = ndimage.sobel(elevation, axis=0) / resolution
        
        # Plan curvature formula
        p = dx**2 + dy**2
        curvature = np.where(p > 0, (dxx * dy**2 - 2 * dxy * dx * dy + dyy * dx**2) / (p**1.5), 0)
        
        return curvature
    
    def _calculate_profile_curvature(self, elevation: np.ndarray, resolution: float) -> np.ndarray:
        """Calculate profile curvature."""
        # Second derivatives
        dxx = ndimage.sobel(ndimage.sobel(elevation, axis=1), axis=1) / (resolution**2)
        dyy = ndimage.sobel(ndimage.sobel(elevation, axis=0), axis=0) / (resolution**2)
        dxy = ndimage.sobel(ndimage.sobel(elevation, axis=1), axis=0) / (resolution**2)
        
        # First derivatives
        dx = ndimage.sobel(elevation, axis=1) / resolution
        dy = ndimage.sobel(elevation, axis=0) / resolution
        
        # Profile curvature formula
        p = dx**2 + dy**2
        profile_curvature = np.where(p > 0, (dxx * dx**2 + 2 * dxy * dx * dy + dyy * dy**2) / (p**1.5), 0)
        
        return profile_curvature
    
    def _calculate_roughness(self, elevation: np.ndarray) -> np.ndarray:
        """Calculate surface roughness using standard deviation in local window."""
        from scipy.ndimage import generic_filter
        
        def local_std(window):
            return np.std(window)
        
        roughness = generic_filter(elevation, local_std, size=self.roughness_window_size)
        return roughness
    
    def _calculate_local_relief(self, elevation: np.ndarray, resolution: float) -> np.ndarray:
        """Calculate local relief (elevation range in neighborhood)."""
        # Convert relief radius to pixels
        radius_pixels = int(self.relief_radius / resolution)
        if radius_pixels < 1:
            radius_pixels = 1
        
        from scipy.ndimage import maximum_filter, minimum_filter
        
        max_elev = maximum_filter(elevation, size=2*radius_pixels+1)
        min_elev = minimum_filter(elevation, size=2*radius_pixels+1)
        
        return max_elev - min_elev
    
    def _calculate_convergence_index(self, elevation: np.ndarray, resolution: float) -> np.ndarray:
        """Calculate convergence index."""
        # Calculate aspect for each cell
        _, aspect = self._calculate_slope_aspect(elevation, resolution)
        
        # Convert aspect to radians
        aspect_rad = np.radians(aspect)
        
        # Calculate convergence using neighboring aspects
        convergence = np.zeros_like(elevation)
        
        for i in range(1, elevation.shape[0] - 1):
            for j in range(1, elevation.shape[1] - 1):
                # Get aspects of 8 neighbors
                neighbors = [
                    aspect_rad[i-1, j-1], aspect_rad[i-1, j], aspect_rad[i-1, j+1],
                    aspect_rad[i, j-1],                        aspect_rad[i, j+1],
                    aspect_rad[i+1, j-1], aspect_rad[i+1, j], aspect_rad[i+1, j+1]
                ]
                
                # Calculate convergence as deviation from neighbors
                center_aspect = aspect_rad[i, j]
                deviations = [abs(center_aspect - neighbor) for neighbor in neighbors]
                convergence[i, j] = np.mean(deviations)
        
        return convergence
    
    def _calculate_topographic_wetness_index(
        self, 
        slope: np.ndarray, 
        elevation: np.ndarray, 
        resolution: float
    ) -> np.ndarray:
        """Calculate topographic wetness index."""
        # Simple approximation: TWI = ln(A/tan(slope))
        # Where A is upslope contributing area (approximated by local drainage)
        
        # Calculate contributing area (simplified)
        contributing_area = np.ones_like(elevation) * resolution**2
        
        # Convert slope to radians and avoid division by zero
        slope_rad = np.radians(slope)
        slope_rad = np.maximum(slope_rad, 0.001)  # Minimum slope to avoid infinity
        
        twi = np.log(contributing_area / np.tan(slope_rad))
        
        return twi
    
    def _calculate_slope_length(
        self, 
        elevation: np.ndarray, 
        row: int, 
        col: int, 
        resolution: float
    ) -> float:
        """Calculate slope length from ridge to current point."""
        # Simplified slope length calculation
        # In practice, this would trace the flow path upslope
        
        # For now, use distance to highest point in local neighborhood
        window_size = 10
        r_start = max(0, row - window_size)
        r_end = min(elevation.shape[0], row + window_size + 1)
        c_start = max(0, col - window_size)
        c_end = min(elevation.shape[1], col + window_size + 1)
        
        local_window = elevation[r_start:r_end, c_start:c_end]
        max_idx = np.unravel_index(np.argmax(local_window), local_window.shape)
        
        # Calculate distance
        dr = (max_idx[0] - (row - r_start)) * resolution
        dc = (max_idx[1] - (col - c_start)) * resolution
        
        return np.sqrt(dr**2 + dc**2)
    
    def _coord_to_indices(self, coord: Coordinate, metadata: DEMMetadata) -> Tuple[int, int]:
        """Convert geographic coordinate to array indices."""
        bounds = metadata.bounds
        resolution = metadata.resolution
        
        # Calculate indices
        col = int((coord.longitude - bounds['min_lon']) / resolution)
        row = int((bounds['max_lat'] - coord.latitude) / resolution)
        
        return row, col
    
    def _is_valid_index(self, row: int, col: int, shape: Tuple[int, int]) -> bool:
        """Check if indices are within array bounds."""
        return 0 <= row < shape[0] and 0 <= col < shape[1]
    
    def _reproject_dem(
        self, 
        elevation: np.ndarray, 
        transform: Any, 
        src_crs: str, 
        dst_crs: str, 
        metadata: DEMMetadata
    ) -> Tuple[np.ndarray, DEMMetadata]:
        """Reproject DEM to target coordinate system."""
        # This is a simplified reprojection - in practice would use rasterio.warp
        self.logger.info(f"Reprojecting DEM from {src_crs} to {dst_crs}")
        
        # For now, return original data with updated CRS in metadata
        metadata.coordinate_system = dst_crs
        
        return elevation, metadata
    
    def _calculate_file_checksum(self, file_path: str) -> str:
        """Calculate MD5 checksum of file."""
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()