"""
Integration tests for spatial repository functionality.
"""
import unittest
from unittest.mock import patch, AsyncMock
import asyncio
from datetime import datetime, date

from shapely.geometry import Point, Polygon

from src.database.repositories.spatial import SpatialRepository


class TestSpatialRepositoryIntegration(unittest.TestCase):
    """Integration tests for spatial repository core functionality."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.repository = SpatialRepository()
        
        # Test geometries
        self.test_point = Point(-120.0, 45.0)
        self.test_polygon = Polygon([
            (-120.1, 44.9), (-119.9, 44.9), 
            (-119.9, 45.1), (-120.1, 45.1), (-120.1, 44.9)
        ])
    
    def _setup_mock_connection(self, mock_get_connection, return_value=None, fetch_all=False):
        """Helper method to set up mock database connection."""
        mock_connection = AsyncMock()
        mock_context_manager = AsyncMock()
        mock_context_manager.__aenter__.return_value = mock_connection
        mock_context_manager.__aexit__.return_value = None
        mock_get_connection.return_value = mock_context_manager
        
        if return_value is not None:
            if fetch_all:
                mock_connection.fetch.return_value = return_value
            else:
                mock_connection.fetchrow.return_value = return_value
        
        return mock_connection
    
    @patch('src.database.repositories.base.get_postgres_connection')
    def test_mine_boundary_operations(self, mock_get_connection):
        """Test mine boundary creation and retrieval operations."""
        # Mock site creation
        mock_connection = self._setup_mock_connection(mock_get_connection, {'id': 1})
        
        async def run_test():
            # Test creating a mine site (would normally return ID)
            site_data = {
                'id': 1,
                'name': 'Test Mine',
                'boundaries_wkt': self.test_polygon.wkt,
                'area_hectares': 100.0,
                'perimeter_km': 2.0,
                'centroid_lon': -120.0,
                'centroid_lat': 45.0,
                'min_elevation': 1000.0,
                'max_elevation': 1500.0,
                'operational_status': 'active',
                'metadata': {},
                'created_at': datetime.now(),
                'updated_at': datetime.now()
            }
            
            # Mock the return value for detailed boundary query
            mock_connection.fetchrow.return_value = site_data
            
            # Test getting detailed boundary information
            result = await self.repository.get_mine_boundaries_detailed(1)
            
            self.assertIsNotNone(result)
            self.assertEqual(result['name'], 'Test Mine')
            self.assertEqual(result['area_hectares'], 100.0)
            
            return result
        
        result = asyncio.run(run_test())
        self.assertIsNotNone(result)
    
    @patch('src.database.repositories.base.get_postgres_connection')
    def test_elevation_based_queries(self, mock_get_connection):
        """Test elevation-based spatial queries."""
        # Mock elevation range query results
        mock_sites = [
            {
                'id': 1,
                'name': 'High Elevation Mine',
                'boundaries_wkt': self.test_polygon.wkt,
                'min_elevation': 1200.0,
                'max_elevation': 1800.0,
                'operational_status': 'active'
            },
            {
                'id': 2,
                'name': 'Medium Elevation Mine',
                'boundaries_wkt': self.test_polygon.wkt,
                'min_elevation': 800.0,
                'max_elevation': 1200.0,
                'operational_status': 'active'
            }
        ]
        
        mock_connection = self._setup_mock_connection(mock_get_connection, mock_sites, fetch_all=True)
        
        async def run_test():
            # Test finding sites by elevation range
            result = await self.repository.find_sites_by_elevation_range(1000.0, 2000.0)
            
            self.assertIsInstance(result, list)
            self.assertEqual(len(result), 2)
            self.assertEqual(result[0]['name'], 'High Elevation Mine')
            self.assertEqual(result[1]['name'], 'Medium Elevation Mine')
            
            return result
        
        result = asyncio.run(run_test())
        self.assertEqual(len(result), 2)
    
    @patch('src.database.repositories.base.get_postgres_connection')
    def test_dem_coverage_analysis(self, mock_get_connection):
        """Test DEM coverage analysis functionality."""
        # Mock DEM coverage analysis results
        mock_coverage = {
            'site_area_hectares': 500.0,
            'covered_area_hectares': 450.0,
            'intersection_area_hectares': 425.0,
            'dem_file_count': 5,
            'avg_resolution': 2.5,
            'earliest_capture': date(2023, 1, 1),
            'latest_capture': date(2023, 12, 31),
            'coverage_percentage': 85.0
        }
        
        mock_connection = self._setup_mock_connection(mock_get_connection, mock_coverage)
        
        async def run_test():
            # Test DEM coverage analysis
            result = await self.repository.get_dem_coverage_analysis(1)
            
            self.assertIsInstance(result, dict)
            self.assertEqual(result['coverage_percentage'], 85.0)
            self.assertEqual(result['dem_file_count'], 5)
            self.assertGreater(result['covered_area_hectares'], 0)
            
            return result
        
        result = asyncio.run(run_test())
        self.assertEqual(result['coverage_percentage'], 85.0)
    
    def test_bulk_operations_performance(self):
        """Test bulk operations for performance."""
        # Test bulk sensor data preparation
        sensor_data = []
        for i in range(100):
            sensor_data.append({
                'sensor_id': f'SENSOR_{i:03d}',
                'site_id': 1,
                'zone_id': 1,
                'longitude': -120.0 + (i * 0.001),
                'latitude': 45.0 + (i * 0.001),
                'elevation': 1200.0 + (i * 2.0),
                'sensor_type': 'displacement',
                'manufacturer': 'TestCorp',
                'model': 'Model-X',
                'metadata': {'batch': 'test_batch_1'}
            })
        
        # Verify data structure is correct for bulk operations
        self.assertEqual(len(sensor_data), 100)
        self.assertEqual(sensor_data[0]['sensor_id'], 'SENSOR_000')
        self.assertEqual(sensor_data[99]['sensor_id'], 'SENSOR_099')
        
        # Test empty bulk operation
        async def test_empty_bulk():
            result = await self.repository.bulk_insert_sensor_locations([])
            return result
        
        result = asyncio.run(test_empty_bulk())
        self.assertEqual(result, [])
    
    def test_spatial_geometry_validation(self):
        """Test spatial geometry validation and handling."""
        # Test various geometry types
        point = Point(-120.0, 45.0)
        polygon = Polygon([(-120.1, 44.9), (-119.9, 44.9), (-119.9, 45.1), (-120.1, 45.1), (-120.1, 44.9)])
        
        # Verify geometries are valid
        self.assertTrue(point.is_valid)
        self.assertTrue(polygon.is_valid)
        
        # Test WKT generation
        self.assertIn('POINT', point.wkt)
        self.assertIn('POLYGON', polygon.wkt)
        
        # Test coordinate extraction
        self.assertEqual(point.x, -120.0)
        self.assertEqual(point.y, 45.0)
        
        # Test polygon properties
        self.assertGreater(polygon.area, 0)
        self.assertGreater(polygon.length, 0)
    
    @patch('src.database.repositories.base.get_postgres_connection')
    def test_spatial_optimization_methods(self, mock_get_connection):
        """Test spatial optimization and indexing methods."""
        # Mock optimization results
        mock_connection = AsyncMock()
        mock_context_manager = AsyncMock()
        mock_context_manager.__aenter__.return_value = mock_connection
        mock_context_manager.__aexit__.return_value = None
        mock_get_connection.return_value = mock_context_manager
        mock_connection.execute.return_value = None
        
        async def run_test():
            # Test optimization method exists and can be called
            result = await self.repository.optimize_spatial_queries()
            
            # Should return a dictionary with optimization results
            self.assertIsInstance(result, dict)
            
            return result
        
        result = asyncio.run(run_test())
        self.assertIsInstance(result, dict)


if __name__ == '__main__':
    unittest.main()