"""
Unit tests for spatial data repository operations.
"""
import unittest
from unittest.mock import Mock, patch, AsyncMock, MagicMock
import asyncio
from datetime import datetime, date
from typing import Dict, List

from shapely.geometry import Point, Polygon, LineString

from src.database.repositories.spatial import SpatialRepository
from src.models.core import Coordinate


class TestSpatialRepository(unittest.TestCase):
    """Test cases for spatial repository functionality."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.repository = SpatialRepository()
        
        # Test coordinates and geometries
        self.test_point = Point(-120.0, 45.0)
        self.test_polygon = Polygon([
            (-120.1, 44.9), (-119.9, 44.9), 
            (-119.9, 45.1), (-120.1, 45.1), (-120.1, 44.9)
        ])
        self.test_line = LineString([(-120.0, 45.0), (-119.8, 45.2)])
        
        # Mock database records
        self.mock_site_record = {
            'id': 1,
            'name': 'Test Mine Site',
            'boundaries_wkt': self.test_polygon.wkt,
            'boundaries_geojson': '{"type":"Polygon","coordinates":[[[-120.1,44.9],[-119.9,44.9],[-119.9,45.1],[-120.1,45.1],[-120.1,44.9]]]}',
            'area_hectares': 100.5,
            'perimeter_km': 2.5,
            'centroid_lon': -120.0,
            'centroid_lat': 45.0,
            'min_elevation': 1000.0,
            'max_elevation': 1500.0,
            'operational_status': 'active',
            'metadata': {},
            'created_at': datetime.now(),
            'updated_at': datetime.now()
        }
        
        self.mock_zone_record = {
            'id': 1,
            'zone_name': 'Test Zone',
            'zone_type': 'operational',
            'boundaries_wkt': self.test_polygon.wkt,
            'risk_level': 'medium',
            'access_restrictions': ['safety_equipment'],
            'metadata': {}
        }
        
        self.mock_sensor_record = {
            'id': 1,
            'sensor_id': 'SENSOR_001',
            'site_id': 1,
            'zone_id': 1,
            'location_wkt': self.test_point.wkt,
            'longitude': -120.0,
            'latitude': 45.0,
            'elevation': 1200.0,
            'sensor_type': 'displacement',
            'manufacturer': 'TestCorp',
            'model': 'Model-X',
            'status': 'active',
            'metadata': {}
        }
    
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
    def test_get_mine_boundaries_detailed(self, mock_get_connection):
        """Test getting detailed mine boundary information."""
        # Mock database connection and result
        mock_connection = self._setup_mock_connection(mock_get_connection, self.mock_site_record)
        
        # Run test
        async def run_test():
            result = await self.repository.get_mine_boundaries_detailed(1)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsNotNone(result)
        self.assertEqual(result['id'], 1)
        self.assertEqual(result['name'], 'Test Mine Site')
        self.assertEqual(result['area_hectares'], 100.5)
        self.assertEqual(result['perimeter_km'], 2.5)
        self.assertEqual(result['centroid_lon'], -120.0)
        self.assertEqual(result['centroid_lat'], 45.0)
        
        # Verify query was called correctly
        mock_connection.fetchrow.assert_called_once()
        call_args = mock_connection.fetchrow.call_args
        self.assertIn('ST_AsText(boundaries)', call_args[0][0])
        self.assertIn('ST_AsGeoJSON(boundaries)', call_args[0][0])
        self.assertEqual(call_args[0][1], 1)  # site_id parameter
    
    @patch('src.database.repositories.base.get_postgres_connection')
    def test_find_sites_by_elevation_range(self, mock_get_connection):
        """Test finding sites by elevation range."""
        # Mock database connection and results
        mock_connection = self._setup_mock_connection(mock_get_connection, [self.mock_site_record], fetch_all=True)
        
        # Run test
        async def run_test():
            result = await self.repository.find_sites_by_elevation_range(1000.0, 2000.0)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['id'], 1)
        self.assertEqual(result[0]['name'], 'Test Mine Site')
        
        # Verify query parameters
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        self.assertIn('elevation_range && numrange', call_args[0][0])
        self.assertEqual(call_args[0][1], 1000.0)  # min_elevation
        self.assertEqual(call_args[0][2], 2000.0)  # max_elevation
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_get_elevation_profile_along_line(self, mock_get_connection):
        """Test getting elevation profile along a line."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_profile_data = [
            {
                'distance': 0.0,
                'longitude': -120.0,
                'latitude': 45.0,
                'dem_id': 1,
                'file_path': '/path/to/dem1.tif'
            },
            {
                'distance': 10.0,
                'longitude': -119.99,
                'latitude': 45.01,
                'dem_id': 1,
                'file_path': '/path/to/dem1.tif'
            }
        ]
        mock_connection.fetch.return_value = mock_profile_data
        
        # Run test
        async def run_test():
            result = await self.repository.get_elevation_profile_along_line(
                1, self.test_line, 10.0
            )
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]['distance'], 0.0)
        self.assertEqual(result[1]['distance'], 10.0)
        
        # Verify query parameters
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        self.assertEqual(call_args[0][1], 1)  # site_id
        self.assertEqual(call_args[0][2], self.test_line.wkt)  # line geometry
        self.assertEqual(call_args[0][3], 10.0)  # sample_distance
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_find_zones_intersecting_geometry(self, mock_get_connection):
        """Test finding zones intersecting with geometry."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_zone_data = [{
            **self.mock_zone_record,
            'intersection_area_hectares': 25.5
        }]
        mock_connection.fetch.return_value = mock_zone_data
        
        # Run test
        async def run_test():
            result = await self.repository.find_zones_intersecting_geometry(
                1, self.test_polygon, 50.0
            )
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['zone_name'], 'Test Zone')
        self.assertEqual(result[0]['intersection_area_hectares'], 25.5)
        
        # Verify query parameters
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        self.assertEqual(call_args[0][1], 1)  # site_id
        self.assertEqual(call_args[0][2], self.test_polygon.wkt)  # geometry
        self.assertEqual(call_args[0][3], 50.0)  # buffer_meters
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_get_dem_coverage_analysis(self, mock_get_connection):
        """Test DEM coverage analysis."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_coverage_data = {
            'site_area_hectares': 100.0,
            'covered_area_hectares': 85.0,
            'intersection_area_hectares': 80.0,
            'dem_file_count': 3,
            'avg_resolution': 5.0,
            'earliest_capture': date(2023, 1, 1),
            'latest_capture': date(2023, 12, 31),
            'coverage_percentage': 80.0
        }
        mock_connection.fetchrow.return_value = mock_coverage_data
        
        # Run test
        async def run_test():
            result = await self.repository.get_dem_coverage_analysis(1)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, dict)
        self.assertEqual(result['site_area_hectares'], 100.0)
        self.assertEqual(result['covered_area_hectares'], 85.0)
        self.assertEqual(result['coverage_percentage'], 80.0)
        self.assertEqual(result['dem_file_count'], 3)
        
        # Verify query was called
        mock_connection.fetchrow.assert_called_once()
        call_args = mock_connection.fetchrow.call_args
        self.assertEqual(call_args[0][1], 1)  # site_id
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_find_sensors_by_spatial_criteria(self, mock_get_connection):
        """Test finding sensors by complex spatial criteria."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_connection.fetch.return_value = [self.mock_sensor_record]
        
        # Test criteria
        criteria = {
            'elevation_range': (1000.0, 1500.0),
            'near_point': (self.test_point, 100.0),
            'sensor_types': ['displacement', 'strain'],
            'status': 'active'
        }
        
        # Run test
        async def run_test():
            result = await self.repository.find_sensors_by_spatial_criteria(1, criteria)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['sensor_id'], 'SENSOR_001')
        self.assertEqual(result[0]['sensor_type'], 'displacement')
        
        # Verify query construction
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        query = call_args[0][0]
        
        # Check that all criteria are included in query
        self.assertIn('sl.elevation BETWEEN', query)
        self.assertIn('ST_DWithin', query)
        self.assertIn('sl.sensor_type IN', query)
        self.assertIn('sl.status =', query)
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_calculate_zone_spatial_metrics(self, mock_get_connection):
        """Test calculating comprehensive spatial metrics for a zone."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_metrics = {
            'id': 1,
            'zone_name': 'Test Zone',
            'zone_type': 'operational',
            'risk_level': 'medium',
            'area_hectares': 50.0,
            'perimeter_km': 1.5,
            'centroid_lon': -120.0,
            'centroid_lat': 45.0,
            'total_sensors': 5,
            'active_sensors': 4,
            'avg_sensor_elevation': 1200.0,
            'min_sensor_elevation': 1100.0,
            'max_sensor_elevation': 1300.0,
            'sensor_type_count': 3,
            'total_images': 15,
            'avg_image_quality': 0.85,
            'earliest_image': datetime(2023, 1, 1),
            'latest_image': datetime(2023, 12, 31),
            'sensor_density_per_hectare': 0.08
        }
        mock_connection.fetchrow.return_value = mock_metrics
        
        # Run test
        async def run_test():
            result = await self.repository.calculate_zone_spatial_metrics(1)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, dict)
        self.assertEqual(result['zone_name'], 'Test Zone')
        self.assertEqual(result['total_sensors'], 5)
        self.assertEqual(result['active_sensors'], 4)
        self.assertEqual(result['sensor_density_per_hectare'], 0.08)
        
        # Verify query was called
        mock_connection.fetchrow.assert_called_once()
        call_args = mock_connection.fetchrow.call_args
        self.assertEqual(call_args[0][1], 1)  # zone_id
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_get_spatial_relationships(self, mock_get_connection):
        """Test getting spatial relationships between geometry and features."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_relationships = [
            {
                'feature_type': 'zone',
                'id': 1,
                'name': 'Test Zone',
                'type': 'operational',
                'risk_level': 'medium',
                'geometry_wkt': self.test_polygon.wkt
            },
            {
                'feature_type': 'sensor',
                'id': 1,
                'name': 'SENSOR_001',
                'type': 'displacement',
                'risk_level': 'active',
                'geometry_wkt': self.test_point.wkt
            }
        ]
        mock_connection.fetch.return_value = mock_relationships
        
        # Run test
        async def run_test():
            result = await self.repository.get_spatial_relationships(
                1, self.test_polygon, ['intersects', 'contains']
            )
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, dict)
        self.assertIn('intersects', result)
        self.assertIn('contains', result)
        self.assertEqual(len(result['intersects']), 2)
        self.assertEqual(result['intersects'][0]['feature_type'], 'zone')
        self.assertEqual(result['intersects'][1]['feature_type'], 'sensor')
        
        # Verify multiple queries were made for different relationships
        self.assertEqual(mock_connection.fetch.call_count, 2)
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_optimize_spatial_queries(self, mock_get_connection):
        """Test spatial query optimization."""
        # Mock database connection
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_connection.execute.return_value = None
        
        # Run test
        async def run_test():
            result = await self.repository.optimize_spatial_queries()
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, dict)
        self.assertIn('spatial.mine_sites', result)
        self.assertIn('spatial.operational_zones', result)
        self.assertIn('spatial.sensor_locations', result)
        self.assertIn('spatial_indexes', result)
        
        # Verify ANALYZE commands were executed
        self.assertGreaterEqual(mock_connection.execute.call_count, 5)
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_create_spatial_index_if_not_exists(self, mock_get_connection):
        """Test creating spatial index if it doesn't exist."""
        # Mock database connection
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        # Mock index doesn't exist
        mock_connection.fetchrow.return_value = None
        mock_connection.execute.return_value = None
        
        # Run test
        async def run_test():
            result = await self.repository.create_spatial_index_if_not_exists(
                'spatial.test_table', 'geom_column', 'idx_test_geom'
            )
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertTrue(result)
        
        # Verify index creation was attempted
        mock_connection.execute.assert_called()
        call_args = mock_connection.execute.call_args
        self.assertIn('CREATE INDEX idx_test_geom', call_args[0][0])
        self.assertIn('USING GIST', call_args[0][0])
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_get_spatial_index_usage_stats(self, mock_get_connection):
        """Test getting spatial index usage statistics."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        mock_stats = [
            {
                'schemaname': 'spatial',
                'tablename': 'mine_sites',
                'indexname': 'idx_mine_sites_boundaries_gist',
                'idx_tup_read': 1000,
                'idx_tup_fetch': 950,
                'idx_scan': 25
            },
            {
                'schemaname': 'spatial',
                'tablename': 'sensor_locations',
                'indexname': 'idx_sensor_locations_location_gist',
                'idx_tup_read': 2500,
                'idx_tup_fetch': 2400,
                'idx_scan': 60
            }
        ]
        mock_connection.fetch.return_value = mock_stats
        
        # Run test
        async def run_test():
            result = await self.repository.get_spatial_index_usage_stats()
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]['tablename'], 'mine_sites')
        self.assertEqual(result[1]['tablename'], 'sensor_locations')
        self.assertGreater(result[1]['idx_scan'], result[0]['idx_scan'])
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_bulk_insert_sensor_locations(self, mock_get_connection):
        """Test bulk insertion of sensor locations."""
        # Mock database connection
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_get_connection.return_value.__aenter__.return_value.transaction.return_value.__aenter__ = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value.transaction.return_value.__aexit__ = AsyncMock()
        
        # Mock fetchrow to return IDs
        mock_connection.fetchrow.side_effect = [
            {'id': 1}, {'id': 2}, {'id': 3}
        ]
        
        # Test data
        sensor_data = [
            {
                'sensor_id': 'SENSOR_001',
                'site_id': 1,
                'zone_id': 1,
                'longitude': -120.0,
                'latitude': 45.0,
                'elevation': 1200.0,
                'sensor_type': 'displacement',
                'manufacturer': 'TestCorp',
                'model': 'Model-X',
                'metadata': {}
            },
            {
                'sensor_id': 'SENSOR_002',
                'site_id': 1,
                'zone_id': 1,
                'longitude': -119.9,
                'latitude': 45.1,
                'elevation': 1250.0,
                'sensor_type': 'strain',
                'manufacturer': 'TestCorp',
                'model': 'Model-Y',
                'metadata': {}
            },
            {
                'sensor_id': 'SENSOR_003',
                'site_id': 1,
                'zone_id': 2,
                'longitude': -120.1,
                'latitude': 44.9,
                'elevation': 1100.0,
                'sensor_type': 'pore_pressure',
                'manufacturer': 'TestCorp',
                'model': 'Model-Z',
                'metadata': {}
            }
        ]
        
        # Run test
        async def run_test():
            result = await self.repository.bulk_insert_sensor_locations(sensor_data)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 3)
        self.assertEqual(result, [1, 2, 3])
        
        # Verify all inserts were called
        self.assertEqual(mock_connection.fetchrow.call_count, 3)
    
    def test_bulk_insert_empty_data(self):
        """Test bulk insert with empty data."""
        async def run_test():
            result = await self.repository.bulk_insert_sensor_locations([])
            return result
        
        result = asyncio.run(run_test())
        
        # Should return empty list for empty input
        self.assertEqual(result, [])
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_find_sensors_by_spatial_criteria_within_polygon(self, mock_get_connection):
        """Test finding sensors within a polygon."""
        # Mock database connection and results
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_connection.fetch.return_value = [self.mock_sensor_record]
        
        # Test criteria with polygon
        criteria = {
            'within_polygon': self.test_polygon,
            'risk_levels': ['medium', 'high']
        }
        
        # Run test
        async def run_test():
            result = await self.repository.find_sensors_by_spatial_criteria(1, criteria)
            return result
        
        result = asyncio.run(run_test())
        
        # Assertions
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 1)
        
        # Verify query includes polygon filter
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        query = call_args[0][0]
        self.assertIn('ST_Within', query)
        self.assertIn('oz.risk_level IN', query)
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_error_handling_in_optimization(self, mock_get_connection):
        """Test error handling in spatial optimization."""
        # Mock database connection that raises an error
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_connection.execute.side_effect = Exception("Database error")
        
        # Run test
        async def run_test():
            result = await self.repository.optimize_spatial_queries()
            return result
        
        result = asyncio.run(run_test())
        
        # Should handle errors gracefully
        self.assertIsInstance(result, dict)
        self.assertIn('spatial_indexes', result)
        self.assertFalse(result['spatial_indexes'])


class TestSpatialRepositoryIntegration(unittest.TestCase):
    """Integration tests for spatial repository with more complex scenarios."""
    
    def setUp(self):
        """Set up integration test fixtures."""
        self.repository = SpatialRepository()
        
        # Complex test geometries
        self.large_polygon = Polygon([
            (-121.0, 44.0), (-119.0, 44.0), (-119.0, 46.0), 
            (-121.0, 46.0), (-121.0, 44.0)
        ])
        
        self.multi_point_line = LineString([
            (-120.5, 44.5), (-120.0, 45.0), (-119.5, 45.5), (-119.0, 46.0)
        ])
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_complex_spatial_criteria_combination(self, mock_get_connection):
        """Test complex combination of spatial criteria."""
        # Mock database connection
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        mock_connection.fetch.return_value = []
        
        # Complex criteria combining multiple filters
        criteria = {
            'elevation_range': (800.0, 2000.0),
            'near_point': (Point(-120.0, 45.0), 500.0),
            'within_polygon': self.large_polygon,
            'sensor_types': ['displacement', 'strain', 'pore_pressure'],
            'risk_levels': ['medium', 'high', 'critical'],
            'status': 'active'
        }
        
        # Run test
        async def run_test():
            result = await self.repository.find_sensors_by_spatial_criteria(1, criteria)
            return result
        
        result = asyncio.run(run_test())
        
        # Verify query construction handles all criteria
        mock_connection.fetch.assert_called_once()
        call_args = mock_connection.fetch.call_args
        query = call_args[0][0]
        
        # Check all criteria are present in query
        self.assertIn('sl.elevation BETWEEN', query)
        self.assertIn('ST_DWithin', query)
        self.assertIn('ST_Within', query)
        self.assertIn('sl.sensor_type IN', query)
        self.assertIn('oz.risk_level IN', query)
        self.assertIn('sl.status =', query)
        
        # Verify parameter count matches criteria
        parameters = call_args[0][1:]
        expected_param_count = 1 + 2 + 2 + 1 + 3 + 3 + 1  # site_id + elevation + point + polygon + sensor_types + risk_levels + status
        self.assertEqual(len(parameters), expected_param_count)
    
    @patch('src.database.repositories.spatial.get_postgres_connection')
    def test_elevation_profile_long_line(self, mock_get_connection):
        """Test elevation profile for a long line with many sample points."""
        # Mock database connection
        mock_connection = AsyncMock()
        mock_get_connection.return_value.__aenter__.return_value = mock_connection
        
        # Generate mock profile data for long line
        mock_profile_data = []
        for i in range(0, 1000, 25):  # Every 25 meters for 1km line
            mock_profile_data.append({
                'distance': float(i),
                'longitude': -120.5 + (i * 0.0005),
                'latitude': 44.5 + (i * 0.0005),
                'dem_id': 1,
                'file_path': '/path/to/dem1.tif'
            })
        
        mock_connection.fetch.return_value = mock_profile_data
        
        # Run test with small sample distance
        async def run_test():
            result = await self.repository.get_elevation_profile_along_line(
                1, self.multi_point_line, 25.0
            )
            return result
        
        result = asyncio.run(run_test())
        
        # Verify results
        self.assertIsInstance(result, list)
        self.assertEqual(len(result), 40)  # 1000m / 25m = 40 points
        self.assertEqual(result[0]['distance'], 0.0)
        self.assertEqual(result[-1]['distance'], 975.0)
    
    def test_geometry_validation(self):
        """Test validation of geometry inputs."""
        # Test with invalid geometries
        invalid_point = Point()  # Empty point
        invalid_polygon = Polygon()  # Empty polygon
        
        # These should not raise exceptions in the repository methods
        # The database will handle invalid geometries appropriately
        self.assertIsNotNone(invalid_point.wkt)
        self.assertIsNotNone(invalid_polygon.wkt)


if __name__ == '__main__':
    # Run tests with asyncio support
    unittest.main()