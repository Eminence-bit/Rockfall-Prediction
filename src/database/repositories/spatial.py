"""Spatial data repository for PostGIS operations."""

import logging
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple, Union, Any

import asyncpg
from shapely.geometry import Point, Polygon, LineString, MultiPolygon
from shapely.wkt import loads as wkt_loads
from shapely.ops import unary_union

from ..connections import get_postgres_connection
from .base import BaseRepository
from ...models.core import Coordinate


logger = logging.getLogger(__name__)


class SpatialRepository(BaseRepository):
    """Repository for spatial data operations using PostGIS."""
    
    async def create_mine_site(
        self, 
        name: str, 
        boundaries: Optional[Polygon] = None,
        elevation_range: Optional[Tuple[float, float]] = None,
        metadata: Optional[Dict] = None
    ) -> int:
        """Create a new mine site."""
        data = {
            "name": name,
            "metadata": metadata or {}
        }
        
        if boundaries:
            data["boundaries"] = f"ST_GeomFromText('{boundaries.wkt}', 4326)"
        
        if elevation_range:
            data["elevation_range"] = f"numrange({elevation_range[0]}, {elevation_range[1]})"
        
        # Build custom query for geometry fields
        columns = []
        placeholders = []
        values = []
        
        for i, (key, value) in enumerate(data.items()):
            if key == "boundaries" and boundaries:
                columns.append(key)
                placeholders.append(f"ST_GeomFromText(${len(values) + 1}, 4326)")
                values.append(boundaries.wkt)
            elif key == "elevation_range" and elevation_range:
                columns.append(key)
                placeholders.append(f"numrange(${len(values) + 1}, ${len(values) + 2})")
                values.extend(elevation_range)
            else:
                columns.append(key)
                placeholders.append(f"${len(values) + 1}")
                values.append(value)
        
        query = f"""
            INSERT INTO spatial.mine_sites ({', '.join(columns)}) 
            VALUES ({', '.join(placeholders)}) 
            RETURNING id
        """
        
        result = await self.execute_query(query, *values, fetch_one=True)
        return result['id']
    
    async def get_mine_site(self, site_id: int) -> Optional[Dict]:
        """Get mine site by ID."""
        query = """
            SELECT id, name, 
                   ST_AsText(boundaries) as boundaries_wkt,
                   lower(elevation_range) as min_elevation,
                   upper(elevation_range) as max_elevation,
                   operational_status, metadata, created_at, updated_at
            FROM spatial.mine_sites 
            WHERE id = $1
        """
        
        result = await self.execute_query(query, site_id, fetch_one=True)
        if not result:
            return None
        
        return dict(result)
    
    async def get_mine_sites_in_bounds(
        self, 
        bounds: Polygon,
        operational_status: Optional[str] = None
    ) -> List[Dict]:
        """Get mine sites within geographic bounds."""
        query = """
            SELECT id, name, 
                   ST_AsText(boundaries) as boundaries_wkt,
                   operational_status, metadata
            FROM spatial.mine_sites 
            WHERE ST_Intersects(boundaries, ST_GeomFromText($1, 4326))
        """
        values = [bounds.wkt]
        
        if operational_status:
            query += " AND operational_status = $2"
            values.append(operational_status)
        
        results = await self.execute_query(query, *values, fetch_all=True)
        return [dict(row) for row in results]
    
    async def create_operational_zone(
        self,
        site_id: int,
        zone_name: str,
        zone_type: str,
        boundaries: Polygon,
        risk_level: str = "low",
        access_restrictions: Optional[List[str]] = None,
        metadata: Optional[Dict] = None
    ) -> int:
        """Create an operational zone within a mine site."""
        query = """
            INSERT INTO spatial.operational_zones 
            (site_id, zone_name, zone_type, boundaries, risk_level, access_restrictions, metadata)
            VALUES ($1, $2, $3, ST_GeomFromText($4, 4326), $5, $6, $7)
            RETURNING id
        """
        
        result = await self.execute_query(
            query,
            site_id, zone_name, zone_type, boundaries.wkt, 
            risk_level, access_restrictions or [], metadata or {},
            fetch_one=True
        )
        return result['id']
    
    async def get_zones_by_site(self, site_id: int) -> List[Dict]:
        """Get all operational zones for a mine site."""
        query = """
            SELECT id, zone_name, zone_type, 
                   ST_AsText(boundaries) as boundaries_wkt,
                   risk_level, access_restrictions, metadata
            FROM spatial.operational_zones 
            WHERE site_id = $1
            ORDER BY zone_name
        """
        
        results = await self.execute_query(query, site_id, fetch_all=True)
        return [dict(row) for row in results]
    
    async def create_sensor_location(
        self,
        sensor_id: str,
        site_id: int,
        location: Point,
        sensor_type: str,
        elevation: Optional[float] = None,
        zone_id: Optional[int] = None,
        manufacturer: Optional[str] = None,
        model: Optional[str] = None,
        installation_date: Optional[date] = None,
        metadata: Optional[Dict] = None
    ) -> int:
        """Register a sensor location."""
        query = """
            INSERT INTO spatial.sensor_locations 
            (sensor_id, site_id, zone_id, location, elevation, sensor_type, 
             manufacturer, model, installation_date, metadata)
            VALUES ($1, $2, $3, ST_GeomFromText($4, 4326), $5, $6, $7, $8, $9, $10)
            RETURNING id
        """
        
        result = await self.execute_query(
            query,
            sensor_id, site_id, zone_id, location.wkt, elevation,
            sensor_type, manufacturer, model, installation_date, metadata or {},
            fetch_one=True
        )
        return result['id']
    
    async def get_sensors_in_radius(
        self, 
        center: Point, 
        radius_meters: float,
        sensor_types: Optional[List[str]] = None,
        status: str = "active"
    ) -> List[Dict]:
        """Get sensors within radius of a point."""
        query = """
            SELECT id, sensor_id, site_id, zone_id,
                   ST_AsText(location) as location_wkt,
                   ST_X(location) as longitude,
                   ST_Y(location) as latitude,
                   elevation, sensor_type, manufacturer, model,
                   installation_date, status, metadata,
                   ST_Distance(location::geography, ST_GeomFromText($1, 4326)::geography) as distance_meters
            FROM spatial.sensor_locations 
            WHERE ST_DWithin(location::geography, ST_GeomFromText($1, 4326)::geography, $2)
              AND status = $3
        """
        values = [center.wkt, radius_meters, status]
        
        if sensor_types:
            placeholders = [f"${len(values) + i + 1}" for i in range(len(sensor_types))]
            query += f" AND sensor_type IN ({', '.join(placeholders)})"
            values.extend(sensor_types)
        
        query += " ORDER BY distance_meters"
        
        results = await self.execute_query(query, *values, fetch_all=True)
        return [dict(row) for row in results]
    
    async def get_sensors_by_zone(self, zone_id: int) -> List[Dict]:
        """Get all sensors in an operational zone."""
        query = """
            SELECT id, sensor_id, 
                   ST_AsText(location) as location_wkt,
                   ST_X(location) as longitude,
                   ST_Y(location) as latitude,
                   elevation, sensor_type, manufacturer, model,
                   installation_date, status, metadata
            FROM spatial.sensor_locations 
            WHERE zone_id = $1
            ORDER BY sensor_type, sensor_id
        """
        
        results = await self.execute_query(query, zone_id, fetch_all=True)
        return [dict(row) for row in results]
    
    async def store_dem_data(
        self,
        site_id: int,
        file_path: str,
        bounds: Polygon,
        resolution: float,
        coordinate_system: str,
        capture_date: Optional[date] = None,
        metadata: Optional[Dict] = None
    ) -> int:
        """Store DEM data metadata."""
        query = """
            INSERT INTO spatial.dem_data 
            (site_id, file_path, bounds, resolution, coordinate_system, capture_date, metadata)
            VALUES ($1, $2, ST_GeomFromText($3, 4326), $4, $5, $6, $7)
            RETURNING id
        """
        
        result = await self.execute_query(
            query,
            site_id, file_path, bounds.wkt, resolution, 
            coordinate_system, capture_date, metadata or {},
            fetch_one=True
        )
        return result['id']
    
    async def store_drone_imagery(
        self,
        site_id: int,
        image_path: str,
        location: Point,
        capture_timestamp: datetime,
        bounds: Optional[Polygon] = None,
        altitude: Optional[float] = None,
        heading: Optional[float] = None,
        thumbnail_path: Optional[str] = None,
        image_quality_score: Optional[float] = None,
        metadata: Optional[Dict] = None
    ) -> int:
        """Store drone imagery metadata."""
        query = """
            INSERT INTO spatial.drone_imagery 
            (site_id, image_path, thumbnail_path, location, bounds, altitude, 
             heading, capture_timestamp, image_quality_score, metadata)
            VALUES ($1, $2, $3, ST_GeomFromText($4, 4326), 
                    CASE WHEN $5 IS NOT NULL THEN ST_GeomFromText($5, 4326) ELSE NULL END,
                    $6, $7, $8, $9, $10)
            RETURNING id
        """
        
        result = await self.execute_query(
            query,
            site_id, image_path, thumbnail_path, location.wkt,
            bounds.wkt if bounds else None, altitude, heading,
            capture_timestamp, image_quality_score, metadata or {},
            fetch_one=True
        )
        return result['id']
    
    async def get_drone_imagery_in_bounds(
        self,
        bounds: Polygon,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        min_quality_score: Optional[float] = None
    ) -> List[Dict]:
        """Get drone imagery within geographic and temporal bounds."""
        query = """
            SELECT id, site_id, image_path, thumbnail_path,
                   ST_AsText(location) as location_wkt,
                   ST_X(location) as longitude,
                   ST_Y(location) as latitude,
                   ST_AsText(bounds) as bounds_wkt,
                   altitude, heading, capture_timestamp,
                   image_quality_score, metadata
            FROM spatial.drone_imagery 
            WHERE ST_Intersects(location, ST_GeomFromText($1, 4326))
        """
        values = [bounds.wkt]
        
        if start_time:
            query += f" AND capture_timestamp >= ${len(values) + 1}"
            values.append(start_time)
        
        if end_time:
            query += f" AND capture_timestamp <= ${len(values) + 1}"
            values.append(end_time)
        
        if min_quality_score:
            query += f" AND image_quality_score >= ${len(values) + 1}"
            values.append(min_quality_score)
        
        query += " ORDER BY capture_timestamp DESC"
        
        results = await self.execute_query(query, *values, fetch_all=True)
        return [dict(row) for row in results]
    
    async def find_nearest_sensors(
        self, 
        location: Point, 
        sensor_type: str,
        limit: int = 5
    ) -> List[Dict]:
        """Find nearest sensors of a specific type to a location."""
        query = """
            SELECT id, sensor_id, 
                   ST_AsText(location) as location_wkt,
                   ST_X(location) as longitude,
                   ST_Y(location) as latitude,
                   elevation, manufacturer, model, status,
                   ST_Distance(location::geography, ST_GeomFromText($1, 4326)::geography) as distance_meters
            FROM spatial.sensor_locations 
            WHERE sensor_type = $2 AND status = 'active'
            ORDER BY location <-> ST_GeomFromText($1, 4326)
            LIMIT $3
        """
        
        results = await self.execute_query(query, location.wkt, sensor_type, limit, fetch_all=True)
        return [dict(row) for row in results]
    
    async def get_zone_risk_summary(self, site_id: int) -> List[Dict]:
        """Get risk level summary for all zones in a site."""
        query = """
            SELECT z.id, z.zone_name, z.zone_type, z.risk_level,
                   COUNT(s.id) as sensor_count,
                   ST_Area(z.boundaries::geography) / 10000 as area_hectares
            FROM spatial.operational_zones z
            LEFT JOIN spatial.sensor_locations s ON z.id = s.zone_id AND s.status = 'active'
            WHERE z.site_id = $1
            GROUP BY z.id, z.zone_name, z.zone_type, z.risk_level, z.boundaries
            ORDER BY z.risk_level DESC, z.zone_name
        """
        
        results = await self.execute_query(query, site_id, fetch_all=True)
        return [dict(row) for row in results]
    
    async def update_sensor_status(self, sensor_id: str, status: str) -> None:
        """Update sensor operational status."""
        await self.update_record(
            "spatial.sensor_locations",
            {"status": status, "updated_at": datetime.utcnow()},
            "sensor_id = $1",
            sensor_id
        )
    
    async def update_zone_risk_level(self, zone_id: int, risk_level: str) -> None:
        """Update operational zone risk level."""
        await self.update_record(
            "spatial.operational_zones",
            {"risk_level": risk_level, "updated_at": datetime.utcnow()},
            "id = $1",
            zone_id
        )
    
    async def get_spatial_statistics(self, site_id: int) -> Dict:
        """Get spatial statistics for a mine site."""
        query = """
            SELECT 
                COUNT(DISTINCT oz.id) as total_zones,
                COUNT(DISTINCT sl.id) as total_sensors,
                COUNT(DISTINCT CASE WHEN sl.status = 'active' THEN sl.id END) as active_sensors,
                COUNT(DISTINCT di.id) as total_images,
                COUNT(DISTINCT dd.id) as total_dem_files,
                ST_Area(ms.boundaries::geography) / 10000 as site_area_hectares
            FROM spatial.mine_sites ms
            LEFT JOIN spatial.operational_zones oz ON ms.id = oz.site_id
            LEFT JOIN spatial.sensor_locations sl ON ms.id = sl.site_id
            LEFT JOIN spatial.drone_imagery di ON ms.id = di.site_id
            LEFT JOIN spatial.dem_data dd ON ms.id = dd.site_id
            WHERE ms.id = $1
            GROUP BY ms.id, ms.boundaries
        """
        
        result = await self.execute_query(query, site_id, fetch_one=True)
        return dict(result) if result else {}

    # Enhanced PostGIS repository methods for mine boundaries and elevation data
    
    async def get_mine_boundaries_detailed(self, site_id: int) -> Optional[Dict]:
        """Get detailed mine boundary information with geometric properties."""
        query = """
            SELECT 
                id, name, 
                ST_AsText(boundaries) as boundaries_wkt,
                ST_AsGeoJSON(boundaries) as boundaries_geojson,
                ST_Area(boundaries::geography) / 10000 as area_hectares,
                ST_Perimeter(boundaries::geography) / 1000 as perimeter_km,
                ST_X(ST_Centroid(boundaries)) as centroid_lon,
                ST_Y(ST_Centroid(boundaries)) as centroid_lat,
                lower(elevation_range) as min_elevation,
                upper(elevation_range) as max_elevation,
                operational_status, metadata, created_at, updated_at
            FROM spatial.mine_sites 
            WHERE id = $1
        """
        
        result = await self.execute_query(query, site_id, fetch_one=True)
        return dict(result) if result else None
    
    async def find_sites_by_elevation_range(
        self, 
        min_elevation: float, 
        max_elevation: float
    ) -> List[Dict]:
        """Find mine sites within specified elevation range."""
        query = """
            SELECT 
                id, name, 
                ST_AsText(boundaries) as boundaries_wkt,
                lower(elevation_range) as min_elevation,
                upper(elevation_range) as max_elevation,
                operational_status
            FROM spatial.mine_sites 
            WHERE elevation_range && numrange($1, $2)
            ORDER BY name
        """
        
        results = await self.execute_query(query, min_elevation, max_elevation, fetch_all=True)
        return [dict(row) for row in results]
    
    async def get_elevation_profile_along_line(
        self, 
        site_id: int, 
        line_geometry: LineString,
        sample_distance: float = 10.0
    ) -> List[Dict]:
        """Get elevation profile along a line using DEM data."""
        query = """
            WITH line_points AS (
                SELECT 
                    generate_series(0, ST_Length(ST_GeomFromText($2, 4326)::geography), $3) as distance,
                    ST_LineInterpolatePoint(ST_GeomFromText($2, 4326), 
                        generate_series(0, ST_Length(ST_GeomFromText($2, 4326)::geography), $3) / 
                        ST_Length(ST_GeomFromText($2, 4326)::geography)) as point
            ),
            elevation_samples AS (
                SELECT 
                    lp.distance,
                    ST_X(lp.point) as longitude,
                    ST_Y(lp.point) as latitude,
                    dd.id as dem_id,
                    dd.file_path
                FROM line_points lp
                CROSS JOIN spatial.dem_data dd
                WHERE dd.site_id = $1
                  AND ST_Intersects(lp.point, dd.bounds)
                ORDER BY lp.distance
            )
            SELECT * FROM elevation_samples
        """
        
        results = await self.execute_query(
            query, site_id, line_geometry.wkt, sample_distance, fetch_all=True
        )
        return [dict(row) for row in results]
    
    async def find_zones_intersecting_geometry(
        self, 
        site_id: int, 
        geometry: Union[Point, Polygon, LineString],
        buffer_meters: float = 0.0
    ) -> List[Dict]:
        """Find operational zones intersecting with given geometry."""
        query = """
            SELECT 
                id, zone_name, zone_type, risk_level,
                ST_AsText(boundaries) as boundaries_wkt,
                ST_Area(ST_Intersection(boundaries, 
                    CASE WHEN $3 > 0 
                    THEN ST_Buffer(ST_GeomFromText($2, 4326)::geography, $3)::geometry
                    ELSE ST_GeomFromText($2, 4326) END
                )::geography) / 10000 as intersection_area_hectares,
                access_restrictions, metadata
            FROM spatial.operational_zones 
            WHERE site_id = $1
              AND ST_Intersects(boundaries, 
                  CASE WHEN $3 > 0 
                  THEN ST_Buffer(ST_GeomFromText($2, 4326)::geography, $3)::geometry
                  ELSE ST_GeomFromText($2, 4326) END
              )
            ORDER BY intersection_area_hectares DESC
        """
        
        results = await self.execute_query(
            query, site_id, geometry.wkt, buffer_meters, fetch_all=True
        )
        return [dict(row) for row in results]
    
    async def get_dem_coverage_analysis(self, site_id: int) -> Dict:
        """Analyze DEM coverage for a mine site."""
        query = """
            WITH site_boundary AS (
                SELECT boundaries FROM spatial.mine_sites WHERE id = $1
            ),
            dem_union AS (
                SELECT ST_Union(bounds) as total_coverage
                FROM spatial.dem_data 
                WHERE site_id = $1
            ),
            coverage_stats AS (
                SELECT 
                    ST_Area(sb.boundaries::geography) / 10000 as site_area_hectares,
                    ST_Area(du.total_coverage::geography) / 10000 as covered_area_hectares,
                    ST_Area(ST_Intersection(sb.boundaries, du.total_coverage)::geography) / 10000 as intersection_area_hectares,
                    COUNT(dd.id) as dem_file_count,
                    AVG(dd.resolution) as avg_resolution,
                    MIN(dd.capture_date) as earliest_capture,
                    MAX(dd.capture_date) as latest_capture
                FROM site_boundary sb
                CROSS JOIN dem_union du
                LEFT JOIN spatial.dem_data dd ON dd.site_id = $1
                GROUP BY sb.boundaries, du.total_coverage
            )
            SELECT 
                *,
                CASE 
                    WHEN site_area_hectares > 0 
                    THEN (intersection_area_hectares / site_area_hectares) * 100 
                    ELSE 0 
                END as coverage_percentage
            FROM coverage_stats
        """
        
        result = await self.execute_query(query, site_id, fetch_one=True)
        return dict(result) if result else {}
    
    async def find_sensors_by_spatial_criteria(
        self,
        site_id: int,
        criteria: Dict[str, Any]
    ) -> List[Dict]:
        """Find sensors using complex spatial criteria."""
        base_query = """
            SELECT 
                sl.id, sl.sensor_id, sl.sensor_type, sl.status,
                ST_AsText(sl.location) as location_wkt,
                ST_X(sl.location) as longitude,
                ST_Y(sl.location) as latitude,
                sl.elevation, sl.manufacturer, sl.model,
                oz.zone_name, oz.risk_level
        """
        
        from_clause = """
            FROM spatial.sensor_locations sl
            LEFT JOIN spatial.operational_zones oz ON sl.zone_id = oz.id
            WHERE sl.site_id = $1
        """
        
        conditions = []
        values = [site_id]
        
        # Elevation range filter
        if 'elevation_range' in criteria:
            min_elev, max_elev = criteria['elevation_range']
            conditions.append(f"sl.elevation BETWEEN ${len(values) + 1} AND ${len(values) + 2}")
            values.extend([min_elev, max_elev])
        
        # Distance from point filter
        if 'near_point' in criteria:
            point, max_distance = criteria['near_point']
            conditions.append(f"ST_DWithin(sl.location::geography, ST_GeomFromText(${len(values) + 1}, 4326)::geography, ${len(values) + 2})")
            values.extend([point.wkt, max_distance])
        
        # Within polygon filter
        if 'within_polygon' in criteria:
            polygon = criteria['within_polygon']
            conditions.append(f"ST_Within(sl.location, ST_GeomFromText(${len(values) + 1}, 4326))")
            values.append(polygon.wkt)
        
        # Risk level filter
        if 'risk_levels' in criteria:
            risk_levels = criteria['risk_levels']
            placeholders = [f"${len(values) + i + 1}" for i in range(len(risk_levels))]
            conditions.append(f"oz.risk_level IN ({', '.join(placeholders)})")
            values.extend(risk_levels)
        
        # Sensor type filter
        if 'sensor_types' in criteria:
            sensor_types = criteria['sensor_types']
            placeholders = [f"${len(values) + i + 1}" for i in range(len(sensor_types))]
            conditions.append(f"sl.sensor_type IN ({', '.join(placeholders)})")
            values.extend(sensor_types)
        
        # Status filter
        if 'status' in criteria:
            conditions.append(f"sl.status = ${len(values) + 1}")
            values.append(criteria['status'])
        
        # Build final query
        if conditions:
            from_clause += " AND " + " AND ".join(conditions)
        
        query = base_query + from_clause + " ORDER BY sl.sensor_id"
        
        results = await self.execute_query(query, *values, fetch_all=True)
        return [dict(row) for row in results]
    
    async def calculate_zone_spatial_metrics(self, zone_id: int) -> Dict:
        """Calculate comprehensive spatial metrics for an operational zone."""
        query = """
            WITH zone_info AS (
                SELECT 
                    id, zone_name, zone_type, risk_level,
                    boundaries,
                    ST_Area(boundaries::geography) / 10000 as area_hectares,
                    ST_Perimeter(boundaries::geography) / 1000 as perimeter_km,
                    ST_X(ST_Centroid(boundaries)) as centroid_lon,
                    ST_Y(ST_Centroid(boundaries)) as centroid_lat
                FROM spatial.operational_zones 
                WHERE id = $1
            ),
            sensor_metrics AS (
                SELECT 
                    COUNT(*) as total_sensors,
                    COUNT(CASE WHEN status = 'active' THEN 1 END) as active_sensors,
                    AVG(elevation) as avg_sensor_elevation,
                    MIN(elevation) as min_sensor_elevation,
                    MAX(elevation) as max_sensor_elevation,
                    COUNT(DISTINCT sensor_type) as sensor_type_count
                FROM spatial.sensor_locations 
                WHERE zone_id = $1
            ),
            imagery_metrics AS (
                SELECT 
                    COUNT(*) as total_images,
                    AVG(image_quality_score) as avg_image_quality,
                    MIN(capture_timestamp) as earliest_image,
                    MAX(capture_timestamp) as latest_image
                FROM spatial.drone_imagery di
                JOIN zone_info zi ON ST_Intersects(di.location, zi.boundaries)
            )
            SELECT 
                zi.*,
                COALESCE(sm.total_sensors, 0) as total_sensors,
                COALESCE(sm.active_sensors, 0) as active_sensors,
                sm.avg_sensor_elevation,
                sm.min_sensor_elevation,
                sm.max_sensor_elevation,
                COALESCE(sm.sensor_type_count, 0) as sensor_type_count,
                COALESCE(im.total_images, 0) as total_images,
                im.avg_image_quality,
                im.earliest_image,
                im.latest_image,
                CASE 
                    WHEN zi.area_hectares > 0 
                    THEN COALESCE(sm.active_sensors, 0) / zi.area_hectares 
                    ELSE 0 
                END as sensor_density_per_hectare
            FROM zone_info zi
            LEFT JOIN sensor_metrics sm ON true
            LEFT JOIN imagery_metrics im ON true
        """
        
        result = await self.execute_query(query, zone_id, fetch_one=True)
        return dict(result) if result else {}
    
    async def get_spatial_relationships(
        self, 
        site_id: int, 
        reference_geometry: Union[Point, Polygon],
        relationship_types: List[str] = None
    ) -> Dict[str, List[Dict]]:
        """Get spatial relationships between reference geometry and site features."""
        if relationship_types is None:
            relationship_types = ['intersects', 'within', 'contains', 'touches']
        
        results = {}
        
        for rel_type in relationship_types:
            if rel_type == 'intersects':
                spatial_predicate = 'ST_Intersects'
            elif rel_type == 'within':
                spatial_predicate = 'ST_Within'
            elif rel_type == 'contains':
                spatial_predicate = 'ST_Contains'
            elif rel_type == 'touches':
                spatial_predicate = 'ST_Touches'
            else:
                continue
            
            # Query operational zones
            zone_query = f"""
                SELECT 
                    'zone' as feature_type,
                    id, zone_name as name, zone_type as type, risk_level,
                    ST_AsText(boundaries) as geometry_wkt
                FROM spatial.operational_zones 
                WHERE site_id = $1 
                  AND {spatial_predicate}(boundaries, ST_GeomFromText($2, 4326))
            """
            
            # Query sensors
            sensor_query = f"""
                SELECT 
                    'sensor' as feature_type,
                    id, sensor_id as name, sensor_type as type, status as risk_level,
                    ST_AsText(location) as geometry_wkt
                FROM spatial.sensor_locations 
                WHERE site_id = $1 
                  AND {spatial_predicate}(location, ST_GeomFromText($2, 4326))
            """
            
            # Combine queries
            combined_query = f"({zone_query}) UNION ALL ({sensor_query}) ORDER BY feature_type, name"
            
            query_results = await self.execute_query(
                combined_query, site_id, reference_geometry.wkt, fetch_all=True
            )
            results[rel_type] = [dict(row) for row in query_results]
        
        return results
    
    async def optimize_spatial_queries(self) -> Dict[str, bool]:
        """Optimize spatial queries by analyzing and updating statistics."""
        optimization_results = {}
        
        try:
            # Analyze spatial tables for query optimization
            tables_to_analyze = [
                'spatial.mine_sites',
                'spatial.operational_zones', 
                'spatial.sensor_locations',
                'spatial.dem_data',
                'spatial.drone_imagery'
            ]
            
            for table in tables_to_analyze:
                try:
                    await self.execute_query(f"ANALYZE {table}")
                    optimization_results[table] = True
                except Exception as e:
                    logger.error(f"Failed to analyze table {table}: {e}")
                    optimization_results[table] = False
            
            # Update spatial index statistics
            await self.execute_query("SELECT UpdateGeometrySRID('spatial', 'mine_sites', 'boundaries', 4326)")
            await self.execute_query("SELECT UpdateGeometrySRID('spatial', 'operational_zones', 'boundaries', 4326)")
            await self.execute_query("SELECT UpdateGeometrySRID('spatial', 'sensor_locations', 'location', 4326)")
            
            optimization_results['spatial_indexes'] = True
            
        except Exception as e:
            logger.error(f"Spatial optimization failed: {e}")
            optimization_results['spatial_indexes'] = False
        
        return optimization_results
    
    async def create_spatial_index_if_not_exists(self, table: str, column: str, index_name: str) -> bool:
        """Create spatial index if it doesn't exist."""
        try:
            # Check if index exists
            check_query = """
                SELECT 1 FROM pg_indexes 
                WHERE tablename = $1 AND indexname = $2
            """
            table_name = table.split('.')[-1]  # Remove schema prefix
            exists = await self.execute_query(check_query, table_name, index_name, fetch_one=True)
            
            if not exists:
                # Create spatial index
                create_query = f"CREATE INDEX {index_name} ON {table} USING GIST ({column})"
                await self.execute_query(create_query)
                logger.info(f"Created spatial index {index_name} on {table}.{column}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to create spatial index {index_name}: {e}")
            return False
    
    async def get_spatial_index_usage_stats(self) -> List[Dict]:
        """Get usage statistics for spatial indexes."""
        query = """
            SELECT 
                schemaname,
                tablename,
                indexname,
                idx_tup_read,
                idx_tup_fetch,
                idx_scan
            FROM pg_stat_user_indexes 
            WHERE schemaname = 'spatial'
              AND indexname LIKE '%gist%'
            ORDER BY idx_scan DESC
        """
        
        results = await self.execute_query(query, fetch_all=True)
        return [dict(row) for row in results]
    
    async def bulk_insert_sensor_locations(self, sensor_data: List[Dict]) -> List[int]:
        """Bulk insert sensor locations for performance."""
        if not sensor_data:
            return []
        
        # Prepare bulk insert query
        values_template = "($1, $2, $3, ST_GeomFromText($4, 4326), $5, $6, $7, $8, $9, $10)"
        
        inserted_ids = []
        
        try:
            async with get_postgres_connection() as connection:
                async with connection.transaction():
                    for data in sensor_data:
                        query = f"""
                            INSERT INTO spatial.sensor_locations 
                            (sensor_id, site_id, zone_id, location, elevation, sensor_type, 
                             manufacturer, model, installation_date, metadata)
                            VALUES ($1, $2, $3, ST_GeomFromText($4, 4326), $5, $6, $7, $8, $9, $10)
                            RETURNING id
                        """
                        
                        location_wkt = f"POINT({data['longitude']} {data['latitude']})"
                        
                        result = await connection.fetchrow(
                            query,
                            data['sensor_id'], data['site_id'], data.get('zone_id'),
                            location_wkt, data.get('elevation'), data['sensor_type'],
                            data.get('manufacturer'), data.get('model'), 
                            data.get('installation_date'), data.get('metadata', {})
                        )
                        
                        inserted_ids.append(result['id'])
            
            logger.info(f"Bulk inserted {len(inserted_ids)} sensor locations")
            return inserted_ids
            
        except Exception as e:
            logger.error(f"Bulk insert failed: {e}")
            raise