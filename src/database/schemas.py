"""Database schema definitions and migration utilities."""

import logging
from pathlib import Path
from typing import List, Optional

import asyncpg
from .connections import get_postgres_connection


logger = logging.getLogger(__name__)


class DatabaseMigration:
    """Represents a database migration."""
    
    def __init__(self, version: str, name: str, sql: str):
        self.version = version
        self.name = name
        self.sql = sql
    
    def __str__(self) -> str:
        return f"Migration {self.version}: {self.name}"


class MigrationManager:
    """Manages database schema migrations."""
    
    def __init__(self):
        self.migrations: List[DatabaseMigration] = []
        self._load_migrations()
    
    def _load_migrations(self) -> None:
        """Load migration definitions."""
        # Migration 001: Initial schema setup
        self.migrations.append(DatabaseMigration(
            version="001",
            name="initial_schema",
            sql="""
            -- Enable PostGIS extension
            CREATE EXTENSION IF NOT EXISTS postgis;
            CREATE EXTENSION IF NOT EXISTS postgis_topology;
            
            -- Create migration tracking table
            CREATE TABLE IF NOT EXISTS system.migrations (
                version VARCHAR(10) PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Create schemas
            CREATE SCHEMA IF NOT EXISTS spatial;
            CREATE SCHEMA IF NOT EXISTS alerts;
            CREATE SCHEMA IF NOT EXISTS system;
            CREATE SCHEMA IF NOT EXISTS audit;
            """
        ))
        
        # Migration 002: Spatial data tables
        self.migrations.append(DatabaseMigration(
            version="002", 
            name="spatial_tables",
            sql="""
            -- Mine sites table
            CREATE TABLE IF NOT EXISTS spatial.mine_sites (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL UNIQUE,
                boundaries GEOMETRY(POLYGON, 4326),
                elevation_range NUMRANGE,
                operational_status VARCHAR(50) DEFAULT 'active',
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Operational zones within mine sites
            CREATE TABLE IF NOT EXISTS spatial.operational_zones (
                id SERIAL PRIMARY KEY,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                zone_name VARCHAR(255) NOT NULL,
                zone_type VARCHAR(100) NOT NULL,
                boundaries GEOMETRY(POLYGON, 4326),
                risk_level VARCHAR(50) DEFAULT 'low',
                access_restrictions TEXT[],
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(site_id, zone_name)
            );
            
            -- Sensor installation locations
            CREATE TABLE IF NOT EXISTS spatial.sensor_locations (
                id SERIAL PRIMARY KEY,
                sensor_id VARCHAR(255) UNIQUE NOT NULL,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                zone_id INTEGER REFERENCES spatial.operational_zones(id) ON DELETE SET NULL,
                location GEOMETRY(POINT, 4326) NOT NULL,
                elevation FLOAT,
                sensor_type VARCHAR(100) NOT NULL,
                manufacturer VARCHAR(255),
                model VARCHAR(255),
                installation_date DATE,
                calibration_date DATE,
                status VARCHAR(50) DEFAULT 'active',
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- DEM (Digital Elevation Model) data
            CREATE TABLE IF NOT EXISTS spatial.dem_data (
                id SERIAL PRIMARY KEY,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                file_path VARCHAR(500) NOT NULL,
                bounds GEOMETRY(POLYGON, 4326),
                resolution FLOAT,
                coordinate_system VARCHAR(100),
                capture_date DATE,
                processing_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Drone imagery metadata
            CREATE TABLE IF NOT EXISTS spatial.drone_imagery (
                id SERIAL PRIMARY KEY,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                image_path VARCHAR(500) NOT NULL,
                thumbnail_path VARCHAR(500),
                location GEOMETRY(POINT, 4326),
                bounds GEOMETRY(POLYGON, 4326),
                altitude FLOAT,
                heading FLOAT,
                capture_timestamp TIMESTAMP NOT NULL,
                processing_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                image_quality_score FLOAT,
                metadata JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        ))
        
        # Migration 003: Alert and notification tables
        self.migrations.append(DatabaseMigration(
            version="003",
            name="alert_tables", 
            sql="""
            -- Alert configuration per site
            CREATE TABLE IF NOT EXISTS alerts.alert_configs (
                id SERIAL PRIMARY KEY,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                severity VARCHAR(50) NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
                threshold_value FLOAT NOT NULL,
                threshold_operator VARCHAR(10) DEFAULT '>=' CHECK (threshold_operator IN ('>', '>=', '<', '<=', '=')),
                notification_channels TEXT[] DEFAULT ARRAY['email'],
                escalation_rules JSONB DEFAULT '{}',
                is_active BOOLEAN DEFAULT true,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(site_id, severity)
            );
            
            -- Alert history and tracking
            CREATE TABLE IF NOT EXISTS alerts.alert_history (
                id SERIAL PRIMARY KEY,
                alert_id VARCHAR(255) UNIQUE NOT NULL,
                site_id INTEGER REFERENCES spatial.mine_sites(id) ON DELETE CASCADE,
                zone_id INTEGER REFERENCES spatial.operational_zones(id) ON DELETE SET NULL,
                severity VARCHAR(50) NOT NULL,
                location GEOMETRY(POINT, 4326),
                risk_score FLOAT NOT NULL,
                confidence_score FLOAT,
                message TEXT NOT NULL,
                recommended_actions TEXT[],
                contributing_factors JSONB DEFAULT '{}',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                acknowledged_at TIMESTAMP,
                acknowledged_by VARCHAR(255),
                resolved_at TIMESTAMP,
                resolved_by VARCHAR(255),
                outcome JSONB DEFAULT '{}',
                false_positive BOOLEAN DEFAULT false
            );
            
            -- Notification delivery tracking
            CREATE TABLE IF NOT EXISTS alerts.notification_log (
                id SERIAL PRIMARY KEY,
                alert_id VARCHAR(255) REFERENCES alerts.alert_history(alert_id) ON DELETE CASCADE,
                channel VARCHAR(50) NOT NULL,
                recipient VARCHAR(255) NOT NULL,
                status VARCHAR(50) DEFAULT 'pending',
                sent_at TIMESTAMP,
                delivered_at TIMESTAMP,
                error_message TEXT,
                retry_count INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        ))
        
        # Migration 004: System and audit tables
        self.migrations.append(DatabaseMigration(
            version="004",
            name="system_tables",
            sql="""
            -- ML model version tracking
            CREATE TABLE IF NOT EXISTS system.model_versions (
                id SERIAL PRIMARY KEY,
                model_name VARCHAR(255) NOT NULL,
                version VARCHAR(100) NOT NULL,
                model_type VARCHAR(100) NOT NULL,
                model_path VARCHAR(500),
                training_data_hash VARCHAR(64),
                performance_metrics JSONB DEFAULT '{}',
                hyperparameters JSONB DEFAULT '{}',
                deployed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT false,
                created_by VARCHAR(255),
                UNIQUE(model_name, version)
            );
            
            -- System configuration
            CREATE TABLE IF NOT EXISTS system.config (
                key VARCHAR(255) PRIMARY KEY,
                value JSONB NOT NULL,
                description TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_by VARCHAR(255)
            );
            
            -- Audit log for all system operations
            CREATE TABLE IF NOT EXISTS audit.operation_log (
                id SERIAL PRIMARY KEY,
                operation_type VARCHAR(100) NOT NULL,
                entity_type VARCHAR(100),
                entity_id VARCHAR(255),
                user_id VARCHAR(255),
                details JSONB DEFAULT '{}',
                ip_address INET,
                user_agent TEXT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            -- Data quality metrics
            CREATE TABLE IF NOT EXISTS system.data_quality_metrics (
                id SERIAL PRIMARY KEY,
                source_type VARCHAR(100) NOT NULL,
                source_id VARCHAR(255),
                metric_name VARCHAR(100) NOT NULL,
                metric_value FLOAT NOT NULL,
                quality_score FLOAT,
                issues JSONB DEFAULT '{}',
                measured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        ))
        
        # Migration 005: Indexes and constraints
        self.migrations.append(DatabaseMigration(
            version="005",
            name="indexes_and_constraints",
            sql="""
            -- Spatial indexes
            CREATE INDEX IF NOT EXISTS idx_mine_sites_boundaries ON spatial.mine_sites USING GIST (boundaries);
            CREATE INDEX IF NOT EXISTS idx_operational_zones_boundaries ON spatial.operational_zones USING GIST (boundaries);
            CREATE INDEX IF NOT EXISTS idx_sensor_locations_location ON spatial.sensor_locations USING GIST (location);
            CREATE INDEX IF NOT EXISTS idx_dem_data_bounds ON spatial.dem_data USING GIST (bounds);
            CREATE INDEX IF NOT EXISTS idx_drone_imagery_location ON spatial.drone_imagery USING GIST (location);
            CREATE INDEX IF NOT EXISTS idx_drone_imagery_bounds ON spatial.drone_imagery USING GIST (bounds);
            CREATE INDEX IF NOT EXISTS idx_alert_history_location ON alerts.alert_history USING GIST (location);
            
            -- Time-based indexes
            CREATE INDEX IF NOT EXISTS idx_alert_history_created_at ON alerts.alert_history (created_at);
            CREATE INDEX IF NOT EXISTS idx_drone_imagery_capture_timestamp ON spatial.drone_imagery (capture_timestamp);
            CREATE INDEX IF NOT EXISTS idx_notification_log_created_at ON alerts.notification_log (created_at);
            CREATE INDEX IF NOT EXISTS idx_operation_log_timestamp ON audit.operation_log (timestamp);
            CREATE INDEX IF NOT EXISTS idx_data_quality_measured_at ON system.data_quality_metrics (measured_at);
            
            -- Foreign key indexes
            CREATE INDEX IF NOT EXISTS idx_operational_zones_site_id ON spatial.operational_zones (site_id);
            CREATE INDEX IF NOT EXISTS idx_sensor_locations_site_id ON spatial.sensor_locations (site_id);
            CREATE INDEX IF NOT EXISTS idx_sensor_locations_zone_id ON spatial.sensor_locations (zone_id);
            CREATE INDEX IF NOT EXISTS idx_alert_history_site_id ON alerts.alert_history (site_id);
            CREATE INDEX IF NOT EXISTS idx_alert_history_zone_id ON alerts.alert_history (zone_id);
            
            -- Composite indexes for common queries
            CREATE INDEX IF NOT EXISTS idx_sensor_locations_type_status ON spatial.sensor_locations (sensor_type, status);
            CREATE INDEX IF NOT EXISTS idx_alert_history_severity_created ON alerts.alert_history (severity, created_at);
            CREATE INDEX IF NOT EXISTS idx_notification_log_status_channel ON alerts.notification_log (status, channel);
            
            -- Update triggers for timestamp fields
            CREATE OR REPLACE FUNCTION update_updated_at_column()
            RETURNS TRIGGER AS $$
            BEGIN
                NEW.updated_at = CURRENT_TIMESTAMP;
                RETURN NEW;
            END;
            $$ language 'plpgsql';
            
            CREATE TRIGGER update_mine_sites_updated_at BEFORE UPDATE ON spatial.mine_sites 
                FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
            CREATE TRIGGER update_operational_zones_updated_at BEFORE UPDATE ON spatial.operational_zones 
                FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
            CREATE TRIGGER update_sensor_locations_updated_at BEFORE UPDATE ON spatial.sensor_locations 
                FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
            CREATE TRIGGER update_alert_configs_updated_at BEFORE UPDATE ON alerts.alert_configs 
                FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
            """
        ))
    
    async def get_applied_migrations(self, connection: asyncpg.Connection) -> List[str]:
        """Get list of applied migration versions."""
        try:
            # Ensure migrations table exists
            await connection.execute("""
                CREATE SCHEMA IF NOT EXISTS system;
                CREATE TABLE IF NOT EXISTS system.migrations (
                    version VARCHAR(10) PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
            
            rows = await connection.fetch("SELECT version FROM system.migrations ORDER BY version")
            return [row['version'] for row in rows]
        except Exception as e:
            logger.error(f"Failed to get applied migrations: {e}")
            return []
    
    async def apply_migration(self, connection: asyncpg.Connection, migration: DatabaseMigration) -> None:
        """Apply a single migration."""
        try:
            async with connection.transaction():
                # Execute migration SQL
                await connection.execute(migration.sql)
                
                # Record migration as applied
                await connection.execute(
                    "INSERT INTO system.migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING",
                    migration.version, migration.name
                )
                
            logger.info(f"Applied migration {migration}")
        except Exception as e:
            logger.error(f"Failed to apply migration {migration}: {e}")
            raise
    
    async def migrate(self, connection: asyncpg.Connection) -> None:
        """Apply all pending migrations."""
        applied_versions = await self.get_applied_migrations(connection)
        
        for migration in self.migrations:
            if migration.version not in applied_versions:
                logger.info(f"Applying migration {migration}")
                await self.apply_migration(connection, migration)
            else:
                logger.debug(f"Migration {migration.version} already applied")
        
        logger.info("Database migration completed")


async def create_all_schemas() -> None:
    """Create all database schemas and tables."""
    migration_manager = MigrationManager()
    
    async with get_postgres_connection() as connection:
        await migration_manager.migrate(connection)


async def migrate_database() -> None:
    """Run database migrations."""
    await create_all_schemas()


async def reset_database() -> None:
    """Reset database by dropping and recreating all schemas (development only)."""
    async with get_postgres_connection() as connection:
        async with connection.transaction():
            # Drop schemas in reverse order to handle dependencies
            await connection.execute("DROP SCHEMA IF EXISTS audit CASCADE")
            await connection.execute("DROP SCHEMA IF EXISTS alerts CASCADE") 
            await connection.execute("DROP SCHEMA IF EXISTS spatial CASCADE")
            await connection.execute("DROP SCHEMA IF EXISTS system CASCADE")
            
            logger.warning("Database schemas dropped")
    
    # Recreate schemas
    await create_all_schemas()
    logger.info("Database reset completed")