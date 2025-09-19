-- Initialize PostgreSQL database for rockfall prediction system

-- Enable PostGIS extension
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_topology;

-- Create schemas
CREATE SCHEMA IF NOT EXISTS spatial;
CREATE SCHEMA IF NOT EXISTS alerts;
CREATE SCHEMA IF NOT EXISTS system;

-- Create spatial data tables
CREATE TABLE IF NOT EXISTS spatial.mine_sites (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    boundaries GEOMETRY(POLYGON, 4326),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spatial.operational_zones (
    id SERIAL PRIMARY KEY,
    site_id INTEGER REFERENCES spatial.mine_sites(id),
    zone_name VARCHAR(255) NOT NULL,
    zone_type VARCHAR(100),
    boundaries GEOMETRY(POLYGON, 4326),
    risk_level VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS spatial.sensor_locations (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(255) UNIQUE NOT NULL,
    site_id INTEGER REFERENCES spatial.mine_sites(id),
    location GEOMETRY(POINT, 4326),
    sensor_type VARCHAR(100),
    installation_date DATE,
    status VARCHAR(50) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create alert configuration tables
CREATE TABLE IF NOT EXISTS alerts.alert_configs (
    id SERIAL PRIMARY KEY,
    site_id INTEGER REFERENCES spatial.mine_sites(id),
    severity VARCHAR(50) NOT NULL,
    threshold_value FLOAT NOT NULL,
    notification_channels TEXT[],
    escalation_rules JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS alerts.alert_history (
    id SERIAL PRIMARY KEY,
    alert_id VARCHAR(255) UNIQUE NOT NULL,
    site_id INTEGER REFERENCES spatial.mine_sites(id),
    severity VARCHAR(50) NOT NULL,
    location GEOMETRY(POINT, 4326),
    risk_score FLOAT,
    message TEXT,
    recommended_actions TEXT[],
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    acknowledged_at TIMESTAMP,
    resolved_at TIMESTAMP,
    outcome JSONB
);

-- Create system tables
CREATE TABLE IF NOT EXISTS system.model_versions (
    id SERIAL PRIMARY KEY,
    model_name VARCHAR(255) NOT NULL,
    version VARCHAR(100) NOT NULL,
    model_path VARCHAR(500),
    performance_metrics JSONB,
    deployed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    is_active BOOLEAN DEFAULT false
);

-- Create indexes for performance
CREATE INDEX IF NOT EXISTS idx_mine_sites_boundaries ON spatial.mine_sites USING GIST (boundaries);
CREATE INDEX IF NOT EXISTS idx_operational_zones_boundaries ON spatial.operational_zones USING GIST (boundaries);
CREATE INDEX IF NOT EXISTS idx_sensor_locations_location ON spatial.sensor_locations USING GIST (location);
CREATE INDEX IF NOT EXISTS idx_alert_history_created_at ON alerts.alert_history (created_at);
CREATE INDEX IF NOT EXISTS idx_alert_history_location ON alerts.alert_history USING GIST (location);

-- Insert sample data
INSERT INTO spatial.mine_sites (name, boundaries) VALUES 
('Demo Mine Site', ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))', 4326))
ON CONFLICT DO NOTHING;