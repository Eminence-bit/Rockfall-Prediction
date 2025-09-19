"""Database connection managers for PostgreSQL, InfluxDB, and Redis."""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Optional

import asyncpg
import redis.asyncio as redis
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from pydantic_settings import BaseSettings


logger = logging.getLogger(__name__)


class DatabaseSettings(BaseSettings):
    """Database configuration settings."""
    
    # PostgreSQL settings
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "rockfall_db"
    postgres_user: str = "rockfall_user"
    postgres_password: str = "rockfall_pass"
    
    # InfluxDB settings
    influxdb_url: str = "http://localhost:8086"
    influxdb_token: str = ""
    influxdb_org: str = "rockfall_org"
    influxdb_bucket: str = "sensor_data"
    
    # Redis settings
    redis_url: str = "redis://localhost:6379"
    redis_db: int = 0
    
    # Connection pool settings
    postgres_min_connections: int = 5
    postgres_max_connections: int = 20
    connection_timeout: int = 30
    
    class Config:
        env_file = ".env"


class DatabaseManager:
    """Manages database connections and connection pools."""
    
    def __init__(self, settings: Optional[DatabaseSettings] = None):
        self.settings = settings or DatabaseSettings()
        self._postgres_pool: Optional[asyncpg.Pool] = None
        self._influxdb_client: Optional[InfluxDBClientAsync] = None
        self._redis_client: Optional[redis.Redis] = None
        self._initialized = False
    
    async def initialize(self) -> None:
        """Initialize all database connections."""
        if self._initialized:
            return
            
        try:
            # Initialize PostgreSQL connection pool
            await self._init_postgres()
            
            # Initialize InfluxDB client
            await self._init_influxdb()
            
            # Initialize Redis client
            await self._init_redis()
            
            self._initialized = True
            logger.info("Database connections initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize database connections: {e}")
            await self.close()
            raise
    
    async def _init_postgres(self) -> None:
        """Initialize PostgreSQL connection pool."""
        try:
            self._postgres_pool = await asyncpg.create_pool(
                host=self.settings.postgres_host,
                port=self.settings.postgres_port,
                database=self.settings.postgres_db,
                user=self.settings.postgres_user,
                password=self.settings.postgres_password,
                min_size=self.settings.postgres_min_connections,
                max_size=self.settings.postgres_max_connections,
                command_timeout=self.settings.connection_timeout
            )
            logger.info("PostgreSQL connection pool created")
        except Exception as e:
            logger.error(f"Failed to create PostgreSQL connection pool: {e}")
            raise
    
    async def _init_influxdb(self) -> None:
        """Initialize InfluxDB client."""
        try:
            self._influxdb_client = InfluxDBClientAsync(
                url=self.settings.influxdb_url,
                token=self.settings.influxdb_token,
                org=self.settings.influxdb_org,
                timeout=self.settings.connection_timeout * 1000  # Convert to milliseconds
            )
            
            # Test connection
            health = await self._influxdb_client.health()
            if health.status != "pass":
                raise ConnectionError(f"InfluxDB health check failed: {health.message}")
                
            logger.info("InfluxDB client initialized")
        except Exception as e:
            logger.error(f"Failed to initialize InfluxDB client: {e}")
            raise
    
    async def _init_redis(self) -> None:
        """Initialize Redis client."""
        try:
            self._redis_client = redis.from_url(
                self.settings.redis_url,
                db=self.settings.redis_db,
                socket_timeout=self.settings.connection_timeout,
                socket_connect_timeout=self.settings.connection_timeout
            )
            
            # Test connection
            await self._redis_client.ping()
            logger.info("Redis client initialized")
        except Exception as e:
            logger.error(f"Failed to initialize Redis client: {e}")
            raise
    
    async def close(self) -> None:
        """Close all database connections."""
        if self._postgres_pool:
            await self._postgres_pool.close()
            self._postgres_pool = None
            
        if self._influxdb_client:
            await self._influxdb_client.close()
            self._influxdb_client = None
            
        if self._redis_client:
            await self._redis_client.close()
            self._redis_client = None
            
        self._initialized = False
        logger.info("Database connections closed")
    
    @asynccontextmanager
    async def get_postgres_connection(self) -> AsyncGenerator[asyncpg.Connection, None]:
        """Get a PostgreSQL connection from the pool."""
        if not self._postgres_pool:
            raise RuntimeError("PostgreSQL pool not initialized")
            
        async with self._postgres_pool.acquire() as connection:
            yield connection
    
    @property
    def influxdb_client(self) -> InfluxDBClientAsync:
        """Get InfluxDB client."""
        if not self._influxdb_client:
            raise RuntimeError("InfluxDB client not initialized")
        return self._influxdb_client
    
    @property
    def redis_client(self) -> redis.Redis:
        """Get Redis client."""
        if not self._redis_client:
            raise RuntimeError("Redis client not initialized")
        return self._redis_client
    
    async def health_check(self) -> dict:
        """Check health of all database connections."""
        health_status = {
            "postgres": False,
            "influxdb": False,
            "redis": False
        }
        
        # Check PostgreSQL
        try:
            async with self.get_postgres_connection() as conn:
                await conn.fetchval("SELECT 1")
            health_status["postgres"] = True
        except Exception as e:
            logger.error(f"PostgreSQL health check failed: {e}")
        
        # Check InfluxDB
        try:
            health = await self._influxdb_client.health()
            health_status["influxdb"] = health.status == "pass"
        except Exception as e:
            logger.error(f"InfluxDB health check failed: {e}")
        
        # Check Redis
        try:
            await self._redis_client.ping()
            health_status["redis"] = True
        except Exception as e:
            logger.error(f"Redis health check failed: {e}")
        
        return health_status


# Global database manager instance
_db_manager: Optional[DatabaseManager] = None


async def get_database_manager() -> DatabaseManager:
    """Get the global database manager instance."""
    global _db_manager
    if _db_manager is None:
        _db_manager = DatabaseManager()
        await _db_manager.initialize()
    return _db_manager


async def get_postgres_connection() -> AsyncGenerator[asyncpg.Connection, None]:
    """Get a PostgreSQL connection."""
    db_manager = await get_database_manager()
    async with db_manager.get_postgres_connection() as conn:
        yield conn


async def get_influxdb_connection() -> InfluxDBClientAsync:
    """Get InfluxDB client."""
    db_manager = await get_database_manager()
    return db_manager.influxdb_client


async def get_redis_connection() -> redis.Redis:
    """Get Redis client."""
    db_manager = await get_database_manager()
    return db_manager.redis_client


async def close_database_connections():
    """Close all database connections."""
    global _db_manager
    if _db_manager:
        await _db_manager.close()
        _db_manager = None