"""
Weather API clients for environmental data integration.
Supports multiple weather data sources for rainfall, temperature, and vibration data.
"""
import asyncio
import aiohttp
import logging
from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any, Union
from datetime import datetime, timedelta
from dataclasses import dataclass
from enum import Enum
import json

from ..models.core import WeatherData, Coordinate


class WeatherAPIError(Exception):
    """Custom exception for weather API errors."""
    pass


class DataSource(Enum):
    """Supported weather data sources."""
    OPENWEATHER = "openweather"
    WEATHERAPI = "weatherapi"
    MOCK = "mock"
    LOCAL_STATION = "local_station"


@dataclass
class APICredentials:
    """API credentials for weather services."""
    api_key: str
    base_url: str
    rate_limit: int = 60  # requests per minute
    timeout: int = 30  # seconds


@dataclass
class WeatherAPIResponse:
    """Standardized response from weather APIs."""
    success: bool
    data: Optional[WeatherData] = None
    error_message: Optional[str] = None
    source: Optional[DataSource] = None
    response_time: Optional[float] = None


class BaseWeatherAPIClient(ABC):
    """Abstract base class for weather API clients."""
    
    def __init__(self, credentials: APICredentials, logger: Optional[logging.Logger] = None):
        self.credentials = credentials
        self.logger = logger or logging.getLogger(__name__)
        self.session: Optional[aiohttp.ClientSession] = None
        self.request_count = 0
        self.last_request_time = datetime.now()
    
    async def __aenter__(self):
        """Async context manager entry."""
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.credentials.timeout)
        )
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.session:
            await self.session.close()
    
    @abstractmethod
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get current weather data for a location."""
        pass
    
    @abstractmethod
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get historical weather data for a time range."""
        pass
    
    async def _rate_limit_check(self) -> None:
        """Check and enforce rate limiting."""
        now = datetime.now()
        time_diff = (now - self.last_request_time).total_seconds()
        
        # Reset counter if more than a minute has passed
        if time_diff >= 60:
            self.request_count = 0
            self.last_request_time = now
        
        # Check if we've exceeded rate limit
        if self.request_count >= self.credentials.rate_limit:
            sleep_time = 60 - time_diff
            if sleep_time > 0:
                self.logger.warning(f"Rate limit reached, sleeping for {sleep_time:.1f} seconds")
                await asyncio.sleep(sleep_time)
                self.request_count = 0
                self.last_request_time = datetime.now()
        
        self.request_count += 1
    
    async def _make_request(self, url: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Make HTTP request with error handling."""
        await self._rate_limit_check()
        
        try:
            start_time = datetime.now()
            async with self.session.get(url, params=params) as response:
                response_time = (datetime.now() - start_time).total_seconds()
                
                if response.status == 200:
                    data = await response.json()
                    self.logger.debug(f"API request successful: {url} ({response_time:.2f}s)")
                    return data
                else:
                    error_text = await response.text()
                    raise WeatherAPIError(f"API request failed: {response.status} - {error_text}")
                    
        except asyncio.TimeoutError:
            raise WeatherAPIError("API request timed out")
        except aiohttp.ClientError as e:
            raise WeatherAPIError(f"Network error: {str(e)}")


class OpenWeatherMapClient(BaseWeatherAPIClient):
    """OpenWeatherMap API client for weather data."""
    
    def __init__(self, api_key: str, logger: Optional[logging.Logger] = None):
        credentials = APICredentials(
            api_key=api_key,
            base_url="https://api.openweathermap.org/data/2.5",
            rate_limit=60,
            timeout=30
        )
        super().__init__(credentials, logger)
    
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get current weather from OpenWeatherMap."""
        try:
            url = f"{self.credentials.base_url}/weather"
            params = {
                "lat": location.latitude,
                "lon": location.longitude,
                "appid": self.credentials.api_key,
                "units": "metric"
            }
            
            start_time = datetime.now()
            data = await self._make_request(url, params)
            response_time = (datetime.now() - start_time).total_seconds()
            
            weather_data = self._parse_current_weather(data, location)
            
            return WeatherAPIResponse(
                success=True,
                data=weather_data,
                source=DataSource.OPENWEATHER,
                response_time=response_time
            )
            
        except Exception as e:
            self.logger.error(f"OpenWeatherMap current weather request failed: {str(e)}")
            return WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.OPENWEATHER
            )
    
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get historical weather from OpenWeatherMap (requires paid plan)."""
        try:
            results = []
            current_time = start_time
            
            # OpenWeatherMap historical API requires timestamp for each request
            while current_time <= end_time:
                url = f"{self.credentials.base_url}/onecall/timemachine"
                params = {
                    "lat": location.latitude,
                    "lon": location.longitude,
                    "dt": int(current_time.timestamp()),
                    "appid": self.credentials.api_key,
                    "units": "metric"
                }
                
                try:
                    request_start = datetime.now()
                    data = await self._make_request(url, params)
                    response_time = (datetime.now() - request_start).total_seconds()
                    
                    weather_data = self._parse_historical_weather(data, location, current_time)
                    
                    results.append(WeatherAPIResponse(
                        success=True,
                        data=weather_data,
                        source=DataSource.OPENWEATHER,
                        response_time=response_time
                    ))
                    
                except Exception as e:
                    self.logger.warning(f"Failed to get historical data for {current_time}: {str(e)}")
                    results.append(WeatherAPIResponse(
                        success=False,
                        error_message=str(e),
                        source=DataSource.OPENWEATHER
                    ))
                
                # Move to next hour
                current_time += timedelta(hours=1)
            
            return results
            
        except Exception as e:
            self.logger.error(f"OpenWeatherMap historical weather request failed: {str(e)}")
            return [WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.OPENWEATHER
            )]
    
    def _parse_current_weather(self, data: Dict[str, Any], location: Coordinate) -> WeatherData:
        """Parse OpenWeatherMap current weather response."""
        main = data.get("main", {})
        wind = data.get("wind", {})
        rain = data.get("rain", {})
        
        return WeatherData(
            timestamp=datetime.now(),
            location=location,
            temperature=main.get("temp"),
            humidity=main.get("humidity"),
            rainfall=rain.get("1h", 0.0) if rain else None,
            wind_speed=wind.get("speed"),
            vibration=None  # Not available from OpenWeatherMap
        )
    
    def _parse_historical_weather(
        self, 
        data: Dict[str, Any], 
        location: Coordinate, 
        timestamp: datetime
    ) -> WeatherData:
        """Parse OpenWeatherMap historical weather response."""
        current = data.get("current", {})
        
        return WeatherData(
            timestamp=timestamp,
            location=location,
            temperature=current.get("temp"),
            humidity=current.get("humidity"),
            rainfall=current.get("rain", {}).get("1h") if "rain" in current else None,
            wind_speed=current.get("wind_speed"),
            vibration=None  # Not available from OpenWeatherMap
        )


class WeatherAPIClient(BaseWeatherAPIClient):
    """WeatherAPI.com client for weather data."""
    
    def __init__(self, api_key: str, logger: Optional[logging.Logger] = None):
        credentials = APICredentials(
            api_key=api_key,
            base_url="https://api.weatherapi.com/v1",
            rate_limit=100,
            timeout=30
        )
        super().__init__(credentials, logger)
    
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get current weather from WeatherAPI.com."""
        try:
            url = f"{self.credentials.base_url}/current.json"
            params = {
                "key": self.credentials.api_key,
                "q": f"{location.latitude},{location.longitude}",
                "aqi": "no"
            }
            
            start_time = datetime.now()
            data = await self._make_request(url, params)
            response_time = (datetime.now() - start_time).total_seconds()
            
            weather_data = self._parse_weather_response(data, location)
            
            return WeatherAPIResponse(
                success=True,
                data=weather_data,
                source=DataSource.WEATHERAPI,
                response_time=response_time
            )
            
        except Exception as e:
            self.logger.error(f"WeatherAPI current weather request failed: {str(e)}")
            return WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.WEATHERAPI
            )
    
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get historical weather from WeatherAPI.com."""
        try:
            results = []
            current_date = start_time.date()
            end_date = end_time.date()
            
            while current_date <= end_date:
                url = f"{self.credentials.base_url}/history.json"
                params = {
                    "key": self.credentials.api_key,
                    "q": f"{location.latitude},{location.longitude}",
                    "dt": current_date.strftime("%Y-%m-%d")
                }
                
                try:
                    request_start = datetime.now()
                    data = await self._make_request(url, params)
                    response_time = (datetime.now() - request_start).total_seconds()
                    
                    # Parse hourly data for the day
                    day_results = self._parse_historical_day(data, location, current_date)
                    
                    for weather_data in day_results:
                        results.append(WeatherAPIResponse(
                            success=True,
                            data=weather_data,
                            source=DataSource.WEATHERAPI,
                            response_time=response_time
                        ))
                    
                except Exception as e:
                    self.logger.warning(f"Failed to get historical data for {current_date}: {str(e)}")
                    results.append(WeatherAPIResponse(
                        success=False,
                        error_message=str(e),
                        source=DataSource.WEATHERAPI
                    ))
                
                current_date += timedelta(days=1)
            
            return results
            
        except Exception as e:
            self.logger.error(f"WeatherAPI historical weather request failed: {str(e)}")
            return [WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.WEATHERAPI
            )]
    
    def _parse_weather_response(self, data: Dict[str, Any], location: Coordinate) -> WeatherData:
        """Parse WeatherAPI.com response."""
        current = data.get("current", {})
        
        return WeatherData(
            timestamp=datetime.now(),
            location=location,
            temperature=current.get("temp_c"),
            humidity=current.get("humidity"),
            rainfall=current.get("precip_mm"),
            wind_speed=current.get("wind_kph"),
            vibration=None  # Not available from WeatherAPI
        )
    
    def _parse_historical_day(
        self, 
        data: Dict[str, Any], 
        location: Coordinate, 
        date
    ) -> List[WeatherData]:
        """Parse historical day data into hourly weather data."""
        results = []
        forecast = data.get("forecast", {})
        forecastday = forecast.get("forecastday", [])
        
        if forecastday:
            hours = forecastday[0].get("hour", [])
            for hour_data in hours:
                timestamp_str = hour_data.get("time")
                if timestamp_str:
                    timestamp = datetime.fromisoformat(timestamp_str.replace(" ", "T"))
                    
                    weather_data = WeatherData(
                        timestamp=timestamp,
                        location=location,
                        temperature=hour_data.get("temp_c"),
                        humidity=hour_data.get("humidity"),
                        rainfall=hour_data.get("precip_mm"),
                        wind_speed=hour_data.get("wind_kph"),
                        vibration=None
                    )
                    results.append(weather_data)
        
        return results


class LocalStationClient(BaseWeatherAPIClient):
    """Client for local weather station data including vibration sensors."""
    
    def __init__(self, station_url: str, logger: Optional[logging.Logger] = None):
        credentials = APICredentials(
            api_key="",  # No API key needed for local stations
            base_url=station_url,
            rate_limit=120,
            timeout=10
        )
        super().__init__(credentials, logger)
    
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get current weather from local station."""
        try:
            url = f"{self.credentials.base_url}/current"
            params = {
                "lat": location.latitude,
                "lon": location.longitude
            }
            
            start_time = datetime.now()
            data = await self._make_request(url, params)
            response_time = (datetime.now() - start_time).total_seconds()
            
            weather_data = self._parse_local_station_data(data, location)
            
            return WeatherAPIResponse(
                success=True,
                data=weather_data,
                source=DataSource.LOCAL_STATION,
                response_time=response_time
            )
            
        except Exception as e:
            self.logger.error(f"Local station current weather request failed: {str(e)}")
            return WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.LOCAL_STATION
            )
    
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get historical weather from local station."""
        try:
            url = f"{self.credentials.base_url}/historical"
            params = {
                "lat": location.latitude,
                "lon": location.longitude,
                "start": start_time.isoformat(),
                "end": end_time.isoformat()
            }
            
            request_start = datetime.now()
            data = await self._make_request(url, params)
            response_time = (datetime.now() - request_start).total_seconds()
            
            results = []
            readings = data.get("readings", [])
            
            for reading in readings:
                weather_data = self._parse_local_station_data(reading, location)
                results.append(WeatherAPIResponse(
                    success=True,
                    data=weather_data,
                    source=DataSource.LOCAL_STATION,
                    response_time=response_time
                ))
            
            return results
            
        except Exception as e:
            self.logger.error(f"Local station historical weather request failed: {str(e)}")
            return [WeatherAPIResponse(
                success=False,
                error_message=str(e),
                source=DataSource.LOCAL_STATION
            )]
    
    def _parse_local_station_data(self, data: Dict[str, Any], location: Coordinate) -> WeatherData:
        """Parse local weather station data."""
        timestamp_str = data.get("timestamp")
        timestamp = datetime.fromisoformat(timestamp_str) if timestamp_str else datetime.now()
        
        return WeatherData(
            timestamp=timestamp,
            location=location,
            temperature=data.get("temperature"),
            humidity=data.get("humidity"),
            rainfall=data.get("rainfall"),
            wind_speed=data.get("wind_speed"),
            vibration=data.get("vibration")  # Available from local stations
        )


class MockWeatherClient(BaseWeatherAPIClient):
    """Mock weather client for testing and development."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        credentials = APICredentials(
            api_key="mock",
            base_url="mock://weather",
            rate_limit=1000,
            timeout=1
        )
        super().__init__(credentials, logger)
    
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get mock current weather data."""
        # Simulate API delay
        await asyncio.sleep(0.1)
        
        weather_data = WeatherData(
            timestamp=datetime.now(),
            location=location,
            temperature=20.0 + (location.latitude % 10),
            humidity=60.0 + (location.longitude % 20),
            rainfall=5.0 if abs(location.latitude) % 2 == 0 else 0.0,
            wind_speed=10.0 + (location.elevation or 0) / 100,
            vibration=2.5 + (abs(location.latitude + location.longitude) % 5)
        )
        
        return WeatherAPIResponse(
            success=True,
            data=weather_data,
            source=DataSource.MOCK,
            response_time=0.1
        )
    
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get mock historical weather data."""
        results = []
        current_time = start_time
        
        while current_time <= end_time:
            # Simulate API delay
            await asyncio.sleep(0.01)
            
            weather_data = WeatherData(
                timestamp=current_time,
                location=location,
                temperature=15.0 + (current_time.hour % 12),
                humidity=50.0 + (current_time.minute % 30),
                rainfall=2.0 if current_time.hour % 6 == 0 else 0.0,
                wind_speed=8.0 + (current_time.hour % 8),
                vibration=1.5 + (current_time.minute % 4)
            )
            
            results.append(WeatherAPIResponse(
                success=True,
                data=weather_data,
                source=DataSource.MOCK,
                response_time=0.01
            ))
            
            current_time += timedelta(hours=1)
        
        return results


class WeatherAPIManager:
    """Manager for multiple weather API clients with fallback support."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        self.clients: Dict[DataSource, BaseWeatherAPIClient] = {}
        self.primary_source = DataSource.OPENWEATHER
        self.fallback_sources = [DataSource.WEATHERAPI, DataSource.LOCAL_STATION, DataSource.MOCK]
    
    def add_client(self, source: DataSource, client: BaseWeatherAPIClient) -> None:
        """Add a weather API client."""
        self.clients[source] = client
        self.logger.info(f"Added weather client for {source.value}")
    
    def set_primary_source(self, source: DataSource) -> None:
        """Set the primary weather data source."""
        if source in self.clients:
            self.primary_source = source
            self.logger.info(f"Set primary weather source to {source.value}")
        else:
            raise ValueError(f"Client for {source.value} not configured")
    
    def set_fallback_sources(self, sources: List[DataSource]) -> None:
        """Set fallback weather data sources."""
        self.fallback_sources = sources
        self.logger.info(f"Set fallback sources to {[s.value for s in sources]}")
    
    async def get_current_weather(self, location: Coordinate) -> WeatherAPIResponse:
        """Get current weather with fallback support."""
        # Try primary source first
        sources_to_try = [self.primary_source] + self.fallback_sources
        
        for source in sources_to_try:
            if source not in self.clients:
                continue
                
            try:
                client = self.clients[source]
                async with client:
                    response = await client.get_current_weather(location)
                    
                    if response.success:
                        self.logger.debug(f"Successfully got weather from {source.value}")
                        return response
                    else:
                        self.logger.warning(f"Weather request failed for {source.value}: {response.error_message}")
                        
            except Exception as e:
                self.logger.warning(f"Weather client {source.value} failed: {str(e)}")
                continue
        
        # All sources failed
        return WeatherAPIResponse(
            success=False,
            error_message="All weather data sources failed"
        )
    
    async def get_historical_weather(
        self, 
        location: Coordinate, 
        start_time: datetime, 
        end_time: datetime
    ) -> List[WeatherAPIResponse]:
        """Get historical weather with fallback support."""
        sources_to_try = [self.primary_source] + self.fallback_sources
        
        for source in sources_to_try:
            if source not in self.clients:
                continue
                
            try:
                client = self.clients[source]
                async with client:
                    responses = await client.get_historical_weather(location, start_time, end_time)
                    
                    # Check if we got any successful responses
                    successful_responses = [r for r in responses if r.success]
                    if successful_responses:
                        self.logger.info(
                            f"Got {len(successful_responses)}/{len(responses)} historical records from {source.value}"
                        )
                        return responses
                    else:
                        self.logger.warning(f"No successful historical data from {source.value}")
                        
            except Exception as e:
                self.logger.warning(f"Historical weather client {source.value} failed: {str(e)}")
                continue
        
        # All sources failed
        return [WeatherAPIResponse(
            success=False,
            error_message="All weather data sources failed for historical data"
        )]