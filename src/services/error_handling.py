"""
Error handling mechanisms for data ingestion service.
"""
import logging
from typing import Dict, List, Optional, Any, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import time
import functools


class ErrorSeverity(Enum):
    """Error severity levels."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class ErrorRecord:
    """Record of an error occurrence."""
    timestamp: datetime
    error_type: str
    severity: ErrorSeverity
    message: str
    context: Dict[str, Any] = field(default_factory=dict)
    resolved: bool = False
    resolution_timestamp: Optional[datetime] = None


class RetryPolicy:
    """Configurable retry policy for failed operations."""
    
    def __init__(
        self,
        max_attempts: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        exponential_backoff: bool = True,
        jitter: bool = True
    ):
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_backoff = exponential_backoff
        self.jitter = jitter
    
    def get_delay(self, attempt: int) -> float:
        """Calculate delay for given attempt number."""
        if self.exponential_backoff:
            delay = self.base_delay * (2 ** (attempt - 1))
        else:
            delay = self.base_delay
        
        delay = min(delay, self.max_delay)
        
        if self.jitter:
            import random
            delay *= (0.5 + random.random() * 0.5)
        
        return delay


class CircuitBreaker:
    """Circuit breaker pattern implementation for service resilience."""
    
    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 60.0,
        expected_exception: type = Exception
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        
        self.failure_count = 0
        self.last_failure_time = None
        self.state = "CLOSED"  # CLOSED, OPEN, HALF_OPEN
    
    def __call__(self, func: Callable) -> Callable:
        """Decorator to apply circuit breaker to a function."""
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            if self.state == "OPEN":
                if self._should_attempt_reset():
                    self.state = "HALF_OPEN"
                else:
                    raise Exception("Circuit breaker is OPEN")
            
            try:
                result = func(*args, **kwargs)
                self._on_success()
                return result
            except self.expected_exception as e:
                self._on_failure()
                raise e
        
        return wrapper
    
    def _should_attempt_reset(self) -> bool:
        """Check if enough time has passed to attempt reset."""
        if self.last_failure_time is None:
            return True
        return time.time() - self.last_failure_time >= self.recovery_timeout
    
    def _on_success(self):
        """Handle successful operation."""
        self.failure_count = 0
        self.state = "CLOSED"
    
    def _on_failure(self):
        """Handle failed operation."""
        self.failure_count += 1
        self.last_failure_time = time.time()
        
        if self.failure_count >= self.failure_threshold:
            self.state = "OPEN"


class ErrorHandler:
    """Centralized error handling and recovery system."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        self.error_records: List[ErrorRecord] = []
        self.retry_policies: Dict[str, RetryPolicy] = {}
        self.circuit_breakers: Dict[str, CircuitBreaker] = {}
        
        # Default retry policies
        self.retry_policies.update({
            'network_error': RetryPolicy(max_attempts=3, base_delay=2.0),
            'database_error': RetryPolicy(max_attempts=5, base_delay=1.0),
            'validation_error': RetryPolicy(max_attempts=1),  # No retry for validation
            'file_error': RetryPolicy(max_attempts=2, base_delay=0.5)
        })
    
    def record_error(
        self,
        error_type: str,
        severity: ErrorSeverity,
        message: str,
        context: Optional[Dict[str, Any]] = None
    ) -> ErrorRecord:
        """Record an error occurrence."""
        error_record = ErrorRecord(
            timestamp=datetime.now(),
            error_type=error_type,
            severity=severity,
            message=message,
            context=context or {}
        )
        
        self.error_records.append(error_record)
        
        # Log based on severity
        if severity == ErrorSeverity.CRITICAL:
            self.logger.critical(f"{error_type}: {message}")
        elif severity == ErrorSeverity.HIGH:
            self.logger.error(f"{error_type}: {message}")
        elif severity == ErrorSeverity.MEDIUM:
            self.logger.warning(f"{error_type}: {message}")
        else:
            self.logger.info(f"{error_type}: {message}")
        
        return error_record
    
    def retry_with_policy(
        self,
        operation: Callable,
        policy_name: str,
        *args,
        **kwargs
    ) -> Any:
        """Execute operation with retry policy."""
        policy = self.retry_policies.get(policy_name, RetryPolicy())
        last_exception = None
        
        for attempt in range(1, policy.max_attempts + 1):
            try:
                return operation(*args, **kwargs)
            except Exception as e:
                last_exception = e
                
                if attempt < policy.max_attempts:
                    delay = policy.get_delay(attempt)
                    self.logger.warning(
                        f"Attempt {attempt} failed, retrying in {delay:.2f}s: {str(e)}"
                    )
                    time.sleep(delay)
                else:
                    self.record_error(
                        error_type="retry_exhausted",
                        severity=ErrorSeverity.HIGH,
                        message=f"All {policy.max_attempts} attempts failed",
                        context={'operation': operation.__name__, 'error': str(e)}
                    )
        
        raise last_exception
    
    def get_circuit_breaker(self, service_name: str) -> CircuitBreaker:
        """Get or create circuit breaker for service."""
        if service_name not in self.circuit_breakers:
            self.circuit_breakers[service_name] = CircuitBreaker()
        return self.circuit_breakers[service_name]
    
    def get_error_summary(self, hours: int = 24) -> Dict[str, Any]:
        """Get error summary for specified time period."""
        cutoff_time = datetime.now() - timedelta(hours=hours)
        recent_errors = [
            error for error in self.error_records
            if error.timestamp >= cutoff_time
        ]
        
        summary = {
            'total_errors': len(recent_errors),
            'by_severity': {},
            'by_type': {},
            'unresolved_count': 0,
            'time_period_hours': hours
        }
        
        for error in recent_errors:
            # Count by severity
            severity_key = error.severity.value
            summary['by_severity'][severity_key] = summary['by_severity'].get(severity_key, 0) + 1
            
            # Count by type
            summary['by_type'][error.error_type] = summary['by_type'].get(error.error_type, 0) + 1
            
            # Count unresolved
            if not error.resolved:
                summary['unresolved_count'] += 1
        
        return summary
    
    def resolve_error(self, error_record: ErrorRecord) -> None:
        """Mark an error as resolved."""
        error_record.resolved = True
        error_record.resolution_timestamp = datetime.now()
        
        self.logger.info(f"Error resolved: {error_record.error_type} - {error_record.message}")
    
    def clear_old_errors(self, days: int = 30) -> int:
        """Clear error records older than specified days."""
        cutoff_time = datetime.now() - timedelta(days=days)
        initial_count = len(self.error_records)
        
        self.error_records = [
            error for error in self.error_records
            if error.timestamp >= cutoff_time
        ]
        
        cleared_count = initial_count - len(self.error_records)
        self.logger.info(f"Cleared {cleared_count} old error records")
        
        return cleared_count


# Decorator functions for common error handling patterns
def with_retry(policy_name: str = "default", error_handler: Optional[ErrorHandler] = None):
    """Decorator to add retry logic to functions."""
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            handler = error_handler or ErrorHandler()
            return handler.retry_with_policy(func, policy_name, *args, **kwargs)
        return wrapper
    return decorator


def with_circuit_breaker(service_name: str, error_handler: Optional[ErrorHandler] = None):
    """Decorator to add circuit breaker to functions."""
    def decorator(func: Callable) -> Callable:
        handler = error_handler or ErrorHandler()
        circuit_breaker = handler.get_circuit_breaker(service_name)
        return circuit_breaker(func)
    return decorator


def handle_exceptions(
    error_type: str,
    severity: ErrorSeverity = ErrorSeverity.MEDIUM,
    error_handler: Optional[ErrorHandler] = None,
    reraise: bool = True
):
    """Decorator to handle and record exceptions."""
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            handler = error_handler or ErrorHandler()
            try:
                return func(*args, **kwargs)
            except Exception as e:
                handler.record_error(
                    error_type=error_type,
                    severity=severity,
                    message=str(e),
                    context={'function': func.__name__, 'args': str(args)[:100]}
                )
                if reraise:
                    raise
                return None
        return wrapper
    return decorator