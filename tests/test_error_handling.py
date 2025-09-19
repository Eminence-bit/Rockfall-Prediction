"""
Unit tests for error handling mechanisms.
"""
import pytest
import time
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from src.services.error_handling import (
    ErrorHandler, ErrorSeverity, RetryPolicy, CircuitBreaker,
    with_retry, with_circuit_breaker, handle_exceptions
)


class TestRetryPolicy:
    """Test cases for retry policy."""
    
    def test_linear_backoff(self):
        """Test linear backoff delay calculation."""
        policy = RetryPolicy(base_delay=2.0, exponential_backoff=False, jitter=False)
        
        assert policy.get_delay(1) == 2.0
        assert policy.get_delay(2) == 2.0
        assert policy.get_delay(3) == 2.0
    
    def test_exponential_backoff(self):
        """Test exponential backoff delay calculation."""
        policy = RetryPolicy(base_delay=1.0, exponential_backoff=True, jitter=False)
        
        assert policy.get_delay(1) == 1.0
        assert policy.get_delay(2) == 2.0
        assert policy.get_delay(3) == 4.0
    
    def test_max_delay_limit(self):
        """Test maximum delay limit."""
        policy = RetryPolicy(base_delay=1.0, max_delay=5.0, exponential_backoff=True, jitter=False)
        
        assert policy.get_delay(10) <= 5.0
    
    def test_jitter_variation(self):
        """Test that jitter adds variation to delays."""
        policy = RetryPolicy(base_delay=2.0, exponential_backoff=False, jitter=True)
        
        delays = [policy.get_delay(1) for _ in range(10)]
        
        # Should have some variation due to jitter
        assert len(set(delays)) > 1
        # All delays should be between 1.0 and 2.0 (50% to 100% of base)
        assert all(1.0 <= delay <= 2.0 for delay in delays)


class TestCircuitBreaker:
    """Test cases for circuit breaker."""
    
    def test_closed_state_allows_calls(self):
        """Test that closed circuit breaker allows function calls."""
        breaker = CircuitBreaker(failure_threshold=3)
        
        @breaker
        def test_function():
            return "success"
        
        result = test_function()
        assert result == "success"
        assert breaker.state == "CLOSED"
    
    def test_opens_after_threshold_failures(self):
        """Test that circuit breaker opens after threshold failures."""
        breaker = CircuitBreaker(failure_threshold=2)
        
        @breaker
        def failing_function():
            raise ValueError("Test error")
        
        # First failure
        with pytest.raises(ValueError):
            failing_function()
        assert breaker.state == "CLOSED"
        
        # Second failure - should open circuit
        with pytest.raises(ValueError):
            failing_function()
        assert breaker.state == "OPEN"
    
    def test_open_state_blocks_calls(self):
        """Test that open circuit breaker blocks function calls."""
        breaker = CircuitBreaker(failure_threshold=1)
        
        @breaker
        def failing_function():
            raise ValueError("Test error")
        
        # Trigger failure to open circuit
        with pytest.raises(ValueError):
            failing_function()
        
        # Next call should be blocked
        with pytest.raises(Exception, match="Circuit breaker is OPEN"):
            failing_function()
    
    def test_half_open_recovery(self):
        """Test circuit breaker recovery through half-open state."""
        breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=0.1)
        
        call_count = 0
        
        @breaker
        def test_function():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ValueError("First call fails")
            return "success"
        
        # First call fails, opens circuit
        with pytest.raises(ValueError):
            test_function()
        assert breaker.state == "OPEN"
        
        # Wait for recovery timeout
        time.sleep(0.2)
        
        # Next call should succeed and close circuit
        result = test_function()
        assert result == "success"
        assert breaker.state == "CLOSED"


class TestErrorHandler:
    """Test cases for error handler."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.handler = ErrorHandler()
    
    def test_record_error(self):
        """Test error recording functionality."""
        error_record = self.handler.record_error(
            error_type="test_error",
            severity=ErrorSeverity.HIGH,
            message="Test error message",
            context={"key": "value"}
        )
        
        assert error_record.error_type == "test_error"
        assert error_record.severity == ErrorSeverity.HIGH
        assert error_record.message == "Test error message"
        assert error_record.context["key"] == "value"
        assert not error_record.resolved
        
        assert len(self.handler.error_records) == 1
    
    def test_retry_with_policy_success(self):
        """Test successful operation with retry policy."""
        def successful_operation():
            return "success"
        
        result = self.handler.retry_with_policy(successful_operation, "default")
        assert result == "success"
    
    def test_retry_with_policy_eventual_success(self):
        """Test operation that succeeds after retries."""
        call_count = 0
        
        def eventually_successful_operation():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("Temporary failure")
            return "success"
        
        # Mock time.sleep to speed up test
        with patch('time.sleep'):
            result = self.handler.retry_with_policy(
                eventually_successful_operation, "network_error"
            )
        
        assert result == "success"
        assert call_count == 3
    
    def test_retry_with_policy_exhausted(self):
        """Test operation that fails all retry attempts."""
        def always_failing_operation():
            raise ValueError("Persistent failure")
        
        with patch('time.sleep'):
            with pytest.raises(ValueError, match="Persistent failure"):
                self.handler.retry_with_policy(
                    always_failing_operation, "network_error"
                )
        
        # Should have recorded the retry exhaustion error
        assert len(self.handler.error_records) == 1
        assert self.handler.error_records[0].error_type == "retry_exhausted"
    
    def test_get_error_summary(self):
        """Test error summary generation."""
        # Record some test errors
        self.handler.record_error("error1", ErrorSeverity.HIGH, "Message 1")
        self.handler.record_error("error2", ErrorSeverity.LOW, "Message 2")
        self.handler.record_error("error1", ErrorSeverity.MEDIUM, "Message 3")
        
        summary = self.handler.get_error_summary(hours=24)
        
        assert summary['total_errors'] == 3
        assert summary['by_severity']['high'] == 1
        assert summary['by_severity']['low'] == 1
        assert summary['by_severity']['medium'] == 1
        assert summary['by_type']['error1'] == 2
        assert summary['by_type']['error2'] == 1
        assert summary['unresolved_count'] == 3
    
    def test_resolve_error(self):
        """Test error resolution functionality."""
        error_record = self.handler.record_error(
            "test_error", ErrorSeverity.MEDIUM, "Test message"
        )
        
        assert not error_record.resolved
        assert error_record.resolution_timestamp is None
        
        self.handler.resolve_error(error_record)
        
        assert error_record.resolved
        assert error_record.resolution_timestamp is not None
    
    def test_clear_old_errors(self):
        """Test clearing of old error records."""
        # Create old error (simulate by modifying timestamp)
        old_error = self.handler.record_error(
            "old_error", ErrorSeverity.LOW, "Old message"
        )
        old_error.timestamp = datetime.now() - timedelta(days=35)
        
        # Create recent error
        self.handler.record_error("recent_error", ErrorSeverity.LOW, "Recent message")
        
        assert len(self.handler.error_records) == 2
        
        cleared_count = self.handler.clear_old_errors(days=30)
        
        assert cleared_count == 1
        assert len(self.handler.error_records) == 1
        assert self.handler.error_records[0].error_type == "recent_error"


class TestDecorators:
    """Test cases for error handling decorators."""
    
    def test_with_retry_decorator(self):
        """Test retry decorator functionality."""
        call_count = 0
        
        @with_retry("network_error")
        def test_function():
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                raise ValueError("Temporary failure")
            return "success"
        
        with patch('time.sleep'):
            result = test_function()
        
        assert result == "success"
        assert call_count == 2
    
    def test_with_circuit_breaker_decorator(self):
        """Test circuit breaker decorator functionality."""
        @with_circuit_breaker("test_service")
        def test_function():
            return "success"
        
        result = test_function()
        assert result == "success"
    
    def test_handle_exceptions_decorator(self):
        """Test exception handling decorator."""
        handler = ErrorHandler()
        
        @handle_exceptions("test_error", ErrorSeverity.HIGH, handler, reraise=False)
        def failing_function():
            raise ValueError("Test exception")
        
        result = failing_function()
        
        assert result is None  # Should return None when reraise=False
        assert len(handler.error_records) == 1
        assert handler.error_records[0].error_type == "test_error"
        assert handler.error_records[0].severity == ErrorSeverity.HIGH
    
    def test_handle_exceptions_decorator_reraise(self):
        """Test exception handling decorator with reraise."""
        handler = ErrorHandler()
        
        @handle_exceptions("test_error", ErrorSeverity.HIGH, handler, reraise=True)
        def failing_function():
            raise ValueError("Test exception")
        
        with pytest.raises(ValueError, match="Test exception"):
            failing_function()
        
        assert len(handler.error_records) == 1


if __name__ == "__main__":
    pytest.main([__file__])