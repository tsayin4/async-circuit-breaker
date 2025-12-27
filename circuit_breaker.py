"""
Async Circuit Breaker Implementation
Prevents cascade failures in distributed async systems
"""

import asyncio
import time
from enum import Enum
from typing import Optional, Callable, Any
from dataclasses import dataclass, field


class CircuitState(Enum):
    """Circuit breaker states following standard pattern"""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Failing, rejecting requests
    HALF_OPEN = "half_open"  # Testing if service recovered


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker behavior"""
    failure_threshold: int = 5  # Failures before opening
    success_threshold: int = 2  # Successes in half-open to close
    timeout: float = 60.0  # Seconds to wait before half-open
    half_open_max_calls: int = 3  # Max concurrent calls in half-open
    
    def __post_init__(self):
        if self.failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if self.success_threshold < 1:
            raise ValueError("success_threshold must be >= 1")
        if self.timeout <= 0:
            raise ValueError("timeout must be > 0")


@dataclass
class CircuitMetrics:
    """Metrics for circuit breaker monitoring"""
    total_calls: int = 0
    successful_calls: int = 0
    failed_calls: int = 0
    rejected_calls: int = 0
    state_changes: dict = field(default_factory=dict)
    
    def record_success(self):
        self.total_calls += 1
        self.successful_calls += 1
    
    def record_failure(self):
        self.total_calls += 1
        self.failed_calls += 1
    
    def record_rejection(self):
        self.rejected_calls += 1
    
    def record_state_change(self, from_state: CircuitState, to_state: CircuitState):
        key = f"{from_state.value}_to_{to_state.value}"
        self.state_changes[key] = self.state_changes.get(key, 0) + 1


class CircuitBreakerError(Exception):
    """Raised when circuit breaker is open"""
    pass


class AsyncCircuitBreaker:
    """
    Production-grade async circuit breaker for preventing cascade failures.
    
    Key Design Decisions:
    1. asyncio.Lock for state management (not threading.Lock)
       - Reason: Async-native, no blocking
       - Trade-off: Single event loop only
    
    2. Time-based state transitions
       - Reason: Automatic recovery attempts
       - Alternative: Manual reset (not chosen - requires intervention)
    
    3. Consecutive failure counting
       - Reason: Transient errors don't trigger immediately
       - Trade-off: Slower to detect persistent failures
    """
    
    def __init__(
        self,
        config: Optional[CircuitBreakerConfig] = None,
        name: str = "default"
    ):
        self.config = config or CircuitBreakerConfig()
        self.name = name
        
        # State management
        self._state = CircuitState.CLOSED
        self._lock = asyncio.Lock()  # Key decision: async lock
        
        # Failure tracking
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: Optional[float] = None
        self._opened_at: Optional[float] = None
        
        # Half-open state tracking
        self._half_open_calls = 0
        
        # Metrics
        self.metrics = CircuitMetrics()
    
    @property
    def state(self) -> CircuitState:
        """Current circuit state (thread-safe read)"""
        return self._state
    
    async def call(
        self,
        func: Callable,
        *args,
        fallback: Optional[Callable] = None,
        **kwargs
    ) -> Any:
        """
        Execute function with circuit breaker protection.
        
        Args:
            func: Async function to execute
            *args: Positional arguments for func
            fallback: Optional fallback function if circuit is open
            **kwargs: Keyword arguments for func
        
        Returns:
            Result from func or fallback
        
        Raises:
            CircuitBreakerError: If circuit is open and no fallback provided
        """
        async with self._lock:
            await self._check_and_update_state()
            
            if self._state == CircuitState.OPEN:
                self.metrics.record_rejection()
                if fallback:
                    return await fallback(*args, **kwargs) if asyncio.iscoroutinefunction(fallback) else fallback(*args, **kwargs)
                raise CircuitBreakerError(
                    f"Circuit breaker '{self.name}' is OPEN. "
                    f"Opened at {self._opened_at}, timeout: {self.config.timeout}s"
                )
            
            if self._state == CircuitState.HALF_OPEN:
                if self._half_open_calls >= self.config.half_open_max_calls:
                    self.metrics.record_rejection()
                    raise CircuitBreakerError(
                        f"Circuit breaker '{self.name}' is HALF_OPEN "
                        f"with max concurrent calls reached"
                    )
                self._half_open_calls += 1
        
        # Execute function outside lock to prevent blocking other calls
        try:
            result = await func(*args, **kwargs)
            await self._on_success()
            return result
        except Exception as e:
            await self._on_failure(e)
            raise
        finally:
            if self._state == CircuitState.HALF_OPEN:
                async with self._lock:
                    self._half_open_calls -= 1
    
    async def _check_and_update_state(self):
        """Check if state should transition based on time/conditions"""
        if self._state == CircuitState.OPEN:
            if self._should_attempt_reset():
                await self._transition_to_half_open()
    
    def _should_attempt_reset(self) -> bool:
        """Check if enough time has passed to try half-open"""
        if self._opened_at is None:
            return False
        return time.time() - self._opened_at >= self.config.timeout
    
    async def _on_success(self):
        """Handle successful call"""
        async with self._lock:
            self.metrics.record_success()
            
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                if self._success_count >= self.config.success_threshold:
                    await self._transition_to_closed()
            elif self._state == CircuitState.CLOSED:
                # Reset failure count on success
                self._failure_count = 0
    
    async def _on_failure(self, exception: Exception):
        """Handle failed call"""
        async with self._lock:
            self.metrics.record_failure()
            self._last_failure_time = time.time()
            
            if self._state == CircuitState.HALF_OPEN:
                # Any failure in half-open returns to open
                await self._transition_to_open()
            elif self._state == CircuitState.CLOSED:
                self._failure_count += 1
                if self._failure_count >= self.config.failure_threshold:
                    await self._transition_to_open()
    
    async def _transition_to_open(self):
        """Transition circuit to OPEN state"""
        old_state = self._state
        self._state = CircuitState.OPEN
        self._opened_at = time.time()
        self._success_count = 0
        self._half_open_calls = 0
        self.metrics.record_state_change(old_state, CircuitState.OPEN)
    
    async def _transition_to_half_open(self):
        """Transition circuit to HALF_OPEN state"""
        old_state = self._state
        self._state = CircuitState.HALF_OPEN
        self._success_count = 0
        self._failure_count = 0
        self._half_open_calls = 0
        self.metrics.record_state_change(old_state, CircuitState.HALF_OPEN)
    
    async def _transition_to_closed(self):
        """Transition circuit to CLOSED state"""
        old_state = self._state
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._opened_at = None
        self._half_open_calls = 0
        self.metrics.record_state_change(old_state, CircuitState.CLOSED)
    
    def get_metrics(self) -> dict:
        """Get current metrics snapshot"""
        return {
            "name": self.name,
            "state": self._state.value,
            "total_calls": self.metrics.total_calls,
            "successful_calls": self.metrics.successful_calls,
            "failed_calls": self.metrics.failed_calls,
            "rejected_calls": self.metrics.rejected_calls,
            "state_changes": self.metrics.state_changes,
            "failure_count": self._failure_count,
            "success_count": self._success_count,
        }