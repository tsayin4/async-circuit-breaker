# Async Circuit Breaker

> Production-grade circuit breaker implementation for Python's asyncio

A lightweight, dependency-free circuit breaker pattern implementation designed for async Python applications. Prevents cascade failures in distributed systems by automatically detecting and isolating failing services.

## Why This Exists

Circuit breakers are essential for building resilient distributed systems, but most Python implementations are either:
- Synchronous-only (blocking in async contexts)
- Over-engineered with heavy dependencies
- Lacking proper async/await support

This implementation addresses these gaps with:
- Native asyncio support (no thread blocking)
- Zero external dependencies
- Production-ready state management
- Comprehensive metrics collection

### Real-World Problem

While building CIAI, I encountered cascade failures when downstream services became unavailable. A single slow service could exhaust connection pools and bring down the entire system. Traditional circuit breakers either blocked the event loop or lacked async context manager support.

This circuit breaker emerged from that production experience.

## Quick Start
```python
import asyncio
from circuit_breaker import AsyncCircuitBreaker, CircuitBreakerConfig

# Configure circuit breaker
config = CircuitBreakerConfig(
    failure_threshold=5,      # Open after 5 consecutive failures
    success_threshold=2,      # Close after 2 successes in half-open
    timeout=60.0,            # Wait 60s before trying half-open
    half_open_max_calls=3    # Max 3 concurrent calls in half-open
)

breaker = AsyncCircuitBreaker(config=config, name="external-api")

# Use with any async function
async def call_external_api():
    # Your async HTTP call here
    pass

# Protected call
try:
    result = await breaker.call(call_external_api)
except CircuitBreakerError:
    # Circuit is open, use fallback
    result = get_cached_response()
```

## Key Design Decisions

### Decision 1: `asyncio.Lock` vs `threading.Lock`

**Problem:** How to ensure thread-safe state transitions in async context?

**Chosen:** `asyncio.Lock`

**Why:**
- Native async/await support - no event loop blocking
- Proper coroutine scheduling
- Single event loop assumption is acceptable for most use cases

**Alternative Considered:** `threading.Lock`
- Would work across event loops
- But blocks entire thread during acquisition
- Defeats purpose of async I/O

**Trade-off:** 
- ✅ Non-blocking state management
- ❌ Limited to single event loop (acceptable for 99% of use cases)

### Decision 2: Time-based State Transitions

**Problem:** When should circuit attempt recovery after opening?

**Chosen:** Automatic timeout-based transition to half-open

**Why:**
- Self-healing without manual intervention
- Predictable recovery behavior
- Matches production needs (services eventually recover)

**Alternative Considered:** Manual reset
- More control
- But requires external monitoring/alerting
- Slower mean-time-to-recovery

**Trade-off:**
- ✅ Automatic recovery attempts
- ❌ May attempt recovery too early (mitigated by half-open testing)

### Decision 3: Consecutive Failure Counting

**Problem:** Should circuit open on first failure or after sustained failures?

**Chosen:** Consecutive failure threshold

**Why:**
- Tolerates transient errors (network blips, timeouts)
- Reduces false positives
- More production-friendly

**Alternative Considered:** Failure rate over time window
- More sophisticated
- But requires sliding window implementation
- Added complexity for minimal gain

**Trade-off:**
- ✅ Simple, predictable behavior
- ❌ Slower to detect persistent failures (acceptable with reasonable threshold)

### Decision 4: No External Dependencies

**Problem:** Use existing libraries or build from scratch?

**Chosen:** Zero dependencies (only Python stdlib)

**Why:**
- Minimal attack surface
- No dependency conflicts
- Easy to audit (~300 lines)
- Faster installation

**Alternative Considered:** Build on existing libraries (e.g., `aiobreaker`)
- Less code to maintain
- But adds dependency weight
- Some are poorly maintained or sync-only

**Trade-off:**
- ✅ Complete control, no dependency hell
- ❌ More code to test (but only ~300 lines)

## Edge Cases Handled

### 1. Timeout During State Transition

**Scenario:** Circuit is transitioning from OPEN → HALF_OPEN when timeout changes

**Handling:**
```python
async def _check_and_update_state(self):
    # Re-check timeout inside lock to prevent race conditions
    if self._state == CircuitState.OPEN:
        if self._should_attempt_reset():
            await self._transition_to_half_open()
```

State checks happen under lock to ensure atomic transitions.

### 2. Concurrent Requests in HALF_OPEN

**Scenario:** Multiple coroutines try to execute during half-open state

**Handling:**
```python
if self._half_open_calls >= self.config.half_open_max_calls:
    raise CircuitBreakerError("Max concurrent calls reached")
```

Limits concurrent test requests to prevent overwhelming recovering service.

### 3. Memory Leak Prevention in Metrics

**Scenario:** Long-running application with unbounded metrics growth

**Handling:**
- Metrics use primitive counters (constant memory)
- State change dictionary has bounded keys (3 states = max 6 transitions)
- No unbounded collections

## What Can Go Wrong

### Failure Mode 1: Service Degrades Slowly

**What Happens:**
- Service responds slowly but doesn't fail
- Circuit remains CLOSED despite degradation
- Application experiences slow requests

**Detection:**
- Monitor request latencies separately
- Use timeout wrappers around protected calls

**Mitigation:**
```python
async def call_with_timeout():
    async with asyncio.timeout(5.0):  # Python 3.11+
        return await breaker.call(slow_service)
```

### Failure Mode 2: Thundering Herd on Recovery

**What Happens:**
- Circuit opens, many requests queue up
- Circuit transitions to HALF_OPEN
- All queued requests rush in simultaneously

**Detection:**
- Metrics show spike in concurrent half-open calls
- Rejected call count increases

**Mitigation:**
- `half_open_max_calls` limits concurrent test requests
- Exponential backoff in calling code (not implemented here to avoid scope creep)

### Failure Mode 3: Permanent Service Failure

**What Happens:**
- Service never recovers
- Circuit oscillates OPEN → HALF_OPEN → OPEN indefinitely

**Detection:**
- Monitor state change frequency
- Alert on repeated `open_to_half_open` transitions

**Mitigation:**
```python
# Use fallback to degrade gracefully
result = await breaker.call(
    failing_service,
    fallback=lambda: cached_response()
)
```

## At Scale / Production Considerations

### Current Implementation (Single Process)

**Suitable for:**
- Single-instance applications
- Microservices with local circuit breakers
- Development/testing environments

**State:** In-memory, process-local

### At 10x Scale (Multi-Process)

**Changes needed:**
- Shared state via Redis/Memcached
- Distributed state transitions
- Cross-process metrics aggregation

**Implementation sketch:**
```python
# circuit_breaker_distributed.py (not implemented)
class DistributedCircuitBreaker(AsyncCircuitBreaker):
    def __init__(self, redis_client, *args, **kwargs):
        self.redis = redis_client
        # Use Redis for state storage
```

**Why not implemented now:**
- Adds Redis dependency (violates design goal)
- Most use cases don't need distributed state
- Easy to extend when needed

### At 100x Scale (Multi-Region)

**Changes needed:**
- Regional circuit breakers (per-region state)
- Central metrics aggregation (Prometheus/Datadog)
- Dynamic threshold adjustment based on load

**Architecture:**
```
Region A: Local circuit breakers → Regional Redis
Region B: Local circuit breakers → Regional Redis
         ↓
Central Metrics Store (Prometheus)
         ↓
    Alerting/Dashboards
```

**Why not now:**
- Premature optimization
- Current design allows easy migration (state is encapsulated)

## Running the Examples
```bash
# Clone repository
git clone https://github.com/YOUR_USERNAME/async-circuit-breaker.git
cd async-circuit-breaker

# Run demonstrations
python3 example.py
```

The examples demonstrate:
1. Basic circuit breaker usage (CLOSED → OPEN)
2. Recovery process (OPEN → HALF_OPEN → CLOSED)
3. Fallback mechanisms
4. Concurrent call handling in HALF_OPEN state

## Use Cases

### 1. External API Calls
Protect your application from failing third-party APIs

### 2. Database Failover
Isolate database connection issues before pool exhaustion

### 3. Microservice Communication
Prevent cascade failures in service meshes

### 4. Rate-Limited APIs
Avoid hammering rate-limited endpoints when they're rejecting requests

## Metrics

Access real-time metrics:
```python
metrics = breaker.get_metrics()
print(metrics)
# {
#     'name': 'my-service',
#     'state': 'closed',
#     'total_calls': 150,
#     'successful_calls': 145,
#     'failed_calls': 5,
#     'rejected_calls': 0,
#     'state_changes': {'closed_to_open': 1, 'open_to_half_open': 1},
#     'failure_count': 0,
#     'success_count': 0
# }
```

## Related Work

**Inspired by:**
- Netflix Hystrix (Java circuit breaker)
- Microsoft Polly (C# resilience library)
- Martin Fowler's Circuit Breaker pattern

**Differs from existing Python implementations:**
- `pybreaker`: Synchronous-only
- `aiobreaker`: Lacks comprehensive metrics, less actively maintained
- `pycircuitbreaker`: Threading-based (blocks event loop)

**Motivated by:**
- Production experience with CIAI (10K+ TPS transaction processing)
- Research into async exception handling patterns
- Contributions to FastAPI and aiohttp (background task failure isolation)

## Testing
```bash
# Run example demonstrations
python3 example.py

# Expected output: All 4 demos complete successfully
```

## Future Enhancements

**Potential additions (not implemented to keep scope minimal):**

- [ ] Metrics export (Prometheus format)
- [ ] Distributed state backend (Redis)
- [ ] Adaptive thresholds (ML-based)
- [ ] Circuit health endpoints
- [ ] Custom exception filtering

**Why not included:**
- Keep implementation focused and minimal
- Avoid dependency bloat
- Easy to extend when specific needs arise

## License

MIT

## Author

Built from production experience while developing high-throughput distributed systems. 

Motivated by systematic research into async exception handling patterns in Python's asyncio ecosystem (see: [async-exception-semantics](https://github.com/YOUR_USERNAME/async-exception-semantics)).

---

**Note:** This is a focused implementation prioritizing clarity and production-readiness over feature completeness. The ~300 lines of code are intentionally minimal to remain auditable and dependency-free.