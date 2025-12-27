"""
Example usage of AsyncCircuitBreaker
Demonstrates state transitions and failure handling
"""

import asyncio
import random
from circuit_breaker import (
    AsyncCircuitBreaker,
    CircuitBreakerConfig,
    CircuitBreakerError,
)


# Simulated external service
class UnreliableService:
    """Simulates an unreliable external API"""
    
    def __init__(self, failure_rate: float = 0.5):
        self.failure_rate = failure_rate
        self.call_count = 0
    
    async def call(self) -> str:
        """Simulate API call that might fail"""
        self.call_count += 1
        await asyncio.sleep(0.1)  # Simulate network latency
        
        if random.random() < self.failure_rate:
            raise Exception(f"Service unavailable (call #{self.call_count})")
        
        return f"Success! (call #{self.call_count})"


async def fallback_response() -> str:
    """Fallback when circuit is open"""
    return "Fallback: Service temporarily unavailable"


async def demo_basic_usage():
    """Demo 1: Basic circuit breaker usage"""
    print("\n" + "="*60)
    print("DEMO 1: Basic Circuit Breaker Usage")
    print("="*60)
    
    # Configure circuit breaker
    config = CircuitBreakerConfig(
        failure_threshold=3,  # Open after 3 failures
        success_threshold=2,  # Close after 2 successes in half-open
        timeout=5.0,          # Try half-open after 5 seconds
        half_open_max_calls=2
    )
    
    breaker = AsyncCircuitBreaker(config=config, name="demo-service")
    service = UnreliableService(failure_rate=0.8)  # 80% failure rate
    
    print(f"\nInitial state: {breaker.state.value}")
    print(f"Config: {config.failure_threshold} failures → OPEN\n")
    
    # Make calls until circuit opens
    for i in range(10):
        try:
            result = await breaker.call(service.call)
            print(f"Call {i+1}: ✅ {result} | State: {breaker.state.value}")
        except CircuitBreakerError as e:
            print(f"Call {i+1}: 🚫 Circuit OPEN (rejected)")
        except Exception as e:
            print(f"Call {i+1}: ❌ {str(e)[:40]} | State: {breaker.state.value}")
        
        await asyncio.sleep(0.5)
    
    # Print metrics
    print("\n" + "-"*60)
    metrics = breaker.get_metrics()
    print("Final Metrics:")
    print(f"  Total calls: {metrics['total_calls']}")
    print(f"  Successful: {metrics['successful_calls']}")
    print(f"  Failed: {metrics['failed_calls']}")
    print(f"  Rejected: {metrics['rejected_calls']}")
    print(f"  State changes: {metrics['state_changes']}")


async def demo_recovery():
    """Demo 2: Circuit recovery (OPEN → HALF_OPEN → CLOSED)"""
    print("\n" + "="*60)
    print("DEMO 2: Circuit Recovery Process")
    print("="*60)
    
    config = CircuitBreakerConfig(
        failure_threshold=2,
        success_threshold=2,
        timeout=3.0,  # Short timeout for demo
        half_open_max_calls=3
    )
    
    breaker = AsyncCircuitBreaker(config=config, name="recovery-demo")
    service = UnreliableService(failure_rate=1.0)  # Always fails initially
    
    print("\nPhase 1: Trigger circuit to OPEN")
    print("-" * 40)
    
    # Phase 1: Cause failures to open circuit
    for i in range(3):
        try:
            await breaker.call(service.call)
        except Exception as e:
            print(f"Call {i+1}: Failed | State: {breaker.state.value}")
    
    print(f"\n✓ Circuit is now: {breaker.state.value}")
    
    # Phase 2: Wait for timeout
    print(f"\nPhase 2: Waiting {config.timeout}s for timeout...")
    print("-" * 40)
    await asyncio.sleep(config.timeout + 0.5)
    
    # Phase 3: Service recovers, circuit closes
    print("\nPhase 3: Service recovers, testing recovery")
    print("-" * 40)
    service.failure_rate = 0.0  # Service is now healthy
    
    for i in range(4):
        try:
            result = await breaker.call(service.call)
            print(f"Call {i+1}: ✅ Success | State: {breaker.state.value}")
        except CircuitBreakerError:
            print(f"Call {i+1}: 🚫 Rejected | State: {breaker.state.value}")
        except Exception as e:
            print(f"Call {i+1}: ❌ Failed | State: {breaker.state.value}")
        
        await asyncio.sleep(0.5)
    
    print(f"\n✓ Final state: {breaker.state.value}")


async def demo_fallback():
    """Demo 3: Using fallback functions"""
    print("\n" + "="*60)
    print("DEMO 3: Fallback Mechanism")
    print("="*60)
    
    config = CircuitBreakerConfig(
        failure_threshold=2,
        timeout=10.0
    )
    
    breaker = AsyncCircuitBreaker(config=config, name="fallback-demo")
    service = UnreliableService(failure_rate=1.0)  # Always fails
    
    print("\nTriggering circuit to open...")
    
    # Open the circuit
    for i in range(3):
        try:
            await breaker.call(service.call, fallback=fallback_response)
        except Exception:
            pass
    
    print(f"Circuit state: {breaker.state.value}\n")
    
    # Now use fallback
    print("Making calls with fallback:")
    for i in range(3):
        result = await breaker.call(
            service.call,
            fallback=fallback_response
        )
        print(f"Call {i+1}: {result}")
        await asyncio.sleep(0.5)


async def demo_concurrent():
    """Demo 4: Concurrent calls handling"""
    print("\n" + "="*60)
    print("DEMO 4: Concurrent Calls in HALF_OPEN")
    print("="*60)
    
    config = CircuitBreakerConfig(
        failure_threshold=1,
        success_threshold=2,
        timeout=2.0,
        half_open_max_calls=2  # Max 2 concurrent in half-open
    )
    
    breaker = AsyncCircuitBreaker(config=config, name="concurrent-demo")
    service = UnreliableService(failure_rate=1.0)
    
    # Open circuit
    print("\nOpening circuit...")
    try:
        await breaker.call(service.call)
    except Exception:
        pass
    
    print(f"Circuit: {breaker.state.value}")
    
    # Wait for half-open
    print(f"\nWaiting {config.timeout}s for HALF_OPEN...")
    await asyncio.sleep(config.timeout + 0.5)
    
    # Service recovers
    service.failure_rate = 0.0
    
    # Try concurrent calls in half-open
    print("\nMaking 5 concurrent calls (max 2 allowed in HALF_OPEN):")
    
    async def make_call(call_id: int):
        try:
            result = await breaker.call(service.call)
            print(f"  Call {call_id}: ✅ {result}")
        except CircuitBreakerError as e:
            print(f"  Call {call_id}: 🚫 Rejected (max concurrent reached)")
        except Exception as e:
            print(f"  Call {call_id}: ❌ {e}")
    
    await asyncio.gather(*[make_call(i) for i in range(1, 6)])
    
    print(f"\nFinal state: {breaker.state.value}")


async def main():
    """Run all demos"""
    print("\n" + "="*60)
    print("  ASYNC CIRCUIT BREAKER DEMONSTRATIONS")
    print("="*60)
    
    await demo_basic_usage()
    await demo_recovery()
    await demo_fallback()
    await demo_concurrent()
    
    print("\n" + "="*60)
    print("All demos completed!")
    print("="*60 + "\n")


if __name__ == "__main__":
    asyncio.run(main())