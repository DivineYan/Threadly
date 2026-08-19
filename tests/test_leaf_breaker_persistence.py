import asyncio

from src.config import EngineSettings
from src.leaf.circuit_breaker import CircuitBreaker


def test_closed_success_does_not_require_persistence():
    async def scenario():
        breaker = CircuitBreaker("inventory_api", EngineSettings())

        assert await breaker.record_success() is False

    asyncio.run(scenario())


def test_failure_and_recovery_require_persistence():
    async def scenario():
        breaker = CircuitBreaker(
            "inventory_api", EngineSettings(circuit_failure_threshold=1)
        )

        assert await breaker.record_failure() is True
        assert await breaker.record_success() is True

    asyncio.run(scenario())
