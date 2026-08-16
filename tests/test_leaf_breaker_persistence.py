from src.config import EngineSettings
from src.leaf.circuit_breaker import CircuitBreaker


def test_closed_success_does_not_require_persistence():
    breaker = CircuitBreaker("inventory_api", EngineSettings())

    assert breaker.record_success() is False


def test_failure_and_recovery_require_persistence():
    breaker = CircuitBreaker(
        "inventory_api", EngineSettings(circuit_failure_threshold=1)
    )

    assert breaker.record_failure() is True
    assert breaker.record_success() is True
