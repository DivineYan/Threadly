import json

from src.database import DatabaseManager


class FakePool:
    def __init__(self, used=(), free=()):
        self._used = set(used)
        self._free = list(free)


class FakeBackend:
    def __init__(self, pool=None):
        self.pool = pool

    @property
    def is_connected(self):
        return self.pool is not None


class FakeDatabase:
    def __init__(self, pool, minimum=1, maximum=4):
        self.pool_params = {
            "minsize": minimum,
            "maxsize": maximum,
            "host": "secret-host",
            "user": "secret-user",
            "password": "secret-password",
        }
        self.pool_backend = FakeBackend(pool)


def test_pool_snapshot_reports_only_safe_counts():
    manager = DatabaseManager()
    manager._databases["ops"] = FakeDatabase(FakePool(used=(1, 2), free=(3, 4, 5)))

    snapshot = manager.pool_snapshot()

    assert snapshot == {
        "ops": {
            "min_size": 1,
            "max_size": 4,
            "connected": True,
            "used": 2,
            "free": 3,
        }
    }
    serialized = json.dumps(snapshot)
    assert "password" not in serialized
    assert "secret-host" not in serialized
    assert "secret-user" not in serialized
    assert "dsn" not in serialized


def test_pool_snapshot_handles_disconnected_backend():
    manager = DatabaseManager()
    manager._databases["guardrail"] = FakeDatabase(None, minimum=0, maximum=2)

    assert manager.pool_snapshot()["guardrail"] == {
        "min_size": 0,
        "max_size": 2,
        "connected": False,
        "used": None,
        "free": None,
    }
