from src.config.settings import DatabaseSettings
from src.database import DatabaseManager


def _settings(name: str = "opsdb") -> DatabaseSettings:
    return DatabaseSettings(
        name=name,
        host="localhost",
        port=5432,
        user="postgres",
        password="secret",
        pool_min_size=0,
        pool_max_size=3,
    )


def test_init_database_passes_pool_bounds_and_closes_sync_probe(monkeypatch):
    instances = []

    class FakeDatabase:
        def __init__(self, database, **kwargs):
            self.database = database
            self.kwargs = kwargs
            self.closed = False
            instances.append(self)

        def connect(self):
            return None

        def set_allow_sync(self, value):
            self.allow_sync = value

        def close(self):
            self.closed = True

    monkeypatch.setattr("src.database.peewee_async.PostgresqlDatabase", FakeDatabase)

    DatabaseManager()._init_database("ops", _settings())

    assert instances[0].kwargs["pool_params"] == {"minsize": 0, "maxsize": 3}
    assert instances[0].kwargs["options"] == "-c timezone=UTC"
    assert instances[0].closed is True


def test_create_database_fallback_closes_admin_and_reopened_probe(monkeypatch):
    instances = []

    class FakeDatabase:
        def __init__(self, database, **kwargs):
            self.database = database
            self.kwargs = kwargs
            self.closed = False
            self.connect_count = 0
            instances.append(self)

        def connect(self):
            self.connect_count += 1
            if self.database == "opsdb" and self.connect_count == 1:
                raise RuntimeError("missing database")

        def set_allow_sync(self, value):
            self.allow_sync = value

        def execute_sql(self, sql):
            self.sql = sql

        def close(self):
            self.closed = True

    monkeypatch.setattr("src.database.peewee_async.PostgresqlDatabase", FakeDatabase)

    DatabaseManager()._init_database("ops", _settings())

    target, admin = instances
    assert admin.database == "postgres"
    assert admin.kwargs["pool_params"] == {"minsize": 1, "maxsize": 1}
    assert admin.kwargs["options"] == "-c timezone=UTC"
    assert admin.closed is True
    assert target.closed is True
