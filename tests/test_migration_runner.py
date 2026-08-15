from pathlib import Path

import pytest

from src.database import migrate_runner


def test_duplicate_migration_versions_fail_before_execution():
    files = [Path("v005_job_lease.py"), Path("v005_prompt_experiments.py")]
    validate = getattr(migrate_runner, "_validate_unique_versions", None)
    assert callable(validate), "migration runner must validate duplicate versions before execution"

    with pytest.raises(ValueError, match="duplicate migration version 5"):
        validate(files)
