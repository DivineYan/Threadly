import os
from pathlib import Path

import pytest


def test_successful_fulfillment_stays_within_statement_budget():
    """The real six-node mock fulfillment path stays inside its SQL budget."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    from scripts.measure_fulfillment_db_statements import run_statement_measurement

    result = run_statement_measurement()

    assert result["job_status"] == "succeeded"
    assert result["duplicate_jobs"] == 0
    assert result["total_statements"] <= 45
