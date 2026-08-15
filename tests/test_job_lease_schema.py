from src.database.models import Job


def test_job_model_exposes_lease_ownership_fields():
    assert Job.worker_id.max_length == 64
    assert Job.worker_id.null is True
    assert Job.lease_until.null is True
    assert Job.heartbeat_at.null is True
    assert Job.available_at.null is False
    assert Job.attempt.default == 0
