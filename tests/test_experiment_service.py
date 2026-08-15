from src.database.models import ExperimentAssignment
from src.services.experiment_service import assign_products, derive_experiment_status


def test_assignment_keeps_immutable_arm_and_product_snapshot():
    assignment = ExperimentAssignment(
        id="ea_1",
        experiment_id="exp_1",
        product_id="prd_1",
        sku="SKU-1",
        arm="v1",
        variant_id="pv_1",
        product_snapshot={"sku": "SKU-1"},
    )

    assert assignment.arm == "v1"
    assert assignment.product_snapshot["sku"] == "SKU-1"


def test_assignments_are_stable_and_weights_are_exclusive():
    products = [{"id": "p1", "sku": "SKU-1"}, {"id": "p2", "sku": "SKU-2"}]
    arms = [("v1", "pv_1", 60), ("v2", "pv_2", 40)]

    first = list(assign_products("exp_1", products, arms))
    second = list(assign_products("exp_1", products, arms))

    assert [row["arm"] for row in first] == [row["arm"] for row in second]
    assert {row["arm"] for row in first} <= {"v1", "v2"}


def test_assignments_reject_weights_not_totaling_one_hundred():
    products = [{"id": "p1", "sku": "SKU-1"}]

    try:
        list(assign_products("exp_1", products, [("v1", "pv_1", 60), ("v2", "pv_2", 60)]))
    except ValueError as error:
        assert str(error) == "A/B 流量之和必须为 100%"
    else:
        raise AssertionError("expected weight validation error")


def test_experiment_moves_to_collecting_after_all_generation_jobs_finish():
    assert derive_experiment_status(["succeeded", "failed"], has_metric_snapshot=False) == "collecting"


def test_experiment_completes_only_after_metrics_arrive():
    assert derive_experiment_status(["succeeded", "succeeded"], has_metric_snapshot=True) == "completed"


def test_experiment_is_running_while_any_generation_job_runs():
    assert derive_experiment_status(["succeeded", "running"], has_metric_snapshot=False) == "running"
