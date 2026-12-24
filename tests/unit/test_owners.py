"""Owner and run identity of jobs: the system account of the target (databricks.yml, owner_service_principal)."""
import pytest

from tests.conftest import ROOT


def test_every_job_is_owned_by_the_system_account():
    yaml = pytest.importorskip("yaml")
    for path in sorted((ROOT / "orchestration").rglob("*.job.yml")):
        jobs = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {}).get("jobs", {})
        for key, job in jobs.items():
            assert {"service_principal_name": "${var.owner_service_principal}", "level": "IS_OWNER"} in job.get(
                "permissions", []), f"{path}: {key}"


def test_jobs_run_as_the_system_account_and_dev_has_one():
    yaml = pytest.importorskip("yaml")
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    # run_as is per target only: a bundle-level one would be merged with the one of the development target.
    assert "run_as" not in bundle
    assert "default" not in bundle["variables"]["owner_service_principal"]
    for name, target in bundle["targets"].items():
        if target.get("mode") == "development":  # jobs run as the developer who deploys
            assert target["run_as"] == {"user_name": "${workspace.current_user.userName}"}, name
            assert target["variables"]["owner_service_principal"], name
        else:
            assert target["run_as"] == {"service_principal_name": "${var.owner_service_principal}"}, name
