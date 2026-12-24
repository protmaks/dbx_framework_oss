"""The files the generator makes from the shipped template pass the same checks as the configs and jobs of the project.

The checks run as they are, in a temporary copy of the project where the row of the template was onboarded.
"""
import shutil

import pytest

pytest.importorskip("openpyxl")
pytest.importorskip("pyspark")
pytest.importorskip("yaml")

from dbx_framework.onboarding.generator import generate  # noqa: E402
from tests.conftest import ROOT, run_project_checks  # noqa: E402


TEMPLATE = "docs/dbx_framework/onboarding/src_2_bronze__template.xlsx"
COPIED = ("catalog", "config", "dbx_framework", "dq", "orchestration", "tests")
CONNECTOR = "config/dev/connectors/snowflake_spark.json"  # of the fictional project all_plugins
TABLE = "shop__orders_hist"
# The checks of tests/unit that read the configs, jobs, schemas and models of the project and need no Spark.
CHECKS = {
    "test_bronze_view.py": ["test_every_bronze_config_agrees_with_its_lnd_config",
                            "test_bronze_notebook_tasks_pass_the_configs_of_their_entity"],
    "test_bronze_dq.py": ["test_every_dqx_config_belongs_to_a_bronze_table_of_a_lnd_table",
                          "test_dq_settings_are_not_in_the_load_configs"],
    "test_dqx_rules.py": ["test_shipped_bronze_configs_have_a_valid_dqx_plan",
                          "test_dq_jobs_run_dqx_on_the_snowflake_cluster_with_the_bronze_config"],
    "test_plugin_dqx.py": ["test_every_dq_job_passes_a_connector_config_of_its_environment"],
    "test_layout.py": ["test_every_schema_of_the_bundle_is_in_the_folder_of_its_layer",
                       "test_every_schema_of_the_bundle_has_its_ddl"],
    "test_load_entrypoints.py": ["test_shipped_load_tasks_are_valid", "test_every_flow_has_its_own_checkpoint",
                                 "test_job_files_are_named_after_their_key_and_names_show_the_action"],
    "test_models.py": ["test_every_model_notebook_is_run_by_the_src_job_of_its_bronze_source"],
    "test_notebook_log.py": ["test_every_lnd_load_is_wrapped_by_its_log_tasks",
                             "test_every_notebook_of_catalog_is_wrapped_by_its_log_tasks",
                             "test_notebooks_of_catalog_do_not_write_the_load_log"],
    "test_owners.py": ["test_every_job_is_owned_by_the_system_account"],
    "test_ddl.py": ["test_every_ddl_file_starts_with_use_catalog"],
}
# The Silver model the row of the template names: the generator does not write models.
MODEL = {
    "catalog/03_silver/silver_sales/silver_sales.sql":
        "USE CATALOG {{catalog}};\n\nCREATE SCHEMA IF NOT EXISTS silver_sales;\n",
    "catalog/03_silver/silver_sales/sales_order/sales_order.py":
        f'MODEL_SQL = """\nCREATE OR REPLACE VIEW silver_sales.sales_order (order_id)\nAS\n'
        f'SELECT order_id FROM bronze_demo.{TABLE}\n"""\n',
}


@pytest.fixture
def project(tmp_path, all_plugins):
    """A copy of the project where the row of the template was onboarded."""
    project = tmp_path / "project"
    for folder in COPIED:
        shutil.copytree(ROOT / folder, project / folder, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy(ROOT / "databricks.yml", project)
    # The template loads from Snowflake and checks with DQX; the project may have no connection and the plugins off.
    shutil.copy(all_plugins / "config/dev/plugins.json", project / "config" / "base")
    for env in ("dev", "uat", "prd"):
        (project / "config" / env / "connectors").mkdir(parents=True, exist_ok=True)
        shutil.copy(all_plugins / CONNECTOR, project / "config" / env / "connectors")
    for path, text in MODEL.items():
        (project / path).parent.mkdir(parents=True, exist_ok=True)
        (project / path).write_text(text, encoding="utf-8")
    made = generate(ROOT / TEMPLATE, project)
    assert f"orchestration/src/demo/demo__{TABLE}__src_lnd_bronze_silver.job.yml" in made
    return project


def test_the_files_of_the_template_pass_the_checks_of_the_project(project):
    done = run_project_checks(project, CHECKS)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "skipped" not in done.stdout, done.stdout


def test_the_checks_see_the_files_of_the_template(project):
    """A mistake in a made file fails them, so the test above does not pass by looking at other files only."""
    config = project / f"catalog/02_bronze/bronze_demo/{TABLE}/{TABLE}.json"
    text = config.read_text(encoding="utf-8")
    config.write_text(text.replace(f'"lnd_demo.{TABLE}"', '"lnd_demo.shop__refunds_hist"'), encoding="utf-8")
    assert config.read_text(encoding="utf-8") != text
    done = run_project_checks(project, CHECKS)
    assert done.returncode == 1 and "shop__refunds_hist" in done.stdout, done.stdout + done.stderr
