"""Tests for the example project tests/fixtures/demo.

The way of the data from the Excel files to Gold runs on the local Spark with parquet tables: Delta, Auto Loader and the
jobs exist only in Databricks.
"""
import ast
from datetime import date, datetime, timezone
import importlib.util
import json
import re
import shutil
import sys
from types import SimpleNamespace
from unittest import mock

import pytest


pytest.importorskip("pyspark")
openpyxl = pytest.importorskip("openpyxl")

from pyspark.sql import functions as F  # noqa: E402

import dbx_framework  # noqa: E402
from dbx_framework import distribution, distribution_log, models  # noqa: E402
from dbx_framework.core import layout  # noqa: E402
from dbx_framework.core.plugins import governance_of  # noqa: E402
from dbx_framework.ddl import columns as table_files  # noqa: E402
from dbx_framework.ddl.run_ddl import statements  # noqa: E402
from dbx_framework.dq.sql import run_dq  # noqa: E402
from dbx_framework.loads import excel_to_table, table_to_table  # noqa: E402
from dbx_framework.loads.excel_to_table import export_date, read_sheet  # noqa: E402
from tests.conftest import ROOT, run_project_checks  # noqa: E402
from tests.unit.test_no_hardcode import project_names  # noqa: E402

DEMO =ROOT / "tests" / "fixtures" / "demo"
LND, BRONZE = "lnd_linkedin.post_analytics", "bronze_linkedin.post_analytics"
SILVER, GOLD = "silver_marketing.linkedin_post", "gold_marketing.post_daily"


@pytest.fixture(scope="module")
def make_files():
    spec = importlib.util.spec_from_file_location("make_files", DEMO / "sample_data" / "make_files.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def exports(make_files, tmp_path_factory):
    """{(export date, file name): rows of the sheet}, read by the loader of the framework."""
    paths = make_files.make_files(tmp_path_factory.mktemp("landing"))
    return {(str(export_date(str(p))), p.name): read_sheet(p.read_bytes(), str(p), ["a", "b", "c"]) for p in paths}


def metrics(rows, names):
    found = {a: int(b.replace(",", "")) for _, a, b, _ in rows if a in names}
    assert set(found) == set(names)
    return found


def test_the_second_export_repeats_a_post_with_larger_totals(make_files, exports):
    first, second = ({name for day, name in exports if day == wanted} for wanted in ("2026-01-06", "2026-01-07"))
    assert len(first) == len(second) == 2 and len(exports) == 4
    [repeated] = first & second
    before, after = (metrics(exports[day, repeated], make_files.METRICS) for day in ("2026-01-06", "2026-01-07"))
    assert before != after and all(before[name] <= after[name] for name in before)


def test_the_metrics_of_a_file_agree_with_each_other(make_files, exports):
    for rows in exports.values():
        found = metrics(rows, make_files.METRICS)
        parts = ("Reactions", "Comments", "Reposts", "Saves", "Sends on LinkedIn")
        assert found["Social engagements"] == sum(found[name] for name in parts)
        links = [int(b.replace(",", "")) for _, a, b, _ in rows if a.startswith("https://")]
        assert found["Link engagements"] == sum(links)


def test_the_files_show_every_form_of_a_value_silver_has_to_read(exports):
    cells = {value for rows in exports.values() for row in rows for value in row[1:] if value}
    assert {"<1%", "Category"} <= cells and any(re.fullmatch(r"\d,\d{3}", cell) for cell in cells)
    kinds = {re.search(r"-(share|ugcPost)-\d+(?:-|$)", rows[0][2]).group(1) for rows in exports.values()}
    assert kinds == {"share", "ugcPost"}


def test_every_link_is_fictional(exports):
    links = [value for rows in exports.values() for row in rows for value in row[1:] if value and "://" in value]
    assert links and all(link.startswith("https://www.example.com/") for link in links)


def test_a_second_run_replaces_the_files(make_files, tmp_path, capsys):
    for _ in range(2):
        make_files.main(["--target", str(tmp_path / "new")])
    assert len(list((tmp_path / "new").rglob("*.*"))) == 4
    assert len(capsys.readouterr().out.splitlines()) == 8


# ---------- catalog/ ----------

def config(name):
    return json.loads(layout.object_file(name, DEMO, ".json").read_text(encoding="utf-8"))


def table_file(name):
    return table_files.parse(table_files.file_of(name, DEMO))


def types(df):
    return [(field.name, table_files.normalize_type(field.dataType.simpleString())) for field in df.schema.fields]


def test_every_schema_has_its_ddl_and_every_table_its_file():
    assert [path.stem for path in layout.schema_files(DEMO)] == [path.name for path in layout.schema_dirs(DEMO)] == (
        sorted(name.split(".")[0] for name in (LND, BRONZE, SILVER, GOLD)))
    for path in layout.schema_files(DEMO):
        assert statements(path.read_text(encoding="utf-8"), "main")[:2] == [
            "USE CATALOG main", f"CREATE SCHEMA IF NOT EXISTS {path.stem}"]
    assert {table_files.object_name(path) for path in table_files.files(DEMO)} == {LND, BRONZE, SILVER, GOLD}
    for path in table_files.files(DEMO):
        spec = table_files.parse(path)
        assert path.read_text(encoding="utf-8").startswith(table_files.HEADER), path
        assert spec.comment and all(column.comment for column in spec.columns), path


def test_the_configs_name_the_tables_and_the_volume_of_the_catalog():
    lnd, bronze = config(LND), config(BRONZE)
    assert (lnd["loader"], lnd["target_table"]) == (excel_to_table.LOADER, LND)
    assert (bronze["loader"], bronze["source_table"], bronze["target_table"]) == (table_to_table.LOADER, LND, BRONZE)
    [ddl] = [path.read_text(encoding="utf-8") for path in layout.schema_files(DEMO) if path.stem == LND.split(".")[0]]
    _, _, _, schema, volume, _ = lnd["landing_path"].split("/")
    assert f"CREATE VOLUME IF NOT EXISTS {schema}.{volume};" in ddl


def test_every_column_of_the_contract_is_classified():
    classified = governance_of("dev", DEMO).classified_columns(BRONZE, DEMO)
    assert classified == {column["name"] for column in config(BRONZE)["contract"]}


def test_the_distribution_names_the_columns_and_the_product_of_its_table():
    [path] = (DEMO / "catalog").glob("*/gold_*/distributions/*.json")
    distribution = json.loads(path.read_text(encoding="utf-8"))
    assert distribution["source_table"] == GOLD
    names = {column.name for column in table_file(GOLD).columns}
    assert {distribution["row_key"], "_report_date", "_change_type", "_row_hash", "_sent_at"} <= names
    assert f"'product' = '{distribution['product']}'" in (path.parents[1] / "gold_marketing.sql").read_text(encoding="utf-8")
    # Two runs of one day write two files: the second one must not replace the rows of the first.
    first, second = (distribution["file_name"].format(date=datetime(2026, 1, 7, 9, minute)) for minute in (0, 15))
    assert first != second


# ---------- the way of the data ----------

class NotebookExit(Exception):
    """dbutils.notebook.exit ends the notebook."""


def notebook_exit(value):
    raise NotebookExit(value)


@pytest.fixture
def pipeline(spark, make_files, tmp_path, monkeypatch):
    """The layers of the example: load(exports) is a run of the src job, gold(**dates) of the Gold notebook."""
    schemas = [name.split(".")[0] for name in (BRONZE, SILVER, GOLD)]
    ansi = spark.conf.get("spark.sql.ansi.enabled")

    def create(name):
        body = ", ".join(f"{column.name} {column.type}" for column in table_file(name).columns)
        spark.sql(f"CREATE TABLE {name} ({body}) USING parquet")

    class GoldSpark:
        """INSERT ... REPLACE WHERE needs Delta: its query runs as it is, the days are replaced by hand."""
        catalog, table = spark.catalog, staticmethod(spark.table)

        def sql(self, text):
            insert = re.match(r"\s*INSERT INTO (\S+)\s+REPLACE WHERE (.+)\n", text)
            if not insert:
                return spark.sql(text)
            target, days = insert.groups()
            new = spark.sql(text[insert.end():])
            assert types(new) == types(spark.table(target)), "the SELECT follows the columns of the table by position"
            rows = new.collect() + spark.table(target).where(f"NOT ({days})").collect()
            pipeline.write_gold(rows)

    class Pipeline:
        def load(self, exports, posts=None):
            """Make the files of the exports and take them through the code of the Landing and Bronze loaders."""
            monkeypatch.setattr(make_files, "EXPORTS", exports)
            monkeypatch.setattr(make_files, "POSTS", {**make_files.POSTS, **(posts or {})})
            folder = tmp_path / f"load_{len(list(tmp_path.iterdir()))}"
            files = [{"path": str(path), "length": path.stat().st_size, "modificationTime": datetime(2026, 1, 8),
                      "content": path.read_bytes()} for path in make_files.make_files(folder)]
            names = config(LND)["columns"]
            lnd = spark.createDataFrame(excel_to_table.lnd_rows(files, names, None, "run-1"),
                                        excel_to_table.lnd_schema(names)).withColumn("_loaded_at", F.current_timestamp())
            written = []
            with monkeypatch.context() as patch:
                patch.setattr(type(lnd), "write", property(lambda df: written.append(df) or mock.MagicMock()))
                table_to_table.append_batch(lnd, 0, config(BRONZE)["contract"], table_to_table.source_system(f"c.{LND}"),
                                            BRONZE, "run-1")
            written[0].write.format("parquet").mode("append").saveAsTable(BRONZE)
            return lnd, written[0]

        def silver(self):
            return spark.table(SILVER).orderBy("export_date", "post_id")

        def write_gold(self, rows):
            schema = spark.table(GOLD).schema
            spark.createDataFrame(rows, schema).write.format("parquet").mode("overwrite").saveAsTable(GOLD)

        def gold(self, from_date="", to_date=""):
            """Run the notebook; returns the rows of the table by day and post, and what the notebook gives the log."""
            path = layout.object_file(GOLD, DEMO, ".py")
            widgets = {"catalog": "spark_catalog", "from_date": from_date, "to_date": to_date}
            dbutils = mock.MagicMock()
            dbutils.widgets.get.side_effect = widgets.get
            dbutils.notebook.exit.side_effect = notebook_exit
            with pytest.raises(NotebookExit) as result:
                exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"),
                     {"spark": GoldSpark(), "dbutils": dbutils})
            rows = {(str(row["_report_date"]), row["post_id"][-1]): row for row in spark.table(GOLD).collect()}
            return rows, json.loads(str(result.value))

    pipeline = Pipeline()
    for schema in schemas:
        spark.sql(f"CREATE DATABASE {schema}")
    create(BRONZE)
    create(GOLD)
    for statement in models.plan(silver_model(), models.VIEW, None, None)[1]:
        spark.sql(statement)
    yield pipeline
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    for schema in schemas:
        spark.sql(f"DROP DATABASE {schema} CASCADE")


def silver_model():
    """The model of the notebook with the descriptions of its table file."""
    tree = ast.parse(layout.object_file(SILVER, DEMO, ".py").read_text(encoding="utf-8"))
    [text] = [node.value.value for node in tree.body
              if isinstance(node, ast.Assign) and node.targets[0].id == "MODEL_SQL"]
    return models.with_file(models.parse_model(text, "main"), DEMO)


def test_the_model_is_described_by_its_table_file():
    model = silver_model()
    assert model.name == SILVER
    assert model.comment and all(comment for _, comment in model.columns)


def test_lnd_and_bronze_have_the_columns_of_their_table_files(make_files, pipeline):
    for name, df in zip((LND, BRONZE), pipeline.load(make_files.EXPORTS), strict=True):
        assert types(df) == [(column.name, column.type) for column in table_file(name).columns], name


def test_silver_has_a_row_per_post_and_export_day(make_files, pipeline):
    exports = make_files.EXPORTS
    pipeline.load(exports)
    rows = pipeline.silver().collect()
    assert [(str(row["export_date"]), row["post_id"][-1]) for row in rows] == [
        ("2026-01-06", "1"), ("2026-01-06", "2"), ("2026-01-07", "1"), ("2026-01-07", "3")]
    assert rows[0]["post_url"] == make_files.POSTS["sale"][1]
    # As text: collect() would give the time in the time zone of this machine.
    published = pipeline.silver().select(F.col("published_at").cast("string")).collect()
    assert [row[0] for row in published[1:]] == ["2026-01-05 16:40:00", "2026-01-05 09:15:00", "2026-01-06 12:05:00"]
    # The metrics of the model are in the order of the file.
    assert tuple(rows[2])[4:] == exports["2026-01-07"]["sale"][0]


def test_silver_takes_the_last_file_of_a_day(make_files, pipeline):
    metrics = make_files.EXPORTS["2026-01-06"]["sale"][0]
    larger, smaller = ((shown, *metrics[1:]) for shown in (2000, 1000))
    copy = {"copy": ("1000000000000000109", *make_files.POSTS["sale"][1:])}
    # One load with two files of the post: the larger totals are the later ones.
    pipeline.load({"2026-01-06": {"sale": (metrics, {}, []), "copy": (larger, {}, [])}}, copy)
    assert [row["impressions"] for row in pipeline.silver().collect()] == [2000]
    # A file that was loaded later wins, whatever its totals are.
    pipeline.load({"2026-01-06": {"sale": (smaller, {}, [])}})
    assert [row["impressions"] for row in pipeline.silver().collect()] == [1000]


def test_a_wrong_file_leaves_empty_values_and_stays_visible(make_files, pipeline):
    metrics = make_files.EXPORTS["2026-01-06"]["sale"][0]
    wrong = {"wrong": ("1000000000000000109", "https://www.example.com/feed", "2026-01-05", "9:15 AM")}
    pipeline.load({"2026-01-06": {"sale": (metrics, {}, []), "wrong": (metrics, {}, [])}}, wrong)
    [row] = [row for row in pipeline.silver().collect() if row["post_id"] is None]
    assert (row["published_at"], row["impressions"]) == (None, 1250)
    assert set(pipeline.gold()[0]) == {("2026-01-06", "1")}  # Gold has no row without a post


def test_gold_has_the_growth_since_the_previous_export(make_files, pipeline):
    pipeline.load(make_files.EXPORTS)
    rows, result = pipeline.gold()
    assert result["metrics"] == {"from_date": "2026-01-06", "to_date": "2026-01-07"}
    assert {key: (row["_change_type"], row["impressions"], row["impressions_growth"], row["link_engagements_growth"])
            for key, row in rows.items()} == {
        ("2026-01-06", "1"): ("NEW", 1250, None, None),
        ("2026-01-06", "2"): ("NEW", 640, None, None),
        ("2026-01-07", "1"): ("AMENDED", 2115, 865, 15),
        ("2026-01-07", "3"): ("NEW", 3480, None, None),
    }
    assert rows["2026-01-07", "1"]["previous_report_date"] == date(2026, 1, 6)
    assert all(row["_sent_at"] is None and row["_row_hash"] for row in rows.values())


def test_a_rebuild_keeps_what_was_sent_and_adds_only_changes(make_files, pipeline):
    first = make_files.EXPORTS
    pipeline.load(first)
    sent_at = datetime(2026, 1, 7, 18, 0)
    pipeline.write_gold([(*tuple(row)[:-1], sent_at) for row in pipeline.gold()[0].values()])

    grown = tuple(value + 1 for value in first["2026-01-06"]["hiring"][0])
    pipeline.load({"2026-01-08": {"sale": first["2026-01-07"]["sale"], "hiring": (grown, {}, [])}})
    rows, _ = pipeline.gold()
    assert len(rows) == 5  # the post with the same totals has no row on the new day
    assert {key for key, row in rows.items() if row["_sent_at"] is None} == {("2026-01-08", "2")}
    assert rows["2026-01-08", "2"]["previous_report_date"] == date(2026, 1, 6)
    assert {row["_sent_at"] for key, row in rows.items() if key[0] != "2026-01-08"} == {sent_at}


def test_gold_rebuilds_only_the_given_days(make_files, pipeline):
    pipeline.load(make_files.EXPORTS)
    rows, _ = pipeline.gold(from_date="2026-01-07")
    assert {day for day, _ in rows} == {"2026-01-07"}
    assert rows["2026-01-07", "1"]["impressions_growth"] == 865  # against the day before, which is not built
    assert len(pipeline.gold(to_date="2026-01-06")[0]) == 4


def test_gold_without_exports_builds_nothing(pipeline):
    rows, result = pipeline.gold()
    assert rows == {} and "has no exports" in result["metrics"]["skipped"]


def test_the_check_of_silver_finds_a_renamed_metric(spark, make_files, pipeline, monkeypatch):
    [rule] = run_dq.find_checks(DEMO / "dq" / "silver_marketing" / "linkedin_post", "spark_catalog")
    pipeline.load(make_files.EXPORTS)
    assert run_dq.run_check(spark, rule)[0]["status"] == "PASS"
    monkeypatch.setattr(make_files, "METRICS",
                        tuple("Views" if name == "Impressions" else name for name in make_files.METRICS))
    pipeline.load({"2026-01-09": {"sale": make_files.EXPORTS["2026-01-06"]["sale"]}})
    outcome, rows = run_dq.run_check(spark, rule)
    assert outcome["status"] == "FAIL" and len(rows) == 1


# ---------- the same way of the data as a declarative pipeline (SDP) ----------

SDP = "linkedin__post_analytics__sdp"
SDP_CODE = DEMO / "pipelines" / "linkedin"


def sdp_silver():
    """(name of the materialized view, its query), the names without the catalog."""
    text = (SDP_CODE / "linkedin_post_sdp.sql").read_text(encoding="utf-8").replace("${linkedin.catalog}.", "")
    head, query = text.split("\nAS\n", 1)
    return re.search(r"CREATE OR REFRESH MATERIALIZED VIEW (\S+)", head).group(1), query


@pytest.fixture
def sdp(spark, make_files, tmp_path, monkeypatch):
    """The code of the pipeline: land(exports) puts files into the Volume, update() is one update of the pipeline.

    pyspark.pipelines and Auto Loader exist only in Databricks: a stand-in keeps what the file declares, and a Spark file
    stream finds the files. The expectations are kept but not applied.
    """
    landing, table = tmp_path / "sdp_landing", str(tmp_path / "sdp_bronze")
    declared = {}

    def keep(**settings):
        return lambda function: declared.update(settings, function=function) or function

    def files(spark, landing_path, options=None):
        declared["landing_path"] = landing_path
        schema = "path string, modificationTime timestamp, length long, content binary"
        return (spark.readStream.format("binaryFile").schema(schema).option("recursiveFileLookup", "true")
                .option("pathGlobFilter", "*.xlsx").option("ignoreMissingFiles", "true").load(str(landing)))

    monkeypatch.setitem(sys.modules, "pyspark.pipelines", SimpleNamespace(
        table=keep, expect_all_or_fail=lambda rules: keep(rules=rules)))
    monkeypatch.setattr(excel_to_table, "new_files", files)
    # In a real project the framework is in the same root as catalog/, the code finds the configs from there.
    monkeypatch.setattr(dbx_framework, "__file__", str(DEMO / "dbx_framework" / "__init__.py"))
    path = SDP_CODE / "post_analytics_sdp.py"
    spark.conf.set("linkedin.catalog", "main")
    exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), {"spark": spark, "__name__": path.stem})

    class Sdp:
        settings = declared

        def land(self, exports):
            with monkeypatch.context() as patch:
                patch.setattr(make_files, "EXPORTS", exports)
                make_files.make_files(landing)
            return landing

        def update(self):
            (declared["function"]().writeStream.format("parquet").option("path", table)
             .option("checkpointLocation", str(tmp_path / "sdp_checkpoint")).trigger(availableNow=True).start()
             .awaitTermination())

        def bronze(self):
            return spark.read.parquet(table)

        def silver(self):
            self.bronze().createOrReplaceTempView("sdp_bronze")
            query = sdp_silver()[1]
            assert query.count(f"{BRONZE}_sdp") == 1
            return spark.sql(query.replace(f"{BRONZE}_sdp", "sdp_bronze")).orderBy("export_date", "post_id")

    yield Sdp()
    spark.conf.unset("linkedin.catalog")
    spark.catalog.dropTempView("sdp_bronze")


def test_the_pipeline_is_a_resource_of_its_own(demo_project, bundle):
    [(path, resources)] = [item for item in bundle[1].items() if "pipelines" in item[1]["resources"]]
    [(key, pipeline)] = resources["resources"]["pipelines"].items()
    assert path.name == f"{key}.pipeline.yml" and key == SDP
    assert pipeline["serverless"] is True and pipeline["continuous"] is False
    assert {"service_principal_name": "${var.owner_service_principal}", "level": "IS_OWNER"} in pipeline["permissions"]
    assert (path.parent / pipeline["root_path"]).resolve() == demo_project.resolve()
    code = {(path.parent / library["file"]["path"]).resolve() for library in pipeline["libraries"]}
    assert code == {file.resolve() for file in (demo_project / "pipelines").rglob("*") if file.suffix in (".py", ".sql")}
    # An update is started directly, no job has a task for it.
    assert not [job for job in bundle[1].values() for name, _ in texts(job) if name == "pipeline_id"]


def test_the_pipeline_has_tables_of_its_own(sdp):
    """A table belongs either to a pipeline or to a job."""
    assert sdp.settings["name"] == f"main.{BRONZE}_sdp" and sdp_silver()[0] == f"{SILVER}_sdp"
    assert sdp.settings["rules"] == {"row_number is filled": "row_number IS NOT NULL"}


def test_silver_of_the_pipeline_has_the_query_of_the_model():
    def code(query):
        return [line.rstrip() for line in query.strip().splitlines() if not line.strip().startswith("--")]

    assert code(sdp_silver()[1].replace(f"{BRONZE}_sdp", BRONZE)) == code(silver_model().query)


def test_the_pipeline_and_the_job_give_the_same_rows(make_files, pipeline, sdp):
    exports = make_files.EXPORTS
    pipeline.load(exports)
    sdp.land(exports)
    sdp.update()
    assert sdp.settings["landing_path"] == config(LND)["landing_path"].format(catalog="main")
    assert types(sdp.bronze()) == [(column.name, column.type) for column in table_file(BRONZE).columns
                                   if column.name != "_run_id"]  # the run id of a job
    assert sdp.silver().columns == pipeline.silver().columns
    assert sdp.silver().collect() == pipeline.silver().collect() and sdp.silver().count() == 4


def test_a_failed_update_is_recovered_without_lost_or_repeated_rows(make_files, sdp):
    exports = make_files.EXPORTS
    landing = sdp.land({"2026-01-06": exports["2026-01-06"]})
    sdp.update()
    before = sdp.bronze().count()

    # A good file lands together with a broken one: nothing of the two is written.
    sdp.land({"2026-01-07": exports["2026-01-07"]})
    broken = landing / "export_date=2026-01-07" / "broken.xlsx"
    broken.write_text("not a workbook", encoding="utf-8")
    with pytest.raises(Exception, match=r"broken\.xlsx: cannot be read as \.xlsx"):
        sdp.update()
    assert sdp.bronze().count() == before

    broken.unlink()
    sdp.update()
    rows = sdp.bronze()
    assert rows.count() == rows.select("_source_file", "row_number").distinct().count() > before
    assert [(str(row["export_date"]), row["post_id"][-1]) for row in sdp.silver().collect()] == [
        ("2026-01-06", "1"), ("2026-01-06", "2"), ("2026-01-07", "1"), ("2026-01-07", "3")]
    sdp.update()  # nothing new
    assert sdp.bronze().count() == rows.count()


# ---------- the whole project: the framework and the example ----------

# The checks of tests/unit that read the files of the project and need no Spark.
CHECKS = {
    "test_bronze_view.py": ["test_every_bronze_config_agrees_with_its_lnd_config",
                            "test_bronze_notebook_tasks_pass_the_configs_of_their_entity"],
    "test_column_names.py": ["test_column_aliases_of_catalog_are_lower_case"],
    "test_columns.py": ["test_every_table_file_parses_and_starts_with_the_header",
                        "test_a_model_view_file_uses_comment_on_column"],
    "test_ddl.py": ["test_framework_ddl_runs_first_then_every_schema_and_no_model",
                    "test_every_ddl_file_starts_with_use_catalog"],
    "test_distribution.py": ["test_a_shipped_job_fits_the_notebook_and_its_config"],
    "test_distribution_schedule.py": ["test_a_distribution_follows_the_timezone_of_its_job",
                                      "test_job_schedules_are_synced_to_the_workspace"],
    "test_layout.py": ["test_every_schema_of_the_bundle_is_in_the_folder_of_its_layer",
                       "test_every_schema_of_the_bundle_has_its_ddl"],
    "test_load_entrypoints.py": ["test_shipped_load_tasks_are_valid", "test_every_flow_has_its_own_checkpoint",
                                 "test_job_files_are_named_after_their_key_and_names_show_the_action"],
    "test_models.py": ["test_every_model_notebook_parses_and_names_its_object",
                       "test_every_model_is_described_by_its_table_file_only",
                       "test_every_model_notebook_is_run_by_the_src_job_of_its_bronze_source"],
    "test_notebook_log.py": ["test_every_notebook_of_catalog_is_wrapped_by_its_log_tasks",
                             "test_notebooks_of_catalog_do_not_write_the_load_log",
                             "test_every_load_is_wrapped_by_its_log_tasks"],
    "test_owners.py": ["test_every_job_is_owned_by_the_system_account",
                       "test_jobs_run_as_the_system_account_and_dev_has_one"],
    "test_plugin_governance.py": ["test_every_loaded_bronze_table_is_classified"],
    "test_plugins.py": ["test_shipped_plugins_load_in_every_environment"],
    "test_product_lineage.py": ["test_every_gold_schema_has_a_product",
                                "test_distributed_tables_belong_to_the_product_of_the_distribution"],
    "test_settings.py": ["test_shipped_settings_are_readable_in_every_environment",
                         "test_environment_files_do_not_repeat_base"],
    "test_sql_dq.py": ["test_shipped_checks_are_clear_and_read_their_own_object",
                       "test_every_table_with_checks_has_its_own_dq_job"],
}


def test_the_project_passes_the_checks_of_the_framework(demo_project):
    done = run_project_checks(demo_project, CHECKS)
    assert done.returncode == 0, done.stdout + done.stderr
    assert "skipped" not in done.stdout, done.stdout


def test_the_checks_read_the_files_of_the_example(demo_project, tmp_path):
    """A mistake in its files fails them, so the test above does not pass by looking at other files."""
    project = shutil.copytree(demo_project, tmp_path / "project")
    layout.object_file(SILVER, project, ".sql").unlink()
    model = layout.object_file(GOLD, project, ".sql")
    model.write_text(model.read_text(encoding="utf-8").replace(table_files.HEADER, "", 1), encoding="utf-8")
    done = run_project_checks(project, {name: CHECKS[name] for name in ("test_columns.py", "test_models.py")})
    assert done.returncode == 1, done.stdout + done.stderr
    assert "post_daily.sql" in done.stdout and "linkedin_post" in done.stdout, done.stdout


COLUMN_C = '{"name": "column_c", "status": "not_personal"}'


@pytest.mark.parametrize("suffix, old, new, problem", [
    (".pii.json", None, None, "no .pii.json file, run python -m dbx_framework.governance.pii_file"),
    (".pii.json", COLUMN_C, COLUMN_C.replace("column_c", "column_d"), "['column_c'] are not in its .pii.json file"),
    (".pii.json", COLUMN_C, COLUMN_C.replace("not_personal", "NEW"), "the load needs ['column_c']"),
    (".sql", f"ALTER TABLE {BRONZE} ALTER COLUMN\n",
     f"ALTER TABLE {BRONZE} ALTER COLUMN column_c SET TAGS ('pii' = 'none');\n\nALTER TABLE {BRONZE} ALTER COLUMN\n",
     "the tag pii of ['column_c'] is set in the table file too"),
    # In the list, but not of the contract: the load does not need it, so it may wait for the data owner.
    (".pii.json", COLUMN_C, f'{COLUMN_C},\n    {{"name": "column_d", "status": "NEW"}}', None),
])
def test_a_pull_request_shows_what_the_data_owner_has_to_decide(demo_project, tmp_path, suffix, old, new, problem):
    project = shutil.copytree(demo_project, tmp_path / "project")
    path = layout.object_file(BRONZE, project, suffix)
    if old is None:
        path.unlink()
    else:
        text = path.read_text(encoding="utf-8")
        assert text.count(old) == 1
        path.write_text(text.replace(old, new), encoding="utf-8")
    done = run_project_checks(project, {"test_plugin_governance.py": CHECKS["test_plugin_governance.py"]})
    assert done.returncode == (1 if problem else 0), done.stdout + done.stderr
    assert problem is None or f"{BRONZE}: {problem}" in done.stdout, done.stdout


def texts(node, key=None):
    """(key, text) of every value of a YAML document, whatever its depth."""
    if isinstance(node, dict):
        for name, value in node.items():
            yield from texts(value, name)
    elif isinstance(node, list):
        for value in node:
            yield from texts(value, key)
    elif isinstance(node, str):
        yield key, node


@pytest.fixture(scope="module")
def bundle(demo_project):
    """(databricks.yml, {job file: its YAML}), the jobs of the framework included."""
    yaml = pytest.importorskip("yaml")
    jobs = {path: yaml.safe_load(path.read_text(encoding="utf-8"))
            for path in sorted((demo_project / "orchestration").rglob("*.yml"))}
    return yaml.safe_load((demo_project / "databricks.yml").read_text(encoding="utf-8")), jobs


def test_the_example_is_not_deployed_with_the_project(bundle):
    """tests/fixtures/demo holds notebooks and jobs of its own: they stay out of the workspace of the project."""
    yaml = pytest.importorskip("yaml")
    project = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    for settings in (project, bundle[0]):
        assert "tests/**" in settings["sync"]["exclude"]


def test_the_names_of_the_example_are_known_as_fictional():
    """Where the example is the project itself, a name with a word that is not in EXAMPLE would be found everywhere."""
    assert project_names(DEMO) == (set(), set())


def test_every_job_file_is_included_in_the_bundle(demo_project, bundle):
    settings, jobs = bundle
    included = {path for pattern in settings["include"] for path in demo_project.glob(pattern)}
    assert included == set(jobs) and len(jobs) > 4


def test_every_path_of_the_jobs_exists(demo_project, bundle):
    found = []
    for path, job in bundle[1].items():
        for key, text in texts(job):
            if key in ("python_file", "notebook_path"):
                found.append((path.parent / text).resolve())
            elif key == "config" or text.startswith("${workspace.file_path}/"):
                found.append(demo_project / text.replace("${workspace.file_path}/", ""))
    assert found and [str(path) for path in found if not path.exists()] == []


def test_every_variable_of_the_jobs_has_a_value_in_every_target(bundle):
    settings, jobs = bundle
    declared = settings["variables"]
    used = {name for node in (settings, *jobs.values()) for _, text in texts(node)
            for name in re.findall(r"\$\{var\.(\w+)\}", text)}
    assert used == set(declared), "an unknown variable, or one nothing uses"
    assert set(settings["targets"]) == {"dev", "uat", "prd"}
    for env, target in settings["targets"].items():
        given = target["variables"]
        assert {name for name, value in declared.items() if "default" not in value} <= set(given) <= set(declared), env
        assert given["connector_env"] == env and given["catalog"] == f"demo_{env}"


def test_the_tasks_of_a_job_name_each_other_and_its_parameters(bundle):
    for path, resources in bundle[1].items():
        for job in resources["resources"].get("jobs", {}).values():  # the file of a pipeline has no jobs
            tasks = {task["task_key"] for task in job["tasks"]}
            parameters = {parameter["name"] for parameter in job.get("parameters", [])}
            for key, text in texts(job["tasks"]):
                assert set(re.findall(r"\{\{tasks\.(\w+)\.", text)) <= tasks, (path.name, text)
                assert set(re.findall(r"\{\{job\.parameters\.(\w+)\}\}", text)) <= parameters, (path.name, text)
            needed = {step["task_key"] for task in job["tasks"] for step in task.get("depends_on", [])}
            assert needed <= tasks, path.name


def test_the_jobs_install_the_library_of_the_excel_plugin(demo_project, bundle):
    plugin = json.loads((demo_project / "dbx_framework/plugins/exporter/excel_export/plugin.json").read_text(encoding="utf-8"))
    installed = {path.name.split(".")[0]: text for path, job in bundle[1].items() for key, text in texts(job)
                 if key == "dependencies"}
    assert set(installed) == {"linkedin__post_analytics__src_lnd_bronze_silver", "linkedin__post_analytics__sdp",
                              "marketing__post_daily__distribution_volume"}
    assert set(installed.values()) == set(plugin["libraries"])


class DeltaSpark:
    """The statements of a distribution only Delta knows: the history, a version of the table, the stamp by MERGE."""

    def __init__(self, spark, pipeline):
        self.spark, self.pipeline, self.table = spark, pipeline, spark.table

    def sql(self, text, args=None):
        if text.startswith("DESCRIBE HISTORY"):
            return mock.Mock(first=lambda: {"version": 7})
        if "MERGE INTO" in text:
            pending = {tuple(row) for row in self.table(distribution.PENDING_VIEW).collect()}
            return self.pipeline.write_gold([
                (*tuple(row)[:-1], args["sent_at"]) if tuple(row) in pending else tuple(row)
                for row in self.table(GOLD).collect()])
        return self.spark.sql(text.replace(" VERSION AS OF 7", ""), args=args or {})


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_the_distribution_job_writes_the_new_rows_once(spark, demo_project, bundle, make_files, pipeline, tmp_path,
                                                       monkeypatch, env):
    monkeypatch.setattr(distribution_log, "_previous_row", lambda *args: None)
    monkeypatch.setattr(distribution_log, "write_distribution_log", lambda *args, **kwargs: None)
    pipeline.load(make_files.EXPORTS)
    pipeline.gold()
    [params] = [task["notebook_task"]["base_parameters"] for path, job in bundle[1].items()
                if "distribution_volume" in path.name
                for task in job["resources"]["jobs"]["marketing__post_daily__distribution_volume"]["tasks"]]

    def run(hour):
        """The sheet of the file one run of the job writes."""
        volume = tmp_path / f"volume_{hour}"
        result = distribution.run(
            DeltaSpark(spark, pipeline), "spark_catalog", env, params["config"], secret=None,
            delivery_mode=params["delivery_mode"], volume_folder=str(volume), job_name="job", run_id="1",
            root=demo_project, now=datetime(2026, 1, 7, hour, tzinfo=timezone.utc))
        [file] = [path for path in volume.rglob("*") if path.is_file()]
        assert file.name == result["file_name"] == f"LinkedIn_posts_20260107_{hour:02}0000.xlsx"
        return list(openpyxl.load_workbook(file).active.values)

    header, *rows = run(9)
    assert list(header) == [column.name for column in table_file(GOLD).columns
                            if column.name not in ("_row_hash", "_sent_at")]
    sent = [dict(zip(header, row, strict=True)) for row in rows]
    assert [(row["post_id"][-1], row["_change_type"], row["impressions_growth"]) for row in sent] == [
        ("1", "NEW", None), ("2", "NEW", None), ("1", "AMENDED", 865), ("3", "NEW", None)]
    assert spark.table(GOLD).where("_sent_at IS NULL").count() == 0
    assert run(10) == [header]  # nothing new: the header only
