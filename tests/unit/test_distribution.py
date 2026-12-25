"""One distribution run: its config, its rows, its file, its log row and the stamp of the delivered rows."""
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace
from unittest import mock
from zoneinfo import ZoneInfo

import pytest

from dbx_framework import distribution, distribution_log
from dbx_framework.config.distributions import load_distribution, volume_delivery_allowed
from dbx_framework.core.plugins import PluginError, load_plugins
from tests.conftest import ROOT, job_tasks


NOW = datetime(2026, 12, 24, 21, 45, 7, tzinfo=ZoneInfo("Europe/London"))
CONFIG_PATH = "catalog/04_gold/gold/distributions/orders.json"
CONFIG = {
    "type": "drop", "product": "Sales", "display_name": "Orders North", "source_table": "gold.orders",
    "row_key": "order_id", "file_name": "Orders_{date:%Y%m%d}.csv", "filter": {"admin": "NORTH"},
}
# A channel the framework knows nothing about: it keeps the files in a list.
DROP = """
class Drop:
    sent = []
    fail = None
    def describe(self, config):
        if not config.get("box"):
            raise ValueError("Drop distribution has no box")
        return {"remote_path": config["box"], "subject": config.get("subject")}
    def deliver(self, path, config, *, secret=None):
        if self.fail:
            raise self.fail
        self.sent.append((path.name, path.read_text(encoding="utf-8"), config))
        return {}
    def is_transient(self, exc):
        return False

def create(settings, registry):
    return Drop()
"""


@pytest.fixture
def site(tmp_path, monkeypatch):
    """A bundle root with the drop channel next to the exporter and the Volume channel of the framework."""
    package = tmp_path / "drop_plugins"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    for name in ("exporter/excel_export", "delivery/volume"):
        (package / name).parent.mkdir()
        (package / name).symlink_to(ROOT / "dbx_framework" / "plugins" / name)
    drop = package / "delivery" / "drop"
    drop.mkdir()
    (drop / "plugin.py").write_text(DROP, encoding="utf-8")
    (drop / "plugin.json").write_text(json.dumps({
        "name": "drop", "version": "1.0.0", "kind": "delivery", "config": ["box", "subject", "body"]}), encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))

    def write(path, data):
        path = tmp_path / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data), encoding="utf-8")

    enabled = {"drop": True, "excel_export": True, "volume": True}
    write("config/base/plugins.json", {"enabled": enabled})
    for env in ("dev", "prd"):
        write(f"config/{env}/distributions/orders.json", {"box": f"/{env}"})
    write("config/dev/distribution.json", {"allow_volume_delivery": True})

    def configure(**changes):
        write(CONFIG_PATH, {k: v for k, v in {**CONFIG, **changes}.items() if v is not None})

    configure()
    registries = {env: load_plugins(env, root=tmp_path, package="drop_plugins") for env in ("dev", "prd")}
    yield SimpleNamespace(root=tmp_path, configure=configure, write=write, registries=registries,
                          drop=registries["dev"].get("drop", "delivery"),
                          load=lambda env="dev": load_distribution(
                              tmp_path / CONFIG_PATH, env, registries[env], root=tmp_path))
    for name in [m for m in sys.modules if m.split(".")[0] == "drop_plugins"]:
        del sys.modules[name]


@pytest.fixture
def table(spark):
    """Spark with the table main.gold.orders: the statements only Delta knows are answered here and recorded."""
    rows = [
        (date(2026, 12, 22), "T2", "NORTH", "NEW", "h1", None),
        (date(2026, 12, 21), "T9", "NORTH", "NEW", "h2", None),
        (date(2026, 12, 22), "T1", "NORTH", "NEW", "h3", None),
        (date(2026, 12, 22), "T1", "NORTH", "AMENDED", "h4", None),
        (date(2026, 12, 23), "T3", "NORTH", "NEW", "h5", datetime(2026, 12, 23)),
        (date(2026, 12, 23), "T4", "O'NEIL", "NEW", "h6", None),
    ]
    spark.createDataFrame(rows, "_report_date date, order_id string, admin string, _change_type string, "
                                "_row_hash string, _sent_at timestamp").createOrReplaceTempView("orders_v7")
    merges = []

    class Session:
        def sql(self, query, args=None):
            if query.startswith("DESCRIBE HISTORY main.gold.orders"):
                return SimpleNamespace(first=lambda: {"version": 7})
            if "MERGE INTO" in query:
                return merges.append((" ".join(query.split()), args))
            return spark.sql(query.replace("main.gold.orders VERSION AS OF 7", "orders_v7"), args=args or {})

        def table(self, name):
            return spark.table(name)

    return SimpleNamespace(session=Session(), merges=merges)


@pytest.fixture
def log(monkeypatch):
    """The rows written to the distribution log."""
    written = []
    monkeypatch.setattr(distribution_log, "_previous_row", lambda *args: None)
    monkeypatch.setattr(distribution_log, "write_distribution_log",
                        lambda spark, table, schema, record, append=False: written.append(dict(record)))
    return written


def run(site, table, env="dev", mode="drop", now=NOW, **kwargs):
    return distribution.run(table.session, "main", env, CONFIG_PATH, secret=None,
                            delivery_mode=mode, job_name="job", run_id="1", root=site.root,
                            registry=site.registries[env], now=now, **kwargs)


def test_a_new_channel_needs_only_its_plugin_and_a_config(site, table, log):
    site.configure(subject="Orders {date:%Y-%m-%d}", body="{rows} rows of {report_date}",
                   reporting_date="last_pending_day")
    result = run(site, table)
    [(name, text, config)] = site.drop.sent
    assert name == "Orders_20261224.csv"
    # Pending rows of the filter only, sorted, without the technical columns.
    assert text.splitlines() == [
        "_report_date,order_id,admin,_change_type", "2026-12-21,T9,NORTH,NEW", "2026-12-22,T1,NORTH,AMENDED",
        "2026-12-22,T1,NORTH,NEW", "2026-12-22,T2,NORTH,NEW"]
    assert (config["subject"], config["body"]) == ("Orders 2026-12-24", "4 rows of 2026-12-22")
    last = log[-1]
    assert (last["status"], last["channel"], last["remote_path"], last["row_count"], last["reporting_date"]) == (
        "SENT", "DROP", "/dev", 4, date(2026, 12, 22))
    assert (last["distribution_name"], last["display_name"], last["source_table"]) == (
        "Orders North", "Orders North", "gold.orders")
    [(merge, args)] = table.merges
    assert args == {"filter_0": "NORTH", "sent_at": last["sent_at"]}
    assert ("ON t._report_date = s._report_date AND t.order_id = s.order_id AND "
            "t._change_type = s._change_type AND t._row_hash = s._row_hash AND t.admin = :filter_0 "
            "WHEN MATCHED AND t._sent_at IS NULL THEN UPDATE SET t._sent_at = :sent_at") in merge
    assert (result["row_count"], result["channel"], result["sent_at"]) == (4, "drop", str(last["sent_at"]))


def test_a_failed_delivery_stamps_nothing_and_shows_where_it_went(site, table, log):
    site.drop.fail = PermissionError("denied")
    seen = []
    site.registries["dev"].events.on("delivery_failed", lambda details: seen.append(dict(details)))
    with pytest.raises(PermissionError):
        run(site, table)
    assert (log[-1]["status"], log[-1]["remote_path"], log[-1]["error"]) == (
        "FAILED", "/dev", "PermissionError: denied")
    assert table.merges == []
    assert [(d["display_name"], d["error"]) for d in seen] == [("Orders North", "PermissionError: denied")]


def test_attributes_fill_the_placeholders_of_the_message(site, table, log):
    site.configure(attributes={"region": "EU"}, subject="Orders {region}", body="{rows} rows")
    run(site, table)
    assert (site.drop.sent[0][2]["subject"], site.drop.sent[0][2]["body"]) == ("Orders EU", "4 rows")


def test_a_placeholder_without_an_attribute_fails_before_the_file_and_the_log(site, table, log):
    site.configure(attributes={"region": "EU"}, subject="Orders {desk}")
    with pytest.raises(KeyError, match="desk"):
        run(site, table)
    assert log == [] and site.drop.sent == []


def test_the_events_of_a_delivery(site, table, log):
    seen = []
    for event in ("file_generated", "delivery_sent", "delivery_failed"):
        site.registries["dev"].events.on(event, lambda details, event=event: seen.append(
            (event, details["file_name"], details["row_count"], len(table.merges))))
    run(site, table)
    # Sent is reported after the stamp: a slow handler must not delay it.
    assert seen == [("file_generated", "Orders_20261224.csv", 4, 0), ("delivery_sent", "Orders_20261224.csv", 4, 1)]


def test_wrong_channel_settings_fail_before_the_file_and_the_log(site, table, log):
    site.write("config/dev/distributions/orders.json", {"box": ""})
    with pytest.raises(ValueError, match="no box"):
        run(site, table)
    assert log == [] and site.drop.sent == []


def test_the_volume_mode_needs_no_settings_of_the_channel(site, table, log, tmp_path):
    site.write("config/dev/distributions/orders.json", {"box": ""})
    run(site, table, mode="volume", volume_folder=str(tmp_path / "volume"))
    assert (tmp_path / "volume" / "gold" / "orders" / "Orders North" / "Orders_20261224.csv").is_file()
    assert (log[-1]["status"], log[-1]["channel"]) == ("SENT", "VOLUME") and site.drop.sent == []


@pytest.mark.parametrize("settings, message", [
    (None, "must be 'drop' in prd, got 'volume': config/prd/distribution.json does not set allow_volume_delivery"),
    ({}, "must be 'drop' in prd, got 'volume'"),
    ({"allow_volume_delivery": False}, "must be 'drop' in prd, got 'volume'"),
    ({"allow_volume_delivery": "false"}, "allow_volume_delivery must be true or false, got 'false'"),
])
def test_a_volume_copy_is_never_stamped_as_sent_unless_the_environment_allows_it(site, table, log, settings, message):
    if settings is not None:
        site.write("config/prd/distribution.json", settings)
    with pytest.raises(ValueError, match=message):
        run(site, table, env="prd", mode="volume", volume_folder="/Volumes/x")
    assert log == [] and table.merges == []


def test_the_channel_of_the_config_needs_no_permission(site, table, log):
    run(site, table, env="prd")
    assert (log[-1]["status"], log[-1]["channel"], log[-1]["remote_path"]) == ("SENT", "DROP", "/prd")


def test_another_channel_is_not_a_delivery_mode(site, table, log):
    with pytest.raises(ValueError, match="must be 'drop' or 'volume', got 'email'"):
        run(site, table, mode="email")
    assert log == [] and table.merges == []


def test_an_environment_without_the_permission_may_not_deliver_to_the_volume_only(site):
    assert {env: volume_delivery_allowed(env, root=site.root) for env in ("dev", "prd")} == {"dev": True, "prd": False}


def test_an_archived_file_is_delivered_too(site, table, log, tmp_path):
    site.configure(archive=True)
    run(site, table, volume_folder=str(tmp_path / "volume"))
    assert log[-1]["volume_path"] == str(tmp_path / "volume" / "gold" / "orders" / "Orders North")
    assert (log[-1]["channel"], len(site.drop.sent)) == ("DROP", 1)
    with pytest.raises(ValueError, match="volume_folder must be set"):
        run(site, table)


@pytest.mark.parametrize("kind, admin, expected", [
    ("run_day", "NORTH", date(2026, 12, 24)),
    ("last_pending_day", "NORTH", date(2026, 12, 22)),
    ("last_pending_day", "NOBODY", date(2026, 12, 24)),
    ("last_table_day", "NORTH", date(2026, 12, 23)),
])
def test_the_reporting_date(site, table, log, kind, admin, expected):
    site.configure(reporting_date=kind, filter={"admin": admin})
    run(site, table)
    assert log[-1]["reporting_date"] == expected


@pytest.mark.parametrize("name, day, time", [
    (None, date(2026, 7, 1), "2330"),  # UTC by default
    ("Europe/London", date(2026, 7, 2), "0030"),
    ("America/New_York", date(2026, 7, 1), "1930"),
])
def test_the_run_follows_the_time_of_the_recipient(site, table, log, name, day, time):
    site.configure(timezone=name, file_name="Orders_{date:%Y%m%d_%H%M}.csv", subject="Orders {date:%Y-%m-%d %H%M}")
    run(site, table, now=datetime(2026, 7, 1, 23, 30, tzinfo=timezone.utc))
    [(file_name, _, config)] = site.drop.sent
    assert file_name == f"Orders_{day:%Y%m%d}_{time}.csv"
    assert config["subject"] == f"Orders {day} {time}"
    assert log[-1]["reporting_date"] == day


def test_an_empty_table_reports_the_day_before():
    session = mock.Mock()
    session.sql.return_value.first.return_value = [None]
    assert distribution.reporting_date(session, "t", 1, {"reporting_date": "last_table_day"},
                                       date(2026, 12, 24)) == date(2026, 12, 23)


def test_a_day_without_rows_sends_the_header(site, table, log):
    site.configure(filter={"admin": "NOBODY"})
    assert run(site, table)["row_count"] == 0
    assert site.drop.sent[0][1].splitlines() == ["_report_date,order_id,admin,_change_type"]


def test_a_filter_value_is_never_part_of_the_sql(site, table, log):
    site.configure(filter={"admin": "O'NEIL"})
    assert run(site, table)["row_count"] == 1
    assert "NEIL" not in table.merges[0][0]


@pytest.mark.parametrize("changes, message", [
    ({"row_key": None}, "no row_key"),
    ({"display_name": " "}, "no display_name"),
    ({"statsu": "Confirmed"}, r"unknown keys: \['statsu'\]"),
    ({"region": "EU"}, r"unknown keys: \['region'\]"),  # a name of the product belongs in attributes
    ({"attributes": ["EU"]}, "attributes must be"),
    ({"attributes": {"region": 1}}, "attributes must be"),
    ({"attributes": {"my region": "EU"}}, r"wrong attribute names \['my region'\]"),
    ({"attributes": {"rows": "EU"}}, r"wrong attribute names \['rows'\]"),  # filled by the run
    ({"filter": {"admin": ""}}, "filter must be"),
    ({"filter": ["NORTH"]}, "filter must be"),
    ({"filter": {"admin = 'x' OR 1": "1"}}, "wrong column names"),
    ({"row_key": "a b"}, "wrong column names"),
    ({"source_table": "main.gold.orders"}, "source_table 'main.gold.orders'"),
    ({"reporting_date": "today"}, "unknown reporting_date 'today'"),
    ({"archive": "yes"}, "archive must be true or false"),
    ({"timezone": "Europe/Lodnon"}, "unknown timezone 'Europe/Lodnon'"),
    ({"timezone": "Europe"}, "unknown timezone 'Europe'"),
    ({"timezone": ""}, "unknown timezone ''"),
    ({"timezone": 1}, "unknown timezone 1"),
])
def test_a_wrong_config_is_rejected(site, changes, message):
    site.configure(**changes)
    with pytest.raises(ValueError, match=message):
        site.load()


def test_the_channel_must_be_an_enabled_plugin(site):
    site.configure(type="pigeon")
    with pytest.raises(PluginError, match="'pigeon' is not enabled"):
        site.load()


def test_distributions_may_share_the_channel_of_one_recipient(site):
    site.configure(channel_config="shared")
    site.write("config/dev/distributions/shared.json", {"box": "/shared", "filter": {"status": "Confirmed"}})
    config = site.load()
    assert config["box"] == "/shared"
    assert config["filter"] == {"admin": "NORTH", "status": "Confirmed"}


@pytest.mark.parametrize("args, names", [
    (("", "", ""), "catalog, env, config"), (("", "dev", "c.json"), "catalog"), (("main", "", "c.json"), "env"),
    (("main", "dev", ""), "config"),
])
def test_empty_parameters_are_named(args, names):
    with pytest.raises(ValueError, match=f"Set the parameters of the distribution: {names}$"):
        distribution.run(None, *args, secret=None)


def test_the_notebook_passes_every_parameter():
    text = (ROOT / "dbx_framework" / "run_distribution.py").read_text(encoding="utf-8")
    values = {"catalog": "main", "env": "dev", "config": "c.json", "delivery_mode": "sftp", "volume_folder": "/v",
              "job_name": "j", "run_id": "1"}
    assert set(re.findall(r'widgets\.text\("(\w+)"', text)) == set(values)
    assert '"delivery_mode", "volume"' in text  # a job that forgets the mode sends nothing to a recipient
    assert '"catalog", ""' in text and '"env", ""' in text  # a run by hand names its catalog and environment
    dbutils = mock.Mock()
    dbutils.widgets.get.side_effect = values.get
    dbutils.secrets.get.side_effect = lambda scope, key: f"{scope}/{key}"
    with mock.patch.object(distribution, "run", return_value={"row_count": 1}) as called, \
         mock.patch.object(sys, "path", list(sys.path)):
        exec(compile(text, "run_distribution.py", "exec"), {"dbutils": dbutils, "spark": "spark"})
    kwargs = called.call_args.kwargs
    assert called.call_args.args == ("spark", "main", "dev", "c.json")
    assert kwargs.pop("secret")("s", "k") == "s/k"
    assert kwargs == {k: values[k] for k in ("delivery_mode", "volume_folder", "job_name", "run_id")}
    dbutils.notebook.exit.assert_called_once_with('{"row_count": 1}')


# (job key, notebook parameters) of every job that runs the shared notebook.
SHIPPED = [(path.name.removesuffix(".job.yml"), task["notebook_task"]["base_parameters"])
           for path, task in job_tasks()
           if task.get("notebook_task", {}).get("notebook_path", "").endswith("/run_distribution.py")]


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
@pytest.mark.parametrize("job_key, params", SHIPPED, ids=[key for key, _ in SHIPPED])
def test_a_shipped_job_fits_the_notebook_and_its_config(job_key, params, env):
    text = (ROOT / "dbx_framework" / "run_distribution.py").read_text(encoding="utf-8")
    assert set(params) == set(re.findall(r'widgets\.text\("(\w+)"', text))
    assert params["env"] == "${var.connector_env}"
    assert params["volume_folder"].startswith("/Volumes/")
    registry = load_plugins(env)
    config = load_distribution(ROOT / params["config"], env, registry)
    config["volume_folder"] = params["volume_folder"]  # as run() does
    assert config["job_key"] == job_key
    # Only the target decides whether a file goes to the server of a recipient; an email job names its channel, and so
    # does a job whose channel is the Volume: it has no other way to deliver.
    if config["type"] in ("email", "volume"):
        assert params["delivery_mode"] == config["type"]
    else:
        assert re.fullmatch(r"\$\{var\.\w+_delivery_mode\}", params["delivery_mode"])
    # Settings that are still empty are filled in: the channel must need nothing the config does not have.
    keys = registry.manifests[config["type"]].config_keys
    filled = {**config, **{key: f"test-{key}" for key in keys if config.get(key) == ""}}
    if config.get("to") == []:
        filled["to"] = ["test@example.com"]
    filled = distribution.message(filled, date=NOW, report_date=NOW.date(), rows=0)
    columns = registry.get(config["type"], "delivery").describe(filled)
    if config["type"] == "sftp":
        assert columns == {"sftp_host": filled["host"], "remote_path": filled["remote_dir"]}
    config["file_name"].format(date=NOW)


def test_the_run_names_no_channel_but_the_volume():
    text = Path(distribution.__file__).read_text(encoding="utf-8")
    assert not re.search(r"['\"](sftp|email)['\"]", text)
