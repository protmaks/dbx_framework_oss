"""Data Classification of Unity Catalog: Databricks looks for personal data in the tables in the background.

It complements the decisions of the data owners (dbx_framework/governance/pii_file.py): it reads the values, in every layer,
but only after the data is written, as a rule within a day. Settings: config/<env>/governance.json, key classification (docs/dbx_framework/governance.md):
  enabled            true: the deploy switches it on for the catalog. false: nothing is changed, also not switched off
  auto_tag           tags it may set itself, e.g. class.email_address; the policy mask_pii then masks these columns.
                     Start with [] and look at the findings first
  excluded_schemas   schemas it does not read

configure() is called by dbx_framework/ddl/run_ddl.py. As a job task this file is the daily review: it fails with the list
of columns where Databricks is sure to have found personal data and which nobody tagged.
Job: orchestration/framework/dbx_framework__pii_review.job.yml.
"""
import argparse
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
ROOT = Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dbx_framework.core.plugins import governance_of  # noqa: E402
from dbx_framework.governance.pii_file import SUFFIX, TAG  # noqa: E402
from dbx_framework.observability import log  # noqa: E402
from dbx_framework.tags import check_identifier  # noqa: E402


API = "/api/data-classification/v1/catalogs"
RESULTS = "system.data_classification.results"
ON, OFF = "AUTO_TAGGING_ENABLED", "AUTO_TAGGING_DISABLED"


def configure(api, catalog, settings):
    """Bring the configuration of the catalog to the settings; returns created, updated, unchanged or None (off).

    api: the SDK ApiClient (do(method, path, query=, body=)).
    """
    from databricks.sdk.errors import NotFound

    if not settings.get("enabled"):
        return None
    wanted, excluded = list(settings.get("auto_tag", [])), sorted(settings.get("excluded_schemas", []))
    try:
        current = api.do("GET", f"{API}/{catalog}/config")
    except NotFound:
        current = None
    modes = {c["classification_tag"]: c.get("auto_tagging_mode") for c in (current or {}).get("auto_tag_configs", [])}
    # A tag that left the settings is switched off, not left out: left out, it would follow the metastore.
    tags = {**{tag: OFF for tag in modes}, **{tag: ON for tag in wanted}}
    body = {}
    if tags:
        body["auto_tag_configs"] = [{"classification_tag": t, "auto_tagging_mode": m} for t, m in sorted(tags.items())]
    if excluded:
        body["excluded_schemas"] = {"names": excluded}
    if current is None:
        api.do("POST", f"{API}/{catalog}/config", body=body)
        action = "created"
    else:
        mask = ["auto_tag_configs"] if tags != modes else []
        if sorted(current.get("excluded_schemas", {}).get("names", [])) != excluded:
            mask.append("excluded_schemas")
        if mask:
            api.do("PATCH", f"{API}/{catalog}/config", query={"update_mask": ",".join(mask)},
                   body={key: value for key, value in body.items() if key in mask})
        action = "updated" if mask else "unchanged"
    log(f"Data Classification of {catalog}: {action}, tags it sets: {wanted or 'none'}")
    return action


def review_sql(catalog, auto_tag=()):
    """Columns with a sure finding and no tag. The samples of the results are not read: they are the data itself."""
    known = ", ".join(f"'{tag}'" for tag in (TAG, *auto_tag))
    info = f"{check_identifier(catalog)}.information_schema"
    return f"""
SELECT r.schema_name, r.table_name, r.column_name, r.class_tag, r.frequency
FROM {RESULTS} AS r
-- the results keep dropped columns
JOIN {info}.columns AS c
  ON c.table_schema = r.schema_name AND c.table_name = r.table_name AND lower(c.column_name) = lower(r.column_name)
LEFT ANTI JOIN {info}.column_tags AS t
  ON t.schema_name = r.schema_name AND t.table_name = r.table_name AND lower(t.column_name) = lower(r.column_name)
  AND t.tag_name IN ({known})
WHERE r.catalog_name = '{catalog}' AND r.confidence = 'HIGH'
ORDER BY r.schema_name, r.table_name, r.column_name, r.class_tag"""


def review(spark, catalog, settings):
    """Fail with the columns Data Classification found and nobody tagged."""
    if not settings.get("enabled"):
        log("Data Classification is off (governance.json): nothing to review")
        return
    rows = spark.sql(review_sql(catalog, settings.get("auto_tag", []))).collect()
    if rows:
        raise RuntimeError(
            f"{len(rows)} findings in columns without the tag {TAG!r}; tag them in their table files, 'none' if it is not "
            f"personal data, and classify those of Bronze in <table>{SUFFIX}:\n" + "\n".join(
                f"  {r['schema_name']}.{r['table_name']}.{r['column_name']}: {r['class_tag']}, "
                f"{(r['frequency'] or 0):.0%} of the sample" for r in rows))
    log(f"Every column of {catalog} with a sure finding has a tag")


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--connector-env", required=True, help="dev, uat or prd: config/<env>/governance.json")
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    governance = governance_of(args.connector_env)
    if governance:
        review(SparkSession.builder.getOrCreate(), args.catalog, governance.settings["classification"])


if __name__ == "__main__":
    main()
