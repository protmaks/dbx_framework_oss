"""Who sees which columns and rows: two Unity Catalog policies (ABAC) for the whole catalog, driven by tags of columns.

  mask_pii      a column with the tag 'pii' (any value but 'none') is NULL for everybody but pii_readers and full_access
  filter_rows   a table with a column tagged 'row_scope' shows a row only to the groups of the scope in that column

The policies are evaluated for the user who runs the query, also through a view. A new table needs only the tags in its
table file. Settings: config/<env>/governance.json, key access_policies (docs/dbx_framework/governance.md):
  enabled            false: nothing is created, nothing that exists is changed
  full_access        principals that see everything: the identity of the jobs. The owner_service_principal of the target
                     is always added. A job without full access would write masked data into the next layer for good.
  pii_readers        groups that see personal data, still only the rows of their scopes
  all_rows_readers   groups that see every row, still masked
  row_scopes         {value of the column: [groups that see its rows]}; a value not listed is seen by nobody

Applied by dbx_framework/ddl/run_ddl.py at every deploy: protect() before the tables get their tags, so a tag never
waits for its policy; open_paths() at the end, see there. The governed tags are created once per account by an admin.
"""
import re

from dbx_framework.governance.pii_file import NOT_PII, TAG
from dbx_framework.observability import log


ROW_TAG = "row_scope"
EVERYBODY = "account users"
FUNCTIONS = "dbx_framework"  # schema of the functions
MAX_PRINCIPALS = 20          # of one policy, TO and EXCEPT together
KEYS = {
    "access_policies": {"enabled", "full_access", "pii_readers", "all_rows_readers", "row_scopes"},
    "classification": {"enabled", "auto_tag", "excluded_schemas"},
}
# Service tables that hold rows or values of other tables: a mask on the source column does not follow the value there.
VALUE_COLUMNS = {
    "dbx_framework._dq_issues": ("message", "row_data"),
    "dbx_framework._dq_results": ("details", "metrics"),
    "dbx_framework._load_log": ("error",),
}
_CLASS_TAG = re.compile(r"^class\.[a-z0-9_]+$")
# Privileges that read the data of a table or the files of a volume.
READS = {"SELECT", "READ_VOLUME", "ALL_PRIVILEGES"}
LANDING = "lnd_"


def checked_settings(settings):
    """The settings of governance.json, checked; {} for a part it does not have."""
    unknown = sorted(set(settings) - set(KEYS))
    unknown += [f"{part}.{key}" for part, keys in KEYS.items() for key in sorted(set(settings.get(part, {})) - keys)]
    if unknown:
        raise ValueError(f"governance.json: unknown keys {unknown}")
    wrong = [tag for tag in settings.get("classification", {}).get("auto_tag", []) if not _CLASS_TAG.match(tag)]
    if wrong:
        raise ValueError(f"governance.json: auto_tag holds tags like class.email_address, not {wrong}")
    return {part: settings.get(part, {}) for part in KEYS}


def _text(value):
    if not isinstance(value, str) or not value or re.search(r"[`'\\\n]", value):
        raise ValueError(f"Unsafe name in governance.json: {value!r}")
    return value


def _principals(names):
    names = list(dict.fromkeys(_text(name) for name in names))
    if len(names) >= MAX_PRINCIPALS:
        raise ValueError(f"A policy takes {MAX_PRINCIPALS} principals, use groups of groups: {names}")
    return ", ".join(f"`{name}`" for name in names)


def exempt_principals(settings, owner):
    return [owner, *settings.get("full_access", [])]


def policy_sql(catalog, settings, owner, class_tags=()):
    """Statements that create the functions and the policies, or replace them."""
    exempt = exempt_principals(settings, owner)
    tagged = [f"(has_tag('{TAG}') AND NOT has_tag_value('{TAG}', '{NOT_PII}'))",
              *(f"has_tag('{tag}')" for tag in class_tags)]
    sql = [
        # VARIANT: one function for columns of every type; NULL fits them all, '***' only text.
        f"CREATE OR REPLACE FUNCTION {catalog}.{FUNCTIONS}.mask_pii(value VARIANT) RETURNS VARIANT\n"
        f"COMMENT 'Mask of the policy mask_pii: NULL'\nRETURN CAST(NULL AS VARIANT)",
        f"CREATE OR REPLACE POLICY mask_pii ON CATALOG {catalog}\n"
        f"COMMENT 'Columns with personal data are NULL (dbx_framework/governance/policies.py)'\n"
        f"COLUMN MASK {catalog}.{FUNCTIONS}.mask_pii\n"
        f"TO `{EVERYBODY}` EXCEPT {_principals([*exempt, *settings.get('pii_readers', [])])}\n"
        f"FOR TABLES\nMATCH COLUMNS {' OR '.join(tagged)} AS personal\nON COLUMN personal",
    ]
    scopes = settings.get("row_scopes", {})
    if scopes:
        cases = "\n".join(
            f"  WHEN '{_text(scope)}' THEN "
            + (" OR ".join(f"is_account_group_member('{_text(group)}')" for group in groups) or "false")
            for scope, groups in scopes.items())
        sql += [
            # One policy with every scope, not one per group: a user in two groups would get two filters, an error.
            f"CREATE OR REPLACE FUNCTION {catalog}.{FUNCTIONS}.row_in_scope(scope STRING) RETURNS BOOLEAN\n"
            f"COMMENT 'Filter of the policy filter_rows: the user is in a group of the scope'\n"
            f"RETURN CASE scope\n{cases}\n  ELSE false END",
            f"CREATE OR REPLACE POLICY filter_rows ON CATALOG {catalog}\n"
            f"COMMENT 'Rows of the scopes of the user (dbx_framework/governance/policies.py)'\n"
            f"ROW FILTER {catalog}.{FUNCTIONS}.row_in_scope\n"
            f"TO `{EVERYBODY}` EXCEPT {_principals([*exempt, *settings.get('all_rows_readers', [])])}\n"
            f"FOR TABLES\nMATCH COLUMNS has_tag('{ROW_TAG}') AS scope\nUSING COLUMNS (scope)",
        ]
    return sql


def check_identity(spark, exempt):
    """The deploy job runs as the identity of the other jobs: stop when the policies would apply to it."""
    names = [_text(name) for name in exempt]
    groups = " OR ".join(f"is_account_group_member('{name}')" for name in names)
    row = spark.sql(f"SELECT current_user() AS me, {groups} AS member").first()
    if row["me"].lower() not in {name.lower() for name in names} and not row["member"]:
        raise ValueError(
            f"The jobs run as {row['me']}, which has no full access: they would write masked data into the next layer "
            f"for good. Add it, or a group it is in, to access_policies.full_access in governance.json")


def tag_value_columns(spark, catalog):
    """Tag the columns of the service tables that hold values of other tables, where the tag is missing."""
    from dbx_framework.ddl.columns import read_actual

    for name, actual in read_actual(spark, catalog, list(VALUE_COLUMNS)).items():
        for column in VALUE_COLUMNS[name]:
            if column in actual.columns and TAG not in actual.columns[column].tags:
                spark.sql(f"ALTER TABLE {catalog}.{name} ALTER COLUMN `{column}` SET TAGS ('{TAG}' = 'other')")


def protect(spark, catalog, settings, owner):
    """Create the policies; settings: governance_settings()."""
    access, classification = settings["access_policies"], settings["classification"]
    if not access.get("enabled"):
        log("Access policies are off (governance.json): columns and rows are not restricted by the framework")
        return
    check_identity(spark, exempt_principals(access, owner))
    # Tags set by Data Classification are masked too, as soon as it may set them.
    class_tags = classification.get("auto_tag", []) if classification.get("enabled") else []
    for statement in policy_sql(catalog, access, owner, class_tags):
        spark.sql(statement)
        log(f"  {statement.splitlines()[0]}")
    tag_value_columns(spark, catalog)


# ---------- ways around the policies ----------

def _readers(api, kind, name):
    """{principal} that can read the object, inherited privileges included."""
    readers, query = set(), {}
    while True:
        page = api.do("GET", f"/api/2.1/unity-catalog/effective-permissions/{kind}/{name}", query=query)
        for assignment in page.get("privilege_assignments", []):
            if READS & {p.get("privilege") for p in assignment.get("privileges", [])}:
                readers.add(assignment["principal"])
        if not page.get("next_page_token"):
            return readers
        query = {"page_token": page["next_page_token"]}


def open_paths(spark, api, catalog, allowed):
    """[(kind, object, [principals])] that others than allowed can read although no policy protects it.

    Landing is read before anybody looked for personal data in it, and files have neither columns nor tags: the
    volumes of Landing and of the framework (exports). The permissions API is asked, not information_schema: with
    MANAGE only, information_schema shows the grants of the user itself and would report nothing.
    """
    allowed = {name.lower() for name in allowed}
    info = f"{catalog}.information_schema"
    objects = [("schema", r["schema_name"]) for r in spark.sql(
        f"SELECT schema_name FROM {info}.schemata WHERE startswith(schema_name, '{LANDING}')").collect()]
    objects += [("table", f"{r['table_schema']}.{r['table_name']}") for r in spark.sql(
        f"SELECT table_schema, table_name FROM {info}.tables WHERE startswith(table_schema, '{LANDING}')").collect()]
    objects += [("volume", f"{r['volume_schema']}.{r['volume_name']}") for r in spark.sql(
        f"SELECT volume_schema, volume_name FROM {info}.volumes "
        f"WHERE startswith(volume_schema, '{LANDING}') OR volume_schema = '{FUNCTIONS}'").collect()]
    found = []
    for kind, name in objects:
        others = sorted(p for p in _readers(api, kind, f"{catalog}.{name}") if p.lower() not in allowed)
        if others:
            found.append((kind, f"{catalog}.{name}", others))
    return found


def check_paths(spark, api, catalog, settings, owner):
    """Fail the deploy when somebody can read around the policies. Nothing is revoked: that is a decision of people."""
    access = settings["access_policies"]
    if not access.get("enabled"):
        return
    found = open_paths(spark, api, catalog, exempt_principals(access, owner))
    if found:
        raise ValueError("Data can be read around the policies. Revoke the privilege (it may come from the schema or the "
                         "catalog), or add the principal to access_policies.full_access:\n"
                         + "\n".join(f"  {kind} {name}: {', '.join(others)}" for kind, name, others in found))
    log("No way around the policies: Landing and the volumes are read only by principals with full access")
