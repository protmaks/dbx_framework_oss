"""The framework, its documentation and its tests name nothing of the project that uses them: no schema, table, source,
server, account or recipient. Its tests do not import the ones of the company either (tests/company).

The names are read from catalog/, config/ and databricks.yml, so a new source is covered without a change here.
A name found by mistake, because it is an ordinary word, goes to ALLOWED.
"""
import ast
import json
from pathlib import Path
import re

import pytest
import yaml

from dbx_framework.core.layout import schema_dirs
from tests.conftest import ROOT


# Files and folders that belong to the framework, not to the project: they are exported with it.
SCANNED = (
    "dbx_framework", "docs/README.md", "docs/dbx_framework", "docs/github", "dq/README.md", "dq/_template.sql",
    ".github/copilot-instructions.md", ".github/workflows", "tests",
)
# The tests of the real tables and settings stay with the project: they may name it, and are not exported.
COMPANY_TESTS = "tests/company"
PLUGINS = {path.parent.name for path in (ROOT / "dbx_framework" / "plugins").glob("*/*/plugin.json")}
# Not names of the project: the package itself, its plugins with the keys of their APIs (<plugin>-apikey) and ordinary
# words that are also a value of a filter.
ALLOWED = {"dbx_framework", "confirmed", *PLUGINS, *(f"{name}-apikey" for name in PLUGINS)}
# The words of the fictional examples of the framework, the second line is tests/fixtures/demo: a name made of these
# words only may be used anywhere.
EXAMPLE = {"demo", "shop", "orders", "order", "sales", "daily", "partner",
           "linkedin", "marketing", "post", "analytics", "dev", "uat", "prd",
           "lnd", "bronze", "silver", "gold", "hist", "email", "sftp"}
# Keys of the settings whose values name something of the project; in GROUPS every value does.
KEYS = {
    "smtp_server", "host", "username", "remote_dir", "destination", "sender", "to", "cc",
    "secret_scope", "secret_key", "username_secret", "password_secret", "host_key_secret",
    "connection", "database", "sf_url", "sf_account", "sf_warehouse",
    "product", "display_name", "source_table",
}
GROUPS = {"key_vault", "attributes", "filter"}
# Whatever the project is: these never belong in the framework.
PATTERNS = {
    "email address": r"[\w.+-]+@(?!example\.com\b)[\w-]+(?:\.[\w-]+)+",
    "GUID": r"\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b",
    "cloud address": r"[\w-]+\.(?:azuredatabricks\.net|cloud\.databricks\.com|snowflakecomputing\.com|azurecr\.io"
                     r"|vault\.azure\.net|database\.windows\.net|(?:blob|dfs)\.core\.windows\.net)",
}


def values(node, key=""):
    """(key, text) of every text in the settings; inside GROUPS the key is the name of the group."""
    if isinstance(node, dict):
        for name, value in node.items():
            yield from values(value, key if key in GROUPS else name)
    elif isinstance(node, list):
        for value in node:
            yield from values(value, key)
    elif isinstance(node, str):
        yield key, node


def organisation(host):
    """'mail.acme.co.uk' -> 'acme'; None for a name without a domain."""
    labels = host.lower().split(".")[:-1]
    if len(labels) > 1 and labels[-1] in {"co", "com", "org", "net", "ac", "gov"}:
        labels.pop()
    return labels[-1] if labels else None


def of_the_project(name):
    """Not an ordinary word, a name of the example or too short to search for."""
    words = set(re.findall(r"[a-z0-9]+", (name or "").lower()))
    return len(name or "") > 2 and name.lower() not in ALLOWED and not words <= EXAMPLE and "example" not in words


def project_names(root):
    """(names, organisations) of the project. An organisation is searched inside longer words too: ACMEFTP."""
    names, organisations = set(), set()
    for schema in schema_dirs(root):
        names.add(schema.name)
        names.update(re.split(r"_+", schema.name)[1:])  # lnd_acme -> acme, the source
        # A table of one word (party) is an ordinary word too; its schema is searched anyway.
        names.update(folder.name for folder in schema.iterdir()
                     if "_" in folder.name and any(folder.glob(f"{folder.name}.*")))
    for path in [*(root / "config").rglob("*.json"), *(root / "catalog").rglob("*.json")]:
        for key, text in values(json.loads(path.read_text(encoding="utf-8"))):
            if key not in KEYS | GROUPS:
                continue
            names.add(text)
            if key == "source_table":
                names.update(text.split("."))
            elif key == "sf_account":
                organisations.update(text.lower().split("-"))
            elif key in {"smtp_server", "host"}:
                organisations.add(organisation(text))
            organisations.update(organisation(host) for host in re.findall(r"@([\w.-]+)", text))
    targets = yaml.safe_load((root / "databricks.yml").read_text(encoding="utf-8"))["targets"].values()
    names.update(target.get("variables", {}).get("catalog", "") for target in targets)
    return {n for n in names if of_the_project(n)}, {n for n in organisations if of_the_project(n)}


def scanned_files(root, places=SCANNED):
    """The files of the places, each a file or a folder, in the order of their paths; without the company tests."""
    files = set()
    for place in places:
        path = root / place
        files.update([path] if path.is_file() else (p for p in path.rglob("*") if p.is_file()))
    return sorted(p for p in files if "__pycache__" not in p.parts and root / COMPANY_TESTS not in p.parents)


def name_searches(names, organisations):
    """{what: pattern} of the names and of PATTERNS. An organisation is found inside a longer word too."""
    searches = {what: re.compile(pattern, re.IGNORECASE) for what, pattern in PATTERNS.items()}
    if organisations:
        searches["organisation"] = re.compile("|".join(map(re.escape, sorted(organisations))), re.IGNORECASE)
    if names:
        # The longest name first, so gold_acme.invoice_line is reported as a whole.
        found = "|".join(re.escape(name) for name in sorted(names, key=lambda n: (-len(n), n)))
        searches["name of the project"] = re.compile(rf"(?<![A-Za-z0-9])(?:{found})(?![A-Za-z0-9])", re.IGNORECASE)
    return searches


def hardcode(root, places=SCANNED):
    """'file:line: what' for every name of the project in the files of the places and in the names of these files."""
    searches = name_searches(*project_names(root))
    problems = []
    for path in scanned_files(root, places):
        relative = path.relative_to(root).as_posix()
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        for number, line in enumerate([relative, *lines]):  # line 0 is the name of the file
            problems += [f"{relative}:{number}: {what} {match.group()!r}"
                         for what, search in searches.items() for match in search.finditer(line)]
    return problems


def test_every_place_to_scan_exists():
    """A renamed file would otherwise drop out of the check without a word."""
    assert [place for place in SCANNED if not (ROOT / place).exists()] == []


def test_the_framework_names_nothing_of_the_project():
    problems = hardcode(ROOT)
    assert not problems, "Move it to config/ or use the fictional example (demo, sales):\n" + "\n".join(problems)


@pytest.fixture
def project(tmp_path):
    """A project of a fictional company; returns what is found when a file of the framework holds the text."""
    def write(path, text):
        path = tmp_path / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text if isinstance(text, str) else json.dumps(text), encoding="utf-8")

    write("databricks.yml", "targets:\n  dev:\n    variables: {catalog: acmedev}\n  prd:\n    mode: production\n")
    write("catalog/01_landing/lnd_ledger/lnd_ledger.sql", "")
    write("catalog/01_landing/lnd_ledger/invoice_line/invoice_line.json", {
        "source_table": "BOOKS.INVOICE_LINE_V", "chunk_days": 5})
    write("catalog/03_silver/silver_ledger/silver_ledger.sql", "")
    write("catalog/03_silver/silver_ledger/party/party.sql", "")
    write("catalog/03_silver/silver_ledger/cost_center/cost_center.py", "")
    write("catalog/04_gold/gold_sales/gold_sales.sql", "")  # the example of the framework
    write("catalog/04_gold/gold_sales/daily_sales/daily_sales.sql", "")
    write("catalog/04_gold/gold_sales/distributions/a.json", {
        "product": "Sales", "attributes": {"desk": "Mainland"}, "filter": {"admin": "NORDBANK"},
        "sender": '"Books" <books@' 'acme.co.uk>', "to": ["partner@example.com"], "reporting_date": "run_day"})
    write("config/dev/connectors/warehouse.json", {
        "type": "snowflake_spark", "sf_account": "initech-eu1", "key_vault": {"user": "ledger-login"},
        "secret_scope": "dbx_framework", "secret_key": "snowflake-apikey"})
    write("config/dev/distributions/a.json", {"host": "ftp.globex.com", "username": "svc_books", "port": 22})

    def found(text, path="dbx_framework/module.py"):
        write(path, text)
        return hardcode(tmp_path)
    return found


@pytest.mark.parametrize("text", [
    "table = 'lnd_ledger.x'", "SILVER_LEDGER", "# e.g. ledger", "invoice_line", "cost_center", "books.invoice_line_v",
    "acmedev", "Mainland", "nordbank", "initech", "ledger-login", "ftp.globex.com", "svc_books", "books",
    "user = 'AcmeFtp'", "https://portal.globex.com",
    # In two parts here and in the project above: this file is scanned too.
    "someone@" "elsewhere.org", "22222222-aaaa-bbbb-" "cccc-333333333333", "adb-1.azure" "databricks.net",
])
def test_a_name_of_the_project_is_found(project, text):
    [problem, *_] = project(f"first line\n{text}\n")
    assert problem.startswith("dbx_framework/module.py:2: ")


@pytest.mark.parametrize("text", [
    "party", "gold_sales.daily_sales", "product Sales", "partner@example.com", "dbx_framework.config", "run_day",
    "bookstore", "snowflake_spark", "port 22", "snowflake-apikey",
])
def test_ordinary_words_and_the_example_are_allowed(project, text):
    assert project(text) == []


def test_the_name_of_a_file_is_checked_too(project):
    assert project("", path="dbx_framework/loads/ledger.py") == [
        "dbx_framework/loads/ledger.py:0: name of the project 'ledger'"]


@pytest.mark.parametrize("path", [
    "docs/README.md", "docs/dbx_framework/guide.md", ".github/copilot-instructions.md",
    "tests/conftest.py", "tests/unit/test_loads.py", "tests/fixtures/demo/config/base/plugins.json",
])
def test_a_name_in_a_general_document_or_test_is_found(project, path):
    assert project("See `silver_ledger`.", path=path) == [f"{path}:1: name of the project 'silver_ledger'"]


@pytest.mark.parametrize("path", [
    "docs/company/README.md", "README.md", ".github/instructions/company.instructions.md",
    "tests/company/test_ledger.py",
])
def test_the_documents_and_tests_of_the_company_may_name_it(project, path):
    assert project("See `silver_ledger`.", path=path) == []


# ---------- the tests of the framework run without the ones of the company ----------

def company_imports(root):
    """'file:line: module' for every import of a company test in the other tests: exported, it would find nothing."""
    # pytest puts the folder of every test on the path, so the name of the file alone is importable here too.
    names = {path.stem for path in (root / COMPANY_TESTS).glob("*.py")}
    package = COMPANY_TESTS.split("/")
    problems = []
    for path in scanned_files(root, ["tests"]):
        if path.suffix != ".py":
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [f"{node.module}.{alias.name}" for alias in node.names]  # from tests import company
            else:
                continue
            problems += [f"{path.relative_to(root).as_posix()}:{node.lineno}: {module}" for module in modules
                         if module.split(".")[:2] == package or module.split(".")[0] in names]
    return problems


def test_the_tests_of_the_framework_import_nothing_from_the_company_tests():
    problems = company_imports(ROOT)
    assert not problems, "Move what both need to tests/conftest.py or tests/unit:\n" + "\n".join(problems)


@pytest.mark.parametrize("path", ["tests/unit/test_loads.py", "tests/conftest.py"])
@pytest.mark.parametrize("line, found", [
    ("from tests.company.test_ledger import KEYS", True), ("import tests.company.test_ledger as ledger", True),
    ("from tests import company", True), ("from test_ledger import KEYS", True), ("import json, test_ledger", True),
    ("from tests.unit.test_loads import KEYS", False), ("from tests.conftest import ROOT", False),
    ("text = 'from tests.company import x'", False),
])
def test_an_import_from_the_company_tests_is_found(tmp_path, path, line, found):
    # Inside a function, where an import is easy to miss; a company test may import another one.
    for name, text in {path: f"def read():\n    {line}\n",
                       "tests/company/test_ledger.py": "from tests.company import other\n"}.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    assert [problem.split(": ")[0] for problem in company_imports(tmp_path)] == ([f"{path}:2"] if found else [])
