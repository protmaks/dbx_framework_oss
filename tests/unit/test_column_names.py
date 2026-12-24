"""Names are lower case except SCD2 columns, such as __STATUS."""
import re

from tests.conftest import ROOT


# An alias with both cases (order_Reference); upper case words are SQL keywords or the SCD2 columns.
MIXED_CASE_ALIAS = re.compile(r"\bAS\s+(\w*[a-z]\w*[A-Z]\w*|\w*[A-Z]\w*[a-z]\w*)\b")


def test_column_aliases_of_catalog_are_lower_case():
    found = [
        f"{path.relative_to(ROOT)}:{number}: {match}"
        for path in sorted((ROOT / "catalog").rglob("*"))
        if path.suffix in (".py", ".sql")
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        for match in MIXED_CASE_ALIAS.findall(line)
    ]
    assert not found, found
