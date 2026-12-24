"""The documentation holds together: every relative link works, and the general documents do not need the company ones.

The company documents are left out when the framework is exported, so a general document that refers to them would be
broken there. The names inside the general documents are checked by test_no_hardcode.py.
"""
from collections import Counter
from pathlib import Path
import re
from urllib.parse import unquote

import pytest

from tests.conftest import ROOT
from tests.unit.test_no_hardcode import scanned_files


DOCUMENTS = ("*.md", ".github/**/*.md", "dbx_framework/**/*.md", "docs/**/*.md", "dq/**/*.md")
COMPANY = ("docs/company", ".github/instructions/company.instructions.md", "tests/company")
_FENCED = re.compile(r"^```.*?^```", re.MULTILINE | re.DOTALL)
_LINK = re.compile(r"\]\(\s*([^)\s]+)[^)]*\)")
_HEADING = re.compile(r"^#{1,6} +(.+?)\s*$", re.MULTILINE)
_EXTERNAL = re.compile(r"[a-z][a-z0-9+.-]*:", re.IGNORECASE)


def documents(root):
    return sorted({path for pattern in DOCUMENTS for path in root.glob(pattern)})


def general_documents(root):
    return [path for path in scanned_files(root) if path.suffix == ".md"]


def prose(path):
    """The text without the code blocks; their lines stay empty, so the line numbers are right."""
    return _FENCED.sub(lambda block: "\n" * block.group().count("\n"), path.read_text(encoding="utf-8"))


def anchors(path):
    """The anchors GitHub gives the headings: '## Bronze: `dqx.json`' -> 'bronze-dqxjson', a repeated one gets '-1'."""
    found, seen = set(), Counter()
    for heading in _HEADING.findall(prose(path)):
        text = re.sub(r"\]\([^)]*\)", "", heading).lower()  # the text of a link, not its address
        anchor = re.sub(r"[^\w\- ]", "", text).replace(" ", "-")
        found.add(f"{anchor}-{seen[anchor]}" if seen[anchor] else anchor)
        seen[anchor] += 1
    return found


def links(path):
    """(line number, link, file it leads to, anchor) of every relative link of a document."""
    for number, line in enumerate(prose(path).splitlines(), start=1):
        for link in _LINK.findall(line):
            if not _EXTERNAL.match(link):
                target, _, anchor = link.partition("#")
                yield number, link, (path.parent / unquote(target)).resolve() if target else path, anchor


def broken_links(root):
    """'file:line: link' for every relative link to a missing file or heading."""
    return [f"{path.relative_to(root).as_posix()}:{number}: {link}"
            for path in documents(root) for number, link, target, anchor in links(path)
            if not target.exists() or anchor and target.suffix == ".md" and anchor not in anchors(target)]


def company_references(root):
    """'file:line' for every line of a general document that names a company document or links to it."""
    company = [(root / place).resolve() for place in COMPANY]
    found = set()
    for path in general_documents(root):
        lines = path.read_text(encoding="utf-8").splitlines()
        numbers = {n for n, line in enumerate(lines, start=1) if any(place in line for place in COMPANY)}
        numbers |= {n for n, _, target, _ in links(path)
                    if any(target == place or place in target.parents for place in company)}
        found |= {f"{path.relative_to(root).as_posix()}:{n}" for n in numbers}
    return sorted(found)


def test_every_relative_link_works():
    problems = broken_links(ROOT)
    assert not problems, "Links to a missing file or heading:\n" + "\n".join(problems)


def test_general_documents_do_not_refer_to_the_company():
    problems = company_references(ROOT)
    assert not problems, "Exported without the company documents, so the reference would be broken:\n" + "\n".join(
        problems)


@pytest.fixture
def project(tmp_path):
    """Writes the documents of a small project: {path: text}; returns its folder."""
    def write(files):
        for name, text in files.items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        return tmp_path.resolve()
    return write


GUIDE = "# Guide\n\n## Set up: `a.json`\n\n## Example\n\n## Example\n\n```sh\n# not a heading\n```\n"


@pytest.mark.parametrize("link", [
    "guide.md", "guide.md#set-up-ajson", "guide.md#example-1", "#here", "../dbx_framework/", "../docs/my%20file.md",
    "https://example.com/missing.md", "mailto:someone@example.com", 'guide.md "A title"',
])
def test_a_working_link_is_accepted(project, link):
    root = project({"docs/README.md": f"# Here\n\n[text]({link})\n", "docs/guide.md": GUIDE, "docs/my file.md": "",
                    "dbx_framework/module.py": ""})
    assert broken_links(root) == []


@pytest.mark.parametrize("link", [
    "missing.md", "guide.md#missing", "guide.md#not-a-heading", "#missing", "../missing/", "/docs/guide.md",
    'missing.md "A title"',
])
def test_a_broken_link_is_found(project, link):
    root = project({"docs/README.md": f"# Here\n\n[good](guide.md), [`bad`]({link})\n", "docs/guide.md": GUIDE})
    [problem] = broken_links(root)
    assert problem.startswith("docs/README.md:3: ")


def test_a_link_inside_a_code_block_is_not_checked_and_the_lines_after_it_keep_their_numbers(project):
    root = project({"README.md": "```\n[a](missing.md)\n```\n[b](missing.md)\n"})
    assert broken_links(root) == ["README.md:4: missing.md"]


@pytest.mark.parametrize("text", [
    "[tables](company/README.md)", "[tables](./company/)", "See `docs/company/README.md`.",
    "```\ncat docs/company/README.md\n```", "See `.github/instructions/company.instructions.md`.",
    "`tests/company/test_a.py` checks it.",
])
def test_a_reference_to_the_company_is_found(project, text):
    root = project({"docs/README.md": text, "docs/company/README.md": ""})
    [problem] = company_references(root)
    assert problem.startswith("docs/README.md:")


def test_the_company_and_the_front_page_may_refer_to_the_company(project):
    root = project({"docs/company/README.md": "[pii](pii/)", "docs/company/pii/a.md": "",
                    "README.md": "[company](docs/company/README.md)", "docs/README.md": "A company has tables."})
    assert company_references(root) == []
