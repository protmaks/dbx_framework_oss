"""python -m dbx_framework.onboarding <workbook.xlsx> [--check]: see generator.py."""
import argparse
from pathlib import Path
import sys

from dbx_framework.onboarding.generator import generate
from dbx_framework.onboarding.workbook import WorkbookError


def main(argv=None):
    """The exit code: 1 for a wrong workbook, and with --check for a project that differs from it."""
    parser = argparse.ArgumentParser(prog="python -m dbx_framework.onboarding",
                                     description="Create the configs and jobs of the tables of an onboarding workbook.")
    parser.add_argument("workbook", type=Path)
    parser.add_argument("--check", action="store_true", help="show what would change and write nothing")
    args = parser.parse_args(argv)
    if not args.workbook.is_file():
        parser.error(f"{args.workbook} does not exist")
    try:
        differing = generate(args.workbook, check=args.check)
    except WorkbookError as error:
        print(error, file=sys.stderr)
        return 1
    return int(args.check and bool(differing))


if __name__ == "__main__":
    sys.exit(main())
