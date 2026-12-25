# Documentation

[Project home](../README.md)

## Guides

- [Architecture](dbx_framework/architecture.md): how the framework works and why, start here.
- [Onboarding a source table](dbx_framework/onboarding/README.md): from an empty row in the workbook to a working job.
- [Shared functions](dbx_framework/README.md): importing and using reusable Python modules.
  - [Excel and CSV](dbx_framework/excel.md): export Spark tables and read Excel files.
  - [Email](dbx_framework/email.md): build HTML messages and send attachments.
  - [Complete report example](dbx_framework/email_excel.md): export tables and email the workbook.
- [Personal data and access](dbx_framework/governance.md): classification by the data owner, tags, masks and row filters.
- [Data quality](../dq/README.md): configure checks for Bronze, Silver and Gold tables.
- [Parts of the framework in another project](../examples/README.md): use the reader or the SQL checks on their own.
- [Branch protection](github/branch_protection.md): block merges to `main` when the tests fail.

## Reference material

- [DQ implementation](../dbx_framework/dq/README.md): shared DQ runners and engines.

Place new user guides in `docs/` under the relevant subject and link them from
this index or a subject index. Keep technical documentation that belongs to a
specific component alongside that component, and link to it from here.
