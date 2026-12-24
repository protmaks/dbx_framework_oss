# Branch protection

[Documentation](../README.md) / Branch protection

A pull request to `main` can be merged only when the tests pass. The tests run in GitHub Actions
([`tests.yml`](../../.github/workflows/tests.yml), job `pytest`) on every pull request. The workflow alone only reports
the result: the merge is blocked by a ruleset in the repository settings, which is not stored in git.

## Requirements

- Administrator access to the repository.
- For a private repository: GitHub Pro, Team or Enterprise. On the Free plan the ruleset can be created, but it is not
  enforced.

## Create the ruleset

1. Open the repository on GitHub: **Settings > Rules > Rulesets > New ruleset > New branch ruleset**.
2. Set the name `protect-main` and **Enforcement status: Active**.
3. Leave **Bypass list** empty, so that the rules apply to administrators too.
4. In **Target branches**, add **Include default branch**.
5. Turn on **Require a pull request before merging** and set **Required approvals** to 0. Authors cannot approve their
   own pull request, so 1 needs a second person.
6. Turn on **Require status checks to pass** and add the check `pytest` with the source GitHub Actions. This is the name
   of the job, not of the workflow (`tests`). Add `standalone_reader` and `standalone_validator` the same way: they test
   the [examples](../../examples/README.md).
7. Keep **Restrict deletions** and **Block force pushes** on.
8. Press **Create**.

If `pytest` is not suggested in step 6, it has not run in the last week: type the name by hand, or open a pull request
first and return after the check has run.

## Check that it works

1. Break one test in a separate branch and open a pull request to `main`.
2. Wait until `pytest` fails. The merge button must be blocked.
3. Close the pull request without merging and delete the branch.

## What changes in daily work

- Direct pushes to `main` are rejected: every change goes through a pull request.
- A branch without `tests.yml` never reports `pytest`, and its pull request waits for the check forever. Update the
  branch from `main` once the workflow is there.
- After renaming the job `pytest` in `tests.yml`, change the required check in the ruleset too. Otherwise every pull
  request waits for the old name.
