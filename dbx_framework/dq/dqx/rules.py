"""DQX rules of a Bronze SCD2 table, built from its Landing and Bronze configs, per input of dbx_framework/dq/inputs.py.

Every Bronze table gets the framework rules; the optional checks of dq/<bronze schema>/<table>/dqx.json (read as
dq_checks) add DQX rules (metadata format, each with a unique name) on the Bronze rows. Per input:
  counts:  Bronze rows started and closed per day vs the same rows built from the source at the boundary; a
           difference in rows started and closed on the same day only warns (row_counts_same_day)
  diff:    with dq_diff_days: every row (business keys, start, end) of the days where row_counts differs vs the
           source, warn only: the failed rows name the rows on one side only or with another end
  bronze:  key parts, one row per business key and start, valid intervals and statuses, no overlapping rows of a
           key, every source column with its Bronze type; DELETED rows (removed in the source) are reported, warn
           only: Bronze keeps them as history on purpose
  sample:  the sampled Bronze rows vs the same rows built from the source, every column (compare_datasets)
  sample_same_day: the same for the sampled rows started and closed on the same day, warn only
  source:  version key unique and set (a composite one: some part set), version start set; inverted intervals
           (start after end) and zero-length versions (start = end) only warn: Bronze drops them
Kept free of DQX imports, so the rules are unit tested with plain PySpark.
"""
from dbx_framework.config.configs import version_key_columns
from dbx_framework.dq.runner import ERROR, WARN


def _rule(name, function, criticality=ERROR, filter=None, **arguments):
    rule = {"name": name, "criticality": criticality, "check": {"function": function, "arguments": arguments}}
    if filter:
        rule["filter"] = filter
    return rule


def source_rules(config):
    """Rules of the one row of source problem counts (stats_query)."""
    start, end = config["version_start"], config["version_end"]
    version_key = ", ".join(version_key_columns(config))
    return [
        _rule("source_null_version_key", "sql_expression", expression="null_version_keys = 0",
              msg=f"source rows without {version_key}"),
        _rule("source_null_version_start", "sql_expression", expression="null_version_starts = 0",
              msg=f"source rows without {start}"),
        # The loader keeps one row per version key, so a source duplicate would be lost silently.
        _rule("source_duplicate_versions", "sql_expression", expression="duplicate_versions = 0",
              msg=f"source repeats a {version_key}"),
        # Never valid (some sources write an end 1 ns before the start): Bronze drops them.
        _rule("source_inverted_interval", "sql_expression", WARN, expression="inverted_intervals = 0",
              msg=f"source rows with {start} after {end}"),
        # A row written and replaced at the same time: valid, its successor follows at once.
        # Counted so a sudden rise shows.
        _rule("source_zero_length_versions", "sql_expression", WARN, expression="zero_length_versions = 0",
              msg=f"source rows with {start} equal to {end}"),
    ]


def checks(config):
    """DQX rules (metadata format) per input name of inputs.dq_inputs()."""
    keys = [*config["business_keys"], "__START_AT"]
    live = "__STATUS <> 'DELETED'"
    plan = {
        # One row per axis, day and event type: a failed row names the day where Bronze and source differ.
        "counts": [
            _rule("row_counts", "sql_expression",
                  expression="source_rows - source_same_day_rows = target_rows - target_same_day_rows",
                  msg="Bronze and source differ in the number of rows started or closed on this day"),
            # A row that lived within one day never was the state at the end of a day: reported, never fails the job.
            _rule("row_counts_same_day", "sql_expression", WARN,
                  expression="source_same_day_rows = target_same_day_rows",
                  msg="Bronze and source differ in the number of rows started and closed within one day"),
        ],
        "bronze": [
            *[_rule(f"null_key_part_{c}", "is_not_null", column=c) for c in config.get("dq_null_key_part_columns", [])],
            # The MERGE key of the build: a NULL key part is a value, as in the MERGE (<=>).
            _rule("duplicate_rows", "is_unique", columns=keys, nulls_distinct=False),
            _rule("invalid_interval", "sql_expression", filter=live,
                  expression="__START_AT IS NOT NULL AND coalesce(__END_AT > __START_AT, __END_AT IS NULL)",
                  msg="__END_AT must be after __START_AT (NULL: open)"),
            _rule("invalid_status", "sql_expression",
                  expression=("coalesce(__STATUS = 'DELETED' OR "
                              "__STATUS = IF(__END_AT IS NULL, 'ACTIVE', 'INACTIVE'), false)"),
                  msg="__STATUS must be ACTIVE for an open row, INACTIVE for a closed one, or DELETED"),
            # Covers two open rows of one key too: the first one has no end but a next row.
            _rule("overlapping_rows", "sql_expression", filter=live,
                  expression="__NEXT_START_AT IS NULL OR coalesce(__END_AT <= __NEXT_START_AT, false)",
                  msg="the row overlaps the next row of its business key"),
            # Not strict: Bronze keeps columns dropped by the source, so only source columns missing in Bronze or
            # with another type fail.
            _rule("schema_drift", "has_valid_schema", ref_df_name="source_schema", strict=False,
                  exclude_columns=["__NEXT_START_AT"]),
            # Each run lists the rows Bronze holds as DELETED: a hard delete in the source is worth a look, but
            # Bronze keeping it is the intended result, so it never fails the job.
            _rule("deleted_versions", "sql_expression", WARN, expression="coalesce(__STATUS, '') <> 'DELETED'",
                  msg="version removed in the source (hard delete), kept in Bronze as DELETED"),
            *config.get("dq_checks", []),
        ],
        # Every column of every sampled row; the message of a failed row holds the column differences. __STATUS
        # is left out: the cut at the boundary reopens rows closed after it, their status says closed.
        "sample": [
            _rule("sample_rows", "compare_datasets", columns=keys, ref_columns=keys, ref_df_name="source_sample",
                  check_missing_records=True, exclude_columns=["__STATUS"]),
        ],
        "sample_same_day": [
            _rule("sample_rows_same_day", "compare_datasets", WARN, columns=keys, ref_columns=keys,
                  ref_df_name="source_sample_same_day", check_missing_records=True, exclude_columns=["__STATUS"]),
        ],
        "source": source_rules(config),
    }
    if config.get("dq_diff_days"):
        # The rows behind the days row_counts reports (business keys, start and end), so _dq_issues names them.
        # warn: row_counts or row_counts_same_day already reports these days, this rule only explains them.
        plan["diff"] = [
            _rule("row_diff", "compare_datasets", WARN, columns=keys, ref_columns=keys, ref_df_name="source_diff",
                  check_missing_records=True),
        ]
    return plan


def validate(config):
    """Fail fast on a dq_checks error: every rule needs a unique name."""
    names = [rule.get("name") for rules in checks(config).values() for rule in rules]
    if not all(names):
        raise ValueError("Every rule of dq_checks needs a name")
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise ValueError(f"Duplicate DQ rule names: {duplicates}")
