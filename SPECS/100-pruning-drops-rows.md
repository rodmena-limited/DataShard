# #100: [0.11.3] Pruning drops rows when the filter value is not the column's kind

- Ticket: issuedb #100
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] When a filter is applied, `Table.scan` shall return the same rows with file pruning enabled and disabled.
- [REQ-02] When a filter is applied, `Table.scan_batches` shall return the same rows with file pruning enabled and disabled.
- [REQ-03] When the filter value is a timezone-aware datetime, the `year`, `month` and `day` transforms shall convert the value to UTC before the calculation.
  - Why: a value of 2026-01-02T01:00+05:30 belongs to the UTC day 2026-01-01; 0.11.2 pruned that day and returned 3 of 5 rows.
- [REQ-04] If the filter value is not of the column's kind, then the pruner shall keep the file.
  - Why: a `decimal` column filtered with the float 0.1 returned no rows, because 0.1 is greater than `Decimal("0.10")`.
- [REQ-05] When the filter value is a `Decimal` with another scale, the pruner shall rescale the value to the column scale before the `bucket` transform.
- [REQ-06] When no row of a file can match a filter value of the column's kind, the pruner shall skip the file.
  - Why: both directions; a pruner that keeps everything would satisfy REQ-01.

## SYNTHESIS

Solution domain: data skipping with conservative statistics; concept: one comparison gate (`prune_values.py`) used by both the bounds pruner and the partition pruner.

## VERIFICATION

- [x] REQ-01: `probe_v0113_pruning_never_changes_results.py`: 1320 comparisons, 0 wrong (0.11.2: 51 wrong). A wider one-off run of 3942 comparisons: 0 wrong (0.11.2: 68)
- [x] REQ-02: same two runs, which compare `scan_batches` as well as `scan`
- [x] REQ-03: `pytest tests/test_pruning_correctness.py::test_a_filter_in_any_time_zone_selects_the_same_instants`: 75 cases passed
- [x] REQ-04: `test_a_decimal_column_matches_a_float_or_another_scale`, `test_a_date_column_filtered_with_a_datetime`, `test_values_of_another_kind_are_refused` passed
- [x] REQ-05: `test_a_decimal_column_matches_a_float_or_another_scale[bucket[3]-...]` passed for the scales 1, 2 and 3
- [x] REQ-06: `test_files_that_cannot_match_are_still_skipped` passed; it counts the data files that are opened
