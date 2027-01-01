# #101: [0.11.3] A null in a year, month, day or hour partition column makes the append fail

- Ticket: issuedb #101
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] When the source value is null, each temporal partition transform shall return null.
  - Why: Iceberg defines the transform of null as null; `identity`, `bucket` and `truncate` already do this.
- [REQ-02] When a record has a null in a temporal partition column, `Table.append_records` shall commit the record.
- [REQ-03] When a filter selects `is_null` on that column, `Table.scan` shall return the record.

## SYNTHESIS

Solution domain: Iceberg partition transforms; concept: null-preserving functions, applied at the single `transform_function` factory.

## VERIFICATION

- [x] REQ-01: `probe_v0113_null_partition_value.py`: 11 of 11 type and transform combinations (0.11.2: 0 of 11)
- [x] REQ-02: same probe, and `test_a_null_in_a_temporal_partition_column_is_stored` passed
- [x] REQ-03: same probe: `is_null` returned the row with the null and no other row
