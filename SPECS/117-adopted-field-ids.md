# #117: [0.12.0] Two first appends with different field ids give wrong query results

- Ticket: issuedb #117
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If another writer has given the table a schema with other field ids, then the transaction shall raise `ValueError` without committing.
  - Why: both writers declared the same columns with different ids. Filters then returned the wrong rows, and DuckDB swapped the columns.
- [REQ-02] If a transaction on a table without a schema appends rows with a second schema, then the transaction shall raise `ValueError`.
- [REQ-03] When two first appends use the same schema, both transactions shall commit.

## SYNTHESIS

Solution domain: schema identity in Iceberg; concept: compare field ids as well as names and types, because data files name their columns by field id.

## VERIFICATION

- [x] REQ-01: `tests/test_schema_adoption.py::test_two_first_appends_that_number_the_columns_differently`
- [x] REQ-02: `tests/test_schema_adoption.py::test_one_transaction_uses_one_schema`
- [x] REQ-03: `tests/test_schema_adoption.py::test_two_first_appends_with_the_same_schema_both_commit`
