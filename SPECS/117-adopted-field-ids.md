# #117: [0.12.0] Two first appends with different field ids give wrong query results

- Ticket: issuedb #117
- Status: in-progress

## EARS SPEC

- [REQ-01] If another writer has given the table a schema with other field ids, then the transaction shall raise `ValueError` without committing.
  - Why: both writers declared the same columns with different ids. Filters then returned the wrong rows, and DuckDB swapped the columns.
- [REQ-02] If a transaction on a table without a schema appends rows with a second schema, then the transaction shall raise `ValueError`.
- [REQ-03] When two first appends use the same schema, both transactions shall commit.

## SYNTHESIS

Solution domain: schema identity in Iceberg; concept: compare field ids as well as names and types, because data files name their columns by field id.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
