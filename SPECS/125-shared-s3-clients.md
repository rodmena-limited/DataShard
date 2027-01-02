# #125: [0.13.0] Each table builds its own S3 client

- Ticket: issuedb #125
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When two tables use the same endpoint, region and explicit credentials in one process, datashard shall use one S3 client for both.
  - Why: 40 tables took 438 MB.
- [REQ-02] If the credentials come from the AWS default chain, then datashard shall create a separate client for each table.
  - Why: the chain can answer differently later, for example after a role change.
- [REQ-03] When the process id changes, datashard shall not use the client of the parent.
- [REQ-04] When the credentials in the environment change, a table that is opened afterwards shall use the new credentials.
- [REQ-05] When several threads open tables at the same time, datashard shall use one client per endpoint, region and credentials.
  - Why: two threads can each create a client; the second one is dropped.
- [REQ-06] While datashard creates a client, datashard shall hold no lock that another table needs.
  - Why: botocore logs while it creates a client, and a log handler or a signal handler that opened a table waited for ever.
- [REQ-07] While garbage collection deletes files, its time limit shall apply only to the bulk deletes of that collection.
  - Why: tables share a client, and a log handler can write to another table during the deletion.

## SYNTHESIS

Solution domain: resource pooling; concept: a process-wide registry keyed by pid, endpoint, region and credentials, with weak references.

## VERIFICATION

- [x] REQ-01: `tests/test_shared_s3_clients.py::test_tables_share_one_client`; `tests/test_shared_s3_clients.py::test_a_client_goes_away_with_its_last_table`; `tests/test_shared_s3_clients.py::test_a_guard_concerns_only_the_deletes_of_its_thread`
- [x] REQ-02: `tests/test_shared_s3_clients.py::test_credentials_of_the_default_chain_are_not_shared`
- [x] REQ-03: `tests/test_fork_safety.py::test_s3_clients_are_rebuilt_in_the_child`
- [x] REQ-04: `tests/test_shared_s3_clients.py::test_a_table_uses_the_credentials_that_the_environment_holds_when_it_is_opened`; `tests/test_shared_s3_clients.py::test_other_settings_get_another_client`
- [x] REQ-05: `tests/test_shared_s3_clients.py::test_threads_that_open_tables_together_use_one_client`
- [x] REQ-06: `tests/test_shared_s3_clients.py::test_a_log_handler_can_open_a_table_while_a_client_is_created`; `tests/test_shared_s3_clients.py::test_a_signal_handler_can_open_a_table_while_a_client_is_created`; `tests/test_shared_s3_clients.py::test_a_client_that_takes_long_does_not_stop_other_tables`
- [x] REQ-07: `tests/test_shared_s3_clients.py::test_a_guard_concerns_only_the_deletes_of_its_thread`
