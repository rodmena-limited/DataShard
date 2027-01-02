# #113: [0.12.0] One lost or failed S3 answer blocks the lock or poisons the process

- Ticket: issuedb #113
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If the lock PUT is refused and the lock object holds this acquire's id, then the lock provider shall report the lock as acquired.
  - Why: a lost answer cost a full 60 s lease.
- [REQ-02] If a renewal is refused and the lock object holds this holder's id, then the lock provider shall continue to hold the lock.
- [REQ-03] If a lock request fails with a transient error, then the lock provider shall repeat it until the acquire deadline.
- [REQ-04] If a lock request fails with a permanent error, then the lock provider shall raise the error at once.
- [REQ-05] If a conditional-write probe ends in a transient error, then the probe shall not cache an answer.
  - Why: three 503 answers marked the endpoint as unsupported for the life of the process.
- [REQ-06] When a waiter judges the age of a lock, the lock provider shall use the `Date` header of the S3 answer.
  - Why: a host with a fast clock took over a live lock.
- [REQ-07] When a holder renews its lock, the lock provider shall write a body that differs from the previous one.
  - Why: the ETag did not change, so a takeover that was based on the old state succeeded.
- [REQ-08] If the holder is gone for longer than the lease, then a waiter shall take over the lock.
- [REQ-09] If a provider could not release its lock, then that provider shall take over the lock at its next acquire without waiting.
- [REQ-10] If S3 does not say when a lock was written, then the lock provider shall not take over the lock.
- [REQ-11] If the polling lock provider finds its own id in the lock object, then the provider shall report the lock as acquired.
  - Why: a failed read-back made the provider wait for its own lease.
- [REQ-12] The `s3` extra shall require boto3 1.35.69 or later.
  - Why: boto3 1.35.69 is the first version that knows the `IfMatch` parameter of `put_object`.

## SYNTHESIS

Solution domain: lease-based distributed locks; concept: unique owner id per acquire, monotonic counter in the lock body, server time for ages, and retries bounded by the deadline.

## VERIFICATION

- [x] REQ-01: `tests/test_s3_lock_faults.py::test_a_fault_while_the_lock_is_taken_costs_no_lease`; `probe_v0120_s3_lock_faults.py` lock-lost-answer: 0.4 s (0.11.3: 60.6 s)
- [x] REQ-02: `tests/test_s3_lock_faults.py::test_a_renewal_whose_answer_is_lost_keeps_the_lock`
- [x] REQ-03: `tests/test_s3_lock_faults.py::test_a_fault_while_the_lock_is_taken_costs_no_lease`; `tests/test_s3_lock_faults.py::test_an_acquire_gives_up_at_its_deadline_when_s3_does_not_answer`
- [x] REQ-04: `tests/test_s3_lock_faults.py::test_a_permanent_error_while_the_lock_is_taken_is_raised_at_once`
- [x] REQ-05: `tests/test_s3_faults.py::test_a_probe_that_meets_an_outage_raises_and_is_asked_again` with the outage at each of the three PUTs
- [x] REQ-06: `tests/test_s3_lock_faults.py::test_a_fast_clock_does_not_take_over_a_live_lock`; probe a-fast-clock: server clock one hour behind, lock kept (0.11.3: taken)
- [x] REQ-07: `tests/test_s3_lock_faults.py::test_each_renewal_changes_the_lock_object`; on OVH Object Storage (CI run 13530) a renewal changed the ETag, with the encryption of the bucket switched on
- [x] REQ-08: `tests/test_s3_lock_faults.py::test_an_abandoned_lock_is_taken_over_after_the_lease`; on OVH Object Storage (CI run 13530) 4 of 4 waiting writers got the lock of a dead process, at most one at a time, the first after 4.1 s with a lease of 3 s
- [x] REQ-09: `tests/test_s3_lock_faults.py::test_a_lock_that_could_not_be_released_costs_no_lease`
- [x] REQ-10: `tests/test_s3_lock_faults.py::test_a_lock_of_unknown_age_is_not_taken_over`
- [x] REQ-11: `tests/test_s3_lock_faults.py::test_a_polling_lock_that_cannot_be_read_back_costs_no_lease` with 1, 2 and 4 failed reads; `tests/test_s3_lock_faults.py::test_a_lagging_hint_does_not_block_a_polling_lock`
- [x] REQ-12: `pyproject.toml` names it; the parameter lists of botocore 1.35.2, 1.35.68 and 1.35.69 were compared
