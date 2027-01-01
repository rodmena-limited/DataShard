# #113: [0.12.0] One lost or failed S3 answer blocks the lock or poisons the process

- Ticket: issuedb #113
- Status: in-progress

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

## SYNTHESIS

Solution domain: lease-based distributed locks; concept: unique owner id per acquire, monotonic counter in the lock body, server time for ages, and retries bounded by the deadline.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
- [ ] REQ-08: not verified yet
