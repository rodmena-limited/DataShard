# #119: [0.12.0] The pyarrow limit blocks the fix for CVE-2026-111497

- Ticket: issuedb #119
- Status: in-progress

## EARS SPEC

- [REQ-01] Where the platform is not FreeBSD, the datashard distribution shall declare `pyarrow>=10.0.0` without an upper limit.
  - Why: pyarrow 0.14.0 to 26.0.0 contain a Brotli decoder that writes outside its buffer. The first fixed version is 26.0.1, and the limit `<25.0.0` excluded it. Requested by infra-manager-c13110 for nine products.
- [REQ-02] Where the platform is FreeBSD, the datashard distribution shall declare `pyarrow>=10.0.0,<25.0.0`.
  - Why: #53. The FreeBSD ports offer 24.0.0 as the newest version, and pip would build a newer one from source.
- [REQ-03] The datashard test suite shall pass on Python 3.13 with pyarrow 24.0.0, with pyarrow 26.0.1 and with the newest pyarrow.
  - Why: the newest version on 2027-01-01 is 27.0.0.
- [REQ-04] The datashard test suite shall pass on Python 3.10 with the newest pyarrow for that version.
  - Why: pyarrow 26 needs Python 3.11, so Python 3.10 stays at 25.0.1, which is affected by the flaw.

## SYNTHESIS

Solution domain: dependency declaration; concept: PEP 508 environment markers (`platform_system`), which limit the restriction of #53 to the platform that needs it.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
