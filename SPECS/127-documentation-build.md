# #127: The documentation site does not build

- Ticket: issuedb #127
- Status: in-progress

## EARS SPEC

- [REQ-01] When a commit reaches `main`, the Read the Docs build shall install `datashard` with a Python version that `requires-python` allows.
  - Why: the build used Python 3.9 and has failed since 0.7.0, which needs 3.10. The site showed the pages of an older release.
- [REQ-02] If the HTML documentation cannot be built, then the CI pipeline shall fail.
- [REQ-03] When the CI pipeline builds the documentation, the CI pipeline shall check that the built pages name the version in `pyproject.toml`.
- [REQ-04] The source package on PyPI shall contain `CHANGELOG.md`.
  - Why: the infra team looked for it there on 2027-01-02.
- [REQ-05] The PyPI page shall link to `CHANGELOG.md`.

## SYNTHESIS

Solution domain: build configuration; concept: the same build command in CI and on Read the Docs, so that a fault shows before the merge.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
