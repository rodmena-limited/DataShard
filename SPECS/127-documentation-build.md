# #127: The documentation site does not build

- Ticket: issuedb #127
- Status: closed 2027-01-02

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

- [x] REQ-01: Read the Docs build 37142620 of `e809a98` on `main` ended with success on Python 3.13; all earlier builds since 0.7.0 had failed. The pages `index`, `operating` and `s3_storage` of `latest` and `stable`, fetched on 2027-01-02, name 0.13.0
- [x] REQ-02: CI pipeline 13550 (`0dc717e`) ran the steps of the job with a planted fault. With Python 3.9 in `.readthedocs.yaml` nothing was installed and the job failed; without a fault the job passed
- [x] REQ-03: CI pipeline 13550: with a wrong release in `docs/conf.py` the job ended with "index does not name 0.13.0", and without `docs/operating.rst` with "operating does not name 0.13.0". The job "Documentation" passed on `cbc0253` and `e809a98`
- [x] REQ-04: `datashard-0.13.0.tar.gz`, downloaded from PyPI (sha256 `2aa8cba6...`), lists `datashard-0.13.0/CHANGELOG.md`
- [x] REQ-05: the PyPI JSON of 0.13.0 has the project URL `Changelog`, and the linked page answers 200
