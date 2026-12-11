# Contributing

The project grows one cycle at a time, in the order of the [roadmap](README.md#roadmap). Every
change meets this bar before it is merged.

## Code

- Python 3.12 or later, standard library first. A new runtime dependency is justified in
  `docs/adr/`.
- Type hints throughout. `mypy` runs in strict mode and passes.
- Small functions, docstrings where the reason is not obvious.
- Behaviour a user can see is documented in README.md in the same change that adds it.
- Each guarantee in the README's guarantee table names the mechanism that enforces it and comes
  with a test that exercises it.

## Tests

- `pytest -q` passes. Tests never touch the public network: receivers are local test servers.
- Database tests run against a real PostgreSQL, never a mock. Set `HOOKGATE_TEST_DATABASE_URL`
  to a database whose name ends in `_test` (`docker compose up -d --wait` starts one). Without
  it the database tests are skipped locally; CI always runs them.
- Concurrency and failure claims are tested with real concurrency: several workers or
  connections racing, processes that are actually killed.
- New behaviour comes with tests for its edge cases and at least one end-to-end path.
- `ruff check .`, `ruff format --check .` and `mypy` pass.
- A cycle is done when it has also been run the way a user would run it, not only through tests.

## Numbers

- Every number in the docs comes from a command in this repository that was actually run. The
  text states the date, the command, the data and the machine.
- Benchmark and fault-injection results state the version of every system under test, the
  hardware, the seeds and the fault schedule, and link the raw data. A comparison runs every
  system on the same workload, faults and machine.
- Nothing is estimated or invented. What was not measured is listed as a limit.
- A bug found in another project is reported to that project with a reproduction, and the
  results link the report.

## Data and safety

- Test and demo payloads are synthetic. No personal data, secrets or credentials in the code,
  the tests or the history; the signing secrets in the tests are fixtures.

## Changes

- One cycle per change. Add an entry under "Unreleased" in CHANGELOG.md and tick the cycle in
  the README's roadmap.
- Conventional commit messages: `feat: ...`, `fix: ...`, `test: ...`, `docs: ...`, `ci: ...`,
  `chore: ...`.
- Record a significant design decision in `docs/adr/NNNN-<decision>.md`: its context, the
  decision, the alternatives that were considered and the consequences.
