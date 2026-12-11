---
type: Playbook
title: Development
description: Environment setup, Task targets, test tiers, documentation and release.
tags: [development, testing, documentation, release]
sources:
  - resource: ../../pyproject.toml
  - resource: ../../Taskfile.yml
  - resource: ../../tox.ini
  - resource: ../../.coveragerc
  - resource: ../../.github/Dockerfile
  - resource: ../../.github/workflows/main.yml
  - resource: ../../.github/workflows/release.yml
  - resource: ../../.readthedocs.yaml
  - resource: ../../docs/conf.py
  - resource: ../../tests/conftest.py
---

# Development

## Prepare the environment

`task install` (needs [Task](https://taskfile.dev) and Python 3.10-3.13) creates
`.venv` and installs the package editable with the `tests`, `build` and `dev` extras
(`dev` is `ruff` and `pyrefly`, pinned so that a new release cannot turn CI red; bump
them on purpose and fix what they report in the same change). Pass another interpreter with `task install PYTHON=python3.12`.
`task install:draw` adds `pygraphviz` (needs the system Graphviz libraries) and
`task install:docs` adds the Sphinx toolchain.

## Tests

The pytest options live in `[tool.pytest.ini_options]` of `pyproject.toml`: they require
`pytest-cov` and write an HTML coverage report to `htmlcov/` (so `task test` is also the
coverage command).

| Task | What it runs |
| --- | --- |
| `task test -- <args>` | pytest with the default options, e.g. `task test -- tests/pipelime/stages -q`. |
| `task test:tier0` | pydantic-dense modules and contract tests, ~25 s. Run after every change. |
| `task test:tier1` | tier 0 plus CLI and a slice of commands; several minutes. |
| `task test:warnfree` | tier 0 with pydantic deprecation warnings as errors, a final check. |
| `task test:full` | whole suite in parallel with xdist (`-n auto --dist loadgroup`). |
| `task docker:test` | builds `.github/Dockerfile` for one Python version and runs the suite as CI does. |

The tier tasks run pytest with `-o addopts=""` (no coverage) on explicit path lists kept
in [`Taskfile.yml`](../../Taskfile.yml); edit them there. Fixtures and the
sample datasets are in `tests/conftest.py` and `tests/sample_data/`. The autouse
fixture redirects `~/.pipelime` per pytest process; ZeroMQ tests carry
`xdist_group("zmq")` so they share a worker. Do not run several full suites
concurrently: pytest temporary directories can fill the disk.

Some tests need optional pieces (`pygraphviz`, `torch`, a `minio` binary) and skip
without them; report skips rather than hiding them.

## Lint and type check

`task lint` runs `ruff check pipelime tests` and `task lint:fix` applies its safe
fixes. `task typecheck` runs `pyrefly check` on `pipelime/`. Both are clean and run
in CI (`.github/workflows/`), and both are configured in `pyproject.toml`:

- ruff selects `F` (pyflakes) and the bug-oriented pycodestyle groups `E4`, `E7`, `E9`;
  style-only rules, including line length, are off. It
  ignores `F401` in `__init__.py` re-exports and `E402` in the contract test, and
  uses line length 88 so a future `ruff format` stays black-compatible.
- pyrefly uses the `basic` preset and ignores the optional `torch` import. Existing
  `# type: ignore` comments are honored; private pydantic attributes need a type
  annotation (use `t.Any` when the value is created lazily).

flake8, pylama and black are no longer used. Do not mass-reformat while changing
behavior.

## Documentation

User documentation is a Sphinx/MyST site under `docs/` (theme `sphinx-immaterial`,
published by Read the Docs). `task docs:build` regenerates the API stubs with
`sphinx.ext.apidoc` and builds `docs/_build/html`; `task docs:serve` serves it.
The Taskfile avoids POSIX-only commands (it resolves the venv `bin`/`Scripts` folder and
uses Python for file removal), so the same tasks are meant to work on Windows; this was
only exercised on Linux.

The toolchain is pinned in the `docs` extra of `pyproject.toml` (Sphinx 9, `sphinx-immaterial`
0.13, `myst-parser` 5, `sphinxcontrib-mermaid` 2) and needs Python 3.12 or newer, so
`task install:docs` fails on older interpreters. Read the Docs installs the package and
that extra on Python 3.12 (`.readthedocs.yaml`); there is no separate requirements file.
The theme bundles Roboto itself, so the build needs no network access. The build prints
170-180 warnings, nearly all from docstring formatting and type-variable references;
none stop the build (`fail_on_warning` is off).

This knowledge bundle lives in `docs/knowledge/` but is excluded from the Sphinx build
(`exclude_patterns` in `docs/conf.py`) and has no build step.

## Build and release

`task wheel:build` runs `python -m build` and leaves the wheel and sdist in `dist/`
(the version comes from `pipelime/__init__.py`, via Hatch). `task wheel:push` uploads
`dist/*` to PyPI with `PYPI_API_TOKEN`; `.github/workflows/release.yml` does the same
from CI: the workflow runs on pull requests targeting `main` and its publish job
follows the test matrix (Python 3.10-3.13). Bump `__version__` in
`pipelime/__init__.py` for a release.

No Docker image is published: `.github/Dockerfile` is a test image only.
