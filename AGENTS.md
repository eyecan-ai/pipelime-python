# Working on Pipelime

Pipelime is a Python library and CLI for dataset processing (`SamplesSequence`,
stages, items), command graphs (Piper) and configuration (Choixe). Start with
[README.md](README.md) for usage, then choose the relevant guide from the
[knowledge index](docs/knowledge/index.md). Work from the repository root and
preserve unrelated changes.

## Find the responsible layer

| Task | Start here |
| --- | --- |
| A file format or item type | `pipelime/items/` |
| Dataset reading/writing, operators (`map`, `filter`, `to_underfolder`, ...) | `pipelime/sequences/` (`sources/` and `pipes/` register operators) |
| Sample transformations or augmentations | `pipelime/stages/` |
| Commands, DAGs, executors, progress tracking, checkpoints | `pipelime/piper/` for the framework, `pipelime/commands/` for the shipped commands |
| CLI parsing, help rendering, TUI, symbol discovery | `pipelime/cli/` |
| Configuration language (`$var`, `$sweep`, `XConfig`) | `pipelime/choixe/` |
| Pydantic base classes and custom types | `pipelime/utils/pydantic_compat.py`, `pipelime/utils/pydantic_types.py` |
| Packaging, tasks, CI | `pyproject.toml` (build, ruff, pyrefly), `Taskfile.yml`, `.github/`, `ARTIFACTS.yaml` |

Read [architecture](docs/knowledge/architecture.md) for the layers and how
registration by import works, [pydantic layer](docs/knowledge/pydantic-layer.md)
before touching any model base class or `Field`, and
[extending pipelime](docs/knowledge/extending.md) before adding an item, stage,
operator or command.

## Environment and checks

- Python is `>=3.10,<3.14`. `task install` creates `.venv` (Task CLI required);
  commands below use `.venv/bin/...` or the `task` targets. Do not install into the
  system interpreter.
- Run the narrowest test first, e.g. `task test -- tests/pipelime/stages -q`, then
  `task test:tier0` (about 25 s) after every code change, `task test:tier1` before
  handing over. `task test:full` runs everything in parallel; never run two full
  suites at once (temporary directories fill the disk).
- The pytest options in `pyproject.toml` enable coverage; the tier targets override them
  with `-o addopts=""`.
  Some tests skip without `torch`, `pygraphviz` or a `minio` binary: report skips.
- `task lint` (ruff) and `task typecheck` (pyrefly) are the CI gates and are clean:
  keep them that way. Both are configured in `pyproject.toml`; ruff selects pyflakes
  and the pycodestyle error rules only, pyrefly uses the `basic` preset. There is no
  formatter step: do not reformat files you are not changing.
- `task docs:build` builds the Sphinx site (`task install:docs` first); `docs/knowledge/`
  is excluded from it. Prose-only changes need link/frontmatter checks and
  `git diff --check`, not tests.
- `task wheel:push` publishes to PyPI and `task docker:test` builds an image: run
  them only when asked. Never print or commit tokens (`PYPI_API_TOKEN`).

## Change conventions

- **Compatibility is the top constraint.** Other projects depend on
  pipelime and break when it does. Keep command/stage/operator titles, field names
  and aliases, dataset keys and CLI syntax stable. When a dependency's behaviour changes, absorb it in the base
  classes instead of changing user code.
- Pydantic v2 only: `import pydantic as pyd`, `from pipelime.piper import Field`,
  models derive from `PipelimeModel`/`PipelimeRootModel`, no `pydantic.v1`.
- Use modern type hints (`list[int]`, `X | None`). Introspect annotations with
  `typing.get_origin`/`get_args` and handle `types.UnionType`; never use an
  annotation's `__name__`.
- Registration happens at import: a new item, stage, operator or command must be
  imported from its package `__init__.py`, and its title must be unique.
- Edit an existing test only when it used a pydantic v1 API form or to satisfy the
  linter without changing what it checks, never to make it pass after a behaviour
  change; log the edit in `tests/TEST_CHANGES.md`. Behaviour pins live in
  `tests/pipelime/test_pydantic_contract.py`.
- Pipelines are lazy: nothing reads or writes data until `run()` or iteration. Commands
  and `$call`/`$model` directives execute configured code, so treat config files as trusted.

## Documentation maintenance

- `README.md` owns the overview, install and usage; `ARTIFACTS.yaml` owns deliverable
  declarations (one Python distribution family); this file owns working instructions.
- `docs/` (Sphinx/MyST) is the user documentation. `docs/knowledge/` is an OKF 0.2
  bundle for agents: keep each concept's `type`, `title`, `description` and `sources`
  accurate, resolve source paths relative to the concept file, and keep the root
  `index.md` frontmatter to `okf_version` only.
- Update the knowledge guides in the same change that alters architecture, commands,
  the pydantic layer or the development workflow. Cite files rather than copying
  parameter lists. Record verification or review metadata only if it really happened.
- Keep `ARTIFACTS.yaml` valid after editing it: version 1 schema, `complete: true`, unique
  kebab-case ids, and existing reference paths.
