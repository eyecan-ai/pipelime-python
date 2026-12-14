---
type: Reference
title: Architecture
description: Package layers, module responsibilities and how a command runs.
tags: [architecture, packages, cli]
sources:
  - resource: ../../pipelime/__init__.py
  - resource: ../../pipelime/piper/__init__.py
  - resource: ../../pipelime/sequences/__init__.py
  - resource: ../../pipelime/stages/__init__.py
  - resource: ../../pipelime/items/__init__.py
  - resource: ../../pipelime/commands/__init__.py
  - resource: ../../pipelime/cli/main.py
  - resource: ../../pipelime/cli/utils.py
  - resource: ../../tests/conftest.py
  - resource: ../../pyproject.toml
---

# Architecture

Pipelime is a single Python package, `pipelime`, whose version lives in
`pipelime/__init__.py` (read by Hatch for the build). It is a library first: other
projects import it to read, transform and write datasets, and to declare their own
commands. The `pipelime` CLI is a thin consumer of the same registry of commands,
sequence operators and stages. There is no server, database or UI besides the
Textual TUI that prompts for missing command arguments.

## Layers

Dependencies point downward: a layer imports the ones below it.

| Layer | Package | Responsibility |
| --- | --- | --- |
| CLI | [`pipelime/cli/`](../../pipelime/cli/) | Typer app, option merging, help rendering, symbol discovery, the interactive TUI (`cli/tui/`). `PipelimeApp` and `run()` let other projects reuse the CLI. |
| Commands | [`pipelime/commands/`](../../pipelime/commands/) | Ready-made `PipelimeCommand` subclasses (clone, map, split, filter, `run` for DAGs, ...). Importing the package only registers them. |
| Piper | [`pipelime/piper/`](../../pipelime/piper/) | `PipelimeCommand` base, `@command`, DAG model/graph, executors, checkpoints, progress tracking and graph drawing. |
| Sequences | [`pipelime/sequences/`](../../pipelime/sequences/) | `Sample`, `SamplesSequence`, the registered source and pipe operators, `Grabber` (multiprocess iteration). |
| Stages | [`pipelime/stages/`](../../pipelime/stages/) | `SampleStage`: sample-to-sample transformations, composable with `>>`. |
| Items | [`pipelime/items/`](../../pipelime/items/) | `Item` and its file-format implementations (images, metadata, numpy, pickle, binary, 3D models). |
| Choixe | [`pipelime/choixe/`](../../pipelime/choixe/) | Configuration language: AST parser, visitors, `XConfig`. Independent of the data layers. |
| Utils | [`pipelime/utils/`](../../pipelime/utils/) | The pydantic compatibility base ([pydantic layer](pydantic-layer.md)), custom pydantic types, inspection helpers. |

## Registration by import

Most extension points work by registering a class when its module is imported:

- `Item` subclasses register their file extensions in `ItemFactory` (the
  metaclass), so loading a folder maps `.png`/`.yaml`/... to item classes.
- `@source_sequence` / `@piped_sequence` register a `SamplesSequence` subclass and
  attach a method of the same name to `SamplesSequence` (`from_underfolder`,
  `to_underfolder`, `map`, ...). Operators and stages can be used from code or by
  name in configuration files.
- Commands and stages are discovered by `PipelimeSymbolsHelper`, which imports the
  standard modules (`pipelime.commands`, `pipelime.stages`) plus any module passed
  with `-m`/`--module`, and indexes the `PipelimeCommand`, `SamplesSequence` and
  `SampleStage` classes it finds. Duplicate names raise an error.

Because of this, importing `pipelime.sequences` also imports every source and pipe
module; a new operator must live in a module that gets imported.

## Life of a CLI call

1. `pipelime.cli.main.run_typer_app` builds the Typer app; `pl_main` parses the
   command name, `+`/`++` parameters (command), `@`/`@@` parameters (context) and
   `-c` config files.
2. Configuration files and command-line values are merged and processed by Choixe
   ([Choixe](choixe.md)); sweeps expand to several runs.
3. The command name is resolved to a `PipelimeCommand` class (a registered title, a
   class path, or `path/to/module.py:ClassName`), validated with pydantic and
   executed via `run_command`, under a checkpoint so a failed DAG can be resumed
   (`resume` command).
4. Progress is reported through a `TrackCallback` (ZeroMQ by default, with Loguru
   and direct variants); a listener process or callback renders it.

See [Commands, CLI and DAGs](commands-and-dags.md) for the command model and
[Data model](data-model.md) for what commands operate on.

## State on disk

Pipelime keeps no application database. It writes: command outputs to the folders
the caller names; per-session temporary directories named `pipelime-of-<user>-*`
under the system temp directory (`PipelimeTmp`); and, in the user's home,
`~/.pipelime/ckpts` with up to three recent checkpoints
(`PipelimeUserAppDir`). The test suite redirects that directory to a per-process
temporary folder with an autouse fixture in
[`tests/conftest.py`](../../tests/conftest.py), so tests never touch the real one.
