---
type: Playbook
title: Extending pipelime
description: Adding items, stages, sequence operators, commands and DAGs.
tags: [extending, items, stages, operators, commands]
sources:
  - resource: ../../pipelime/items/base.py
  - resource: ../../pipelime/items/metadata_item.py
  - resource: ../../pipelime/stages/base.py
  - resource: ../../pipelime/stages/key_transformations.py
  - resource: ../../pipelime/sequences/samples_sequence.py
  - resource: ../../pipelime/sequences/pipes/base.py
  - resource: ../../pipelime/sequences/pipes/mapping.py
  - resource: ../../pipelime/sequences/sources/toy_dataset.py
  - resource: ../../pipelime/piper/model.py
  - resource: ../../pipelime/commands/piper.py
  - resource: ../../pipelime/commands/__init__.py
  - resource: ../../tests/pipelime/piper/test_command_decorator.py
---

# Extending pipelime

Read [Data model](data-model.md) and [Commands, CLI and DAGs](commands-and-dags.md)
first. For user-facing tutorials see `docs/operations/`.

## Add an item type

1. Subclass `Item[T]` in `pipelime/items/` and implement the classmethods
   `file_extensions` (leading dot; first is the encoded format), `decode(fp)` and
   `encode(value, fp)`; optionally `validate`. Abstract families can set
   `default_concrete`.
2. Import the class in [`items/__init__.py`](../../pipelime/items/__init__.py) so it
   registers. A duplicate extension raises `ValueError` at import.
3. Add a sample file under `tests/sample_data/items/` and a test in `tests/pipelime/items/`.

## Add a stage

Subclass `SampleStage` with `title="<name>"`, declare parameters as `Field`s, implement
`__call__(self, x: Sample) -> Sample` (return a new sample; do not mutate), and
export it from `pipelime/stages/__init__.py`. The title becomes the name usable in
configuration (`compose`, `remap-key`, ...).

## Add a sequence operator

- Source: subclass `SamplesSequence`, implement `size` and `get_sample`, decorate with
  `@source_sequence`, give a `title=`; it becomes `SamplesSequence.<title>(...)`.
- Pipe: subclass `PipedSequenceBase` and decorate with `@piped_sequence`. The upstream
  sequence is the inherited `source` field, already marked `pipe_source=True`: you may
  override it (e.g. to change its description), but do not mark any other field, or
  `piped_sequence` raises `ValueError` at import.
- Place it in `sequences/sources/` or `sequences/pipes/` and import it from that
  package's `__init__.py`; registering a title twice only logs a warning, so check
  `pipelime list-ops` for clashes.

## Add a command

Subclass `PipelimeCommand` with `title=`, add `Field`s (mark dataset paths with
`piper_port`), implement `run()`. Reuse the interfaces from `commands/interfaces.py`
for datasets and grabbers. Export it from
[`commands/__init__.py`](../../pipelime/commands/__init__.py). For a one-off, `@command`
on a function is enough. For a multi-step workflow, derive from `PiperDAG` and wrap with
`@piper_dag`.

Check the result with `pipelime help <title>` (field types and ports render correctly,
including `X | None` and `list[...]` hints) and by instantiating and calling the class
in a test; no CLI mocking is needed.

## Add a project-level CLI

Other repositories expose their own commands by creating a `PipelimeApp` (or calling
`pipelime.cli.run()`), see
[`docs/advanced/entry_points.md`](../../docs/advanced/entry_points.md). Keep that
guide in step with changes to `PipelimeApp` arguments.

## Checklist

- Tests next to the existing ones in `tests/pipelime/<area>/`; run the affected file,
  then `task test:tier1`.
- Public behaviour change: update the Sphinx guide under `docs/` and, for pydantic
  related behavior, [pydantic layer](pydantic-layer.md).
- Backward compatibility: pipelime is a library that other projects import. Do not
  rename titles, fields, aliases or keys of existing commands, stages or operators.
