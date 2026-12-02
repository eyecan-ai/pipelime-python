---
type: Reference
title: Choixe
description: The configuration mini-language and XConfig.
tags: [choixe, configuration, xconfig]
sources:
  - resource: ../../pipelime/choixe/xconfig.py
  - resource: ../../pipelime/choixe/ast/parser.py
  - resource: ../../pipelime/choixe/visitors/processor.py
  - resource: ../../pipelime/choixe/visitors/inspector.py
  - resource: ../../pipelime/choixe/utils/io.py
  - resource: ../../pipelime/cli/main.py
  - resource: ../../docs/choixe/directives.md
  - resource: ../../docs/choixe/syntax.md
---

# Choixe

Choixe adds directives to YAML/JSON (or any structure of dicts and lists) so
configuration can be parameterised and reused. It is independent of the dataset
classes; the CLI and `run` command use it to process every configuration.

## Pipeline

Load a structure from a file, parse each string into an AST looking for directive
syntax (`ast/parser.py`, `ast/nodes.py`), process the AST by visiting it with a
context of variables (`visitors/processor.py`), and optionally write the result. Other
visitors inspect which variables and environment variables a config needs
(`inspector.py`), unparse an AST back to text, decode `$model`/`$call` values to Python
objects (`decoder.py`) and drive a UI for missing variables (`processor_ui.py`).

## Directives

Documented with examples in [`docs/choixe/directives.md`](../../docs/choixe/directives.md)
and the syntactic forms (compact, call, extended, special, key-value) in
[`syntax.md`](../../docs/choixe/syntax.md):

| Group | Purpose |
| --- | --- |
| Variables (`$var`) | Placeholders filled from the context, with defaults and environment variables. |
| Imports (`$import`) | Splice another configuration file in place. |
| Sweeps (`$sweep`) | Expand to every combination of values; the processor yields one config per combination. |
| Instances (`$call`, `$model`, `$symbol`) | Call or import Python objects named in the config. |
| Loops (`$for`) and switches (`$switch`) | Repeat or choose structure. |
| Utilities | `$uuid`, `$date`, `$cmd` (shell command), `$tmp` (temporary directories; the syntax table in the docs calls it `tmp_dir`), `$rand` (random numbers), and `$item`/`$index` inside loops. |

## XConfig

`XConfig` (a `python-box` `Box`) wraps a configuration with a working directory for
relative imports and an optional `schema` (the `schema` package). Main API: `from_file`,
`save_to`, `validate`, `deep_get`/`deep_set`/`deep_update`, `parse` (AST), `decode`
(plain dict with `$model`-style directives restored), `to_dict` (no decoding),
`process(context)` (one result, no branching), `process_all(context)` (one result per
sweep combination), `unsafe_process*` variants that return arbitrary Python objects, and
`inspect` (required variables). `Choixe` is the same API on a plain data structure.
I/O helpers live in [`choixe/utils/io.py`](../../pipelime/choixe/utils/io.py), including
`PipelimeTmp` for temporary directories. The CLI merges `-c` files and `+`/`@`
arguments by deep update before processing.

## Gotchas

- `$call`, `$model` and `$symbol` import and execute code named by the config:
  treat configuration files as trusted input.
- `XConfig` depends on `python-box` behavior for nested containers; see the
  `fix-xconfig` change in the git history before changing it.
