---
type: Reference
title: Commands, CLI and DAGs
description: PipelimeCommand, symbol discovery, the pipelime CLI and Piper graph execution.
tags: [commands, cli, piper, dag]
sources:
  - resource: ../../pipelime/piper/model.py
  - resource: ../../pipelime/piper/graph.py
  - resource: ../../pipelime/piper/checkpoint.py
  - resource: ../../pipelime/piper/executors/factory.py
  - resource: ../../pipelime/piper/executors/base.py
  - resource: ../../pipelime/piper/progress/tracker/factory.py
  - resource: ../../pipelime/commands/piper.py
  - resource: ../../pipelime/commands/interfaces.py
  - resource: ../../pipelime/cli/main.py
  - resource: ../../pipelime/cli/utils.py
  - resource: ../../pipelime/cli/__init__.py
  - resource: ../../docs/cli/overview.md
  - resource: ../../docs/cli/piper.md
---

# Commands, CLI and DAGs

## PipelimeCommand

A command is a pydantic model deriving from `PipelimeCommand` with a `run()` method.
Its fields are its parameters; `title=` in the class statement is the name used on
the command line and in configuration files.

- Class keywords: `title`, `force_gc`, `no_default_checkpoint`.
- `extra="forbid"` and `populate_by_name=True`: unknown arguments fail, aliases and
  names are both accepted.
- `Field(..., piper_port=PiperPortType.INPUT | OUTPUT | PARAMETER)` marks a field as a
  graph port; the CLI help shows it. Use `pipelime.piper.Field`, not raw
  `pydantic.Field` ([pydantic layer](pydantic-layer.md)).
- `@command` turns a plain function into a command class with the same signature
  and docstring.
- `.lazy()` returns a class whose calls build a `LazyCommand`: it stores the keyword
  arguments and only instantiates (and validates) the real command when called, which
  DAG definitions use to declare nodes cheaply.
- Calling an instance runs `run()` and optionally `gc.collect()` (`force_gc`); progress
  tracking and checkpointing are added by `run_command` and the DAG executor. The standard
  interfaces for input/output datasets, grabbers and serialization options live in
  [`commands/interfaces.py`](../../pipelime/commands/interfaces.py). Reuse them so
  the CLI accepts the usual compact forms (`<folder>[,<exists_ok>[,...]]`).

## Discovery and the CLI

`PipelimeSymbolsHelper` ([`cli/utils.py`](../../pipelime/cli/utils.py)) finds commands,
sequence operators and stages in `pipelime.commands`, `pipelime.stages` and any extra
module registered with `-m`/`--module` or by `PipelimeApp`. A command can be named by
its title, a dotted class path, a `path/to/module.py:ClassName` URI, or inline code.

```text
pipelime list | list-cmds | list-ops | list-stages    what is available
pipelime help <name>                                  fields, defaults, ports
pipelime <command> +field value                       command parameter (`++field` is equivalent)
pipelime <command> @var value                         Choixe context variable (`@@var` is equivalent)
pipelime -c cfg.yaml -x ctx.yaml <command>            merge a config file and a context file
pipelime audit | exec                                 inspect / run a config whose top key is the command
```

Useful options: `-c` config files, `-x` context files, `-m` extra modules, `-d` dry
run, `-o` write the merged configuration, `-v`/`-vv` verbosity (shows how options were
merged), `-k` checkpoint folder, `-t` keep temporary folders, `--no-ui` disable
user interaction. When required arguments are missing the Textual TUI (`cli/tui/`) opens to
fill them in. The Typer app is created by `run_typer_app`; other projects
embed it through `PipelimeApp(...)` (a `[project.scripts]` entry point) or
`pipelime.cli.run()` in a script, which registers the caller's module so its commands
appear in the CLI. Details and examples: [`docs/advanced/entry_points.md`](../../docs/advanced/entry_points.md).

## Piper graphs

Piper executes a DAG of commands. Nodes are commands; edges are matched ports:
Piper compares the string forms of `INPUT` and `OUTPUT` port values (for datasets, their
folder paths), so two nodes are chained when one's output path equals another's input.

- `pipelime run +nodes ...` (`RunCommand`) executes a graph given as configuration;
  `draw` renders it (the Graphviz drawer needs the `draw` extra; the Mermaid drawer
  needs no extra but sends the graph to the public `mermaid.ink` service to render it); `watch`
  follows progress of a running graph.
- A Python DAG derives from `PiperDAG`, implements `create_graph(folder_debug)`
  returning a mapping of node names to commands (or a list), and is turned into a
  command by `@piper_dag`. `DagBaseCommand` provides `folder_debug`, `draw` and cycle
  detection (`RuntimeError` when a cycle is found).
- `DAGNodesGraph` (`piper/graph.py`) is the networkx-backed model: it builds
  operation and data nodes, execution stacks of independent nodes, and supports
  `start_from_nodes` / `stop_at_nodes` for partial runs.
- Executors: `NodesGraphExecutorFactory` registers only the `NAIVE` executor. The
  deprecated `WatcherNodesGraphExecutor` wrapper runs the graph once, silences the
  wrapped executor's logs and shows live progress through a listener.
- Progress: `TrackCallbackFactory` selects ZeroMQ (default), Loguru or direct
  callbacks. The `PIPELIME_PROGRESS_LOG_LEVEL` and `PIPELIME_PROGRESS_LOG_EXTRA_*`
  variables configure the Loguru listener.
- Checkpoints: commands run under a checkpoint stored in `~/.pipelime/ckpts`;
  `resume` re-runs a failed graph, skipping completed nodes
  ([`docs/cli/piper.md`](../../docs/cli/piper.md)). Commands can override
  `init_from_checkpoint` to restore state (`DagBaseCommand` restores `folder_debug`).

## Gotchas

- Command and stage titles are global names; two classes with the same title raise
  `ValueError: Duplicate ...` when symbols are loaded.
- Piper only links ports it can compare as strings; a port holding an in-memory
  object cannot connect nodes.
- Plain `pydantic.Field(..., piper_port=...)` still works but emits a pydantic
  deprecation warning per field.
