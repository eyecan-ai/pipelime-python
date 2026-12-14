---
okf_version: "0.2"
---

# Pipelime knowledge

## Understand the repository

- [Architecture](architecture.md) - Package layers, module responsibilities and how a command runs.
- [Data model](data-model.md) - Items, samples, sequences, stages and the Underfolder format.
- [Commands, CLI and DAGs](commands-and-dags.md) - `PipelimeCommand`, symbol discovery, the `pipelime` CLI and Piper graph execution.
- [Choixe](choixe.md) - The configuration mini-language and `XConfig`.
- [Pydantic layer](pydantic-layer.md) - `PipelimeModel`, `Field` and the compatibility rules of the pydantic v2 base.

## Work on the repository

- [Development](development.md) - Environment setup, Task targets, test tiers, documentation and release.
- [Extending pipelime](extending.md) - Adding items, stages, sequence operators, commands and DAGs.

## About this bundle

These source-linked guides use
[Open Knowledge Format 0.2](https://github.com/GoogleCloudPlatform/open-knowledge-format/blob/main/SPEC.md).
Read this index first and open the concepts relevant to the task. Each concept's
YAML `sources` names its implementation evidence; relative paths resolve from
that concept's directory. Follow the sources for exact behavior and update the
guide when the implementation changes.

The bundle is maintained alongside the repository and references code outside
`docs/knowledge/`; retain the checkout when distributing it. It requires no
documentation build or runtime imports. It is separate from the user-facing
Sphinx documentation in `docs/`, which teaches pipelime to library users. Optional
trust metadata is omitted; these pages do not claim independent verification or
human review.

[AGENTS.md](../../AGENTS.md) provides repository working instructions.
[README.md](../../README.md) explains product usage and setup, and
[ARTIFACTS.yaml](../../ARTIFACTS.yaml) declares deliverable families.
