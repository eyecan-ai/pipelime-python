---
type: Reference
title: Data model
description: Items, samples, sequences, stages and the Underfolder format.
tags: [items, samples, sequences, stages, underfolder]
sources:
  - resource: ../../pipelime/items/base.py
  - resource: ../../pipelime/sequences/sample.py
  - resource: ../../pipelime/sequences/samples_sequence.py
  - resource: ../../pipelime/sequences/sources/readers.py
  - resource: ../../pipelime/sequences/pipes/writers.py
  - resource: ../../pipelime/sequences/grabber.py
  - resource: ../../pipelime/stages/base.py
  - resource: ../../pipelime/stages/entities.py
  - resource: ../../pipelime/sequences/pipes/validation.py
  - resource: ../../pipelime/utils/pydantic_types.py
  - resource: ../../docs/get_started/underfolder.md
---

# Data model

Pipelime models a dataset as a lazily evaluated sequence of samples, each a mapping
of named items.

| Concept | Class | Meaning |
| --- | --- | --- |
| Item | `pipelime.items.Item` | One unit of data tied to a file format (image, metadata, numpy array, pickle, binary, 3D model). Data is decoded on call (`item()`); an optional data cache can be switched per class or by context manager (`data_cache`, `no_data_cache`). |
| Sample | `pipelime.sequences.Sample` | An immutable-style `Mapping[str, Item]`: every modification (`set_item`, ...) returns a new `Sample` that shares the `Item` instances. |
| Sequence | `pipelime.sequences.SamplesSequence` | A `Sequence[Sample]` that is also a pydantic model, so a whole pipeline serializes to YAML/JSON (`to_pipe`) and back. Indexing computes samples on demand. |
| Stage | `pipelime.stages.SampleStage` | A callable `Sample -> Sample`, composable with `>>`/`<<` or `StageCompose`. |
| Grabber | `pipelime.sequences.Grabber` | Iterates a sequence with optional worker processes (`num_workers`, `prefetch`, `keep_order`). Pipelines do nothing until they are run or iterated. |

## Items

`Item` subclasses implement `file_extensions`, `decode` and `encode`. The first
extension returned is the one `encode` produces. Defining a concrete subclass
registers its extensions in `ItemFactory.ITEM_CLASSES`; registering the same
extension twice raises `ValueError`. Unknown extensions load as `UnknownItem`.
Items can be *shared* (a root item of a dataset, the same for all samples).

When a pipeline writes a dataset, each item is stored according to its
`SerializationMode`: hard link, symbolic link, deep copy or newly encoded file. The
default tries a hard link first and falls back to copy, then to a new file; modes can
be forced or disabled per item class or per key.

## Sequences and operators

`SamplesSequence` exposes two kinds of functional operators, registered by
decorators and bound as methods of the class:

- **Sources** (`@source_sequence`): `from_underfolder`, `from_images`, `from_video`,
  `from_list`, `from_callable`, `toy_dataset`.
- **Pipes** (`@piped_sequence`): take an upstream sequence, which must be declared
  as the field marked `pipe_source=True`. Examples: `map`, `map_if`, `filter`, `sort`,
  `slice`, `select`, `shuffle`, `zip`, `cat`, `repeat`, `cache`, `batched`,
  `validate_samples`, `to_underfolder`.

Run `pipelime list-ops` for the complete current list. Operators created outside the
`pipelime` package serialize with an operator path (`module:name` or a file path) so a
pipe can be rebuilt elsewhere.

## Underfolder format

The preferred on-disk format, documented for users in
[`docs/get_started/underfolder.md`](../../docs/get_started/underfolder.md):

```text
dataset/
  data/
    <id>_<item>.<ext>     one file per item per sample, zero-filled sample id
  <item>.<ext>            optional root (shared) items
```

- `UnderfolderReader` (`from_underfolder`) requires the folder and its `data/`
  subfolder (`must_exist`), merges root items into each sample (`merge_root_items`,
  sample values win) and can rescan on access (`watch`).
- `UnderfolderWriter` (`to_underfolder`) writes while iterating. It refuses an
  existing folder unless `exists_ok`; the id width is `zfill` or the width that fits
  the sequence length.

## Entities and validation

`BaseEntity` and `EntityAction` in [`stages/entities.py`](../../pipelime/stages/entities.py)
let a stage run a typed function over a sample: the entity is a pydantic model whose
fields are items, built from the sample's keys, and the action returns the items to
write back (`StageEntity`, stage name `entity`). `validate_samples` checks every
sample (or the first `max_samples`, or lazily on access) against a pydantic schema
whose field names are sample keys and whose field types are item classes
(`SampleValidationInterface` in `utils/pydantic_types.py`).

## Gotchas

- Everything is lazy: constructing or composing a pipeline reads nothing. Call
  `.run()` (optionally with `num_workers`) or iterate.
- Worker processes (`Grabber`, `num_workers > 0`) use the `spawn` start method, so a
  script that runs a pipeline with workers must be guarded by
  `if __name__ == "__main__":`, otherwise each worker re-executes it on import.
- Stages and operators are pydantic models with `extra="forbid"`: unknown arguments
  are validation errors.
- A `Sample` copy shares its `Item` objects with the original, so use `deep_copy()`
  when independent items are needed.
