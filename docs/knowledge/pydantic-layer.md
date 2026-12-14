---
type: Reference
title: Pydantic layer
description: PipelimeModel, Field and the compatibility rules of the pydantic v2 base.
tags: [pydantic, compatibility, migration]
sources:
  - resource: ../../pipelime/utils/pydantic_compat.py
  - resource: ../../pipelime/utils/pydantic_types.py
  - resource: ../../pipelime/piper/__init__.py
  - resource: ../../docs/migration/pydantic_v2.md
  - resource: ../../tests/pipelime/test_pydantic_contract.py
  - resource: ../../tests/TEST_CHANGES.md
  - resource: ../../pyproject.toml
---

# Pydantic layer

Almost every pipelime class is a pydantic model, and pipelime is a dependency of
other projects. Since 3.0 it is built on native **pydantic v2**
(`pydantic>=2.10,<3`) but deliberately keeps the *behaviour* pydantic v1 gave
pipelime 2.x users, so that downstream code needs only mechanical import changes
(`import pydantic.v1` to `import pydantic`). That is a standing policy: when a
dependency's semantics change, absorb the difference inside pipelime's base classes
rather than pushing churn to downstream code.

## What lives where

[`pipelime/utils/pydantic_compat.py`](../../pipelime/utils/pydantic_compat.py):

| Symbol | Role |
| --- | --- |
| `PipelimeModel` | Base of every pipelime model (commands, stages, sequences, entities, interfaces). Restores v1 behaviour: `Optional` fields are optional without a default, polymorphic serialization of subclasses held by base-typed fields, numbers/bools coerced to `str` fields, v1 `class Config` key names translated, equality by v1 `.dict()`, v1-style JSON schema. Refuses `pydantic.v1` objects in subclasses with an explanatory `TypeError`. |
| `PipelimeRootModel[X]` | Base of value wrappers (`NumpyType`, `YamlInput`, `TypeDef`, `CallableDef`, `StageInput`): keeps `__root__=`, `.__root__`, `.value`, `create`, `validate` and the `{"__root__": ...}` `.dict()` envelope. |
| `Field` (also `pipelime.piper.Field`) | `pydantic.Field` that accepts pipelime flags (`piper_port`, `pipe_source`, `expand_help`, `is_required`) and the v1 `regex=`; flags are stored in `json_schema_extra`. |
| `FieldView`, `iter_fields`, `get_field`, `field_extra`, `type_info`, `model_title` | Introspection API replacing v1 `ModelField`; used by the CLI help renderer and the TUI. |

[`pipelime/utils/pydantic_types.py`](../../pipelime/utils/pydantic_types.py) holds the
custom value types (`NewPath`, `NumpyType`, `YamlInput`, `TypeDef`, `ItemType`,
`CallableDef`) and the sample-validation models.

## Rules for code in this repository

- Import `pydantic as pyd` and `Field` from `pipelime.piper`; derive models from
  `PipelimeModel`, not `pydantic.BaseModel`, when they take part in commands, stages
  or sequences.
- Use v2 API names (`model_validate`, `model_dump`, `field_validator`,
  `model_validator`, `TypeAdapter`); no `pydantic.v1` imports.
- Write modern type hints (`list[int]`, `dict[str, X]`, `X | None`). When introspecting
  annotations use `typing.get_origin`/`get_args` and handle `types.UnionType`; never
  rely on `.__name__` of an annotation.
- Do not "adopt the new pydantic defaults and document the break". If pydantic v2
  behaves differently from what 2.x users relied on, fix it in the compat layer and
  pin it in `tests/pipelime/test_pydantic_contract.py`.
- A change to an existing test is acceptable only when the test used a pydantic v1
  API form, or to satisfy the linter without changing what it checks; record it in
  [`tests/TEST_CHANGES.md`](../../tests/TEST_CHANGES.md).

## Gotchas

- A model-level `ConfigDict(strict=True)` rejects numbers for `str` fields but still
  accepts bools; use `StrictStr` to reject both.
- Constraint keywords removed by pydantic v2 (`unique_items`, `const`) raise
  `PydanticUserError` at class definition; `min_items`/`max_items` warn.
- An abstract model class listed first in a union raises `TypeError` instead of falling
  through to the next member; downstream code needed a wrapper validator.
- Plain `pydantic.BaseModel` on the left of `==` keeps pydantic's own equality.
- User-facing migration steps are in
  [`docs/migration/pydantic_v2.md`](../../docs/migration/pydantic_v2.md); keep it in
  step with this layer.
