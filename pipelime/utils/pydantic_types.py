from __future__ import annotations

import inspect
import typing as t
from pathlib import Path

import numpy as np
import pydantic
from pydantic import ConfigDict, PrivateAttr
from pydantic_core import core_schema

from pipelime.items import Item
from pipelime.utils.pydantic_compat import Field, PipelimeModel, PipelimeRootModel

if t.TYPE_CHECKING:
    from numpy.typing import ArrayLike

    from pipelime.sequences import SamplesSequence


class NewPath(Path):
    """A path that does not exist yet."""

    extension: t.ClassVar[t.Optional[str]] = None

    @classmethod
    def __get_pydantic_core_schema__(cls, source, handler):
        return core_schema.no_info_after_validator_function(cls.validate, handler(Path))

    @classmethod
    def __get_pydantic_json_schema__(cls, schema, handler):
        json_schema = handler(schema)
        json_schema.update(exists=False)
        if cls.extension is not None:
            json_schema.update(extension=cls.extension)
        return json_schema

    @classmethod
    def validate(cls, value: Path) -> Path:
        if value.exists():
            raise ValueError(f"Path `{value}` already exists")

        if cls.extension is not None:
            vsuffix = value.suffix
            if not vsuffix and value.name.endswith("."):
                vsuffix = "."

            if not vsuffix:
                value = value.with_name(value.name + cls.extension)
            elif vsuffix != cls.extension:
                raise ValueError(f"Path `{value}` must have suffix `{cls.extension}`")
        return value


def new_file_path(extension: t.Optional[str] = None) -> t.Type[NewPath]:
    import re

    # use kwargs then define conf in a dict to aid with IDE type hinting
    if extension is None:
        return NewPath
    if extension and extension[0] != ".":
        extension = "." + extension
    namespace = dict(extension=extension)
    clsname = "NewPath_" + re.sub("[^a-zA-Z0-9_]", "_", extension)
    return type(clsname, (NewPath,), namespace)


class NumpyType(PipelimeRootModel, arbitrary_types_allowed=True):
    """Numpy array type for stages, commands and any other pydantic model.
    Any argument accepted by `numpy.array()` is a valid value. Also, any mapping
    will be treated as keyword arguments for `numpy.array()`.

    Examples:
        Create a new NumpyType instance::

            npt = NumpyType.create(numpy.array([1,2,3]))
            npt = NumpyType.create([[1, 2, 3], [4, 5, 6]])
            npt = NumpyType.create(
                {
                    "object": [[1, 2, 3], [4, 5, 6]],
                    "dtype": "float32",
                    "order": "F",
                }
            )

        Access the numpy array::

            npt.value  # numpy array

        Serialize to dict or json::

            npt_dict = npt.model_dump()      # {"object": [...], "dtype": "..."}
            npt_json_str = npt.model_dump_json()
            npt.dict()                       # {"__root__": {...}} (pipelime 2.x shape)

        Get the object back from dict or json::

            npt_again = NumpyType.model_validate(npt_dict)
            npt_again = NumpyType.model_validate_json(npt_json_str)

        Use this type within another model::

            class MyModel(pydantic.BaseModel):
                tensor: NumpyType = pydantic.Field(
                    default_factory=lambda: NumpyType.create([1, 2, 3])
                )

        Everything still works::

            mm = MyModel()
            mm = MyModel(tensor=np.array([1,2,3]))
            mm = MyModel.model_validate({"tensor": [1, 2, 3]})
            mm = MyModel.model_validate({"tensor": {"object": [1,2,3], "dtype": "float32"}})
            mm_again = MyModel.model_validate(mm.model_dump())
    """

    # declared in the body (the documented `RootModel` subclass form) because
    # `PipelimeRootModel[np.ndarray]` would build the parametrized model before
    # this class' `arbitrary_types_allowed` exists and fail on `np.ndarray`
    root: np.ndarray

    @classmethod
    def create(
        cls, value: t.Union[NumpyType, "ArrayLike", t.Mapping[str, t.Any]]
    ) -> NumpyType:
        return cls.model_validate(value)

    @classmethod
    def _coerce(cls, value):
        if isinstance(value, np.ndarray):
            return value  # v1 kept the array given to `NumpyType(__root__=arr)`
        try:
            return np.array(**value) if isinstance(value, t.Mapping) else np.array(value)
        except Exception as e:
            raise ValueError(f"Invalid numpy input: {value}") from e

    @pydantic.model_serializer(mode="plain")
    def _serialize(self) -> t.Dict[str, t.Any]:
        v = self.root
        v_order = {} if v.flags["C_CONTIGUOUS"] else {"order": "F"}
        return {"object": v.tolist(), "dtype": v.dtype.name, **v_order}

    @classmethod
    def __get_pydantic_json_schema__(cls, schema, handler):
        # pydantic cannot describe `np.ndarray`: describe the serialized form (also a
        # valid input); `object` is the `tolist()` value (nested lists or a scalar)
        return {
            "title": cls.__name__,
            "type": "object",
            "properties": {
                "object": {},
                "dtype": {"type": "string"},
                "order": {"const": "F"},
            },
            "required": ["object", "dtype"],
        }

    def __str__(self) -> str:
        return str(self.root)

    def __repr__(self) -> str:
        return self.__piper_repr__()

    def __piper_repr__(self) -> str:
        return repr(self.root)


yaml_any_type = t.Union[
    None,
    pydantic.StrictBool,
    pydantic.StrictInt,
    pydantic.StrictFloat,
    pydantic.StrictStr,
    t.Mapping[str, t.Any],
    t.Sequence,
]


class YamlInput(PipelimeRootModel[yaml_any_type]):
    """General yaml/json data (str, number, mapping, list...) optionally loaded from
    a yaml/json file, possibly with key path (format <filepath>[:<key>]).

    Examples:
        Create a new YamlInput from local data::

            yml = YamlInput.create(None)
            yml = YamlInput.create("some string")
            yml = YamlInput.create(4.2)
            yml = YamlInput.create([1, True, "string"])
            yml = YamlInput.create({"a": 1, "b": {"c": [1, 2, 3]}})

        Create a new YamlInput from a file::

            yml = YamlInput.create("path/to/file.yaml")
            yml = YamlInput.create("path/to/file.json")

        Create a new YamlInput from a pydash-like address within a file::

            yml = YamlInput.create("path/to/file.yaml:my.key.path")
            yml = YamlInput.create("path/to/file.json:my.key.path")

        Access the data::

            yml.value

        Serialize to dict or json::

            yml_dict = yml.model_dump()      # the bare value
            yml_json_str = yml.model_dump_json()
            yml.dict()                       # {"__root__": <value>} (pipelime 2.x shape)

        Get the object back from dict or json::

            yml_again = YamlInput.model_validate(yml_dict)
            yml_again = YamlInput.model_validate_json(yml_json_str)

        Use this type within another model::

            class MyModel(pydantic.BaseModel):
                config: YamlInput = pydantic.Field(
                    default_factory=lambda: YamlInput.create([1, 2, 3])
                )

        Everything still works::

            mm = MyModel()
            mm = MyModel(config=[4, 5, 6])
            mm = MyModel.model_validate({"config": [4, 5, 6]})
            mm_again = MyModel.model_validate(mm.model_dump())
    """

    @classmethod
    def create(cls, value: t.Union[YamlInput, yaml_any_type]) -> YamlInput:
        return cls.model_validate(value)

    @classmethod
    def _coerce(cls, value):
        if isinstance(value, (str, Path)):
            pval = Path(value)
            filepath, _, root_key = pval.name.partition(":")
            filepath = Path(pval.parent / filepath)
            if filepath.exists():
                import pydash as py_
                import yaml

                from pipelime.choixe.utils.common import pydash_path

                with filepath.open() as f:
                    value = yaml.safe_load(f)
                    if root_key:
                        value = py_.get(value, pydash_path(root_key), default=None)
            return value
        if cls._check_any_type(value):
            return value
        raise ValueError(f"Invalid yaml data input: {value}")

    @classmethod
    def _check_any_type(cls, value):
        if isinstance(value, (str, int, float, bool, t.Sequence)) or value is None:
            return True
        if isinstance(value, t.Mapping):
            return all(isinstance(k, str) for k in value)

    def __str__(self) -> str:
        return str(self.root)

    def __repr__(self) -> str:
        return self.__piper_repr__()

    def __piper_repr__(self) -> str:
        return repr(self.root)


TRoot = t.TypeVar("TRoot")


class TypeDef(PipelimeRootModel[t.Type[TRoot]], t.Generic[TRoot], frozen=True):
    """Generic type definition. It accepts both type names and string.
    You should derive from this class to define your own type definitions and,
    possibly, re-implement the `default_class_path` class method
    (NB: it must end with `.`). When a string is given, it can be a class path
    (the default class path can be omitted) or a `path/to/file.py:ClassName`.

    Examples:
        Create a new FooType definition::

            class FooType(TypeDef[Foo]):
                @classmethod
                def default_class_path(cls) -> str:
                    return "my_package.types."

        Now you can instantiate it::

            it = FooType.create(a.class.path.DerivedFromFoo)
            it = FooType.create("FooSubclassInMyPackage")

        Access the internal type and instantiate a new object::

            it = FooType.create(a.class.path.DerivedFromFoo)
            it.value  # DerivedFromFoo
            _ = it()  # new instance of DerivedFromFoo

        Serialize to dict or json::

            it_dict = it.model_dump()       # the class path string
            it_json_str = it.model_dump_json()
            it.dict()                       # {"__root__": "..."} (pipelime 2.x shape)

        Get the object back from dict or json::

            it_again = FooType.model_validate(it_dict)
            it_again = FooType.model_validate_json(it_json_str)

        Use this type within another model::

            class MyModel(pydantic.BaseModel):
                foo_type: FooType = pydantic.Field(
                    default_factory=lambda: FooType.create("DefaultFooSubclass")
                )

        Everything still works::

            mm = MyModel()
            mm = MyModel.model_validate({"foo_type": a.class.path.DerivedFromFoo})
            mm = MyModel.model_validate({"foo_type": "FooSubclassInMyPackage"})
            mm_again = MyModel.model_validate(mm.model_dump())
    """

    @classmethod
    def default_class_path(cls) -> str:
        return "__main__."

    @classmethod
    def wrapped_type(cls) -> t.Type[TRoot]:
        return t.get_args(cls.model_fields["root"].annotation)[0]

    @classmethod
    def create(cls, value: t.Union[TypeDef, t.Type[TRoot], str]) -> TypeDef:
        return cls.model_validate(value)

    @classmethod
    def _coerce(cls, value):
        if isinstance(value, str):
            value = cls._string_to_type(value)
        if inspect.isclass(value) and issubclass(value, cls.wrapped_type()):
            return value
        raise ValueError(f"Type `{value}` is not a subclass of `{cls.wrapped_type()}`")

    @pydantic.model_serializer(mode="plain")
    def _serialize(self) -> str:
        return self._type_to_string(self.root)

    @classmethod
    def _type_to_string(cls, type_: t.Type[TRoot]) -> str:
        full_name = type_.__module__ + "." + type_.__qualname__
        redux_name = (
            full_name[len(cls.default_class_path()) :]
            if full_name.startswith(cls.default_class_path())
            else full_name
        )
        return full_name if "." in redux_name else redux_name

    @classmethod
    def _string_to_type(cls, type_str: str) -> t.Type[TRoot]:
        from pipelime.choixe.utils.imports import import_symbol

        type_str = type_str.strip("\"'")
        if "." not in type_str:
            type_str = cls.default_class_path() + type_str
        return import_symbol(type_str)

    def __call__(self, *args, **kwargs) -> TRoot:
        return self.root(*args, **kwargs)

    def __hash__(self) -> int:
        return hash(self.root)

    def __str__(self) -> str:
        return self._type_to_string(self.root)

    def __repr__(self) -> str:
        return self.__piper_repr__()

    def __piper_repr__(self) -> str:
        return repr(self.root)


class ItemType(TypeDef[Item]):
    """Item type definition. It accepts both type names and string.
    The default class path is `pipelime.items`.
    """

    @classmethod
    def default_class_path(cls) -> str:
        return "pipelime.items."


class CallableDef(PipelimeRootModel[t.Callable], frozen=True):
    """Generic callable definition. It accepts functions and callable classes.
    You may derive from this class to re-implement the `default_class_path` class method
    (NB: it must end with `.`).

    Can be created from:

        * an existing function, class or callable instance
        * <module classpath>:<symbol> -> "my.module.path:my_callable"
        * <module file path>:<symbol> -> "path/to/module.py:MyCallable"
        * lambda expression -> "lambda x: x + 1"
        * <symbol>:::<code> -> "my_callable:::def my_callable(x):\\nreturn x + 1"

    Also, the last four options can be keys of a mapping where the value is the
    list of __init__ arguments (mapping, sequence or single value), eg:
    {"path/to/module.py:MyCallable": [1, 2, 3]}

    To ease the inspection of the callable, the methods `full_signature`, `args_type`,
    `return_type`, `has_var_positional` and `has_var_keyword` are provided.

    Examples:
        Create a new CallableDef::

            cdef = CallableDef.create(a.class.path.to.callable)
            cdef = CallableDef.create("CallableInMain")

        Access the internal value and call it::

            cdef = CallableDef.create(a.class.path.to.callable)
            cdef.value  # callable
            _ = cdef()  # call the callable

        Serialize to dict or json::

            cdef_dict = cdef.model_dump()       # the symbol path string
            cdef_json_str = cdef.model_dump_json()
            cdef.dict()                         # {"__root__": "..."} (pipelime 2.x shape)

        Get the object back from dict or json::

            cdef_again = CallableDef.model_validate(cdef_dict)
            cdef_again = CallableDef.model_validate_json(cdef_json_str)

        Use this type within another model::

            class MyModel(pydantic.BaseModel):
                fn: CallableDef = pydantic.Field(
                    default_factory=lambda: CallableDef.create("CallableInMain")
                )

        Everything still works::

            mm = MyModel()
            mm = MyModel.model_validate({"fn": a.class.path.to.callable})
            mm = MyModel.model_validate({"fn": "CallableInMain"})
            mm_again = MyModel.model_validate(mm.model_dump())
    """

    @classmethod
    def default_class_path(cls) -> str:
        return "__main__."

    @classmethod
    def create(cls, value: t.Union[CallableDef, t.Callable, str]) -> CallableDef:
        return cls.model_validate(value)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema, handler):
        # pydantic cannot describe a `Callable` (2.x skipped it): describe the
        # serialized form, the symbol string
        return {"title": cls.__name__, "type": "string"}

    @property
    def full_signature(self) -> inspect.Signature:
        return inspect.signature(self.root)

    @property
    def args(self) -> t.Sequence[inspect.Parameter]:
        return list(self.full_signature.parameters.values())

    def _resolved_annotations(self) -> t.Dict[str, t.Any]:
        """String (forward-reference) annotations resolved to types, e.g. from
        modules using `from __future__ import annotations`; empty when they
        cannot be resolved (the raw annotations are used then)."""
        try:
            return t.get_type_hints(self.root)
        except Exception:  # unresolvable forward refs: fall back to raw annotations
            return {}

    @property
    def args_type(self) -> t.Sequence[t.Optional[t.Type]]:
        hints = self._resolved_annotations()
        return [
            None
            if p.annotation is inspect.Signature.empty
            else hints.get(p.name, p.annotation)
            for p in self.full_signature.parameters.values()
        ]

    @property
    def has_var_positional(self) -> bool:
        return any(
            p.kind is p.VAR_POSITIONAL for p in self.full_signature.parameters.values()
        )

    @property
    def has_var_keyword(self) -> bool:
        return any(
            p.kind is p.VAR_KEYWORD for p in self.full_signature.parameters.values()
        )

    @property
    def return_type(self) -> t.Optional[t.Type]:
        rt = self.full_signature.return_annotation
        if rt is inspect.Signature.empty:
            return None
        return self._resolved_annotations().get("return", rt)

    @pydantic.model_serializer(mode="plain")
    def _serialize(self) -> str:
        return self._callable_to_string(self.root)

    @classmethod
    def _callable_to_string(cls, clb: t.Callable) -> str:
        full_name = clb.__module__ + "." + clb.__qualname__
        redux_name = (
            full_name[len(cls.default_class_path()) :]
            if full_name.startswith(cls.default_class_path())
            else full_name
        )
        return full_name if "." in redux_name else redux_name

    @classmethod
    def _string_to_callable(cls, clb_str: str) -> t.Callable:
        import ast

        from pipelime.choixe.utils.imports import import_symbol

        clb_str = clb_str.strip("\"'")

        try:
            parsed = ast.parse(clb_str, mode="eval")
            if isinstance(parsed.body, ast.Name):
                clb_str = cls.default_class_path() + clb_str
        except Exception:
            pass

        return import_symbol(clb_str)

    @classmethod
    def _coerce(cls, value):
        try:
            if isinstance(value, str):
                value = cls._string_to_callable(value)
            elif isinstance(value, t.Mapping):
                clb_path, clb_args = next(iter(value.items()))
                clb = (
                    cls._string_to_callable(clb_path)
                    if isinstance(clb_path, str)
                    else clb_path
                )

                if not isinstance(clb, t.Callable):
                    raise ValueError(f"Invalid callable: {clb_path}")

                if isinstance(clb_args, t.Mapping):
                    value = clb(**clb_args)
                elif isinstance(clb_args, t.Sequence) and not isinstance(
                    clb_args, (str, bytes)
                ):
                    value = clb(*clb_args)
                else:
                    value = clb(clb_args)
        except Exception as e:
            raise ValueError(f"Invalid callable: {value}") from e

        if isinstance(value, t.Callable):
            return value
        raise ValueError(f"Invalid callable: {value}")

    def __call__(self, *args, **kwargs):
        return self.root(*args, **kwargs)

    def __hash__(self) -> int:
        return hash(self.root)

    def __str__(self) -> str:
        return self._callable_to_string(self.root)

    def __repr__(self) -> str:
        return self.__piper_repr__()

    def __piper_repr__(self) -> str:
        return repr(self.root)


# This is defined here to make it picklable
def _identity_fn_helper(x):
    return x


class ItemValidationModel(PipelimeModel, extra="forbid"):
    """Item schema validation."""

    class_path: ItemType = Field(
        ...,
        description=(
            "The item class path. The default package `pipelime.item` can be omitted"
        ),
    )
    is_optional: bool = Field(
        True, description="Whether the item is required or optional."
    )
    is_shared: bool = Field(False, description="Whether the item is shared or not.")
    validator_: t.Optional[str] = Field(
        None,
        description=(
            "A class path to a callable accepting the item value and either returning "
            "a validated value or raising an exception in case of error."
        ),
        alias="validator",
    )

    _validator_callable: t.Callable = PrivateAttr()

    def __init__(self, **data):
        from pipelime.choixe.utils.imports import import_symbol

        super().__init__(**data)
        self._validator_callable = (
            import_symbol(self.validator_) if self.validator_ else _identity_fn_helper
        )

    def make_field(self, key_name: str):
        return (
            self.class_path.value,
            (
                pydantic.Field(default_factory=self.class_path.value, alias=key_name)
                if self.is_optional
                else pydantic.Field(..., alias=key_name)
            ),
        )

    def make_validator_method(self, field_name: str):
        import uuid

        # we need random names and dynamic function creation
        # to avoid reusing the same function name for validators
        # (yes, pydantic is really pedantic...)
        rnd_name = uuid.uuid1().hex

        _validator_wrapper = (
            "def validate_{}_fn(cls, v):\n".format(rnd_name)
            + "    if v.is_shared != {}:\n".format(self.is_shared)
            + "        raise ValueError(\n"
            + "            'Item must{}be shared.'\n".format(
                " not " if not self.is_shared else " "
            )
            + "        )\n"
            + "    return user_validator_{}(v)\n".format(rnd_name)
        )

        local_scope = {
            **globals(),
            f"user_validator_{rnd_name}": self._validator_callable,
        }
        exec(_validator_wrapper, local_scope)
        fn_helper = local_scope[f"validate_{rnd_name}_fn"]
        return pydantic.field_validator(field_name)(fn_helper)


class SampleValidationInterface(PipelimeModel, extra="forbid"):
    """Sample schema validation."""

    sample_schema: t.Union[
        t.Type[pydantic.BaseModel], str, t.Mapping[str, ItemValidationModel]
    ] = Field(
        ...,
        description=(
            "The sample schema to validate, ie, a mapping from sample keys to expected "
            "item types.\nThe schema can be a pydantic Model or a class path to a "
            "pydantic model to import, where fields' names are the sample keys, "
            "while fields' values are the item types. Otherwise, an explicit "
            "`key-name: ItemValidationModel` mapping must be provided."
        ),
    )
    ignore_extra_keys: bool = Field(
        True,
        description=(
            "When `sample_schema` is an explicit mapping, if `ignore_extra_keys` is "
            "True, unexpected keys are ignored. Otherwise an error is raised."
        ),
    )
    lazy: bool = Field(
        True, description="If True, samples will be validated only when accessed."
    )
    max_samples: int = Field(
        1,
        description=(
            "When the validation is NOT lazy, "
            "only the slice `[0:max_samples]` is checked. "
            "Set to 0 to check all the samples."
        ),
    )

    _schema_model: t.Optional[t.Type[pydantic.BaseModel]] = PrivateAttr(None)

    def _import_schema(self, schema_path: str):
        from pipelime.choixe.utils.imports import import_symbol

        imported_schema = import_symbol(schema_path)
        return imported_schema

    def _make_schema(self, schema_def: t.Mapping[str, ItemValidationModel]):
        def _safe_name(k):
            return f"{k}___"

        _item_map = {_safe_name(k): v.make_field(k) for k, v in schema_def.items()}
        _validators = {
            f"validate_{k}": v.make_validator_method(_safe_name(k))
            for k, v in schema_def.items()
        }

        return pydantic.create_model(
            "SampleSchema",
            __config__=ConfigDict(
                arbitrary_types_allowed=True,
                extra="ignore" if self.ignore_extra_keys else "forbid",
            ),
            __validators__=_validators,
            **_item_map,
        )

    @property
    def schema_model(self) -> t.Type[pydantic.BaseModel]:
        sm = self._schema_model
        if sm is None:
            if isinstance(self.sample_schema, str):
                sm = self._import_schema(self.sample_schema)
            elif isinstance(self.sample_schema, t.Mapping):
                sm = self._make_schema(self.sample_schema)
            else:
                sm = self.sample_schema

            if not issubclass(sm, pydantic.BaseModel):
                raise ValueError(f"`{self.sample_schema}` is not a pydantic model.")

            # cache the model for later use
            if self.lazy:
                self._schema_model = sm
        return sm

    def append_validator(self, sequence: "SamplesSequence") -> "SamplesSequence":
        return sequence.validate_samples(sample_schema=self)

    def as_pipe(self):
        return {"validate_samples": {"sample_schema": self.model_dump(by_alias=True)}}
