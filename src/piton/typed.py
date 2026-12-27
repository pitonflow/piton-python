"""Reads the input type of a workflow from the signatures of its steps.

A step that takes ``StepContext[Brief]`` says which input its workflow needs. Brief can be a
dataclass, a TypedDict or a Pydantic model.
"""

from __future__ import annotations

import collections.abc
import dataclasses
import enum
import functools
import inspect
import sys
import types
import typing
import uuid
from collections.abc import Callable
from datetime import date, datetime
from typing import Annotated, Any, ForwardRef, Literal, Union, get_args, get_origin, is_typeddict

_SCALARS: dict[Any, dict[str, Any]] = {
    str: {"type": "string"},
    int: {"type": "integer"},
    float: {"type": "number"},
    bool: {"type": "boolean"},
    type(None): {"type": "null"},
    datetime: {"type": "string", "format": "date-time"},
    date: {"type": "string", "format": "date"},
    uuid.UUID: {"type": "string", "format": "uuid"},
}
_LISTS = (list, collections.abc.Sequence)
_DICTS = (dict, collections.abc.Mapping)
# typing has these from Python 3.11 on.
_REQUIRED = getattr(typing, "Required", None)
_NOT_REQUIRED = getattr(typing, "NotRequired", None)


class InputError(ValueError):
    """An input does not fit the type that the steps of its workflow declare."""


def input_type(activity: Callable[..., Any], context: type) -> Any:
    """Return Brief if activity takes ``context[Brief]``, or None if it leaves the input open."""
    target = activity
    while isinstance(target, functools.partial):
        target = target.func
    if not inspect.isroutine(target):
        target = type(target).__call__
    options: dict[str, Any] = {}
    if sys.version_info >= (3, 14):
        import annotationlib

        options["annotation_format"] = annotationlib.Format.FORWARDREF
    try:
        params = list(inspect.signature(activity, **options).parameters.values())
    except (TypeError, ValueError):
        return None
    if not params:
        return None

    found = params[0].annotation
    if isinstance(found, ForwardRef):
        found = found.__forward_arg__
    if isinstance(found, str):
        text = found
        try:
            found = eval(text, getattr(inspect.unwrap(target), "__globals__", {}))
        except Exception as exc:
            if f"{context.__name__}[" in text:
                raise _unresolved(target, text) from exc
            return None
    if get_origin(found) is not context:
        return None
    (declared,) = get_args(found)
    if isinstance(declared, (ForwardRef, str)):
        raise _unresolved(target, declared)
    if declared is Any or declared in _DICTS or get_origin(declared) in _DICTS:
        return None
    if not (dataclasses.is_dataclass(declared) or is_typeddict(declared) or _is_model(declared)):
        raise TypeError(
            f"piton: {_name(target)} declares its input as {_name(declared)}. "
            "Use a dataclass, a TypedDict or a Pydantic model."
        )
    return declared


def schema(tp: Any) -> dict[str, Any]:
    """Return the JSON Schema of an input type."""
    if _is_model(tp):
        return _registration_schema(tp.model_json_schema())
    return _schema(tp, _name(tp), ())


def _registration_schema(node: Any, *, field: bool = False) -> Any:
    """Keep Pydantic validation rules and field descriptions, omitting model docs and defaults."""
    if isinstance(node, list):
        return [_registration_schema(item) for item in node]
    if not isinstance(node, dict):
        return node
    out = {}
    for key, value in node.items():
        if key == "default" or (key == "description" and not field):
            continue
        # These maps contain user-defined names, including "default" and "description".
        if key in ("properties", "$defs", "definitions", "patternProperties", "dependentSchemas"):
            out[key] = {
                name: _registration_schema(child, field=key == "properties")
                for name, child in value.items()
            }
        elif key in ("enum", "const", "example", "examples", "discriminator", "dependentRequired"):
            # Literal data and mappings are not schema nodes.
            out[key] = value
        else:
            out[key] = _registration_schema(value)
    return out


def parse(tp: Any, value: Any, *, strict: bool = False) -> Any:
    """Turn a decoded JSON value into tp. With strict, a field that tp lacks is an error."""
    if _is_model(tp):
        try:
            return tp.model_validate(value)
        except ValueError as exc:
            # str(exc) would repeat the values, and errors are stored readable.
            problems = exc.errors(include_input=False, include_url=False)  # type: ignore[attr-defined]
            text = (
                ".".join(map(str, p["loc"])) + ": " + p["msg"] if p["loc"] else p["msg"]
                for p in problems
            )
            raise InputError("; ".join(text)) from None
    return _parse(tp, value, "", strict)


def to_json(value: Any) -> Any:
    """Turn an instance of an input type into plain JSON data."""
    if _is_model(type(value)):
        return value.model_dump(mode="json", by_alias=True)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: to_json(getattr(value, f.name)) for f in dataclasses.fields(value) if f.init
        }
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {k: to_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_json(v) for v in value]
    return value


def _schema(tp: Any, path: str, parents: tuple[Any, ...]) -> dict[str, Any]:
    tp, description = _unwrap(tp)
    out = _bare_schema(tp, path, parents)
    return {**out, "description": description} if description else out


def _bare_schema(tp: Any, path: str, parents: tuple[Any, ...]) -> dict[str, Any]:
    origin, args = get_origin(tp), get_args(tp)
    if tp is Any or tp is object:
        return {}
    if tp in _SCALARS:
        return dict(_SCALARS[tp])
    if tp in _LISTS or origin in _LISTS:
        items = _schema(args[0], f"{path}[]", parents) if args else {}
        return {"type": "array", "items": items} if items else {"type": "array"}
    if tp in _DICTS or origin in _DICTS:
        if args and args[0] is not str:
            raise TypeError(f"piton: {path}: the keys of a dict must be str")
        values = _schema(args[1], f"{path}[]", parents) if args else {}
        return {"type": "object", "additionalProperties": values} if values else {"type": "object"}
    if origin in (Union, types.UnionType):
        options = [_schema(arg, path, parents) for arg in args]
        if all(option.keys() == {"type"} for option in options):
            return {"type": [option["type"] for option in options]}
        return {"anyOf": options}
    if origin is Literal:
        return {"enum": list(args)}
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        return {"enum": [member.value for member in tp]}
    if not (dataclasses.is_dataclass(tp) or is_typeddict(tp)):
        hint = " Make the whole input a Pydantic model." if _is_model(tp) else ""
        raise TypeError(f"piton: {path}: {_name(tp)} is not supported as an input type.{hint}")
    if tp in parents:
        raise TypeError(f"piton: {path}: {_name(tp)} contains itself, which is not supported")

    properties: dict[str, Any] = {}
    required = []
    for name, (field_type, needed) in _fields(tp).items():
        properties[name] = _schema(field_type, f"{path}.{name}", (*parents, tp))
        if needed:
            required.append(name)
    out: dict[str, Any] = {
        "type": "object",
        "title": tp.__name__,
        "properties": properties,
        "additionalProperties": False,
    }
    if required:
        out["required"] = required
    return out


def _fields(tp: Any) -> dict[str, tuple[Any, bool]]:
    """Return each field type and whether it is required."""
    try:
        hints = typing.get_type_hints(tp, include_extras=True)
    except NameError as exc:
        raise _unresolved(tp, exc.name) from exc
    if is_typeddict(tp):
        required = _required_keys(tp, hints)
        return {name: (hint, name in required) for name, hint in hints.items()}
    out = {}
    for field in dataclasses.fields(tp):
        if not field.init:
            continue
        needed = (
            field.default is dataclasses.MISSING and field.default_factory is dataclasses.MISSING
        )
        out[field.name] = (hints[field.name], needed)
    return out


def _required_keys(tp: Any, hints: dict[str, Any]) -> set[str]:
    # __required_keys__ ignores NotRequired under "from __future__ import annotations".
    required = set(tp.__required_keys__)
    for name, hint in hints.items():
        while get_origin(hint) is Annotated:
            hint = get_args(hint)[0]
        marker = get_origin(hint)
        if marker is not None and marker is _NOT_REQUIRED:
            required.discard(name)
        elif marker is not None and marker is _REQUIRED:
            required.add(name)
    return required


def _parse(tp: Any, value: Any, path: str, strict: bool) -> Any:
    tp, _ = _unwrap(tp)
    origin, args = get_origin(tp), get_args(tp)
    if tp is Any or tp is object:
        return value
    if tp in _SCALARS:
        return _parse_scalar(tp, value, path)
    if tp in _LISTS or origin in _LISTS:
        if not isinstance(value, list):
            raise _mismatch(path, "a list", value)
        if not args:
            return value
        return [_parse(args[0], v, f"{path}[{i}]", strict) for i, v in enumerate(value)]
    if tp in _DICTS or origin in _DICTS:
        if not isinstance(value, dict):
            raise _mismatch(path, "an object", value)
        return {
            k: _parse(args[1], v, _join(path, k), strict) if args else v for k, v in value.items()
        }
    if origin in (Union, types.UnionType):
        problems = []
        for arg in args:
            try:
                return _parse(arg, value, path, strict)
            except InputError as exc:
                problems.append(str(exc))
        # "expected null" does not help whoever got an optional field wrong.
        raise InputError(next((p for p in problems if "expected null" not in p), problems[0]))
    if origin is Literal:
        if not any(value == arg and type(value) is type(arg) for arg in args):
            raise _mismatch(path, "one of " + ", ".join(map(repr, args)), value)
        return value
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        try:
            return tp(value)
        except ValueError:
            options = ", ".join(repr(member.value) for member in tp)
            raise _mismatch(path, f"one of {options}", value) from None

    if not isinstance(value, dict):
        raise _mismatch(path, "an object", value)
    fields = _fields(tp)
    problems = [
        f"{_join(path, name)}: missing"
        for name, (_, needed) in fields.items()
        if needed and name not in value
    ]
    if strict:
        problems += [f"{_join(path, name)}: unknown field" for name in value if name not in fields]
    if problems:
        raise InputError("; ".join(problems))
    parsed = {
        name: _parse(field_type, value[name], _join(path, name), strict)
        for name, (field_type, _) in fields.items()
        if name in value
    }
    if is_typeddict(tp):
        return parsed
    try:
        return tp(**parsed)
    except (TypeError, ValueError) as exc:  # from __post_init__
        raise InputError(f"{path or _name(tp)}: {exc}") from exc


def _parse_scalar(tp: Any, value: Any, path: str) -> Any:
    if tp in (datetime, date, uuid.UUID):
        if isinstance(value, str):
            try:
                if tp is uuid.UUID:
                    return uuid.UUID(value)
                # Python 3.10 does not know the suffix Z.
                return tp.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            except ValueError:
                pass
        raise _mismatch(path, f"a {tp.__name__} as text", value)
    # JSON has one kind of number, and bool is an int in Python.
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    if tp is float and number:
        return float(value)
    if tp is int and number and value == value // 1:
        return int(value)
    if tp not in (int, float) and isinstance(value, tp):
        return value
    raise _mismatch(path, _SCALARS[tp]["type"], value)


def _unwrap(tp: Any) -> tuple[Any, str]:
    """Strip Annotated, NewType and the like. A string in Annotated describes the field."""
    description = ""
    while True:
        origin = get_origin(tp)
        if origin is Annotated:
            tp, *extras = get_args(tp)
            description = description or next((e for e in extras if isinstance(e, str)), "")
        elif origin is not None and origin in (_REQUIRED, _NOT_REQUIRED):
            (tp,) = get_args(tp)
        elif hasattr(tp, "__supertype__"):
            tp = tp.__supertype__
        else:
            return tp, description


def _is_model(tp: Any) -> bool:
    return isinstance(tp, type) and hasattr(tp, "model_json_schema")


def _name(tp: Any) -> str:
    return getattr(tp, "__qualname__", None) or getattr(tp, "__name__", None) or repr(tp)


def _join(path: str, name: str) -> str:
    return f"{path}.{name}" if path else name


def _mismatch(path: str, expected: str, value: Any) -> InputError:
    # Name the kind of value only. The value may be secret, and errors are stored readable.
    got = "null" if value is None else type(value).__name__
    return InputError(f"{path or 'input'}: expected {expected}, got {got}")


def _unresolved(owner: Any, name: Any) -> TypeError:
    if isinstance(name, ForwardRef):
        name = name.__forward_arg__
    return TypeError(
        f"piton: {_name(owner)}: cannot find the type {name}. "
        "Define it at the top level of the module, outside of functions and TYPE_CHECKING."
    )
