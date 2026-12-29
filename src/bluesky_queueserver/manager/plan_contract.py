"""Input schema discovery and worker argument binding for contracted plans."""

import inspect
import re
from dataclasses import dataclass
from types import SimpleNamespace
from typing import get_type_hints

_DEVICE_NAME = re.compile(r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*", re.ASCII)
_UNSET = object()


@dataclass(frozen=True, init=False)
class DeviceRef:
    """Mark a device-valued input, optionally restricting it to exact catalog names."""

    names: tuple[str, ...]

    def __init__(self, *names):
        if any(type(n) is not str or not _DEVICE_NAME.fullmatch(n) for n in names):
            raise ValueError("DeviceRef accepts only exact device names")
        if len(set(names)) != len(names):
            raise ValueError("Duplicate device names in DeviceRef")
        object.__setattr__(self, "names", names)

    def __get_pydantic_core_schema__(self, source_type, handler):
        from pydantic_core import core_schema

        if not isinstance(source_type, type):
            raise ValueError("DeviceRef requires a device class")
        wire = handler(str)
        if wire.get("metadata", {}).get("qserver_device"):
            raise ValueError("Duplicate DeviceRef markers")

        def bind(name, info):
            resolve = (info.context or {}).get("resolve_device")
            return name if resolve is None else resolve(source_type, name)

        if self.names:
            wire = core_schema.literal_schema(list(self.names))
        return core_schema.with_info_after_validator_function(bind, wire, metadata={"qserver_device": True})

    def __get_pydantic_json_schema__(self, schema, handler):
        field = handler(schema)
        # Offer a picker for named choices, including a single allowed name.
        if "const" in field:
            field["enum"] = [field.pop("const")]
        return {**field, "x-queueserver-device": True}


def _input_model(fn):
    """Create a model of keyword inputs, without resolving the return annotation."""
    from pydantic import ConfigDict, Field, create_model
    from pydantic.fields import FieldInfo
    from pydantic_core import PydanticSerializationError, to_jsonable_python

    # Pydantic's generate_arguments_schema looks in the module namespace, which may
    # not contain types defined in a QueueServer startup file. Resolve only the inputs
    # in the plan's own globals so an unrelated return annotation can't block discovery.
    # This is why we have a custom signature inspection here, rather than depending on
    # the experimental API `generate_arguments_schema` offered by Pydantic.
    params = inspect.signature(fn).parameters
    inputs = SimpleNamespace(
        __annotations__={p.name: p.annotation for p in params.values() if p.annotation is not p.empty}
    )
    try:
        hints = get_type_hints(inputs, globalns=inspect.unwrap(fn).__globals__, include_extras=True)
    except NameError as ex:
        raise ValueError(f"Unresolved input annotation on {fn.__qualname__}: {ex}") from ex
    fields = {}
    for name, param in params.items():
        if param.kind not in (param.POSITIONAL_OR_KEYWORD, param.KEYWORD_ONLY):
            raise ValueError(f"Parameter {name!r} must accept a named argument")
        if name not in hints:
            raise ValueError(f"Parameter {name!r} requires an input annotation")
        declared = FieldInfo.from_annotation(hints[name])
        if (
            not declared.is_required()
            or isinstance(param.default, FieldInfo)
            or any(
                alias is not None
                for alias in (declared.alias, declared.validation_alias, declared.serialization_alias)
            )
        ):
            raise ValueError(f"Parameter {name!r}: names and defaults must come from the plan signature")
        if param.default is param.empty:
            fields[name] = (hints[name], ...)
        else:
            # The worker only forwards supplied arguments. Don't make Pydantic
            # copy or validate an omitted plan default (it may be a live device).
            try:
                extra = {"default": to_jsonable_python(param.default)}
            except PydanticSerializationError:
                extra = None  # Optional Python defaults need not have a JSON representation.
            fields[name] = (
                hints[name],
                Field(
                    default_factory=lambda value=param.default: value,
                    validate_default=False,
                    json_schema_extra=extra,
                ),
            )

    model = create_model(
        f"{fn.__name__}Inputs", __config__=ConfigDict(extra="forbid"), __module__=fn.__module__, **fields
    )
    if model.model_fields.keys() != fields.keys():
        raise ValueError("Plan parameter names must be valid Pydantic field names")
    return model


@dataclass(frozen=True)
class _PlanContract:
    model: type
    schema: dict
    version: str | None


def plan_contract(fn=None, /, *, version=_UNSET):
    """Publish the plan's input schema and bind queued arguments in the worker. Direct calls are unchanged."""
    if version is not _UNSET and (type(version) is not str or not version):
        raise ValueError("input_schema_version must be a nonempty string")

    def decorate(plan):
        if hasattr(plan, "_qserver_plan_contract"):
            raise ValueError("Duplicate plan_contract declaration")
        model = _input_model(plan)
        plan._qserver_plan_contract = _PlanContract(
            model, model.model_json_schema(), None if version is _UNSET else version
        )
        return plan

    return decorate if fn is None else decorate(fn)
