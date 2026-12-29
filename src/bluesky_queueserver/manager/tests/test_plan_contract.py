import inspect
import json
import shutil
import subprocess
from enum import Enum
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID
from xml.etree import ElementTree

import jsonschema
import pytest
import yaml
from bluesky.protocols import Readable
from ophyd import Device
from ophyd_async.core import Device as AsyncDevice
from pydantic import BaseModel, Field, ValidationError

from bluesky_queueserver import DeviceRef, plan_contract
from bluesky_queueserver.manager.gen_lists import gen_list_of_plans_and_devices
from bluesky_queueserver.manager.profile_ops import (
    bind_plan_arguments,
    existing_plans_and_devices_from_nspace,
    filter_plan_description,
    prepare_plan,
    validate_plan,
)

from .common import (
    _user,
    _user_group,
    append_code_to_last_startup_file,
    condition_environment_created,
    condition_queue_processing_finished,
    copy_default_profile_collection,
    re_manager_cmd,  # noqa: F401
    wait_for_condition,
    zmq_request,
)


def test_unmarked_input_schema_does_not_change_ordinary_plan_validation():
    def acquire(count: int):
        yield count

    plans, *_ = existing_plans_and_devices_from_nspace(nspace={"acquire": acquire})
    desc = plans["acquire"]
    desc["input_schema"] = {"type": "object", "properties": {"count": {}}, "required": []}
    for kwargs in ({}, {"count": "not an integer"}):
        valid, _ = validate_plan({"name": "acquire", "kwargs": kwargs}, allowed_plans=plans, allowed_devices={})
        assert not valid
    with pytest.raises(TypeError, match="missing a required argument"):
        bind_plan_arguments(plan_args=[], plan_kwargs={}, plan_parameters=desc)

    filtered = filter_plan_description(desc, allowed_plans=plans, allowed_devices={})
    filtered["input_schema"]["required"].append("count")
    assert desc["input_schema"]["required"] == []


def test_device_ref_requires_permission_for_the_exact_component():
    from ophyd.sim import motor

    @plan_contract
    def measure(detector: Annotated[Readable, DeviceRef()]):
        yield detector

    ns = {"motor": motor, "measure": measure}
    plans, _, functions, devices = existing_plans_and_devices_from_nspace(nspace=ns, max_depth=2)

    def prepare(key, description):
        return prepare_plan(
            {"name": "measure", "kwargs": {"detector": key}, "user_group": "users"},
            plans_in_nspace=functions,
            devices_in_nspace=devices,
            allowed_plans={"users": plans},
            allowed_devices={"users": {"motor": description}},
            nspace=ns,
        )

    with pytest.raises(ValidationError, match="not permitted"):
        prepare("motor.readback", {})
    root = {"excluded": True, "components": {"readback": {}}}
    with pytest.raises(ValidationError, match="not permitted"):
        prepare("motor", root)
    assert prepare("motor.readback", root)["args"][0] is motor.readback


def test_contract_does_not_wrap_or_bind():
    def plan(det: Annotated[Readable, DeviceRef("det2", "det1.child")], label: str = "det2", *, on: bool = False):
        yield det, label, on

    signature = inspect.signature(plan)
    decorated = plan_contract(version="02")(plan)
    assert decorated is plan
    assert inspect.signature(decorated) == signature
    det = object()
    assert list(decorated(det)) == [(det, "det2", False)]
    contract = decorated._qserver_plan_contract
    assert contract.version == "02"
    validator = jsonschema.Draft202012Validator(contract.schema)
    assert validator.is_valid({"det": "det1.child"})
    assert not validator.is_valid({})
    assert not validator.is_valid({"det": "det1"})
    assert not validator.is_valid({"det": "det2", "other": 4})


def test_scalar_metadata_and_signature_defaults():
    @plan_contract
    def scan(n: Annotated[int, Field(title="Count", ge=1, le=3)], *, delay: float = 0.5) -> "Missing":  # noqa: F821
        yield n, delay

    contract = scan._qserver_plan_contract
    assert contract.version is None
    schema = contract.schema
    assert schema["properties"]["n"] == {"type": "integer", "minimum": 1, "maximum": 3, "title": "Count"}
    assert schema["properties"]["delay"]["default"] == 0.5
    assert contract.model.model_validate({"n": "2"}).model_dump() == {"n": 2, "delay": 0.5}
    assert schema["required"] == ["n"]


def _compile(hint, default=inspect.Parameter.empty):
    def plan(x):
        yield x

    plan.__annotations__["x"] = hint
    if default is not inspect.Parameter.empty:
        plan.__defaults__ = (default,)
    return plan_contract(plan)


@pytest.mark.parametrize("device", [Readable, Device, AsyncDevice])
def test_device_type_without_choices(device):
    from pydantic import PydanticSchemaGenerationError

    with pytest.raises(PydanticSchemaGenerationError):
        _compile(device)
    plan = _compile(Annotated[device, DeviceRef()])
    field = plan._qserver_plan_contract.schema["properties"]["x"]
    assert field["type"] == "string" and "enum" not in field


def test_enum_and_literal_wire_schema():
    class Mode(Enum):
        quick = "rapid"
        slow = "slow"

    @plan_contract
    def scan(mode: Mode = Mode.quick, *, count: Literal[1, 3], enabled: Literal[True]):
        yield mode, count, enabled

    schema = scan._qserver_plan_contract.schema
    assert schema["$defs"]["Mode"]["enum"] == ["rapid", "slow"]
    assert schema["properties"]["mode"]["default"] == "rapid"
    wire = {"count": 3, "enabled": True}
    validator = jsonschema.Draft202012Validator(schema)
    assert validator.is_valid(wire)
    assert not validator.is_valid(dict(wire, mode="unknown"))
    assert not validator.is_valid(dict(wire, count=2))
    assert not validator.is_valid(dict(wire, enabled=False))
    assert scan._qserver_plan_contract.model.model_validate(wire).mode is Mode.quick
    assert scan._qserver_plan_contract.model.model_validate(dict(wire, mode="slow")).mode is Mode.slow


@pytest.mark.parametrize("names", [("det1", "det1"), ("det.*",), (":?.*",), ("det1.",), (4,)])
def test_invalid_device_names(names):
    with pytest.raises(ValueError, match="DeviceRef|device names"):
        DeviceRef(*names)


@pytest.mark.parametrize(
    "hint",
    [Annotated[list[Readable], DeviceRef("det1")], Annotated[Readable, DeviceRef("det1"), DeviceRef("det2")]],
)
def test_invalid_device_metadata(hint):
    with pytest.raises(ValueError):
        _compile(hint)


def test_reused_nested_device_schema_and_native_binding():
    fake_schema = {"x-queueserver-device": True}
    Detector = Annotated[Readable, DeviceRef("det")]

    class Exposure(BaseModel):
        detectors: dict[str, list[Detector | None]]
        label: str = Field(examples=[fake_schema])

    @plan_contract
    def scan(first: Exposure, second: Exposure):
        yield first, second

    schema = scan._qserver_plan_contract.schema
    fields = schema["$defs"]["Exposure"]["properties"]
    element = fields["detectors"]["additionalProperties"]["items"]
    assert element["anyOf"][0]["enum"] == ["det"]
    assert fields["label"]["examples"] == [fake_schema]
    wire = {"detectors": {"group": [None, "det"]}, "label": "det"}
    inputs = {"first": wire, "second": wire}
    model = scan._qserver_plan_contract.model
    assert model.model_validate(inputs).first.detectors == wire["detectors"]
    live = object()

    def resolve(device_type, name):
        assert (device_type, name) == (Readable, "det")
        return live

    bound = model.model_validate(inputs, context={"resolve_device": resolve})
    assert bound.first.detectors == bound.second.detectors == {"group": [None, live]}
    assert bound.first.label == "det"

    def denied(*args):
        raise ValueError("device not permitted")

    with pytest.raises(ValidationError) as exc:
        model.model_validate(inputs, context={"resolve_device": denied})
    assert exc.value.errors()[0]["loc"] == ("first", "detectors", "group", 1)


def test_nested_defaults_remain_model_owned():
    from ophyd.sim import det1, det2

    Ref = Annotated[Readable, DeviceRef()]
    calls = []

    def factory():
        calls.append("factory")
        return [det1]

    class Step(BaseModel):
        detector: Ref = Field(default_factory=lambda: det1)
        monitors: list[Ref] = Field(default_factory=factory)

    contract = _compile(list[Step])._qserver_plan_contract
    assert not calls  # No factory is invoked for discovery or schema publication.

    def resolve(device_type, key):
        assert key == "det2"  # Omitted selections never reach the resolver.
        return det2

    first, second = contract.model.model_validate(
        {"x": [{}, {"detector": "det2", "monitors": []}]}, context={"resolve_device": resolve}
    ).x
    assert first.detector is det1 and first.monitors == [det1]
    assert second.detector is det2 and second.monitors == []
    assert calls == ["factory"]


def test_recursive_device_declaration_with_empty_factory():
    class Node(BaseModel):
        detector: Annotated[Readable, DeviceRef("det")] | None = None
        children: list["Node"] = Field(default_factory=list)

    contract = _compile(Node)._qserver_plan_contract
    detector = object()
    context = {"resolve_device": lambda *args: detector}
    wire = {"x": {"children": [{"detector": "det"}]}}
    assert jsonschema.Draft202012Validator(contract.schema).is_valid(wire)
    root = contract.model.model_validate(wire, context=context).x
    assert root.detector is None and root.children[0].detector is detector


def test_device_aliases_and_nested_wire_names():
    from ophyd.sim import det1, det2
    from typing_extensions import TypeAliasType

    Detector = TypeAliasType("Detector", Annotated[Readable, DeviceRef()])

    class Settings(BaseModel):
        detector: Detector = Field(alias="sensor")

    @plan_contract
    def acquire(first: Detector, second: Detector, settings: Settings):
        yield first, second, settings

    ns = {"det1": det1, "det2": det2, "acquire": acquire}
    plans, *_ = existing_plans_and_devices_from_nspace(nspace=ns, max_depth=1)
    view = filter_plan_description(plans["acquire"], allowed_plans=None, allowed_devices={"det2": {}})
    validator = jsonschema.Draft202012Validator(view["input_schema"])
    wire = {"first": "det2", "second": "det2", "settings": {"sensor": "det2"}}
    assert validator.is_valid(wire)
    assert acquire._qserver_plan_contract.model.model_validate(wire).settings.detector == "det2"
    assert validator.is_valid(dict(wire, settings={"sensor": "det1"}))
    assert view["input_schema"] == acquire._qserver_plan_contract.model.model_json_schema()
    optional = _compile(Detector, det1)._qserver_plan_contract
    assert "x" not in optional.schema.get("required", [])
    assert "default" not in optional.schema["properties"]["x"]
    assert optional.model.model_validate({}).x is det1


@pytest.mark.parametrize("version", [None, 0, "", False])
def test_invalid_version(version):
    with pytest.raises(ValueError, match="nonempty string"):
        plan_contract(version=version)


def test_combined_field_metadata_and_nested_model():
    class Exposure(BaseModel):
        repetitions: int

    @plan_contract
    def scan(exposure: Exposure, counts: Annotated[list[int], Field(min_length=1), Field(max_length=3)]):
        yield exposure, counts

    schema = scan._qserver_plan_contract.schema
    validator = jsonschema.Draft202012Validator(schema)
    assert schema["properties"]["exposure"]["$ref"] == "#/$defs/Exposure"
    assert validator.is_valid({"exposure": {"repetitions": 2}, "counts": [1]})
    for counts in ([], [1, 2, 3, 4]):
        assert not validator.is_valid({"exposure": {"repetitions": 2}, "counts": counts})
    bound = scan._qserver_plan_contract.model.model_validate({"exposure": {"repetitions": "2"}, "counts": ["1"]})
    assert bound.exposure == Exposure(repetitions=2) and bound.counts == [1]


@pytest.mark.parametrize("fn", [lambda x, /: x, lambda *args: args, lambda **kwargs: kwargs, lambda x: x])
def test_unsupported_signatures(fn):
    with pytest.raises(ValueError, match="Parameter"):
        plan_contract(fn)


# Validation schema from bluesky-manifest ff9d1463 (describe_plan -> PlanDescription ->
# call_model.model_json_schema); the producer's plan title is not part of validation.
_MANIFEST_SCHEMA = {
    "additionalProperties": False,
    "properties": {
        "npts": {"minimum": 1, "title": "Npts", "type": "integer"},
        "delay": {"default": 0, "title": "Delay", "type": "number"},
    },
    "required": ["npts"],
    "type": "object",
}

# A standalone JS consumer of the numeric input schema. No QueueServer client,
# Python signature parser, DOM emulator or npm package is required.
_RENDER = r"""
const fs = require('node:fs');
const {schema, entries} = JSON.parse(fs.readFileSync(0, 'utf8'));
const escape = s => String(s).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');
const kwargs = {};
const fields = Object.entries(schema.properties).map(([name, {type, minimum, default: fallback}]) => {
    if (!['integer', 'number'].includes(type)) throw new Error('Unsupported field: ' + name);
    const required = schema.required.includes(name);
    const step = type === 'integer' ? '1' : 'any';
    const value = entries[name] ?? '';
    if (value !== '') kwargs[name] = Number(value);
    else if (required) throw new Error('Missing ' + name);
    const hint = fallback === undefined ? '' : ` placeholder="${escape(fallback)}"`;
    const min = minimum === undefined ? '' : ` min="${escape(minimum)}"`;
    return `<label>${escape(name)}<input name="${escape(name)}" type="number" step="${step}"${min}` +
           ` value="${escape(value)}"${required ? ' required="required"' : ''}${hint}/></label>`;
});
console.log(JSON.stringify({html: '<fieldset>' + fields.join('') + '</fieldset>', kwargs}));
"""


def _request(method, params=None):
    response, err = zmq_request(method, params=params)
    assert not err, err
    assert response["success"], response
    return response


def test_plan_contract_to_queue(tmp_path, re_manager_cmd):  # noqa: F811
    profile = copy_default_profile_collection(tmp_path)
    observations = tmp_path / "selected-detectors.txt"
    append_code_to_last_startup_file(
        profile,
        f"\nobservations = {str(observations)!r}\n"
        + """
from enum import Enum
from typing import Annotated, Literal
from typing_extensions import TypeAliasType
from bluesky.protocols import Readable
from ophyd.sim import SynAxis
from pydantic import BaseModel, Field
from bluesky_queueserver import DeviceRef, plan_contract

@plan_contract
def contract_count(npts: Annotated[int, Field(ge=1)], delay: float = 0.0):
    assert type(npts) is int and delay == 0.0
    yield from count([det1], num=npts, delay=delay)

class Mode(Enum):
    slow = 1
    fast = 2

class DerivedAxis(SynAxis):
    pass

contract_axis = DerivedAxis(name="contract_axis")

@plan_contract
def contract_typed(
    source: Annotated[Readable, DeviceRef()], axis: Annotated[SynAxis, DeviceRef()],
    subset: Annotated[SynAxis, DeviceRef("contract_axis")], mode: Mode, channel: Literal["left", "right"],
):
    assert source is det1 and axis is motor and subset is contract_axis
    assert mode is Mode.fast and channel == "right", "unexpected plan body arguments"
    yield from count([source])

Detector = TypeAliasType("Detector", Annotated[Readable, DeviceRef("det2", "det1")])

@plan_contract(version="2")
def contract_read(detector: Detector, expected: str):
    assert detector is {"det1": det1, "det2": det2}[expected]
    yield from count([detector])

@plan_contract
def contract_default(detector: Annotated[Readable, DeviceRef("det1", "det2")] = det1):
    assert detector is det1 or detector is det2
    with open(observations, "a") as stream:
        print("det1" if detector is det1 else "det2", file=stream)
    yield from count([detector])

class Step(BaseModel):
    detector: Annotated[Readable, DeviceRef("det1", "det2")]
    label: str
    axis: Annotated[SynAxis, DeviceRef()]

@plan_contract
def contract_recipe(
    steps: list[Step], monitors: dict[str, list[Annotated[Readable, DeviceRef()] | None]], note: str,
):
    # Any entry into the plan body leaves a run UID, even if binding gave us incorrect arguments.
    yield from count([det1])
    first, second = steps
    assert isinstance(first, Step) and isinstance(second, Step)
    assert first.detector is det1 and second.detector is det2
    assert first.axis is motor and second.axis is motor
    assert first.label == "motor" and second.label == "det1" and note == "det2"
    assert monitors["det2"][0] is det1 and monitors["det2"][1] is None
""",
    )
    permissions = Path(profile) / "user_group_permissions.yaml"
    rules = yaml.safe_load(permissions.read_text())
    recipe_groups = {
        "first": ["det1", "motor"],
        "second": ["det2"],
        "neither": ["motor"],
        "recipe": ["det1", "det2", "motor"],
    }
    for group, devices in recipe_groups.items():
        rules["user_groups"][group] = {
            "allowed_plans": ["contract_read", "contract_recipe", "contract_default"],
            "allowed_devices": devices,
        }
    for group, devices in (("typed", ["det1", "motor", "contract_axis"]), ("no_axis", ["det1"])):
        rules["user_groups"][group] = {"allowed_plans": ["contract_typed"], "allowed_devices": devices}
    permissions.write_text(yaml.safe_dump(rules))
    gen_list_of_plans_and_devices(startup_dir=profile, file_dir=profile, overwrite=True)
    re_manager_cmd(["--startup-dir", profile, "--update-existing-plans-devices", "ENVIRONMENT_OPEN"])

    def allowed_plans():
        return {
            group: _request("plans_allowed", {"user_group": group})["plans_allowed"]
            for group in (_user_group, *recipe_groups, "typed", "no_axis")
        }

    offline = allowed_plans()
    _request("environment_open")
    assert wait_for_condition(time=10, condition=condition_environment_created)
    live = allowed_plans()
    recipe = {
        "steps": [
            {"detector": "det1", "label": "motor", "axis": "motor"},
            {"detector": "det2", "label": "det1", "axis": "motor"},
        ],
        "monitors": {"det2": ["det1", None]},
        "note": "det2",
    }
    for group in (*recipe_groups, "typed", "no_axis"):
        for name, description in live[group].items():
            assert description["input_schema"] == offline[group][name]["input_schema"]
            assert description["input_schema"] == live[_user_group][name]["input_schema"]

    schema = live["recipe"]["contract_recipe"]["input_schema"]
    fields = schema["properties"]
    assert fields["steps"]["items"]["$ref"] == "#/$defs/Step"
    step = schema["$defs"]["Step"]["properties"]
    assert step["detector"]["enum"] == ["det1", "det2"] and step["detector"]["x-queueserver-device"]
    choices = fields["monitors"]["additionalProperties"]["items"]["anyOf"]
    monitor = next(choice for choice in choices if choice.get("x-queueserver-device"))
    for leaf in (monitor, step["axis"]):
        assert leaf["type"] == "string" and leaf["x-queueserver-device"] and "enum" not in leaf
    for plain in (step["label"], fields["note"]):
        assert plain["type"] == "string" and "enum" not in plain and "x-queueserver-device" not in plain
    assert jsonschema.Draft202012Validator(schema).is_valid(recipe)

    schema = live["typed"]["contract_typed"]["input_schema"]
    fields = schema["properties"]
    for name in ("source", "axis"):
        leaf = fields[name]
        assert leaf["type"] == "string" and leaf["x-queueserver-device"] and "enum" not in leaf
    assert fields["subset"]["enum"] == ["contract_axis"]
    validator = jsonschema.Draft202012Validator(schema)
    arguments = dict(source="det1", axis="motor", subset="contract_axis", mode=2, channel="right")
    assert validator.is_valid(arguments)
    assert validator.is_valid(dict(arguments, mode=1, channel="left"))
    assert not validator.is_valid(dict(arguments, mode=3))
    assert not validator.is_valid(dict(arguments, channel="middle"))
    for group in recipe_groups:
        desc = live[group]["contract_read"]
        assert desc["input_schema_version"] == offline[group]["contract_read"]["input_schema_version"] == "2"
        assert desc["input_schema"]["$defs"]["Detector"]["enum"] == ["det2", "det1"]
    schema = live["neither"]["contract_default"]["input_schema"]
    validator = jsonschema.Draft202012Validator(schema)
    assert validator.is_valid({}) and validator.is_valid({"detector": "det1"})
    assert schema["properties"]["detector"]["enum"] == ["det1", "det2"]
    plans = live[_user_group]
    assert "input_schema_version" not in plans["count"] and "input_schema" not in plans["count"]
    assert "input_schema_version" not in plans["contract_count"]
    live_schema = plans["contract_count"]["input_schema"]
    assert live_schema == offline[_user_group]["contract_count"]["input_schema"]
    manifest_schema = _MANIFEST_SCHEMA
    for schema in (manifest_schema, live_schema):
        validator = jsonschema.Draft202012Validator(schema)
        assert validator.is_valid({"npts": 1}) and validator.is_valid({"npts": 2, "delay": 0.25})
        assert not validator.is_valid({"npts": 0}) and not validator.is_valid({})
        assert schema["properties"]["delay"]["default"] == 0.0

    # Exercise the queue/worker even on Python-only CI; also exercise an independent input
    # renderer wherever a JS runtime is available. Blank optional inputs must stay omitted.
    kwargs = {"npts": 1}
    runtime = shutil.which("node") or shutil.which("bun")
    if runtime:
        rendered = json.loads(
            subprocess.run(
                [runtime, "-e", _RENDER],
                input=json.dumps({"schema": live_schema, "entries": {"npts": "1"}}),
                text=True,
                capture_output=True,
                check=True,
                timeout=10,
            ).stdout
        )
        fields = {e.attrib["name"]: e.attrib for e in ElementTree.fromstring(rendered["html"]).iter("input")}
        assert fields["npts"]["required"] and fields["npts"]["step"] == "1"
        assert fields["npts"]["min"] == "1"
        assert "required" not in fields["delay"] and fields["delay"]["value"] == ""
        assert float(fields["delay"]["placeholder"]) == 0.0
        assert rendered["kwargs"] == kwargs
        kwargs = rendered["kwargs"]

    submissions = [(_user_group, "contract_count", kwargs)] + [
        (group, "contract_read", {"detector": name, "expected": name})
        for group, name in (("first", "det1"), ("second", "det2"))
    ]
    submissions.append(("typed", "contract_typed", arguments))
    submissions.append(("recipe", "contract_recipe", recipe))
    submissions.extend(
        [
            ("second", "contract_default", {}),
            ("second", "contract_default", {"detector": "det2"}),
            ("neither", "contract_default", {}),
        ]
    )
    submissions.append((_user_group, "contract_count", {"npts": "1"}))

    added = []
    for group, name, kwargs in submissions:
        item = {"item_type": "plan", "name": name, "kwargs": kwargs}
        added.append(_request("queue_item_add", {"user": _user, "user_group": group, "item": item})["item"])
    _request("queue_start")
    assert wait_for_condition(time=15, condition=condition_queue_processing_finished)
    history = _request("history_get")["items"]
    assert [h["item_uid"] for h in history] == [a["item_uid"] for a in added]
    assert history[0]["kwargs"] == {"npts": 1}
    assert history[-1]["kwargs"] == {"npts": "1"}
    assert [item["kwargs"] for item in history if item["name"] == "contract_default"] == [
        {},
        {"detector": "det2"},
        {},
    ]
    assert observations.read_text().splitlines() == ["det1", "det2", "det1"]
    for executed in history:
        result = executed["result"]
        assert result["exit_status"] == "completed", result
        (run_uid,) = result["run_uids"]
        UUID(run_uid)

    for offset, (group, item, message) in enumerate(
        [
            # Same rejection stage as the nested case below, including through a named annotation alias.
            (
                "first",
                {"name": "contract_read", "kwargs": {"detector": "det2", "expected": "det2"}},
                "not permitted",
            ),
            ("second", {"name": "contract_default", "kwargs": {"detector": "det1"}}, "not permitted"),
            ("typed", {"name": "contract_typed", "kwargs": dict(arguments, axis="det1")}, "SynAxis"),
            # The wire recipe is valid for 'recipe', but 'first' cannot select det2 in the second step.
            ("first", {"name": "contract_recipe", "kwargs": recipe}, "steps.1.detector"),
            # motor is group-visible and readable, but excluded by this particular DeviceRef.
            (
                "recipe",
                {
                    "name": "contract_recipe",
                    "kwargs": dict(recipe, steps=[recipe["steps"][0], dict(recipe["steps"][1], detector="motor")]),
                },
                "steps.1.detector",
            ),
            # det1 is permitted but is not a SynAxis.
            (
                "recipe",
                {"name": "contract_recipe", "kwargs": dict(recipe, steps=[dict(recipe["steps"][0], axis="det1")])},
                "steps.0.axis",
            ),
            ("typed", {"name": "contract_typed", "kwargs": dict(arguments, mode=3)}, "1 or 2"),
            ("typed", {"name": "contract_typed", "kwargs": dict(arguments, channel="other")}, "left"),
            (_user_group, {"name": "contract_count", "args": [0]}, "greater than or equal"),
            (_user_group, {"name": "contract_count", "kwargs": {"npts": 0}}, "greater than or equal"),
        ],
        start=1,
    ):
        added = _request(
            "queue_item_add", {"user": _user, "user_group": group, "item": dict(item, item_type="plan")}
        )["item"]
        _request("queue_start")
        expected = len(history) + offset
        assert wait_for_condition(time=15, condition=lambda status, n=expected: status["items_in_history"] == n)
        executed = _request("history_get")["items"][-1]
        assert executed["item_uid"] == added["item_uid"]
        result = executed["result"]
        assert result["exit_status"] == "failed" and not result["run_uids"], result
        assert message in result["msg"], result
        _request("queue_clear")


def test_plain_contract_call_preserves_arguments():
    class Mode(Enum):
        fast = 2

    @plan_contract
    def echo(mode: Mode):
        yield mode

    assert list(echo(2)) == [2]
    assert list(echo(Mode.fast)) == [Mode.fast]
