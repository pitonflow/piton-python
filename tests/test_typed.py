import enum
import functools
import unittest
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, TypedDict

from piton import InputError, PitonClient, Step, StepContext, Workflow
from piton.typed import input_type, parse, schema, summary, to_json


class Tone(enum.Enum):
    FORMAL = "formal"
    CASUAL = "casual"


@dataclass
class Source:
    url: str


@dataclass
class Brief:
    """What to write about."""

    topic: Annotated[str, "What to research"]
    due: datetime
    max_pages: int = 5
    tone: Tone = Tone.FORMAL
    mode: Literal["fast", "deep"] = "fast"
    budget: float | None = None
    sources: list[Source] = field(default_factory=list)
    run: uuid.UUID = field(default_factory=uuid.uuid4)


class Order(TypedDict, total=False):
    order_id: str


@dataclass
class Tree:
    children: "list[Tree]"


@dataclass
class Odd:
    value: complex


def research(ctx: StepContext[Brief]) -> Any:
    """Search the web
    for the topic.

    Details that do not matter here.
    """
    return ctx.input.topic


def untyped(ctx):
    return ctx.input


def quoted(ctx: "StepContext[Brief]") -> "Missing":  # noqa: F821
    return ctx.input


def unknown(ctx: "StepContext[Missing]") -> None:  # noqa: F821
    pass


def wrong(ctx: StepContext[str]) -> None:
    pass


DUE = "2026-12-14T09:00:00Z"


class FakeClient(PitonClient):
    """Keeps the requests instead of sending them."""

    def __init__(self, **options: Any) -> None:
        super().__init__("http://piton.test", "key", **options)
        self.sent: list[tuple[str, Any]] = []

    def _request_json(self, method, path, payload=None):
        self.sent.append((path, payload))
        return {"run_id": "w", "activated": True}

    def run(self, step: str, data: Any) -> dict[str, Any]:
        """Run one step and return the report."""
        self._execute_task(
            {
                "run_id": "w",
                "type": "brief",
                "claim_token": "t",
                "step_index": 0,
                "step_name": step,
                "input": data,
            }
        )
        return self.sent[-1][1]


class InputTypeTest(unittest.TestCase):
    def test_reads_the_signature(self) -> None:
        class Handler:
            def __call__(self, ctx: StepContext[Brief]) -> None: ...

            def method(self, ctx: StepContext[Brief]) -> None: ...

        def extra(prefix: str, ctx: StepContext[Brief]) -> None: ...

        typed = [research, quoted, Handler(), Handler().method, functools.partial(extra, "x")]
        for activity in typed:
            self.assertIs(input_type(activity, StepContext), Brief, activity)

        def plain(ctx: StepContext) -> None: ...

        def mapping(ctx: StepContext[dict[str, Any]]) -> None: ...

        for activity in (untyped, lambda ctx: 1, plain, mapping, lambda: 1):
            self.assertIsNone(input_type(activity, StepContext), activity)

    def test_explains_what_it_cannot_use(self) -> None:
        with self.assertRaisesRegex(TypeError, "cannot find the type .*Missing"):
            input_type(unknown, StepContext)
        with self.assertRaisesRegex(TypeError, "wrong declares its input as str"):
            input_type(wrong, StepContext)
        with self.assertRaisesRegex(TypeError, "Odd.value: complex is not supported"):
            schema(Odd)
        with self.assertRaisesRegex(TypeError, "Tree contains itself"):
            schema(Tree)

    def test_summary_is_the_first_paragraph(self) -> None:
        self.assertEqual(summary(research), "Search the web for the topic.")
        self.assertEqual(summary(untyped), "")


class SchemaTest(unittest.TestCase):
    def test_dataclass(self) -> None:
        self.assertEqual(
            schema(Brief),
            {
                "type": "object",
                "title": "Brief",
                "description": "What to write about.",
                "properties": {
                    "topic": {"type": "string", "description": "What to research"},
                    "due": {"type": "string", "format": "date-time"},
                    "max_pages": {"type": "integer", "default": 5},
                    "tone": {"enum": ["formal", "casual"], "default": "formal"},
                    "mode": {"enum": ["fast", "deep"], "default": "fast"},
                    "budget": {"type": ["number", "null"], "default": None},
                    "sources": {
                        "type": "array",
                        "default": [],
                        "items": {
                            "type": "object",
                            "title": "Source",
                            "properties": {"url": {"type": "string"}},
                            "additionalProperties": False,
                            "required": ["url"],
                        },
                    },
                    "run": {"type": "string", "format": "uuid"},
                },
                "additionalProperties": False,
                "required": ["topic", "due"],
            },
        )

    def test_typed_dict(self) -> None:
        self.assertNotIn("required", schema(Order))
        self.assertEqual(parse(Order, {"order_id": "1"}), {"order_id": "1"})

    def test_parse_and_back(self) -> None:
        brief = parse(
            Brief,
            {"topic": "x", "due": DUE, "tone": "casual", "budget": 2, "sources": [{"url": "u"}]},
        )
        self.assertEqual(brief.due, datetime(2026, 12, 14, 9, tzinfo=timezone.utc))
        self.assertEqual((brief.tone, brief.budget, brief.max_pages), (Tone.CASUAL, 2.0, 5))
        self.assertEqual(brief.sources, [Source("u")])
        self.assertEqual(parse(Brief, to_json(brief), strict=True), brief)

    def test_names_the_field_but_not_the_value(self) -> None:
        good = {"topic": "x", "due": DUE}
        for change, problem in [
            ({"max_pages": "secret"}, "max_pages: expected integer, got str"),
            ({"max_pages": True}, "max_pages: expected integer, got bool"),
            ({"max_pages": 1.5}, "max_pages: expected integer, got float"),
            ({"budget": "secret"}, "budget: expected number, got str"),
            ({"tone": "secret"}, "tone: expected one of 'formal', 'casual', got str"),
            ({"sources": [{}]}, "sources[0].url: missing"),
            ({"due": "secret"}, "due: expected a datetime as text, got str"),
        ]:
            with self.assertRaises(InputError) as caught:
                parse(Brief, {**good, **change})
            self.assertEqual(str(caught.exception), problem)
        self.assertEqual(parse(Brief, {**good, "typo": 1}).topic, "x")
        with self.assertRaisesRegex(InputError, "typo: unknown field"):
            parse(Brief, {**good, "typo": 1}, strict=True)


class ClientTest(unittest.TestCase):
    def client(self, **options: Any) -> FakeClient:
        client = FakeClient(**options)
        steps = [Step("research", research), Step("publish", untyped, description="Post it")]
        client.register_workflow(Workflow("brief", steps, description="Write a brief"))
        return client

    def test_registers_what_it_found(self) -> None:
        body = self.client().sent[0][1]
        self.assertEqual(body["description"], "Write a brief")
        self.assertEqual(body["input_schema"], schema(Brief))
        descriptions = [step["description"] for step in body["steps"]]
        self.assertEqual(descriptions, ["Search the web for the topic.", "Post it"])

    def test_steps_must_agree(self) -> None:
        def other(ctx: StepContext[Source]) -> None: ...

        with self.assertRaisesRegex(TypeError, "research takes Brief, other takes Source"):
            FakeClient().register_workflow(
                Workflow("brief", [Step("research", research), Step("other", other)])
            )

    def test_checks_the_input_before_it_is_sent(self) -> None:
        client = self.client()
        with self.assertRaisesRegex(InputError, "topic: missing"):
            client.start_workflow("brief", "k", {"due": DUE})
        self.assertEqual(len(client.sent), 1)
        client.start_workflow("brief", "k", Brief("x", datetime(2026, 12, 14, tzinfo=timezone.utc)))
        self.assertEqual(client.sent[-1][1]["input"]["due"], "2026-12-14T00:00:00+00:00")
        client.start_workflow("elsewhere", "k", {"anything": 1})

    def test_each_step_gets_what_it_declares(self) -> None:
        client = self.client()
        data = {"topic": "x", "due": DUE}
        self.assertEqual(client.run("research", data)["output"], "x")
        self.assertEqual(client.run("publish", data)["output"], data)
        report = client.run("research", {"due": DUE})
        self.assertTrue(report["non_retryable"])
        self.assertEqual(report["error"], "input does not match the workflow: topic: missing")


class PydanticTest(unittest.TestCase):
    def test_model(self) -> None:
        try:
            from pydantic import BaseModel
        except ImportError:
            self.skipTest("pydantic is not installed")

        class Model(BaseModel, extra="forbid"):
            topic: str
            pages: int = 5

        self.assertEqual(schema(Model)["required"], ["topic"])
        self.assertEqual(parse(Model, {"topic": "x"}), Model(topic="x"))
        self.assertEqual(to_json(Model(topic="x")), {"topic": "x", "pages": 5})
        with self.assertRaises(InputError) as caught:
            parse(Model, {"pages": "secret"})
        self.assertRegex(str(caught.exception), "^topic: .*; pages: ")
        self.assertNotIn("secret", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
