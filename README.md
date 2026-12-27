# Piton Python SDK

Zero-dependency Python Remote Worker & Control Plane API client for Piton (Python 3.10+).

Pass a workspace-bound API key; the SDK sends no workspace-selection header. The SDK
connects only to https://pitonflow.com. `register_workflow` registers a definition at `/api/v1/workflows`, while
`start_workflow` starts a run at `/api/v1/runs`. `get_workflow` returns the wire detail
`{"run": ..., "attempts": ...}`; run objects identify themselves with `run_id`.

## Quick Start

With private repository access and GitHub SSH authentication, install in a virtual environment:

```sh
python3 -m pip install "piton-sdk @ git+ssh://git@github.com/pitonflow/piton-python.git@main"
```

From the SDK directory you can also use `python3 -m pip install .` or
`python3 -m pip install '.[crypto]'`. The package is not published to PyPI.
Use a test workspace on https://pitonflow.com. Export
`PITON_API_KEY` with the `workflow` scope. Save the first block as
`worker.py` and run `python3 worker.py`.
Without source access use the [HTTP quickstart](https://pitonflow.com/docs#quickstart).

```python
import os
from dataclasses import dataclass

from piton import PitonClient, Step, StepContext, Workflow, wait_for_signal

client = PitonClient(api_key=os.environ["PITON_API_KEY"])


@dataclass
class Order:
    order_id: str
    express: bool = False


def validate_order(ctx: StepContext[Order]) -> dict:
    """Check that the order can be shipped."""
    return {"valid": True, "order": ctx.input.order_id}


def await_approval(ctx: StepContext):
    if ctx.resume and ctx.resume.kind == "signal":
        return ctx.resume.payload
    return wait_for_signal("approval", ctx.workflow_key)


client.register_workflow(
    Workflow(
        type="order_pipeline",
        description="Ship an order once somebody approved it",
        steps=[
            Step(name="validate_order", activity=validate_order, timeout_ms=10_000, max_retry=1),
            Step(name="await_approval", activity=await_approval, depends_on=["validate_order"]),
        ],
    )
)

client.run_worker(concurrency=4)
```

In a second process, start the run and send a decision. A signal sent before the wait is stored
until a matching step consumes it. A return value of False means no immediate wake-up.

```python
import os
from piton import PitonClient

client = PitonClient(api_key=os.environ["PITON_API_KEY"])
workflow_id, _ = client.start_workflow("order_pipeline", "order:123", {"order_id": "123"})
client.deliver_signal(
    workflow_id,
    "approval",
    "order:123",
    payload={"approved": True, "by": "dana"},
    signal_id=f"{workflow_id}:approval:1",
)
```

`ctx.resume.kind` is `"signal"`, `"poll"` if `poll_fallback_ms` passed first, or `"timer"` after
`sleep`. A retried step gets the same `resume` again.

## Async workers

Use `await client.run_worker_async(concurrency=4)` inside an existing event loop.
Coroutine activities run on that loop, so they can share an async database pool.
Synchronous activities and polling use threads. The other client methods are
blocking, so use `asyncio.to_thread` when calling them from the event loop.

```python
import asyncio
from piton import Step, Workflow


async def fetch(ctx):
    await asyncio.sleep(0)
    return {"received": ctx.input}


async def serve(client):
    workflow = Workflow(type="async_demo", steps=[Step(name="fetch", activity=fetch, max_retry=1)])
    await asyncio.to_thread(client.register_workflow, workflow)
    await client.run_worker_async(concurrency=2)
```

Cancel the worker task to stop polling. Interrupted async activities are cancelled
and unreported claims expire. Synchronous code may still finish in its thread.
Use Piton's `sleep` directive for durable delays across restarts.

## Recovering a run

`max_retry=1` allows one extra attempt. The default is zero. If a worker disappears, another
worker discovers the interruption after lease expiry. With no retries left the run fails
unless the step is configured to skip. After fixing the cause, use
`client.replay_workflow(workflow_id)` on a failed run. Completed steps keep their outputs.
To save progress within one step, return `yield_step(checkpoint={"page": 2})` or
`sleep(1000, checkpoint={"page": 2})` and read `ctx.checkpoint` on re-entry.
Use a stable idempotency key for external writes.

For a new run, pass either `version="v2"` or `alias="canary"` to `start_workflow`.
Omit both to use the default. Keep the original worker version available for existing runs.

## Research demo

[Run the research example](examples/ai_research_agent.py) with a test Piton workspace.
Planning, both searches, drafting and publication use local sample data. The
example never calls a model provider. Piton receives the topic, step outputs
and draft checkpoint and handles the parallel steps and approval signal.
Use a fictional topic. Pass `--auto-approve` only for an automated smoke test.

## Typed input

`StepContext[Order]` turns `ctx.input` into an `Order`, and tells Piton what the workflow takes:

- A run whose input does not fit is refused when it is started, with the name of each wrong field.
- Registration includes the field names, types, validation rules and explicit descriptions.
  Set `Step(..., description="...")` for text you want to show in the console.
  Explicit Pydantic examples are sent with the schema. Use synthetic data in examples.
  The SDK omits step and model docstrings and field defaults from registration.
- To apply defaults locally, start the run with a dict that omits those fields.
  Passing a populated model instance sends its serialized values, including defaults.

The type can be a dataclass, a `TypedDict` or a Pydantic model, defined at the top level of a
module. Use `Annotated[str, "What to research"]` to describe a field. Steps that declare a type must
all declare the same one. A plain `StepContext` still gets the input as a dict.

```python
client.start_workflow("order_pipeline", "order:123", Order("123"))
```

Runs already started keep their input when the type changes. Give new fields a default, so that
those runs can still be read.

The server cannot look into encrypted input. A client that registered the workflow checks the input
before encrypting it, and the worker checks it again when the step runs.

## Errors

A refused request raises `PitonAPIError`. The client returns only the `data` of a successful response.

```python
from piton import PitonAPIError, RunNotFoundError

try:
    client.get_workflow(wf_id)
except RunNotFoundError:
    ...
except PitonAPIError as exc:
    print(exc)
```

## Workflow keys

The `workflow_key` allows internal spaces but no leading or trailing spaces. Invalid or oversized keys are rejected before sending a request. Never truncate a key to fit. Use a short, stable ID such as `order:12345`.

## Worker privacy

The client accepts a string API key. Reading `client.api_key` returns a masked
credential that displays as `[REDACTED]`, including in `vars(client)` and logs.
Assign a new string to rotate the key or `""` to clear it. If you need the raw
value elsewhere, read it from your secret store. The key still exists in memory
and in the outgoing Authorization header. Do not log request headers.

Automatic worker logs omit service URLs, workflow names, raw errors and response
bodies. Failure logs include HTTP status, API code and a validated request ID when
available. The default API error text uses the same summary. The error object
retains the response body, message and data for explicit inspection. Avoid logging
these fields or dumping the entire object.

Each client generates a random worker ID and reuses it across polls. The SDK
does not read or send the machine hostname. A new client gets a new ID.

Workers never include exception messages, categories or stack traces in failure
reports. Piton uses `action: fail` and `non_retryable` to apply your retry policy.
Log diagnostics locally with the run ID, step name and attempt. Keep sensitive
details out of workflow inputs, outputs and checkpoints, which are sent separately.

This SDK sends `action` to `/api/v1/workers/report`.

## Development

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

## Workflow request limits

String lengths count Unicode code points before trimming. Dependency names follow the step name limit. Poll targets follow the workflow type limit. Never truncate identifiers.

<!-- limits -->

| Field | Maximum | Unit |
|---|---:|---|
| `type` | 128 | Unicode code points |
| `workflow_key` | 256 | Unicode code points |
| `name` | 128 | Unicode code points |
| `description` | 2000 | Unicode code points |
| `version` | 128 | Unicode code points |
| `alias` | 64 | Unicode code points |
| `signal_type` | 128 | Unicode code points |
| `wait_key` | 256 | Unicode code points |
| `signal_id` | 256 | Unicode code points |
| `claim_token` | 256 | Unicode code points |
| `worker_id` | 128 | Unicode code points |
| `hostname` | 128 | Unicode code points |
| `sdk` | 64 | Unicode code points |
| `search` | 256 | Unicode code points |
| `status` | 32 | Unicode code points |
| `on_failed` | 32 | Unicode code points |
| `steps` | 256 | count |
| `depends_on` | 64 | count |
| `definitions` | 256 | count |
| `workflow_types` | 256 | count |
| `limit` | 200 | count |
| `max_retry` | 100 | count |
| `lease_ms` | 300000 | ms |
| `wait_ms` | 25000 | ms |
| `timeout_ms` | 86400000 | ms |
| `sleep_ms` | 31536000000 | ms |
| `poll_fallback_ms` | 31536000000 | ms |
| `retry_base_ms` | 31536000000 | ms |
| `retry_max_ms` | 31536000000 | ms |
| `elapsed_ms` | 31536000000 | ms |

Workflow types and step names allow multilingual text, internal spaces and punctuation except angle brackets. Versions allow `[A-Za-z0-9_.+-]`, aliases allow `[A-Za-z0-9_.-]`. `workflow_key`, `signal_id` and `wait_key` accept visible characters and internal spaces, e.g. `order/2026/12345`. Do not pad names or keys with spaces. Metadata rejects control, zero-width and bidi formatting characters. Descriptions allow LF and CRLF. JSON payloads retain their content.

<!-- end limits -->
