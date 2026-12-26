r"""Durable AI Research Agent running on Piton Control Plane.

Demonstrates a 4-step diamond DAG with parallel tool calls and human-in-the-loop
approval via Piton's durable WaitForSignal + Checkpoint primitives:

    plan_research
       /     \
  search_internal_docs   search_external_web
       \     /
   review_and_publish  (suspends on signal -> resumes from checkpoint)

Usage:
    # Run worker and trigger one demo run against your Piton server:
    PITON_URL=http://localhost:8080 PYTHONPATH=src \
      python3 examples/ai_research_agent.py --trigger "Postgres durable workflows"

    # Optional: pass OPENAI_API_KEY (and OPENAI_BASE_URL / OPENAI_MODEL) for real LLM calls.
    # Optional: pass PITON_API_KEY=ptn_... for authenticated tenants.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.request
import uuid
from typing import Any

from piton import PitonClient, Step, StepContext, Workflow, wait_for_signal


def call_llm(system_prompt: str, user_prompt: str, fallback: str) -> str:
    """Call an OpenAI-compatible chat completion API if OPENAI_API_KEY is set."""
    api_key = os.environ.get("OPENAI_API_KEY", "").strip()
    if not api_key:
        time.sleep(0.4)
        return fallback

    base_url = os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    model = os.environ.get("OPENAI_MODEL", "gpt-4o-mini")
    payload = json.dumps(
        {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.2,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/chat/completions",
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return str(data["choices"][0]["message"]["content"]).strip()


def build_workflow() -> Workflow:
    def plan_research(ctx: StepContext) -> dict[str, Any]:
        topic = str(ctx.input.get("topic") or "Durable AI Agents")
        print(f"[agent] step=plan_research workflow_key={ctx.workflow_key} topic={topic!r}")
        plan_text = call_llm(
            "You are a concise research planner.",
            f"Break '{topic}' into 2 short research angles.",
            fallback=f"1. Core architecture of {topic}\n2. Production failure modes & recovery",
        )
        return {
            "topic": topic,
            "queries": [f"{topic} architecture", f"{topic} production trade-offs"],
            "plan": plan_text,
        }

    def search_internal_docs(ctx: StepContext) -> dict[str, Any]:
        plan = ctx.output.get("plan_research") or {}
        query = (plan.get("queries") or ["internal"])[0]
        print(f"[agent] step=search_internal_docs workflow_key={ctx.workflow_key} query={query!r}")
        time.sleep(0.6)
        return {
            "source": "internal_kb",
            "query": query,
            "hits": [
                "Piton persists step outputs & checkpoints in PostgreSQL JSONB.",
                "Failed runs replay only failed steps, preserving completed token spend.",
            ],
        }

    def search_external_web(ctx: StepContext) -> dict[str, Any]:
        plan = ctx.output.get("plan_research") or {}
        queries = plan.get("queries") or ["external"]
        query = queries[1] if len(queries) > 1 else queries[0]
        print(f"[agent] step=search_external_web workflow_key={ctx.workflow_key} query={query!r}")
        time.sleep(0.8)
        return {
            "source": "web_search",
            "query": query,
            "hits": [
                "Remote Worker pull protocol keeps internal databases behind the firewall.",
                "WaitForSignal enables multi-day human-in-the-loop approvals with zero idle threads.",
            ],
        }

    def review_and_publish(ctx: StepContext) -> Any:
        if isinstance(ctx.checkpoint, dict) and ctx.checkpoint.get("draft"):
            print(
                f"[agent] step=review_and_publish RESUMED from checkpoint workflow_key={ctx.workflow_key} "
                f"(steps 1-3 skipped!)"
            )
            decision = ctx.resume.payload if ctx.resume else None
            if isinstance(decision, dict) and decision.get("approved") is False:
                return {"published": False, "reason": decision.get("reason")}
            return {
                "published": True,
                "approved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "report": ctx.checkpoint["draft"],
            }

        plan = ctx.output.get("plan_research") or {}
        internal = ctx.output.get("search_internal_docs") or {}
        external = ctx.output.get("search_external_web") or {}
        topic = plan.get("topic", "Unknown")

        print(f"[agent] step=review_and_publish drafting report workflow_key={ctx.workflow_key}")
        draft = call_llm(
            "Synthesize a crisp 3-bullet executive brief.",
            f"Topic: {topic}\nInternal: {internal.get('hits')}\nExternal: {external.get('hits')}",
            fallback=(
                f"# Research Brief: {topic}\n"
                f"- Internal: {'; '.join(internal.get('hits', []))}\n"
                f"- External: {'; '.join(external.get('hits', []))}\n"
                "- Status: Ready for human approval before publishing."
            ),
        )
        print(
            f"[agent] step=review_and_publish SUSPENDING for human approval "
            f"(signal_type=agent_approval wait_key={ctx.workflow_key})"
        )
        return wait_for_signal(
            signal_type="agent_approval",
            wait_key=ctx.workflow_key,
            generation=1,
            checkpoint={"draft": draft, "topic": topic},
        )

    return Workflow(
        type="ai_research_agent",
        steps=[
            Step(name="plan_research", activity=plan_research, timeout_ms=30_000, max_retry=1),
            Step(
                name="search_internal_docs",
                activity=search_internal_docs,
                depends_on=["plan_research"],
                timeout_ms=30_000,
                max_retry=1,
            ),
            Step(
                name="search_external_web",
                activity=search_external_web,
                depends_on=["plan_research"],
                timeout_ms=30_000,
                max_retry=1,
            ),
            Step(
                name="review_and_publish",
                activity=review_and_publish,
                depends_on=["search_internal_docs", "search_external_web"],
                timeout_ms=30_000,
                max_retry=1,
            ),
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Piton Durable AI Research Agent")
    parser.add_argument("--url", default=os.environ.get("PITON_URL", "http://localhost:8080"))
    parser.add_argument("--api-key", default=os.environ.get("PITON_API_KEY", ""))
    parser.add_argument("--workspace", default=os.environ.get("PITON_WORKSPACE", "default"))
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument(
        "--trigger",
        default="",
        help="Optionally trigger a run with this research topic immediately after registering.",
    )
    parser.add_argument(
        "--auto-approve",
        action="store_true",
        help="Automatically deliver the approval signal after the run enters waiting (for smoke tests).",
    )
    args = parser.parse_args()

    client = PitonClient(
        args.url,
        api_key=args.api_key,
        poll_wait_ms=5_000,
    )
    client.register_workflow(build_workflow())
    print(f"[agent] registered 'ai_research_agent' on {args.url} (workspace={args.workspace})")

    stop = threading.Event()

    if args.trigger:
        workflow_key = f"research:{uuid.uuid4().hex[:8]}"
        wf_id, activated = client.start_workflow(
            "ai_research_agent",
            workflow_key,
            {"topic": args.trigger},
        )
        console_url = f"{args.url.rstrip('/')}/#/{args.workspace}/runs/{wf_id}"
        print(f"[agent] triggered run id={wf_id} activated={activated}")
        print(f"[agent] inspect live DAG & approve in console: {console_url}")

        if args.auto_approve:

            def approve_when_waiting() -> None:
                deadline = time.monotonic() + 30.0
                while time.monotonic() < deadline and not stop.is_set():
                    detail = client.get_workflow(wf_id)
                    wf = detail.get("run") or {}
                    status = wf.get("status")
                    if status == "waiting":
                        wait = wf.get("wait") or {}
                        print("[agent] auto-approving waiting run via DeliverSignal...")
                        client.deliver_signal(
                            wf_id,
                            str(wait.get("signal_type", "agent_approval")),
                            str(wait.get("wait_key", workflow_key)),
                            int(wait.get("generation", 1)),
                            payload={"approved": True, "by": "auto-approve"},
                        )
                    elif status in ("completed", "failed", "canceled"):
                        print(
                            f"[agent] run reached terminal status={status}; "
                            f"output keys={list((wf.get('output') or {}).keys())}"
                        )
                        stop.set()
                        return
                    time.sleep(0.3)
                stop.set()

            threading.Thread(target=approve_when_waiting, daemon=True).start()

    try:
        client.run_worker(concurrency=args.concurrency, stop_event=stop)
    except KeyboardInterrupt:
        print("\n[agent] shutting down...")
        sys.exit(0)


if __name__ == "__main__":
    main()
