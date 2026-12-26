"""Example remote Python worker connecting to Piton over HTTP(S).

Usage:
    PITON_URL=http://localhost:8080 PITON_API_KEY=ptn_... \
        PYTHONPATH=src python3 examples/remote_worker.py
"""

import os
import sys
import time
from dataclasses import dataclass
from typing import Any

from piton import PitonClient, Step, StepContext, Workflow


@dataclass
class Order:
    order_id: str
    express: bool = False


def main() -> None:
    base_url = os.environ.get("PITON_URL", "http://localhost:8080")
    api_key = os.environ.get("PITON_API_KEY", "")
    if not api_key:
        print(
            "PITON_API_KEY is required (create one in Piton Console -> API Keys)",
            file=sys.stderr,
        )
        sys.exit(1)

    client = PitonClient(base_url, api_key)

    def validate_order(ctx: StepContext[Order]) -> dict[str, Any]:
        """Check that the order can be shipped."""
        print(f"[py-worker] validating order {ctx.input.order_id} express={ctx.input.express}")
        time.sleep(0.3)
        return {"valid": True}

    def process_payment(ctx: StepContext) -> dict[str, Any]:
        print(f"[py-worker] charging payment workflow_key={ctx.workflow_key}")
        time.sleep(0.5)
        return {"paid": True, "tx": "tx_9981"}

    def notify_warehouse(ctx: StepContext) -> dict[str, Any]:
        print(f"[py-worker] notifying warehouse workflow_key={ctx.workflow_key}")
        return {"dispatched": True}

    client.register_workflow(
        Workflow(
            type="order_pipeline",
            description="Charge and ship an order",
            steps=[
                Step(
                    name="validate_order",
                    activity=validate_order,
                    timeout_ms=10_000,
                    max_retry=1,
                ),
                Step(
                    name="process_payment",
                    activity=process_payment,
                    depends_on=["validate_order"],
                    timeout_ms=30_000,
                    max_retry=2,
                ),
                Step(
                    name="notify_warehouse",
                    activity=notify_warehouse,
                    depends_on=["process_payment"],
                    timeout_ms=10_000,
                ),
            ],
        )
    )

    print("Registered order_pipeline! Trigger it from Piton Console or API.")
    client.run_worker(concurrency=4)


if __name__ == "__main__":
    main()
