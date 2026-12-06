"""Measure graph state overhead without hardware-specific pass thresholds.

Run from the repository root with an installed Apixis checkout, for example:
    uv run --no-sync python scripts/benchmark_graph_state.py --state both

Use --state dict with older sources for before/after comparisons. Alternate
independent before/after processes and keep all workload arguments identical.
"""

import argparse
import asyncio
from dataclasses import field, make_dataclass
import hashlib
import json
from pathlib import Path
import platform
from statistics import median
import sys
from time import perf_counter
from typing import Annotated, TypedDict

from apixis import (
    AutoMerge,
    Command,
    GraphManager,
    KeepRef,
    close_core,
    create_core,
    start_core,
)
import apixis.core.graph


class DictState(TypedDict):
    count: int
    values: Annotated[list[int], AutoMerge()]
    resource: Annotated[list[int], KeepRef()]


def positive_int(value):
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("Expected a positive integer")
    return parsed


async def measure(settings):
    object_state = make_dataclass(
        "ObjectState",
        [
            ("count", int, field(default=0)),
            ("values", Annotated[list[int], AutoMerge()], field(default_factory=list)),
            ("resource", Annotated[list[int], KeepRef()], field(default_factory=list)),
        ] + [(f"idle_{i}", int, 0) for i in range(settings.fields)],
        slots=True,
    )
    idle_fields = {f"idle_{i}": 0 for i in range(settings.fields)}
    kinds = ["dict", "dataclass"] if settings.state == "both" else [settings.state]
    reports = []
    create_core()
    await start_core()
    try:
        for kind in kinds:
            def work(state):
                count = state["count"] if kind == "dict" else state.count
                return Command(
                    update={"count": count + 1, "values": [count]},
                    goto="work" if count + 1 < settings.steps else None,
                )

            for snapshots in (False, True):
                with GraphManager(DictState if kind == "dict" else object_state).add_node(work).compile_graph(
                    "work", no_snapshot=not snapshots,
                ) as graph:
                    samples = []
                    for repeat in range(settings.repeats + 1):
                        started = perf_counter()
                        for _ in range(settings.invocations):
                            state = (
                                {"count": 0, "values": [], "resource": [], **idle_fields}
                                if kind == "dict" else object_state()
                            )
                            result = await graph.invoke(state)
                            count = result["count"] if kind == "dict" else result.count
                            values = result["values"] if kind == "dict" else result.values
                            assert count == settings.steps
                            assert values == list(range(settings.steps))
                        elapsed = perf_counter() - started
                        if repeat:
                            samples.append(elapsed / settings.invocations * 1e6)
                    reports.append({
                        "state": kind,
                        "snapshots": snapshots,
                        "samples_us_per_invocation": samples,
                        "median_us_per_invocation": median(samples),
                    })
    finally:
        await close_core()
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", choices=["dict", "dataclass", "both"], default="both")
    parser.add_argument("--invocations", type=positive_int, default=160)
    parser.add_argument("--steps", type=positive_int, default=8)
    parser.add_argument("--repeats", type=positive_int, default=5)
    parser.add_argument("--fields", type=int, default=0, help="Additional idle integer fields")
    settings = parser.parse_args()
    if settings.fields < 0:
        parser.error("--fields must be non-negative")
    source_root = Path(apixis.core.graph.__file__).parent
    fingerprint = hashlib.sha256()
    for path in sorted(source_root.rglob("*.py")):
        fingerprint.update(str(path.relative_to(source_root)).encode())
        fingerprint.update(path.read_bytes())
    reports = asyncio.run(measure(settings))
    print(json.dumps({
        "python": sys.version,
        "platform": f"{platform.system()} {platform.release()} {platform.machine()}",
        "source_sha256": fingerprint.hexdigest(),
        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "workload": vars(settings),
        "warmup_rounds": 1,
        "results": reports,
    }, indent=2))


if __name__ == "__main__":
    main()
