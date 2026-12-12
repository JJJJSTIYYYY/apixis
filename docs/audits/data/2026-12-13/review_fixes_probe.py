"""Measure reviewed fixes against an explicit source baseline in ABBA order."""

import argparse
import asyncio
import gc
import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path
from statistics import median
from time import perf_counter


def fingerprint(source):
    digest = hashlib.sha256()
    for path in sorted((source / "apixis").rglob("*.py")):
        if path.name != "_version.py":
            digest.update(str(path.relative_to(source / "apixis")).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


async def worker(args):
    sys.path.insert(0, str(args.source.resolve()))
    import apixis
    from apixis import Command, GraphManager, close_core, create_core, start_core
    from apixis.core.event.base.handler import ApixEventHandler
    from apixis.core.event.event_registry import ApixEventRegistry
    from apixis.core.event.handler_registry import ApixHandlerRegistry

    assert Path(apixis.__file__).resolve().is_relative_to(args.source.resolve())
    report = {"source_sha256_excluding_version": fingerprint(args.source), "scenarios": {}}
    create_core()
    await start_core()
    try:
        def work(state):
            count = state["count"] + 1
            return Command({"count": count}, "work" if count < 8 else None)

        for snapshots in (False, True):
            with GraphManager().add_node(work).compile_graph("work", no_snapshot=not snapshots) as graph:
                for _ in range(20):
                    assert await graph.invoke({"count": 0}) == {"count": 8}
                samples = []
                for _ in range(3):
                    gc.collect()
                    started = perf_counter()
                    for _ in range(1000):
                        assert await graph.invoke({"count": 0}) == {"count": 8}
                    samples.append(perf_counter() - started)
                report["scenarios"][f"graph/snapshots-{snapshots}"] = {
                    "samples_s": samples, "invocations": 1000, "nodes_per_invocation": 8,
                }
    finally:
        await close_core()

    async def noop(event):
        pass

    for count in (1000, 5000, 20000):
        for partial in (False, True):
            samples = []
            for _ in range(3):
                registry = ApixHandlerRegistry(ApixEventRegistry())
                for index in range(count):
                    retained = partial and index % 2
                    entry = ApixEventHandler(noop, name=f"h.{index}", group="keep" if retained else "batch")
                    entry._priority = 1
                    entry._subscribe = (f"e.{index}",)
                    registry.register_handler(entry)
                gc.collect()
                started = perf_counter()
                registry.unregister_group("batch")
                samples.append(perf_counter() - started)
                assert len(registry.registry) == (count // 2 if partial else 0)
                if partial:
                    assert registry.priority_buckets[1] == [f"h.{index}" for index in range(1, count, 2)]
                else:
                    assert not registry.priority_buckets
            report["scenarios"][f"group/{count}/partial-{partial}"] = {
                "samples_s": samples, "registered": count, "removed": count // 2 if partial else count,
            }

    registry = ApixHandlerRegistry(ApixEventRegistry())
    entry = ApixEventHandler(noop, name="churn")
    entry._subscribe = ("event",)
    entry._priority = 1
    samples = []
    for _ in range(3):
        gc.collect()
        started = perf_counter()
        for _ in range(50000):
            registry.register_handler(entry)
            registry.unregister_handler("churn")
        samples.append(perf_counter() - started)
    report["scenarios"]["single/register-unregister"] = {"samples_s": samples, "pairs": 50000}
    assert not registry.registry
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-source", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.source is not None:
        args.output.write_text(json.dumps(asyncio.run(worker(args)), indent=2) + "\n")
        return
    if args.baseline_source is None:
        parser.error("--baseline-source is required for comparison")
    script = Path(__file__).resolve()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    runs = []
    for index, label in enumerate(("before", "after", "after", "before")):
        source = args.baseline_source if label == "before" else script.parents[4] / "src"
        output = args.output.parent / f"{args.output.stem}-{index + 1}-{label}.json"
        subprocess.run(
            [sys.executable, str(script), "--source", str(source), "--output", str(output)],
            check=True, timeout=60,
        )
        runs.append({"label": label, "data": json.loads(output.read_text())})
        print(f"Finished {index + 1}/4: {label}", flush=True)
    summary = {}
    for name in runs[0]["data"]["scenarios"]:
        summary[name] = {}
        for label in ("before", "after"):
            selected = [run["data"]["scenarios"][name] for run in runs if run["label"] == label]
            samples = [sample for row in selected for sample in row["samples_s"]]
            summary[name][label] = {
                "median_s": median(samples), "min_s": min(samples), "max_s": max(samples),
                "samples": len(samples), "worker_medians_s": [median(row["samples_s"]) for row in selected],
            }
        before, after = (summary[name][label]["median_s"] for label in ("before", "after"))
        summary[name]["elapsed_reduction_pct"] = (1 - after / before) * 100
    for label in ("before", "after"):
        assert len({run["data"]["source_sha256_excluding_version"] for run in runs if run["label"] == label}) == 1
    report = {
        "python": sys.version, "platform": platform.platform(),
        "driver_sha256": hashlib.sha256(script.read_bytes()).hexdigest(),
        "order": [run["label"] for run in runs], "summary": summary, "runs": runs,
        "timing": "Graph: 1000 sequential invocations including result assertions; group: removal only; single: 50000 registration/removal pairs. Construction and GC excluded.",
    }
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
