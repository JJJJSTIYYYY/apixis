"""Compare graph ID representations in the original O3 lookup workload.

Run in the repository root with an installed checkout. Each worker creates real
graphs and temporarily changes only their private IDs; it restores the original
IDs before decomposition. Runtime sources and the lookup function stay intact.
"""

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

import apixis
from apixis import GraphManager, close_core, create_core
from apixis.core.graph.utils.namespace import get_graph_namespace


ORDERS = (
    ("str", "uuid_int", "counter_int"),
    ("uuid_int", "counter_int", "str"),
    ("counter_int", "str", "uuid_int"),
    ("str", "counter_int", "uuid_int"),
    ("counter_int", "uuid_int", "str"),
    ("uuid_int", "str", "counter_int"),
)


async def worker():
    create_core()
    rows = []
    try:
        for count in (1, 100, 1000, 5000):
            graphs = [GraphManager().compile_graph(None) for _ in range(count)]
            original_ids = tuple(graph.graph_id for graph in graphs)
            representations = {
                "str": original_ids,
                "uuid_int": tuple(int(value, 16) for value in original_ids),
                "counter_int": tuple(range(1_000_000, 1_000_000 + count)),
            }
            queries = max(1000, 100000 // count)
            samples = {kind: [] for kind in representations}
            try:
                for order in ORDERS:
                    for kind in order:
                        for graph, graph_id in zip(graphs, representations[kind]):
                            graph._graph_id = graph_id
                        target_id = graphs[-1].graph_id
                        for _ in range(50):
                            assert get_graph_namespace(target_id) == graphs[-1].namespace
                        gc.collect()
                        started = perf_counter()
                        for _ in range(queries):
                            assert get_graph_namespace(target_id) == graphs[-1].namespace
                        samples[kind].append((perf_counter() - started) / queries * 1e6)
            finally:
                for graph, graph_id in zip(graphs, original_ids):
                    graph._graph_id = graph_id
                for graph in graphs:
                    graph.decompose()
            rows.append({"graphs": count, "queries_per_sample": queries, "samples_us": samples})
    finally:
        await close_core()
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", action="store_true")
    parser.add_argument("--processes", type=int, default=3)
    parser.add_argument("--output", type=Path, default=Path("/private/tmp/apixis-graph-id-numeric.json"))
    args = parser.parse_args()
    if args.worker:
        print(json.dumps(asyncio.run(worker())))
        return
    if args.processes < 1:
        parser.error("--processes must be positive")
    script = Path(__file__).resolve()
    source = Path(apixis.__file__).parent
    fingerprint = hashlib.sha256()
    for path in sorted(source.rglob("*.py")):
        if path.name != "_version.py":
            fingerprint.update(str(path.relative_to(source)).encode())
            fingerprint.update(path.read_bytes())
    workers = []
    for index in range(args.processes):
        result = subprocess.run(
            [sys.executable, str(script), "--worker"],
            check=True, capture_output=True, text=True, timeout=60,
        )
        workers.append(json.loads(result.stdout))
        print(f"Finished worker {index + 1}/{args.processes}", flush=True)
    summary = []
    for index, count in enumerate((1, 100, 1000, 5000)):
        row = {"graphs": count, "representations": {}}
        for kind in ORDERS[0]:
            samples = [sample for run in workers for sample in run[index]["samples_us"][kind]]
            row["representations"][kind] = {
                "median_us": median(samples), "min_us": min(samples),
                "max_us": max(samples), "samples": len(samples),
                "worker_medians_us": [median(run[index]["samples_us"][kind]) for run in workers],
            }
        baseline = row["representations"]["str"]["median_us"]
        for kind in ("uuid_int", "counter_int"):
            elapsed = row["representations"][kind]["median_us"]
            row["representations"][kind]["elapsed_reduction_pct"] = (1 - elapsed / baseline) * 100
        summary.append(row)
    report = {
        "python": sys.version,
        "platform": platform.platform(),
        "source_sha256_excluding_version": fingerprint.hexdigest(),
        "driver_sha256": hashlib.sha256(script.read_bytes()).hexdigest(),
        "workload": {
            "graphs": [1, 100, 1000, 5000], "target": "last registered graph",
            "queries_per_sample": "max(1000, 100000 // graph_count)",
            "processes": args.processes, "orders_per_process": ORDERS,
            "warmup_queries_per_sample": 50, "gc_enabled": gc.isenabled(),
            "str": "original uuid4().hex, 32 hexadecimal characters",
            "uuid_int": "int(original_graph_id, 16), preserving its 128-bit UUID value",
            "counter_int": "consecutive integers starting at 1000000, outside the small integer cache",
            "query_object": "graph.graph_id itself, matching the original O3 probe",
            "timing": "original O3 lookup/assert loop; ID conversion, assignment, warmup, GC, graph construction and decomposition excluded",
        },
        "summary": summary, "workers": workers,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    print(f"Saved {args.output}")


if __name__ == "__main__":
    main()
