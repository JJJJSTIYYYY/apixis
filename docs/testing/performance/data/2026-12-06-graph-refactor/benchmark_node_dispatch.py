"""Compare registration/compilation and ordinary node dispatch in one process.

Invoke with PYTHONPATH selecting exactly one source checkout. The parent runner
alternates before/after independent processes and stores every sample.
"""

import asyncio
import gc
import hashlib
import json
from pathlib import Path
import platform
from statistics import median
import sys
from time import perf_counter

from apixis import Command, GraphManager, Node, close_core, create_core, start_core
import apixis.core.graph


ROUNDS = 7
GRAPHS_PER_ROUND = 256
NODES_PER_GRAPH = 8
EXECUTIONS_PER_ROUND = 100_000


def graph_source_hash():
    root = Path(apixis.core.graph.__file__).parent
    fingerprint = hashlib.sha256()
    for path in sorted(root.rglob('*.py')):
        fingerprint.update(str(path.relative_to(root)).encode())
        fingerprint.update(path.read_bytes())
    return fingerprint.hexdigest()


def sync_node(state):
    return {'count': state['count'] + 1}


async def async_node(state):
    return {'count': state['count'] + 1}


async def main():
    source_before = graph_source_hash()
    create_core()
    await start_core()
    results = {}
    try:
        graph_build_samples = []
        for repeat in range(ROUNDS + 1):
            gc.collect()
            graphs = []
            started = perf_counter()
            for _ in range(GRAPHS_PER_ROUND):
                manager = GraphManager()
                for node_index in range(NODES_PER_GRAPH):
                    manager.add_node(sync_node, f'node_{node_index}', timeout=1)
                graphs.append(manager.compile_graph('node_0'))
            elapsed = perf_counter() - started
            assert len(graphs) == GRAPHS_PER_ROUND
            for graph in graphs:
                graph.decompose()
            if repeat:
                graph_build_samples.append(elapsed / GRAPHS_PER_ROUND * 1e6)
        results['registration_and_compilation'] = {
            'unit': 'microseconds_per_graph',
            'samples': graph_build_samples,
            'median': median(graph_build_samples),
        }
        state = {'count': 1}
        for name, function in [('sync_Node.execute', sync_node), ('async_Node.execute', async_node)]:
            node = Node(function)
            samples = []
            for repeat in range(ROUNDS + 1):
                gc.collect()
                started = perf_counter()
                for _ in range(EXECUTIONS_PER_ROUND):
                    result = await node.execute(state)
                elapsed = perf_counter() - started
                assert result == Command(update={'count': 2})
                assert state == {'count': 1}
                if repeat:
                    samples.append(elapsed / EXECUTIONS_PER_ROUND * 1e9)
            results[name] = {
                'unit': 'nanoseconds_per_execution',
                'samples': samples,
                'median': median(samples),
            }
    finally:
        await close_core()
    source_after = graph_source_hash()
    assert source_before == source_after, 'Graph source changed during benchmark'
    print(json.dumps({
        'python': sys.version,
        'platform': f'{platform.system()} {platform.release()} {platform.machine()}',
        'driver_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'source_sha256': source_after,
        'workload': {
            'warmup_rounds': 1,
            'measured_rounds': ROUNDS,
            'graphs_per_round': GRAPHS_PER_ROUND,
            'nodes_per_graph': NODES_PER_GRAPH,
            'executions_per_round': EXECUTIONS_PER_ROUND,
            'garbage_collection': 'gc.collect before each round; automatic GC enabled',
            'graph_timing': 'registration and compilation; decomposition and graph checks excluded',
            'execute_timing': 'repeated execution of a precreated Node; post-round checks excluded',
        },
        'results': results,
    }, indent=2))


if __name__ == '__main__':
    asyncio.run(main())
