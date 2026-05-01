"""Simulation runner — wires up nodes, network, and scenario."""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Awaitable

from consistency.failures import FailureInjector
from consistency.logger import Event, EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node


async def run_simulation(
    node_factory: Callable[[str, Network, list[str], EventLog], Node],
    node_ids: list[str],
    scenario: Callable[[dict[str, Node], Network, EventLog], Awaitable[None]],
    network_config: NetworkConfig | None = None,
    failure_injector_setup: Callable[[FailureInjector], None] | None = None,
    duration: float = 5.0,
) -> tuple[list[Event], dict[str, Node]]:
    """Run a complete simulation.

    Args:
        node_factory: Callable(node_id, network, peers, event_log) -> Node
        node_ids: List of node IDs to create.
        scenario: Async function that drives the simulation (sends writes, reads, etc.).
        network_config: Network configuration.
        failure_injector_setup: Optional function to schedule failures.
        duration: Maximum simulation duration in seconds.

    Returns:
        Tuple of (sorted event list, dict of nodes).
    """
    event_log = EventLog()
    config = network_config or NetworkConfig()
    network = Network(config=config, event_log=event_log)

    # create nodes
    nodes: dict[str, Node] = {}
    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        node = node_factory(nid, network, peers, event_log)
        nodes[nid] = node

    # set up failure injection
    injector = FailureInjector(network, nodes)
    if failure_injector_setup:
        failure_injector_setup(injector)

    # start network and nodes
    network.start()
    node_tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
    injector_task = asyncio.ensure_future(injector.run())
    scenario_task = asyncio.ensure_future(scenario(nodes, network, event_log))

    # run for duration then stop
    await asyncio.sleep(duration)

    # stop everything
    for node in nodes.values():
        node.running = False
    await network.stop()
    injector_task.cancel()
    scenario_task.cancel()

    # wait for tasks to finish
    for t in node_tasks + [injector_task, scenario_task]:
        try:
            await t
        except asyncio.CancelledError:
            pass

    return event_log.events, nodes
