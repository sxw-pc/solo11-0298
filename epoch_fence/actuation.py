"""Automatic, recoverable actuation of the simulated feeder contactor bank.

The orchestration joins two durable worlds that never share a database:

* :mod:`epoch_fence.chain` holds the committed canonical supply versions and
  reconstructs the target configuration pinned at a specific position;
* :class:`epoch_fence.contactors.ContactorBank` executes one hardware step at a
  time against an independent local SQLite bank, with an optimistic pre-state
  and a durable ticket receipt.  It rejects primary/alternate paralleling and
  turning off the last feed while service is enabled.

This module plans a legal step program from the *real* bank state (never from
an assumed initial state), drives every step through the single-command bank
interface, and keeps a recoverable run record of orders, planned steps and the
mechanical receipts returned by the bank.  A step that reached the bank but was
not yet recorded by the coordinator is adopted on recovery by replaying its
deterministic ticket: the bank returns the original receipt instead of acting
again.  A later canonical commit only creates a new order bound to the new
version; an existing order's target binding and receipts are never rewritten.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import closing
from dataclasses import dataclass, field
from typing import Any, Callable

from . import chain
from .contactors import CONTACTORS, ContactorBank
from .engine import Refused, digest, encode, integer, require, text


SUPPLY_KEY = "supply"
RESOURCE = "supply"

ROUTE_BRIDGE = "bridge"   # continuous service: bridge is a real intermediate feed
ROUTE_PAUSE = "pause"     # offline yield: one real pause ... resume episode
ROUTES = (ROUTE_BRIDGE, ROUTE_PAUSE)

_SERVICE_OPS = ("pause", "resume")
_CONTACTOR_OPS = ("on", "off")


# ---------------------------------------------------------------------------
# Target configuration reconstruction
# ---------------------------------------------------------------------------

def normalize_state(value: Any) -> dict:
    """Normalize a supply configuration to the bank's ``{service, on}`` shape.

    Accepted spellings: a full bank state (``{"service": true, "on":
    ["alternate"]}``), a feed shorthand (``{"feed": "alternate"}``) or a flat
    contactor map (``{"primary": false, "alternate": true}``).  The resulting
    state is checked against the same feeder/service interlocks the bank
    enforces after every command.
    """
    require(isinstance(value, dict), "invalid_supply_config")
    service = value.get("service", True)
    require(isinstance(service, bool), "invalid_service_flag")

    on = value.get("on")
    if on is None and isinstance(value.get("feed"), str):
        on = [value["feed"]]
    if on is None:
        on = [name for name in sorted(CONTACTORS) if value.get(name, False) is True]
    require(isinstance(on, list) and all(isinstance(name, str) for name in on),
            "invalid_contactor_list")
    names = sorted(set(on))
    require(all(name in CONTACTORS for name in names), "unknown_contactor",
            contactors=names)

    state = {"service": service, "on": names}
    validate_state(state)
    return state


def validate_state(state: dict) -> dict:
    """Mirror the post-command interlocks enforced by ``ContactorBank``."""
    on = set(state["on"])
    require(not ({"primary", "alternate"} <= on), "contactor_feeder_conflict")
    require(not state["service"] or bool(on), "contactor_requires_feed")
    return state


def reconstruct_target(journal: Any, resource: str, index: int,
                       key: str = SUPPLY_KEY) -> "TargetVersion":
    """Rebuild the supply target committed at canonical ``index`` via chain.py."""
    resource = text(resource)
    index = integer(index, 1)
    with journal.transaction():
        frames = chain.canonical(journal.db, resource)
        require(index <= len(frames), "actuation_unknown_version",
                resource=resource, index=index, available=len(frames))
        image = chain.state_at(frames, index)
        head = frames[index - 1]["hash"]
    require(key in image and isinstance(image[key], dict), "supply_config_missing",
            resource=resource, index=index, key=key)
    spec = image[key]
    return TargetVersion(resource=resource, index=index, head=head,
                         state=normalize_state(spec), spec=spec)


@dataclass(frozen=True)
class TargetVersion:
    """An immutable pin of one canonical supply configuration version."""

    resource: str
    index: int
    head: str
    state: dict
    spec: dict


# ---------------------------------------------------------------------------
# Program model and planning
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Step:
    """One planned single-bank command.

    ``expected`` is the exact hardware state the command requires as its
    precondition; it is carried to the real bank on dispatch so a stale plan
    is rejected by the bank instead of being forced onto the hardware.
    """

    seq: int
    op: str
    expected: dict
    contactor: str | None = None

    def to_dict(self) -> dict:
        return {"seq": self.seq, "op": self.op, "contactor": self.contactor,
                "expected": self.expected}

    @classmethod
    def from_dict(cls, raw: dict) -> "Step":
        return cls(seq=integer(raw["seq"]), op=text(raw["op"]),
                   contactor=raw.get("contactor"), expected=raw["expected"])


@dataclass(frozen=True)
class Authorization:
    """The ordering-free grant under which a switch may be orchestrated.

    ``routes`` lists the route families the grant permits.  ``bridge_available``
    is the constraint on actually usable bridge components; ``bridge_quota``
    caps the number of bridge contactor commands (raise + lower each count) a
    program may consume; ``pause_allowed`` controls the offline-yield route.
    """

    scope: str = "supply-actuation"
    routes: tuple[str, ...] = (ROUTE_BRIDGE, ROUTE_PAUSE)
    bridge_available: bool = True
    bridge_quota: int | None = None
    pause_allowed: bool = True

    def __post_init__(self) -> None:
        require(isinstance(self.scope, str) and self.scope.strip(), "invalid_quota_scope")
        require(all(route in ROUTES for route in self.routes), "invalid_route")
        require(isinstance(self.bridge_available, bool), "invalid_bridge_availability")
        require(isinstance(self.pause_allowed, bool), "invalid_pause_authorization")
        if self.bridge_quota is not None:
            integer(self.bridge_quota)

    def to_dict(self) -> dict:
        return {"scope": self.scope, "routes": list(self.routes),
                "bridge_available": self.bridge_available,
                "bridge_quota": self.bridge_quota, "pause_allowed": self.pause_allowed}

    @classmethod
    def from_dict(cls, raw: dict) -> "Authorization":
        return cls(scope=raw.get("scope", "supply-actuation"),
                   routes=tuple(raw.get("routes", ROUTES)),
                   bridge_available=raw.get("bridge_available", True),
                   bridge_quota=raw.get("bridge_quota"),
                   pause_allowed=raw.get("pause_allowed", True))


@dataclass(frozen=True)
class Program:
    """A feasible, ordered sequence of single steps plus its cost metrics."""

    route: str
    start: dict
    target: dict
    steps: tuple[Step, ...]
    authorization: Authorization = field(default_factory=Authorization)

    @property
    def pause_steps(self) -> int:
        """Number of real service-pause commands (one per offline pause episode)."""
        return sum(step.op == "pause" for step in self.steps)

    @property
    def resume_steps(self) -> int:
        return sum(step.op == "resume" for step in self.steps)

    @property
    def bridge_actions(self) -> int:
        """Number of bridge contactor commands actually in the program."""
        return sum(step.contactor == "bridge" and step.op in _CONTACTOR_OPS
                   for step in self.steps)

    @property
    def bridge_raise_actions(self) -> int:
        return sum(step.contactor == "bridge" and step.op == "on" for step in self.steps)

    @property
    def bridge_lower_actions(self) -> int:
        return sum(step.contactor == "bridge" and step.op == "off" for step in self.steps)

    def metrics(self) -> dict:
        return {"pause_steps": self.pause_steps, "bridge_actions": self.bridge_actions}

    def encoded_steps(self) -> str:
        return encode([step.to_dict() for step in self.steps])


def step_ticket(order_id: str, step: Step) -> str:
    """Deterministic bank ticket for an order's step.

    Determinism is what makes a crashed-after-bank-action step recoverable:
    reissuing the same ticket with the same body replays the original receipt
    inside ``ContactorBank`` rather than performing a second action.
    """
    component = step.contactor if step.contactor is not None else "service"
    return f"{order_id}:{step.seq}:{step.op}:{component}"


def mirror_after(state: dict, op: str, contactor: str | None) -> dict:
    """Pure planning mirror of one ``ContactorBank.command`` transition."""
    require(op in ("on", "off", "pause", "resume"), "unknown_contactor_operation")
    if op in _CONTACTOR_OPS:
        require(contactor in CONTACTORS, "invalid_contactor")
    else:
        require(contactor is None, "invalid_contactor")
    after = {"service": state["service"], "on": list(state["on"])}
    on = set(after["on"])
    if op == "pause":
        after["service"] = False
    elif op == "resume":
        after["service"] = True
    elif op == "on":
        on.add(contactor)
    else:
        on.discard(contactor)
    after["on"] = sorted(on)
    return validate_state(after)


def _legal_edges(state: dict):
    """Yield ``(op, contactor, after)`` for every legal single command."""
    for name in sorted(CONTACTORS):
        if name in state["on"]:
            op = "off"
        else:
            op = "on"
        try:
            after = mirror_after(state, op, name)
        except Refused:
            continue
        yield op, name, after
    service_op = "pause" if state["service"] else "resume"
    try:
        after = mirror_after(state, service_op, None)
    except Refused:
        return
    yield service_op, None, after


def _state_key(state: dict) -> tuple:
    return (state["service"], tuple(state["on"]))


def _bfs_program(start: dict, target: dict, *, allow_service_ops: bool,
                 allow_bridge: bool, route: str,
                 auth: Authorization) -> Program | None:
    """Shortest legal path through the small state graph (deterministic edges)."""
    start = normalize_state(start)
    target = normalize_state(target)
    if start == target:
        return Program(route, start, target, (), auth)

    start_node = _state_key(start)
    queue = [start_node]
    parent: dict[tuple, tuple | None] = {start_node: None}
    edge: dict[tuple, tuple[str, str | None, dict]] = {}
    goal = None
    head = 0
    while head < len(queue):
        node = queue[head]
        head += 1
        service, on_tuple = node
        state = {"service": service, "on": list(on_tuple)}
        if state == target:
            goal = node
            break
        for op, contactor, after in _legal_edges(state):
            if op in _SERVICE_OPS and not allow_service_ops:
                continue
            if contactor == "bridge" and op in _CONTACTOR_OPS and not allow_bridge:
                continue
            next_node = _state_key(after)
            if next_node in parent:
                continue
            parent[next_node] = node
            edge[next_node] = (op, contactor, state)
            queue.append(next_node)

    if goal is None:
        return None

    reversed_steps: list[Step] = []
    node = goal
    while parent[node] is not None:
        op, contactor, before = edge[node]
        reversed_steps.append(Step(seq=len(reversed_steps), op=op,
                                   expected=before, contactor=contactor))
        node = parent[node]
    steps = tuple(reversed(reversed_steps))
    # Reassign seq in execution order.
    steps = tuple(Step(seq=i, op=s.op, expected=s.expected, contactor=s.contactor)
                  for i, s in enumerate(steps))
    return Program(route, start, target, steps, auth)


def plan_bridge(start: dict, target: dict, auth: Authorization) -> Program:
    """Continuous-service route: service stays enabled; bridge is the intermediate."""
    require(ROUTE_BRIDGE in auth.routes, "actuation_route_not_authorized",
            route=ROUTE_BRIDGE)
    require(auth.bridge_available, "actuation_bridge_unavailable")
    program = _bfs_program(start, target, allow_service_ops=False,
                           allow_bridge=True, route=ROUTE_BRIDGE, auth=auth)
    require(program is not None, "actuation_bridge_route_infeasible")
    if auth.bridge_quota is not None and program.bridge_actions > auth.bridge_quota:
        raise Refused("actuation_bridge_quota_exceeded",
                      required=program.bridge_actions, limit=auth.bridge_quota)
    return program


def plan_pause(start: dict, target: dict, auth: Authorization) -> Program:
    """Offline-yield route: one real pause, transfer with service down, resume.

    The canonical sequence never borrows the bridge as an intermediate supply,
    so its bridge-command consumption is zero unless the target itself names
    the bridge.
    """
    require(ROUTE_PAUSE in auth.routes, "actuation_route_not_authorized",
            route=ROUTE_PAUSE)
    require(auth.pause_allowed, "actuation_pause_not_authorized")
    start = normalize_state(start)
    target = normalize_state(target)
    if start == target:
        return Program(ROUTE_PAUSE, start, target, (), auth)

    steps: list[Step] = []
    state = dict(start)

    def add(op: str, contactor: str | None) -> None:
        expected = {"service": state["service"], "on": list(state["on"])}
        after = mirror_after(state, op, contactor)
        steps.append(Step(seq=len(steps), op=op, expected=expected, contactor=contactor))
        state.clear()
        state.update(after)

    if state["service"]:
        add("pause", None)
    for name in list(state["on"]):
        add("off", name)
    for name in target["on"]:
        if name not in state["on"]:
            add("on", name)
    if target["service"] and not state["service"]:
        add("resume", None)
    elif not target["service"] and state["service"]:
        add("pause", None)

    require(state == target, "actuation_pause_plan_mismatch", planned=state, target=target)
    program = Program(ROUTE_PAUSE, start, target, tuple(steps), auth)
    if auth.bridge_quota is not None and program.bridge_actions > auth.bridge_quota:
        raise Refused("actuation_bridge_quota_exceeded",
                      required=program.bridge_actions, limit=auth.bridge_quota)
    return program


def plan_program(start: dict, target: dict, route: str,
                 authorization: Authorization | None = None) -> Program:
    auth = authorization or Authorization()
    if route == ROUTE_BRIDGE:
        return plan_bridge(start, target, auth)
    if route == ROUTE_PAUSE:
        return plan_pause(start, target, auth)
    raise Refused("actuation_unknown_route", route=route)


@dataclass(frozen=True)
class ProgramSet:
    """All route programs an ordering-free authorization can actually execute."""

    start: dict
    target: dict
    authorization: Authorization
    programs: dict[str, Program] = field(default_factory=dict)

    def get(self, route: str) -> Program:
        require(route in self.programs, "actuation_route_unavailable", route=route,
                available=sorted(self.programs))
        return self.programs[route]

    def metrics(self) -> dict[str, dict]:
        return {route: program.metrics() for route, program in sorted(self.programs.items())}

    def pareto_frontier(self, *, max_depth: int = 8) -> list[Program]:
        return pareto_frontier(self.start, self.target, self.authorization,
                               max_depth=max_depth)

    def is_pareto_optimal(self, program: Program) -> bool:
        keys = {(p.pause_steps, p.bridge_actions) for p in self.pareto_frontier()}
        return (program.pause_steps, program.bridge_actions) in keys


def plan_routes(start: dict, target: dict,
                authorization: Authorization | None = None) -> ProgramSet:
    """Build every feasible route under the grant; infeasible routes are omitted."""
    auth = authorization or Authorization()
    current = normalize_state(start)
    wanted = normalize_state(target)
    programs: dict[str, Program] = {}
    if ROUTE_BRIDGE in auth.routes and auth.bridge_available:
        try:
            program = plan_bridge(current, wanted, auth)
        except Refused as error:
            if error.code not in ("actuation_bridge_route_infeasible",
                                   "actuation_bridge_quota_exceeded"):
                raise
        else:
            programs[ROUTE_BRIDGE] = program
    if ROUTE_PAUSE in auth.routes and auth.pause_allowed:
        programs[ROUTE_PAUSE] = plan_pause(current, wanted, auth)
    require(programs, "actuation_no_feasible_route")
    return ProgramSet(start=current, target=wanted, authorization=auth, programs=programs)


def pareto_frontier(start: dict, target: dict,
                     authorization: Authorization | None = None,
                     *, max_depth: int = 8) -> list[Program]:
    """Enumerate bounded legal sequences and return the ``(pause, bridge)`` front.

    The two cost axes are the number of pause commands and the number of bridge
    commands.  A program on the frontier cannot have both counts reduced by any
    other feasible program.
    """
    auth = authorization or Authorization()
    current = normalize_state(start)
    wanted = normalize_state(target)
    best: dict[tuple[int, int], Program] = {}

    def walk(state: dict, previous: dict | None, steps: list[Step]) -> None:
        if len(steps) > max_depth:
            return
        if state == wanted:
            program = Program("frontier", current, wanted, tuple(steps), auth)
            key = (program.pause_steps, program.bridge_actions)
            best.setdefault(key, program)
            return
        for op, contactor, after in _legal_edges(state):
            # Immediate backtracking only adds steps/costs and can never improve
            # either Pareto axis; skipping it keeps the enumeration bounded.
            if previous is not None and after == previous:
                continue
            expected = {"service": state["service"], "on": list(state["on"])}
            steps.append(Step(seq=len(steps), op=op, expected=expected, contactor=contactor))
            walk(after, state, steps)
            steps.pop()

    walk(current, None, [])
    keys = sorted(best)
    front: list[Program] = []
    for key in keys:
        dominated = any(other[0] <= key[0] and other[1] <= key[1] and other != key
                        for other in keys)
        if not dominated:
            front.append(best[key])
    return sorted(front, key=lambda p: (p.pause_steps, p.bridge_actions))


# ---------------------------------------------------------------------------
# Durable coordinator run record
# ---------------------------------------------------------------------------

RUN_DDL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    resource TEXT NOT NULL,
    target_index INTEGER NOT NULL,
    target_head TEXT NOT NULL,
    target_state TEXT NOT NULL,
    target_spec TEXT NOT NULL,
    route TEXT NOT NULL,
    authorization TEXT NOT NULL,
    start_state TEXT NOT NULL,
    program TEXT NOT NULL,
    status TEXT NOT NULL,
    error_code TEXT,
    created_tick INTEGER NOT NULL,
    updated_tick INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS progress (
    order_id TEXT NOT NULL REFERENCES orders(order_id),
    seq INTEGER NOT NULL,
    ticket TEXT NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    contactor TEXT,
    expected TEXT NOT NULL,
    receipt TEXT NOT NULL,
    recorded_tick INTEGER NOT NULL,
    PRIMARY KEY(order_id, seq)
);
CREATE TABLE IF NOT EXISTS quota_ledger (
    scope TEXT PRIMARY KEY,
    bridge_commands INTEGER NOT NULL DEFAULT 0,
    pause_episodes INTEGER NOT NULL DEFAULT 0,
    updated_tick INTEGER NOT NULL
);
"""


class RunStore:
    """SQLite coordinator record: orders, per-step receipts and quota usage."""

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.RLock()
        self.db = sqlite3.connect(path, isolation_level=None, timeout=10,
                                  check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(RUN_DDL)

    def close(self) -> None:
        with self._lock:
            self.db.close()

    def max_tick(self) -> int:
        with self._lock:
            row = self.db.execute(
                "SELECT COALESCE(MAX(t),0) AS t FROM ("
                "SELECT created_tick AS t FROM orders UNION ALL "
                "SELECT updated_tick FROM orders UNION ALL "
                "SELECT recorded_tick FROM progress)").fetchone()
            return int(row["t"])

    def get_order_row(self, order_id: str) -> sqlite3.Row | None:
        with self._lock:
            return self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                   (order_id,)).fetchone()

    def get_order(self, order_id: str) -> dict:
        row = self.get_order_row(text(order_id))
        require(row is not None, "actuation_unknown_order", order_id=order_id)
        return self.decode_order(row)

    @staticmethod
    def decode_order(row: sqlite3.Row) -> dict:
        order = dict(row)
        order["target_state"] = json.loads(order["target_state"])
        order["target_spec"] = json.loads(order["target_spec"])
        order["authorization"] = Authorization.from_dict(json.loads(order["authorization"]))
        order["start_state"] = json.loads(order["start_state"])
        order["program"] = tuple(Step.from_dict(item)
                                 for item in json.loads(order["program"]))
        return order

    def create_order(self, order: dict) -> None:
        with self._lock:
            self.db.execute("""
                INSERT INTO orders (order_id, resource, target_index, target_head,
                    target_state, target_spec, route, authorization, start_state,
                    program, status, error_code, created_tick, updated_tick)
                VALUES (:order_id, :resource, :target_index, :target_head,
                    :target_state, :target_spec, :route, :authorization,
                    :start_state, :program, 'open', NULL, :tick, :tick)
            """, order)

    def update_status(self, order_id: str, status: str, *,
                      error_code: str | None = None, tick: int) -> None:
        with self._lock:
            self.db.execute(
                "UPDATE orders SET status=?, error_code=COALESCE(?, error_code), "
                "updated_tick=? WHERE order_id=?",
                (status, error_code, tick, order_id))

    def get_progress(self, order_id: str, seq: int) -> sqlite3.Row | None:
        with self._lock:
            return self.db.execute(
                "SELECT * FROM progress WHERE order_id=? AND seq=?",
                (order_id, seq)).fetchone()

    def list_progress(self, order_id: str) -> list[dict]:
        with self._lock:
            rows = self.db.execute(
                "SELECT * FROM progress WHERE order_id=? ORDER BY seq",
                (order_id,)).fetchall()
        return [dict(row) for row in rows]

    def add_progress(self, order_id: str, seq: int, ticket: str, step: Step,
                     receipt: dict, scope: str, tick: int) -> None:
        is_bridge = step.contactor == "bridge" and step.op in _CONTACTOR_OPS
        is_pause = step.op == "pause"
        with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute("""
                    INSERT INTO progress (order_id, seq, ticket, operation, contactor,
                        expected, receipt, recorded_tick)
                    VALUES (?,?,?,?,?,?,?,?)
                """, (order_id, seq, ticket, step.op, step.contactor,
                      encode(step.expected), encode(receipt), tick))
                self.db.execute("""
                    INSERT INTO quota_ledger (scope, bridge_commands, pause_episodes, updated_tick)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(scope) DO UPDATE SET
                        bridge_commands=bridge_commands+excluded.bridge_commands,
                        pause_episodes=pause_episodes+excluded.pause_episodes,
                        updated_tick=excluded.updated_tick
                """, (scope, int(is_bridge), int(is_pause), tick))
                self.db.execute("UPDATE orders SET status='running', updated_tick=? "
                                "WHERE order_id=?", (tick, order_id))
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def quota(self, scope: str) -> dict:
        with self._lock:
            row = self.db.execute("SELECT * FROM quota_ledger WHERE scope=?",
                                  (text(scope),)).fetchone()
        if row is None:
            return {"scope": scope, "bridge_commands": 0, "pause_episodes": 0}
        return {"scope": scope, "bridge_commands": row["bridge_commands"],
                "pause_episodes": row["pause_episodes"]}


@dataclass
class RunReport:
    order_id: str
    status: str
    receipts: list[dict]
    hardware: dict

    def to_dict(self) -> dict:
        return {"order_id": self.order_id, "status": self.status,
                "receipts": self.receipts, "hardware": self.hardware}


StepObserver = Callable[[Step, dict, dict], None]


class Orchestrator:
    """Plan against chain-pinned targets and drive the real contactor bank.

    Parameters
    ----------
    record_path:
        SQLite file for the coordinator run record (temporary in tests).
    bank_path:
        SQLite file for the independent contactor bank; ignored when ``bank``
        is supplied (e.g. an in-test ``ContactorBank`` over a temp file).
    """

    def __init__(self, record_path: str | os.PathLike[str],
                 bank_path: str | os.PathLike[str] | None = None, *,
                 bank: ContactorBank | None = None,
                 resource: str = RESOURCE):
        self.store = RunStore(os.fspath(record_path))
        if bank is not None:
            self.bank = bank
        else:
            require(bank_path is not None and bool(os.fspath(bank_path).strip()),
                    "invalid_bank_path")
            self.bank = ContactorBank(os.fspath(bank_path))
        self.resource = text(resource)
        self._tick = self.store.max_tick()

    def close(self) -> None:
        self.store.close()

    def _next_tick(self) -> int:
        self._tick += 1
        return self._tick

    # -- planning and order opening ----------------------------------------

    def read_hardware(self) -> dict:
        return self.bank.read()

    def plan(self, target: dict | TargetVersion,
             authorization: Authorization | None = None, *,
             start: dict | None = None) -> ProgramSet:
        wanted = target.state if isinstance(target, TargetVersion) else target
        current = start if start is not None else self.bank.read()
        return plan_routes(current, wanted, authorization)

    def open_order(self, order_id: str, program: Program,
                   target_version: TargetVersion | None = None, *,
                   authorization: Authorization | None = None) -> dict:
        order_id = text(order_id)
        require(self.store.get_order_row(order_id) is None,
                "actuation_order_exists", order_id=order_id)
        auth = authorization or program.authorization
        if target_version is not None:
            require(normalize_state(target_version.state) == normalize_state(program.target),
                    "actuation_target_binding_mismatch")
            resource, index = target_version.resource, target_version.index
            head, spec = target_version.head, target_version.spec
        else:
            resource, index = self.resource, 0
            head, spec = digest(program.target), program.target
        tick = self._next_tick()
        self.store.create_order({
            "order_id": order_id, "resource": resource, "target_index": index,
            "target_head": head, "target_state": encode(program.target),
            "target_spec": encode(spec), "route": program.route,
            "authorization": encode(auth.to_dict()),
            "start_state": encode(program.start), "program": program.encoded_steps(),
            "tick": tick,
        })
        return self.store.get_order(order_id)

    def open_from_chain(self, order_id: str, journal: Any, index: int, *,
                        route: str = ROUTE_BRIDGE,
                        authorization: Authorization | None = None,
                        resource: str | None = None,
                        start: dict | None = None) -> dict:
        """Pin chain position ``index`` as this order's immutable target and plan."""
        version = reconstruct_target(journal, resource or self.resource, index)
        auth = authorization or Authorization()
        current = start if start is not None else self.bank.read()
        program = plan_program(current, version.state, route, auth)
        return self.open_order(order_id, program, version, authorization=auth)

    # -- execution and recovery --------------------------------------------

    def order(self, order_id: str) -> dict:
        return self.store.get_order(order_id)

    def progress(self, order_id: str) -> list[dict]:
        rows = self.store.list_progress(order_id)
        for row in rows:
            row["receipt"] = json.loads(row["receipt"])
            row["expected"] = json.loads(row["expected"])
        return rows

    def quota_status(self, scope: str | None = None,
                     authorization: Authorization | None = None) -> dict:
        auth = authorization or Authorization()
        scope = scope or auth.scope
        status = self.store.quota(scope)
        limit = auth.bridge_quota
        status["bridge_quota"] = limit
        status["bridge_remaining"] = (None if limit is None
                                      else max(0, limit - status["bridge_commands"]))
        return status

    @staticmethod
    def _step_for(order: dict, seq: int) -> Step:
        for step in order["program"]:
            if step.seq == seq:
                return step
        raise Refused("actuation_unknown_step", order_id=order["order_id"], seq=seq)

    def ticket_for(self, order_id: str, seq: int) -> str:
        return step_ticket(order_id, self._step_for(self.order(order_id), seq))

    def issue_step(self, order_id: str, seq: int) -> dict:
        """Dispatch exactly one planned step to the real bank.

        This is the single-step interface boundary.  It intentionally writes
        only the bank receipt; coordinator progress is recorded separately by
        :meth:`record_progress`, leaving the crash window in which the bank is
        ahead of the coordinator.
        """
        order = self.order(order_id)
        step = self._step_for(order, seq)
        return self.bank.command(step_ticket(order_id, step), step.op,
                                step.expected, contactor=step.contactor)

    def record_progress(self, order_id: str, seq: int, receipt: dict) -> None:
        order = self.order(order_id)
        step = self._step_for(order, seq)
        ticket = step_ticket(order_id, step)
        self.store.add_progress(order_id, seq, ticket, step, receipt,
                                order["authorization"].scope, self._next_tick())

    def run_order(self, order_id: str, *, on_step: StepObserver | None = None) -> RunReport:
        """Execute every pending step through the bank and record receipts.

        Already recorded steps are skipped.  A missing progress row is always
        dispatched with the deterministic ticket, so an action the bank
        already persisted is replayed to its original receipt rather than
        executed twice.  A bank refusal marks the order ``failed`` and
        propagates; the durable record stays inspectable and recoverable.
        """
        order = self.order(order_id)
        if order["status"] == "completed":
            receipts = [row["receipt"] if isinstance(row["receipt"], dict)
                        else json.loads(row["receipt"])
                        for row in self.progress(order_id)]
            return RunReport(order_id, "completed", receipts, self.bank.read())
        require(order["status"] in ("open", "running", "failed"),
                "actuation_order_closed", order_id=order_id, status=order["status"])
        self.store.update_status(order_id, "running", tick=self._next_tick())

        receipts: list[dict] = []
        try:
            for step in order["program"]:
                done = self.store.get_progress(order_id, step.seq)
                if done is not None:
                    receipts.append(json.loads(done["receipt"]))
                    continue
                receipt = self.issue_step(order_id, step.seq)
                self.record_progress(order_id, step.seq, receipt)
                observed = self.bank.read()
                if on_step is not None:
                    on_step(step, receipt, observed)
                receipts.append(receipt)
        except Refused as error:
            self.store.update_status(order_id, "failed", error_code=error.code,
                                     tick=self._next_tick())
            raise
        self.store.update_status(order_id, "completed", tick=self._next_tick())
        return RunReport(order_id, "completed", receipts, self.bank.read())

    def resume_order(self, order_id: str, *, on_step: StepObserver | None = None) -> RunReport:
        """Recover and continue an order after a restart or a crash window."""
        return self.run_order(order_id, on_step=on_step)


# Descriptive aliases for the orchestration entry point.
ActuationOrchestrator = Orchestrator
Actuator = Orchestrator


# ---------------------------------------------------------------------------
# Small inspection helpers for tests and operators
# ---------------------------------------------------------------------------

def bank_command_rows(bank_path: str) -> list[dict]:
    """Read the raw durable command/receipt rows of a contactor bank."""
    with closing(sqlite3.connect(bank_path)) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(
            "SELECT ticket, body, result FROM commands ORDER BY rowid")]
