"""Behavioral coverage for the automatic, recoverable contactor orchestration.

Every scenario uses only simulated components (``ContactorBank``) and fresh
temporary SQLite databases; the canonical supply chain is driven through the
real Journal commit/quorum machinery so chain.py reconstruction is exercised
end to end.
"""

import json
import tempfile
import threading
import unittest
from pathlib import Path

from epoch_fence import chain
from epoch_fence.__main__ import open_engine
from epoch_fence.actuation import (
    ROUTE_BRIDGE,
    ROUTE_PAUSE,
    SUPPLY_KEY,
    Authorization,
    Orchestrator,
    bank_command_rows,
    normalize_state,
    pareto_frontier,
    plan_program,
    plan_routes,
    reconstruct_target,
    step_ticket,
    mirror_after,
)
from epoch_fence.contactors import ContactorBank
from epoch_fence.engine import Refused

RESOURCE = "supply"

S_PRIMARY = {"service": True, "on": ["primary"]}
S_ALTERNATE = {"service": True, "on": ["alternate"]}
S_BRIDGE = {"service": True, "on": ["bridge"]}
S_RAISED_BRIDGE_WITH_PRIMARY = {"service": True, "on": ["bridge", "primary"]}
S_BRIDGE_ONLY = {"service": True, "on": ["bridge"]}
S_PAUSED_PRIMARY = {"service": False, "on": ["primary"]}
S_PAUSED_EMPTY = {"service": False, "on": []}
S_PAUSED_ALTERNATE = {"service": False, "on": ["alternate"]}

BRIDGE_OPS = [("on", "bridge"), ("off", "primary"),
              ("on", "alternate"), ("off", "bridge")]
PAUSE_OPS = [("pause", None), ("off", "primary"),
             ("on", "alternate"), ("resume", None)]


def apply_event(journal, receipt, op, **data):
    result = journal.apply({"id": receipt, "op": op, "data": data})
    assert result["ok"], result
    return result


def init_supply_chain(journal, resource=RESOURCE, voters=("north", "south", "west")):
    """Configure the council, initialize the store and enroll the voters."""
    apply_event(journal, f"council-{resource}", "configure", resource=resource,
                voters=list(voters), max_lease=100)
    apply_event(journal, f"initialize-{resource}", "initialize", resource=resource)
    for voter in voters:
        apply_event(journal, f"enroll-{resource}-{voter}", "enroll",
                    resource=resource, voter=voter)


def commit_supply_version(journal, resource, supply, index, *, key=SUPPLY_KEY):
    """Commit one canonical supply configuration at ``index`` via the real chain."""
    term = index
    tick = 1 + 10 * (index - 1)
    tag = f"{resource}-v{index}"
    holder = f"line-{term}"
    nomination = apply_event(journal, f"nominate-{tag}", "nominate",
                             resource=resource, term=term, holder=holder,
                             start=tick, stop=tick + 100)
    fingerprint = nomination["fingerprint"]
    apply_event(journal, f"promise-{tag}-north", "promise", resource=resource,
                term=term, voter="north", tick=tick, fingerprint=fingerprint)
    apply_event(journal, f"promise-{tag}-south", "promise", resource=resource,
                term=term, voter="south", tick=tick, fingerprint=fingerprint)
    issued = apply_event(journal, f"issue-{tag}", "issue", resource=resource,
                         term=term, tick=tick)
    token = issued["token"]
    apply_event(journal, f"fence-{tag}", "fence", resource=resource, token=token,
                holder=holder, tick=tick)
    frames = chain.canonical(journal.db, resource)
    parent = chain.genesis(resource) if not frames else frames[-1]["hash"]
    prepared = apply_event(journal, f"prepare-{tag}", "prepare", resource=resource,
                           holder=holder, token=token, tick=tick + 1, parent=parent,
                           edits=[{"action": "put", "key": key, "value": supply}])
    apply_event(journal, f"vote-{tag}-north", "write_vote", proposal=f"prepare-{tag}",
                hash=prepared["hash"], voter="north", tick=tick + 1)
    apply_event(journal, f"vote-{tag}-south", "write_vote", proposal=f"prepare-{tag}",
                hash=prepared["hash"], voter="south", tick=tick + 2)
    return apply_event(journal, f"commit-{tag}", "commit",
                       proposal=f"prepare-{tag}", tick=tick + 2)


def ticket_for(order_id, seq, op, contactor):
    return f"{order_id}:{seq}:{op}:{contactor if contactor is not None else 'service'}"


def ticket_parts(ticket):
    _order_id, _seq, op, component = ticket.split(":")
    return op, component


def program_from_order(orch, order_id):
    from epoch_fence.actuation import Program
    order = orch.order(order_id)
    return Program(route=order["route"], start=order["start_state"],
                   target=order["target_state"], steps=order["program"],
                   authorization=order["authorization"])


class ChainReconstructionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="actuation-chain-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.journal = open_engine(self.root / "chain.sqlite")
        self.addCleanup(self.journal.db.close)
        init_supply_chain(self.journal)
        commit_supply_version(self.journal, RESOURCE, S_PRIMARY, 1)
        commit_supply_version(self.journal, RESOURCE, S_ALTERNATE, 2)
        commit_supply_version(self.journal, RESOURCE, S_BRIDGE, 3)

    def test_chain_rebuilds_each_pinned_target_version(self):
        frames = chain.canonical(self.journal.db, RESOURCE)
        self.assertEqual(3, len(frames))
        first = reconstruct_target(self.journal, RESOURCE, 1)
        second = reconstruct_target(self.journal, RESOURCE, 2)
        third = reconstruct_target(self.journal, RESOURCE, 3)
        self.assertEqual(S_PRIMARY, first.state)
        self.assertEqual(S_ALTERNATE, second.state)
        self.assertEqual(S_BRIDGE, third.state)
        self.assertEqual(2, second.index)
        self.assertEqual(frames[1]["hash"], second.head)
        # Rebuilding an older position is not affected by later commits.
        self.assertEqual(S_ALTERNATE,
                         chain.state_at(frames, 2)["supply"])
        self.assertEqual(S_BRIDGE, chain.state_at(frames, 3)["supply"])

    def test_unknown_position_and_missing_key_are_refused(self):
        with self.assertRaises(Refused) as caught:
            reconstruct_target(self.journal, RESOURCE, 9)
        self.assertEqual("actuation_unknown_version", caught.exception.code)

        other = open_engine(self.root / "plain.sqlite")
        self.addCleanup(other.db.close)
        init_supply_chain(other, resource="plain")
        commit_supply_version(other, "plain", "dry", 1, key="mode")
        with self.assertRaises(Refused) as caught:
            reconstruct_target(other, "plain", 1)
        self.assertEqual("supply_config_missing", caught.exception.code)

    def test_target_spec_spellings_and_interlocks(self):
        self.assertEqual(S_ALTERNATE, normalize_state({"feed": "alternate"}))
        self.assertEqual(S_ALTERNATE, normalize_state(
            {"service": True, "primary": False, "alternate": True, "bridge": False}))
        self.assertEqual(S_BRIDGE, normalize_state({"service": True, "on": ["bridge"]}))
        with self.assertRaises(Refused) as caught:
            normalize_state({"service": True, "on": ["primary", "alternate"]})
        self.assertEqual("contactor_feeder_conflict", caught.exception.code)
        with self.assertRaises(Refused) as caught:
            normalize_state({"service": True, "on": []})
        self.assertEqual("contactor_requires_feed", caught.exception.code)


class PlanningTests(unittest.TestCase):
    def test_order_free_grant_yields_both_pareto_optimal_routes(self):
        grant = Authorization()  # no ordering / route preference
        programs = plan_routes(S_PRIMARY, S_ALTERNATE, grant)
        self.assertEqual(set(programs.programs), {ROUTE_BRIDGE, ROUTE_PAUSE})

        bridge = programs.get(ROUTE_BRIDGE)
        pause = programs.get(ROUTE_PAUSE)
        self.assertEqual([(s.op, s.contactor) for s in bridge.steps], BRIDGE_OPS)
        self.assertEqual([(s.op, s.contactor) for s in pause.steps], PAUSE_OPS)
        self.assertEqual({"pause_steps": 0, "bridge_actions": 2}, bridge.metrics())
        self.assertEqual({"pause_steps": 1, "bridge_actions": 0}, pause.metrics())

        # Every planned pre-state is exactly the previous post-state and every
        # mirrored transition satisfies the bank interlocks.
        for program in (bridge, pause):
            state = dict(program.start)
            for step in program.steps:
                self.assertEqual(state, step.expected)
                state = mirror_after(step.expected, step.op, step.contactor)
            self.assertEqual(program.target, state)

        frontier = pareto_frontier(S_PRIMARY, S_ALTERNATE, max_depth=8)
        self.assertEqual({(0, 2), (1, 0)},
                         {(p.pause_steps, p.bridge_actions) for p in frontier})
        self.assertTrue(programs.is_pareto_optimal(bridge))
        self.assertTrue(programs.is_pareto_optimal(pause))
        # No program can have neither pause steps nor bridge borrow actions:
        # the direct primary->alternate switch is illegal at the real bank.
        # A zero bridge allowance therefore makes the continuous route infeasible.
        with self.assertRaises(Refused) as caught:
            plan_program(S_PRIMARY, S_ALTERNATE, ROUTE_BRIDGE,
                         Authorization(bridge_quota=0))
        self.assertEqual("actuation_bridge_quota_exceeded", caught.exception.code)
        self.assertEqual(2, caught.exception.details["required"])

    def test_bridge_availability_and_quota_change_the_executable_plan(self):
        # Bridge physically/authorization-unavailable: only the pause route.
        no_bridge = Authorization(bridge_available=False)
        programs = plan_routes(S_PRIMARY, S_ALTERNATE, no_bridge)
        self.assertEqual([ROUTE_PAUSE], list(programs.programs))
        with self.assertRaises(Refused) as caught:
            plan_program(S_PRIMARY, S_ALTERNATE, ROUTE_BRIDGE, no_bridge)
        self.assertEqual("actuation_bridge_unavailable", caught.exception.code)

        # One bridge command allowance cannot fund raise + lower (two commands).
        tight_quota = Authorization(bridge_quota=1)
        programs = plan_routes(S_PRIMARY, S_ALTERNATE, tight_quota)
        self.assertEqual([ROUTE_PAUSE], list(programs.programs))
        with self.assertRaises(Refused) as caught:
            plan_program(S_PRIMARY, S_ALTERNATE, ROUTE_BRIDGE, tight_quota)
        self.assertEqual("actuation_bridge_quota_exceeded", caught.exception.code)
        self.assertEqual(2, caught.exception.details["required"])
        self.assertEqual(1, caught.exception.details["limit"])

        # Two commands (one real borrow episode) make the bridge route executable.
        enough = Authorization(bridge_quota=2)
        programs = plan_routes(S_PRIMARY, S_ALTERNATE, enough)
        self.assertEqual({ROUTE_BRIDGE, ROUTE_PAUSE}, set(programs.programs))
        self.assertEqual(2, programs.get(ROUTE_BRIDGE).bridge_actions)

        # A grant that forbids offline pause leaves the continuous route only.
        no_pause = Authorization(pause_allowed=False)
        programs = plan_routes(S_PRIMARY, S_ALTERNATE, no_pause)
        self.assertEqual([ROUTE_BRIDGE], list(programs.programs))
        with self.assertRaises(Refused) as caught:
            plan_program(S_PRIMARY, S_ALTERNATE, ROUTE_PAUSE, no_pause)
        self.assertEqual("actuation_pause_not_authorized", caught.exception.code)

    def test_pause_program_uses_no_temporary_bridge(self):
        pause = plan_program(S_PRIMARY, S_ALTERNATE, ROUTE_PAUSE, Authorization())
        self.assertEqual(0, pause.bridge_actions)
        self.assertFalse(any(step.contactor == "bridge" for step in pause.steps))
        self.assertEqual(1, pause.pause_steps)
        self.assertEqual(1, pause.resume_steps)


class ActuationExecutionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="actuation-run-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.journal = open_engine(self.root / "chain.sqlite")
        self.addCleanup(self.journal.db.close)
        init_supply_chain(self.journal)
        commit_supply_version(self.journal, RESOURCE, S_PRIMARY, 1)
        commit_supply_version(self.journal, RESOURCE, S_ALTERNATE, 2)

    def test_position_two_bridge_route_runs_in_background_with_unpaused_view(self):
        record_path = self.root / "records-bridge.sqlite"
        bank_path = self.root / "bank-bridge.sqlite"
        orch = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(orch.close)
        auth = Authorization(scope="bridge-grant", bridge_quota=2)

        order = orch.open_from_chain("order-bridge", self.journal, 2,
                                     route=ROUTE_BRIDGE, authorization=auth)
        self.assertEqual(2, order["target_index"])
        self.assertEqual(S_ALTERNATE, order["target_state"])
        self.assertEqual(S_PRIMARY, order["start_state"])

        observed_log = []
        worker_error = []
        report_holder = {}

        def on_step(step, receipt, observed):
            observed_log.append((step.seq, step.op, step.contactor, observed, receipt))

        def worker():
            try:
                report_holder["report"] = orch.run_order(
                    "order-bridge", on_step=on_step)
            except BaseException as error:  # surfaced on the main thread
                worker_error.append(error)

        # Independent customer-side poller reading the real bank while the
        # background orchestration is in flight.
        stop_poll = threading.Event()
        polled = []
        probe = ContactorBank(bank_path)

        def poll():
            while not stop_poll.wait(0.002):
                polled.append(probe.read())

        poller = threading.Thread(target=poll, daemon=True)
        poller.start()
        worker_thread = threading.Thread(target=worker, daemon=True)
        worker_thread.start()
        worker_thread.join(20)
        stop_poll.set()
        poller.join(5)

        self.assertFalse(worker_thread.is_alive(), "bridge run did not finish")
        self.assertEqual([], worker_error, worker_error)
        report = report_holder["report"]
        self.assertEqual("completed", report.status)

        # Exactly four real single-step commands, in the legal bridge sequence.
        self.assertEqual(
            [ticket_for("order-bridge", i, op, c) for i, (op, c) in enumerate(BRIDGE_OPS)],
            [row["ticket"] for row in bank_command_rows(str(bank_path))])
        self.assertEqual(4, len(report.receipts))
        self.assertEqual(4, len(observed_log))

        # Every persisted action carries its pre-state and a legal post-state;
        # the coordinator's planned preconditions match the mechanical receipts.
        for step, receipt in zip(order["program"], report.receipts):
            self.assertEqual(step.expected, receipt["before"])
            normalize_state(receipt["after"])  # raises on feeder/service violation
            self.assertEqual(receipt["ticket"],
                             step_ticket("order-bridge", step))

        # The continuous route never pauses: every observed/polled state has
        # service enabled, and the recorded observation stream matches receipts.
        self.assertTrue(all(item[3]["service"] for item in observed_log))
        self.assertTrue(all(state["service"] for state in polled))
        self.assertEqual([receipt["after"] for _, _, _, _, receipt in observed_log],
                         [receipt["after"] for receipt in report.receipts])

        # Real raise-bridge and lower-bridge both happened against the bank.
        raise_receipt = report.receipts[0]
        lower_receipt = report.receipts[3]
        self.assertEqual("on", raise_receipt["ticket"].split(":")[2])
        self.assertIn("bridge", raise_receipt["after"]["on"])
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, raise_receipt["after"])
        self.assertEqual("off", lower_receipt["ticket"].split(":")[2])
        self.assertEqual(S_ALTERNATE, lower_receipt["after"])
        self.assertNotIn("bridge", lower_receipt["after"]["on"])
        self.assertFalse(any(":pause:" in row["ticket"] or ":resume:" in row["ticket"]
                             for row in bank_command_rows(str(bank_path))))

        # The real bank file (reopened through the production interface) ends
        # at the chain-pinned target, and every ticket replays its original
        # receipt from the durable commands table.
        self.assertEqual(S_ALTERNATE, ContactorBank(bank_path).read())
        replay_bank = ContactorBank(bank_path)
        for step, receipt in zip(order["program"], report.receipts):
            replay = replay_bank.command(
                step_ticket("order-bridge", step), step.op, step.expected,
                contactor=step.contactor)
            self.assertEqual(receipt, replay)
        raw_rows = bank_command_rows(str(bank_path))
        self.assertEqual(4, len(raw_rows))
        for row, receipt in zip(raw_rows, report.receipts):
            self.assertEqual(receipt, json.loads(row["result"]))

        # Bridge quota is charged for the two actually executed bridge commands.
        ledger = orch.store.quota("bridge-grant")
        self.assertEqual(2, ledger["bridge_commands"])
        self.assertEqual(0, ledger["pause_episodes"])
        quota_view = orch.quota_status("bridge-grant", authorization=auth)
        self.assertEqual(2, quota_view["bridge_quota"])
        self.assertEqual(0, quota_view["bridge_remaining"])

        # A fresh coordinator process reopening both files sees the completed
        # record; resuming is idempotent and adds no bank commands.
        restarted = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(restarted.close)
        self.assertEqual("completed", restarted.order("order-bridge")["status"])
        again = restarted.resume_order("order-bridge")
        self.assertEqual("completed", again.status)
        self.assertEqual(report.receipts, again.receipts)
        self.assertEqual(4, len(bank_command_rows(str(bank_path))))
        self.assertEqual(4, len(restarted.progress("order-bridge")))

    def test_pause_route_records_a_real_pause_to_resume_and_keeps_bridge_quota(self):
        record_path = self.root / "records-pause.sqlite"
        bank_path = self.root / "bank-pause.sqlite"
        orch = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(orch.close)
        auth = Authorization(scope="pause-grant", bridge_quota=2)

        order = orch.open_from_chain("order-pause", self.journal, 2,
                                     route=ROUTE_PAUSE, authorization=auth)
        self.assertEqual([(s.op, s.contactor) for s in order["program"]], PAUSE_OPS)

        observations = []
        report = orch.run_order(
            "order-pause",
            on_step=lambda step, receipt, observed: observations.append(
                (step.op, observed, receipt)))

        self.assertEqual("completed", report.status)
        self.assertEqual(S_ALTERNATE, report.hardware)
        self.assertEqual(S_ALTERNATE, ContactorBank(bank_path).read())

        pause_receipt = report.receipts[0]
        resume_receipt = report.receipts[3]
        # The pause is a real persisted hardware transition, not an estimate.
        self.assertEqual("pause", pause_receipt["ticket"].split(":")[2])
        self.assertEqual(S_PRIMARY, pause_receipt["before"])
        self.assertEqual(S_PAUSED_PRIMARY, pause_receipt["after"])
        self.assertEqual("resume", resume_receipt["ticket"].split(":")[2])
        self.assertEqual(S_PAUSED_ALTERNATE, resume_receipt["before"])
        self.assertEqual(S_ALTERNATE, resume_receipt["after"])

        # An observer actually saw service down in the middle of the sequence.
        observed_states = [observed for _, observed, _ in observations]
        self.assertIn(S_PAUSED_PRIMARY, observed_states)
        self.assertIn(S_PAUSED_EMPTY, observed_states)
        self.assertIn(S_PAUSED_ALTERNATE, observed_states)
        self.assertFalse(all(state["service"] for state in observed_states))

        # No bridge command was issued through the real bank; parsing the raw
        # bodies proves the temporary bridge allowance was not consumed.
        raw = bank_command_rows(str(bank_path))
        self.assertEqual(4, len(raw))
        bridge_bodies = [row for row in raw if json.loads(row["body"])[2] == "bridge"]
        self.assertEqual([], bridge_bodies)
        self.assertEqual(
            ["order-pause:0:pause:service", "order-pause:1:off:primary",
             "order-pause:2:on:alternate", "order-pause:3:resume:service"],
            [row["ticket"] for row in raw])

        ledger = orch.store.quota("pause-grant")
        self.assertEqual(0, ledger["bridge_commands"])
        self.assertEqual(1, ledger["pause_episodes"])
        quota_view = orch.quota_status("pause-grant", authorization=auth)
        self.assertEqual(2, quota_view["bridge_quota"])
        self.assertEqual(2, quota_view["bridge_remaining"])

        # The run record retains the genuine pause receipt and the order stays
        # bound to canonical position 2 after a coordinator restart.
        restarted = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(restarted.close)
        saved = restarted.progress("order-pause")
        self.assertEqual(4, len(saved))
        self.assertEqual(pause_receipt, saved[0]["receipt"])
        self.assertEqual(2, restarted.order("order-pause")["target_index"])

    def test_both_routes_execute_from_identical_components_and_start_state(self):
        for route, name in ((ROUTE_BRIDGE, "dual-bridge"), (ROUTE_PAUSE, "dual-pause")):
            with self.subTest(route=route):
                record_path = self.root / f"records-{name}.sqlite"
                bank_path = self.root / f"bank-{name}.sqlite"
                orch = Orchestrator(record_path, bank_path, resource=RESOURCE)
                self.addCleanup(orch.close)
                # Every fresh bank starts at service-on / primary-only.
                self.assertEqual(S_PRIMARY, orch.read_hardware())
                auth = Authorization(scope=f"grant-{route}")
                order = orch.open_from_chain(f"order-{name}", self.journal, 2,
                                            route=route, authorization=auth)
                report = orch.run_order(f"order-{name}")
                self.assertEqual("completed", report.status)
                self.assertEqual(S_ALTERNATE, report.hardware)
                self.assertEqual(S_ALTERNATE, ContactorBank(bank_path).read())

                parsed = [ticket_parts(r["ticket"]) for r in report.receipts]
                bridge_commands = sum(1 for _, component in parsed if component == "bridge")
                pause_commands = sum(1 for op, _ in parsed if op == "pause")
                resume_commands = sum(1 for op, _ in parsed if op == "resume")
                if route == ROUTE_BRIDGE:
                    self.assertEqual(2, bridge_commands)
                    self.assertEqual(0, pause_commands)
                    self.assertEqual(0, resume_commands)
                    self.assertIn(("on", "bridge"), parsed)
                    self.assertIn(("off", "bridge"), parsed)
                else:
                    self.assertEqual(0, bridge_commands)
                    self.assertEqual(1, pause_commands)
                    self.assertEqual(1, resume_commands)
                    self.assertIn(("pause", "service"), parsed)
                    self.assertIn(("resume", "service"), parsed)

                # The executed program is one of the grant's Pareto-optimal
                # alternatives: its two cost counts cannot both be reduced.
                executed = program_from_order(orch, f"order-{name}")
                planned = plan_routes(S_PRIMARY, S_ALTERNATE, auth)
                self.assertTrue(planned.is_pareto_optimal(executed))
                self.assertEqual(planned.get(route).metrics(), executed.metrics())


class RecoveryAndEpochTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="actuation-recovery-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.journal = open_engine(self.root / "chain.sqlite")
        self.addCleanup(self.journal.db.close)
        init_supply_chain(self.journal)
        commit_supply_version(self.journal, RESOURCE, S_PRIMARY, 1)
        commit_supply_version(self.journal, RESOURCE, S_ALTERNATE, 2)

    def test_crash_between_bank_action_and_progress_replays_original_receipt(self):
        record_path = self.root / "records-crash.sqlite"
        bank_path = self.root / "bank-crash.sqlite"

        orch1 = Orchestrator(record_path, bank_path, resource=RESOURCE)
        orch1.open_from_chain("order-crash", self.journal, 2, route=ROUTE_BRIDGE)
        # The first switching action is durably executed at the real bank, but
        # the coordinator has not recorded any progress yet.
        original_receipt = orch1.issue_step("order-crash", 0)
        self.assertEqual([], orch1.progress("order-crash"))
        self.assertEqual("open", orch1.order("order-crash")["status"])
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, orch1.read_hardware())
        orch1.close()

        # Cold restart of the coordinator against the same durable files.
        orch2 = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(orch2.close)
        report = orch2.resume_order("order-crash")
        self.assertEqual("completed", report.status)
        # The orphaned first action is adopted via ticket replay: same receipt.
        self.assertEqual(original_receipt, report.receipts[0])
        self.assertEqual(S_ALTERNATE, report.hardware)
        self.assertEqual(4, len(orch2.progress("order-crash")))

        expected_tickets = [
            "order-crash:0:on:bridge", "order-crash:1:off:primary",
            "order-crash:2:on:alternate", "order-crash:3:off:bridge"]
        self.assertEqual(expected_tickets,
                         [row["ticket"] for row in bank_command_rows(str(bank_path))])

        # Resuming a completed order is a no-op at the bank and in the record.
        before = bank_command_rows(str(bank_path))
        again = orch2.resume_order("order-crash")
        self.assertEqual(report.receipts, again.receipts)
        self.assertEqual(len(before), len(bank_command_rows(str(bank_path))))
        self.assertEqual(4, len(orch2.progress("order-crash")))

    def test_position_three_commit_cold_opens_new_order_without_retargeting_old(self):
        record_path = self.root / "records-epoch.sqlite"
        bank_path = self.root / "bank-epoch.sqlite"

        orch1 = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(orch1.close)
        old_order = orch1.open_from_chain("order-a", self.journal, 2,
                                          route=ROUTE_BRIDGE)
        self.assertEqual(2, old_order["target_index"])
        old_first_receipt = orch1.issue_step("order-a", 0)  # real 升桥 only
        self.assertEqual([], orch1.progress("order-a"))
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, orch1.read_hardware())
        orch1.close()

        # The canonical chain now commits position 3 with a changed target.
        commit_supply_version(self.journal, RESOURCE, S_BRIDGE, 3)
        frames = chain.canonical(self.journal.db, RESOURCE)
        self.assertEqual(3, len(frames))
        pinned_two = reconstruct_target(self.journal, RESOURCE, 2)
        pinned_three = reconstruct_target(self.journal, RESOURCE, 3)
        self.assertEqual(S_ALTERNATE, pinned_two.state)
        self.assertEqual(S_BRIDGE, pinned_three.state)
        self.assertEqual(frames[2]["hash"], pinned_three.head)

        # Hard-sending the old initial state at the real interface is rejected
        # because the orphaned first action already moved the hardware.
        probe_bank = ContactorBank(bank_path)
        with self.assertRaises(Refused) as caught:
            probe_bank.command("naive-old-initial-state", "on", S_PRIMARY,
                                contactor="bridge")
        self.assertEqual("contactor_state_changed", caught.exception.code)
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY,
                         caught.exception.details["actual"])

        # Cold-open the new execution order against the restarted coordinator.
        orch2 = Orchestrator(record_path, bank_path, resource=RESOURCE)
        self.addCleanup(orch2.close)
        new_order = orch2.open_from_chain("order-b", self.journal, 3,
                                          route=ROUTE_BRIDGE)
        self.assertEqual("order-b", new_order["order_id"])
        self.assertEqual(3, new_order["target_index"])
        self.assertEqual(pinned_three.head, new_order["target_head"])
        self.assertEqual(S_BRIDGE, new_order["target_state"])
        # Planned from the ACTUAL field state (bridge already raised by A),
        # never from the old primary-only initial state.
        self.assertEqual(1, len(new_order["program"]))
        new_step = new_order["program"][0]
        self.assertEqual(0, new_step.seq)
        self.assertEqual("off", new_step.op)
        self.assertEqual("primary", new_step.contactor)
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, new_step.expected)
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, new_order["start_state"])

        new_report = orch2.run_order("order-b")
        self.assertEqual("completed", new_report.status)
        self.assertEqual(S_BRIDGE, new_report.hardware)
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY, new_report.receipts[0]["before"])
        self.assertEqual(S_BRIDGE, new_report.receipts[0]["after"])
        self.assertEqual("order-b:0:off:primary", new_report.receipts[0]["ticket"])

        # Recovering the old order adopts its preserved first receipt, then
        # the bank refuses its stale next step because B legally cut primary.
        with self.assertRaises(Refused) as caught:
            orch2.resume_order("order-a")
        self.assertEqual("contactor_state_changed", caught.exception.code)
        self.assertEqual(S_BRIDGE, caught.exception.details["actual"])

        # The old order is still bound to canonical position 2 with its
        # original immutable program and target; nothing retargeted it to v3.
        old_after = orch2.order("order-a")
        self.assertEqual("failed", old_after["status"])
        self.assertEqual("contactor_state_changed", old_after["error_code"])
        self.assertEqual(2, old_after["target_index"])
        self.assertEqual(frames[1]["hash"], old_after["target_head"])
        self.assertEqual(S_ALTERNATE, old_after["target_state"])
        self.assertEqual(S_PRIMARY, old_after["start_state"])
        self.assertEqual([(s.op, s.contactor) for s in old_after["program"]], BRIDGE_OPS)

        # Its only recorded progress is the original mechanical step with the
        # exact receipt the bank stored before the epoch commit.
        old_progress = orch2.progress("order-a")
        self.assertEqual(1, len(old_progress))
        self.assertEqual(0, old_progress[0]["seq"])
        self.assertEqual("order-a:0:on:bridge", old_progress[0]["ticket"])
        self.assertEqual(old_first_receipt, old_progress[0]["receipt"])
        self.assertEqual(S_RAISED_BRIDGE_WITH_PRIMARY,
                         old_progress[0]["receipt"]["after"])

        new_progress = orch2.progress("order-b")
        self.assertEqual(["order-b:0:off:primary"], [row["ticket"] for row in new_progress])
        self.assertEqual(new_report.receipts[0], new_progress[0]["receipt"])

        # The raw bank journal keeps both orders' mechanical receipts under
        # their own tickets; the old receipt is byte-for-byte the original.
        raw_rows = bank_command_rows(str(bank_path))
        raw_by_ticket = {row["ticket"]: row for row in raw_rows}
        self.assertIn("order-a:0:on:bridge", raw_by_ticket)
        self.assertIn("order-b:0:off:primary", raw_by_ticket)
        self.assertEqual(old_first_receipt,
                         json.loads(raw_by_ticket["order-a:0:on:bridge"]["result"]))
        self.assertEqual("order-a:0:on:bridge",
                         json.loads(raw_by_ticket["order-a:0:on:bridge"]["result"])["ticket"])
        self.assertEqual("order-b:0:off:primary",
                         json.loads(raw_by_ticket["order-b:0:off:primary"]["result"])["ticket"])
        self.assertTrue(all(row["ticket"].startswith("order-a:")
                            for row in old_progress))
        self.assertTrue(all(row["ticket"].startswith("order-b:")
                            for row in new_progress))

        # A further order pinned at position 2 is planned from the live field
        # state (bridge-only) and completes legally to the v2 target.
        followup = orch2.open_from_chain("order-c", self.journal, 2,
                                         route=ROUTE_BRIDGE)
        self.assertEqual([("on", "alternate"), ("off", "bridge")],
                         [(s.op, s.contactor) for s in followup["program"]])
        self.assertEqual(S_BRIDGE, followup["program"][0].expected)
        followup_report = orch2.run_order("order-c")
        self.assertEqual("completed", followup_report.status)
        self.assertEqual(S_ALTERNATE, followup_report.hardware)

        # The original A receipt remains untouched after all later activity.
        raw_after = {row["ticket"]: row for row in bank_command_rows(str(bank_path))}
        self.assertEqual(old_first_receipt,
                         json.loads(raw_after["order-a:0:on:bridge"]["result"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
