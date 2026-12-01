"""Resource-transfer dossiers: causal closure slicing and signed scrolls.

A single journal may carry many simulated kilns.  The whole-database audit in
:mod:`epoch_fence.engine` replays every receipt; a transfer manager only needs
one resource's independently openable case file.  This module slices the raw
receipt graph by *identity resolution* (proposal / observation / plan links),
never by ``data.resource`` alone, and opens the slice through the very same
:class:`~epoch_fence.engine.Journal.apply` path used by the full audit.

Two authorization scrolls ride on top of a closed dossier:

* ``execution`` (signed by the operations group and the receiving station) may
  activate the resource's write seat in a sandbox and run one fencing trial
  write;
* ``inspection`` (signed by the custodian and the reviewer) may only re-verify
  the historical receipts from the same original evidence and can never
  activate the seat.
"""

from contextlib import contextmanager
import json
from pathlib import Path

from .domain import DOMAINS
from .engine import Journal, Refused, digest, encode, require

DOSSIER_FORMAT = "epoch-fence/resource-dossier@1"
SCROLL_FORMAT = "epoch-fence/dossier-scroll@1"

TRANSFER = "transfer"
EXECUTION = "execution"
INSPECTION = "inspection"

# Role identities are synthetic signer labels; the digest binds them to the
# dossier cut, matching the codebase's "digests bind, they do not authenticate"
# boundary.  The Chinese names describe the operational offices.
SCROLL_ROLES = {
    EXECUTION: (("ops", "运维组"), ("receiving", "收货站")),
    INSPECTION: (("custodian", "保管方"), ("reviewer", "复核员")),
}
ROLE_OFFICES = {role: label for roles in SCROLL_ROLES.values() for role, label in roles}


class DossierError(Refused):
    """Base class for dossier construction / opening failures."""


class ClosureFailure(DossierError):
    """The receipt identity graph does not close on the named resource."""


class AttributionUnproven(DossierError):
    """A receipt in the case file cannot be proven to belong to the resource."""


class ScrollAuthorization(DossierError):
    """A scroll is missing roles, is tampered with, or exceeds its mandate."""


class DossierManifestError(DossierError):
    """The dossier artifact fails its manifest digest check."""


def require_dossier(condition, code, **details):
    if not condition:
        raise DossierError(code, **details)


def require_scroll(condition, code, **details):
    if not condition:
        raise ScrollAuthorization(code, **details)


def event_resource(event):
    """Return the direct ``data.resource`` claim of a raw envelope, if any."""
    body = event.get("data") if isinstance(event, dict) else None
    if isinstance(body, dict):
        resource = body.get("resource")
        if isinstance(resource, str) and resource.strip():
            return resource
    return None


def edge_reference(event):
    """Return ``(edge_kind, target_receipt_id)`` for identity-linked receipts.

    Votes and commits name a ``prepare`` receipt (the proposal identity is the
    prepare receipt id); ``plan_repair`` names an ``observe`` receipt;
    ``install_repair`` names a ``plan_repair`` receipt which itself names an
    observation.
    """
    if not isinstance(event, dict):
        return None, None
    body = event.get("data")
    if not isinstance(body, dict):
        return None, None
    op = event.get("op")
    if op in ("write_vote", "commit"):
        return "proposal", body.get("proposal")
    if op == "plan_repair":
        return "observation", body.get("observation")
    if op == "install_repair":
        return "plan", body.get("plan")
    return None, None


def analyze_graph(events, resource):
    """Attribute every raw receipt to ``resource`` through the identity graph.

    Returns a plain dict with ``by_id``, ordered ``attribution`` rows, the
    target slice ids, unresolved receipts and foreign-resource receipts.
    """
    by_id = {}
    order = []
    for event in events:
        receipt = event.get("id")
        require(isinstance(receipt, str) and bool(receipt.strip()), "invalid_receipt_id")
        require(receipt not in by_id, "duplicate_receipt_in_stream", receipt=receipt)
        by_id[receipt] = event
        order.append(receipt)

    memo = {}

    def resolve(receipt, stack=()):
        if receipt in memo:
            return memo[receipt]
        event = by_id.get(receipt)
        if event is None:
            result = (None, f"missing_receipt:{receipt}")
            memo[receipt] = result
            return result
        if receipt in stack:
            result = (None, "reference_cycle")
            memo[receipt] = result
            return result
        direct = event_resource(event)
        if direct is not None:
            result = (direct, "direct")
            memo[receipt] = result
            return result
        kind, target = edge_reference(event)
        if not kind or not isinstance(target, str) or not target.strip():
            result = (None, "no_resource_binding")
            memo[receipt] = result
            return result
        if kind == "proposal":
            target_resource, _ = resolve(target, stack + (receipt,))
            if target_resource is None:
                result = (None, f"unresolved_proposal:{target}")
            else:
                result = (target_resource, "via_proposal")
            memo[receipt] = result
            return result
        if kind == "observation":
            target_resource, _ = resolve(target, stack + (receipt,))
            if target_resource is None:
                result = (None, f"unresolved_observation:{target}")
            else:
                result = (target_resource, "via_observation")
            memo[receipt] = result
            return result
        if kind == "plan":
            plan_event = by_id.get(target)
            if plan_event is None:
                result = (None, f"missing_plan:{target}")
                memo[receipt] = result
                return result
            plan_kind, observation = edge_reference(plan_event)
            if plan_kind != "observation" or not isinstance(observation, str):
                result = (None, f"plan_without_observation:{target}")
                memo[receipt] = result
                return result
            target_resource, _ = resolve(observation, stack + (receipt,))
            if target_resource is None:
                result = (None, f"unresolved_observation:{observation}")
            else:
                result = (target_resource, "via_plan")
            memo[receipt] = result
            return result
        result = (None, f"unknown_edge:{kind}")
        memo[receipt] = result
        return result

    attribution = {}
    edges = {}
    for receipt in order:
        target_resource, label = resolve(receipt)
        attribution[receipt] = {
            "resource": target_resource,
            "via": label if target_resource is not None else None,
            "reason": label if target_resource is None else None,
        }
        kind, target = edge_reference(by_id[receipt])
        if kind:
            edges[receipt] = [{"kind": kind, "target": target}]

    slice_ids = [receipt for receipt in order
                 if attribution[receipt]["resource"] == resource]
    unknown = [receipt for receipt in order
               if attribution[receipt]["resource"] is None]
    foreign = [{"receipt": receipt, "resource": attribution[receipt]["resource"]}
               for receipt in order
               if attribution[receipt]["resource"] is not None
               and attribution[receipt]["resource"] != resource]
    return {"resource": resource, "by_id": by_id, "order": order,
            "attribution": attribution, "edges": edges,
            "slice_ids": slice_ids, "unknown": unknown, "foreign": foreign}


def build_dossier(events, resource, *, results=None, cut_receipt=None, dossier_id=None):
    """Build a portable dossier dict from an ordered raw event stream.

    ``results`` maps receipt id to the saved ``Journal.apply`` decision.  When
    given, every dossier entry carries the original decision so the opening
    port can re-verify it one receipt at a time.
    """
    analysis = analyze_graph(events, resource)
    results = results or {}

    receipts = []
    for receipt in analysis["slice_ids"]:
        event = analysis["by_id"][receipt]
        receipts.append({
            "receipt": receipt,
            "op": event.get("op"),
            "attribution": analysis["attribution"][receipt]["via"],
            "event": event,
            "result": results.get(receipt),
        })

    unknown = []
    for receipt in analysis["unknown"]:
        event = analysis["by_id"][receipt]
        unknown.append({
            "receipt": receipt,
            "op": event.get("op"),
            "reason": analysis["attribution"][receipt]["reason"],
            "reference": analysis["edges"].get(receipt),
            "event": event,
            "result": results.get(receipt),
        })

    cut = None
    if cut_receipt is not None:
        require(cut_receipt in analysis["by_id"], "cut_receipt_missing", receipt=cut_receipt)
        cut_event = analysis["by_id"][cut_receipt]
        cut_result = results.get(cut_receipt) or {}
        cut = {
            "receipt": cut_receipt,
            "op": cut_event.get("op"),
            "ok": bool(cut_result.get("ok")),
            "index": cut_result.get("index"),
            "hash": cut_result.get("hash"),
            "voters": cut_result.get("voters"),
            "image": cut_result.get("image"),
            "code": cut_result.get("code"),
        }

    if dossier_id is None:
        fingerprint = digest(encode([
            receipt["receipt"] for receipt in receipts] +
            [encode(receipt["event"]) for receipt in receipts]))
        dossier_id = f"DOS-{resource}-{fingerprint[:12]}"

    dossier = {
        "format": DOSSIER_FORMAT,
        "dossier_id": dossier_id,
        "resource": resource,
        "cut": cut,
        "source_receipts": len(events),
        "closure": {
            "complete": not unknown,
            "slice_receipts": len(receipts),
            "unknown": unknown,
            "foreign": analysis["foreign"],
        },
        "receipts": receipts,
    }
    dossier["manifest_digest"] = digest(encode(
        {key: value for key, value in dossier.items() if key != "manifest_digest"}))
    return dossier


def export_dossier(journal, resource, *, cut_receipt=None, dossier_id=None):
    """Export the resource dossier straight from a live source ``Journal``."""
    rows = journal.db.execute(
        "SELECT receipt, raw, result FROM journal ORDER BY ordinal").fetchall()
    events = [json.loads(row["raw"]) for row in rows]
    results = {row["receipt"]: json.loads(row["result"]) for row in rows}
    return build_dossier(events, resource, results=results,
                         cut_receipt=cut_receipt, dossier_id=dossier_id)


def write_dossier(path, dossier):
    path = Path(path)
    path.write_text(encode(dossier) + "\n", encoding="utf-8")
    return path


def read_dossier(path):
    dossier = json.loads(Path(path).read_text(encoding="utf-8"))
    require_dossier(isinstance(dossier, dict)
                    and dossier.get("format") == DOSSIER_FORMAT,
                    "dossier_format_invalid")
    expected = dossier.get("manifest_digest")
    actual = digest(encode({key: value for key, value in dossier.items()
                            if key != "manifest_digest"}))
    require_dossier(expected == actual, "dossier_manifest_mismatch")
    return dossier


def _scroll_signature(kind, dossier_id, resource, cut_hash, role, signer):
    return digest([SCROLL_FORMAT, kind, dossier_id, resource, cut_hash, role, signer])


def issue_scroll(dossier, kind, signers, *, scroll_id=None):
    """Sign an authorization scroll over a dossier.

    ``signers`` maps every required office role for ``kind`` to a signer name.
    Execution scrolls require the operations group and receiving station;
    inspection scrolls require the custodian and reviewer.  The two role sets
    are disjoint and a scroll of one kind can never be presented as the other.
    """
    require_scroll(kind in SCROLL_ROLES, "unknown_scroll_kind", kind=kind)
    required_roles = [role for role, _label in SCROLL_ROLES[kind]]
    require_scroll(isinstance(signers, dict)
                   and set(signers) == set(required_roles)
                   and all(isinstance(signers[role], str) and signers[role].strip()
                           for role in required_roles),
                   "scroll_signer_roles_mismatch", required=required_roles)
    cut = dossier.get("cut") or {}
    cut_hash = cut.get("hash")
    scroll = {
        "format": SCROLL_FORMAT,
        "scroll_id": scroll_id or f"SCR-{kind[:3].upper()}-{digest([dossier['dossier_id'], kind])[:12]}",
        "kind": kind,
        "resource": dossier["resource"],
        "dossier_id": dossier["dossier_id"],
        "cut": dict(cut),
        "roles": {},
    }
    for role in required_roles:
        signer = signers[role].strip()
        scroll["roles"][role] = {
            "signer": signer,
            "office": ROLE_OFFICES[role],
            "signature": _scroll_signature(kind, dossier["dossier_id"], dossier["resource"],
                                          cut_hash, role, signer),
        }
    scroll["seal"] = digest(encode({key: value for key, value in scroll.items()
                                   if key != "seal"}))
    return scroll


def write_scroll(path, scroll):
    path = Path(path)
    path.write_text(encode(scroll) + "\n", encoding="utf-8")
    return path


def read_scroll(path):
    scroll = json.loads(Path(path).read_text(encoding="utf-8"))
    require(isinstance(scroll, dict) and scroll.get("format") == SCROLL_FORMAT,
            "scroll_format_invalid")
    return scroll


def verify_scroll(scroll, dossier):
    """Validate a scroll's seal, role set and binding to the dossier cut."""
    require_scroll(isinstance(scroll, dict), "scroll_invalid")
    require_scroll(scroll.get("format") == SCROLL_FORMAT, "scroll_format_invalid")
    kind = scroll.get("kind")
    require_scroll(kind in SCROLL_ROLES, "scroll_kind_invalid", kind=kind)
    require_scroll(scroll.get("dossier_id") == dossier.get("dossier_id"),
                   "scroll_binding_mismatch")
    require_scroll(scroll.get("resource") == dossier.get("resource"),
                   "scroll_binding_mismatch")
    dossier_cut = dossier.get("cut") or {}
    scroll_cut = scroll.get("cut") or {}
    require_scroll(scroll_cut.get("receipt") == dossier_cut.get("receipt")
                   and scroll_cut.get("hash") == dossier_cut.get("hash"),
                   "scroll_cut_binding_mismatch")
    required_roles = [role for role, _label in SCROLL_ROLES[kind]]
    roles = scroll.get("roles")
    require_scroll(isinstance(roles, dict) and set(roles) == set(required_roles),
                   "scroll_role_mismatch", required=required_roles)
    for role in required_roles:
        entry = roles[role]
        require_scroll(isinstance(entry, dict), "scroll_role_malformed", role=role)
        signer = entry.get("signer")
        require_scroll(isinstance(signer, str) and signer.strip(),
                       "scroll_signer_missing", role=role)
        expected = _scroll_signature(kind, scroll["dossier_id"], scroll["resource"],
                                     scroll_cut.get("hash"), role, signer)
        require_scroll(entry.get("signature") == expected,
                       "scroll_signature_invalid", role=role)
    expected_seal = digest(encode({key: value for key, value in scroll.items()
                                   if key != "seal"}))
    require_scroll(scroll.get("seal") == expected_seal, "scroll_seal_invalid")
    return scroll


class OpenedDossier:
    """A dossier replayed into a fresh, real Journal-backed SQLite database."""

    def __init__(self, dossier, journal, *, mode=TRANSFER, scroll=None):
        self.dossier = dossier
        self.journal = journal
        self.mode = mode
        self.scroll = scroll
        self.decisions = {}
        self.unknown_decisions = {}
        self.mismatches = []

    def _reconcile(self, entry, actual, saved=None):
        if saved is None:
            saved = entry.get("result")
        if saved is not None and encode(actual) != encode(saved):
            self.mismatches.append(entry["receipt"])

    def replay(self, *, include_unknown=False):
        """Apply every dossier receipt through the real ``Journal.apply``."""
        for entry in self.dossier["receipts"]:
            actual = self.journal.apply(entry["event"])
            self._reconcile(entry, actual)
            self.decisions[entry["receipt"]] = actual
        if include_unknown:
            # Inspection only: re-run the unattributed raw refusals against the
            # same evidence so each original decision stays independently
            # re-verifiable; these receipts never mutate business state.
            for entry in self.dossier["closure"]["unknown"]:
                actual = self.journal.apply(entry["event"])
                self._reconcile(entry, actual, entry.get("result"))
                self.unknown_decisions[entry["receipt"]] = actual
        return self

    def closure_defects(self):
        defects = []
        if self.mismatches:
            defects.append({"code": "decision_mismatch", "receipts": list(self.mismatches)})
        if not self.dossier["closure"].get("complete"):
            defects.append({
                "code": "attribution_unproven",
                "unknown": [{"receipt": item["receipt"], "reason": item["reason"]}
                            for item in self.dossier["closure"].get("unknown", [])],
            })
        cut = self.dossier.get("cut") or {}
        if cut.get("receipt"):
            actual = self.decisions.get(cut["receipt"])
            if not cut.get("ok") or actual is None or not actual.get("ok") \
                    or actual.get("hash") != cut.get("hash") \
                    or actual.get("index") != cut.get("index"):
                defects.append({
                    "code": "cut_not_materialized",
                    "cut": {key: cut.get(key) for key in
                            ("receipt", "ok", "index", "hash", "code")},
                    "actual": None if actual is None else
                    {key: actual.get(key) for key in ("ok", "code", "index", "hash")},
                })
        return defects

    def verify_closure(self):
        defects = self.closure_defects()
        if defects:
            raise ClosureFailure("dossier_closure_failed", defects=defects)
        return True

    @property
    def closure_complete(self):
        return not self.mismatches and self.dossier["closure"].get("complete", False) \
            and not self.closure_defects()

    @property
    def activatable(self):
        """Whether the current authorization may activate the write seat."""
        if self.mode != EXECUTION or self.scroll is None:
            return False
        return not self.closure_defects()

    def ensure_activatable(self):
        if self.mode != EXECUTION or self.scroll is None:
            raise ScrollAuthorization(
                "inspection_scroll_cannot_activate_seat",
                kind=self.mode,
                hint="查验卷只能逐张复验历史收据，不能活化写入席位")
        defects = self.closure_defects()
        attribution = [d for d in defects if d["code"] == "attribution_unproven"]
        if attribution:
            raise AttributionUnproven("resource_attribution_unproven",
                                      unknown=attribution[0]["unknown"])
        if defects:
            raise ClosureFailure("dossier_closure_failed", defects=defects)
        return True

    def inspection_report(self):
        decisions = []
        for entry in self.dossier["receipts"]:
            actual = self.decisions.get(entry["receipt"]) or {}
            decisions.append({
                "receipt": entry["receipt"],
                "op": entry["op"],
                "attribution": entry["attribution"],
                "ok": bool(actual.get("ok")),
                "code": actual.get("code"),
            })
        unproven = []
        for item in self.dossier["closure"].get("unknown", []):
            actual = self.unknown_decisions.get(item["receipt"]) or {}
            saved = item.get("result") or {}
            unproven.append({
                "receipt": item["receipt"],
                "op": item["op"],
                "reason": item["reason"],
                "attribution": "unproven",
                "original_ok": saved.get("ok"),
                "original_code": saved.get("code"),
                "replayed_ok": actual.get("ok"),
                "replayed_code": actual.get("code"),
                "reverified": encode(actual) == encode(saved) if saved else None,
            })
        return {
            "format": SCROLL_FORMAT + ":report",
            "dossier_id": self.dossier["dossier_id"],
            "resource": self.dossier["resource"],
            "authorization": self.mode,
            "receipts_checked": len(decisions) + len(unproven),
            "decisions": decisions,
            "unproven": unproven,
            "mismatches": list(self.mismatches),
            "activation_allowed": False,
        }

    def trial_write(self, *, prefix, tick, edits, voters=None):
        """Run one compliant fencing trial write and commit it.

        Uses the real prepare / write_vote / commit actions through
        ``Journal.apply``.  Receipt ids are derived from ``prefix`` so retrying
        the same scroll with the same prefix is an exact journal replay: the
        original decisions are returned and no second frame is produced.
        """
        self.ensure_activatable()
        dossier = self.dossier
        resource = dossier["resource"]
        cut = dossier.get("cut") or {}
        require_dossier(cut.get("hash"), "trial_requires_committed_cut")

        store = self.journal.db.execute(
            "SELECT token FROM stores WHERE resource=?", (resource,)).fetchone()
        lease = self.journal.db.execute(
            "SELECT n.holder FROM leases l JOIN nominations n USING(resource,term) "
            "WHERE l.resource=? ORDER BY l.term DESC LIMIT 1", (resource,)).fetchone()
        token = store["token"] if store is not None else None
        holder = lease["holder"] if lease is not None else None
        chosen_voters = list(voters or cut.get("voters") or [])
        require_dossier(chosen_voters, "trial_quorum_unknown")

        prepare_id = f"{prefix}_prepare"
        prepared = self.journal.apply({
            "id": prepare_id,
            "op": "prepare",
            "data": {"resource": resource, "holder": holder, "token": token,
                     "tick": tick, "parent": cut["hash"], "edits": edits},
        })
        if not prepared.get("ok"):
            return {"ok": False, "stage": "prepare", "prepare": prepared,
                    "votes": [], "commit": None}

        vote_results = []
        vote_ids = []
        for voter in chosen_voters:
            vote_id = f"{prefix}_vote_{voter}"
            vote_ids.append(vote_id)
            vote_results.append(self.journal.apply({
                "id": vote_id,
                "op": "write_vote",
                "data": {"proposal": prepare_id, "hash": prepared["hash"],
                         "voter": voter, "tick": tick},
            }))

        commit_id = f"{prefix}_commit"
        committed = self.journal.apply({
            "id": commit_id,
            "op": "commit",
            "data": {"proposal": prepare_id, "tick": tick},
        })
        return {"ok": bool(committed.get("ok")), "stage": "commit",
                "prepare": prepared, "votes": vote_results, "commit": committed,
                "receipts": [prepare_id, *vote_ids, commit_id]}

    def close(self):
        self.journal.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False


@contextmanager
def open_dossier(dossier, db_path, *, enforce_closure=True, journal_factory=Journal):
    """Open a dossier slice in an empty (or existing) Journal-backed database.

    Every dossier receipt is replayed with the real ``Journal.apply``.  With
    ``enforce_closure`` (the transfer port default) an unresolved attribution
    graph or a cut that does not materialize raises :class:`ClosureFailure`
    after the replay, so a final mirror can never grant the green light.
    """
    journal = journal_factory(str(db_path), DOMAINS)
    opened = OpenedDossier(dossier, journal, mode=TRANSFER)
    try:
        opened.replay()
        if enforce_closure:
            opened.verify_closure()
        yield opened
    finally:
        journal.db.close()


@contextmanager
def open_scroll(dossier, scroll, db_path, *, journal_factory=Journal):
    """Send a signed scroll to the actual opening port.

    The scroll is verified against the dossier before any database is opened.
    Inspection scrolls additionally re-run unattributed receipts for
    per-receipt verification; execution scrolls keep the activation gate in
    :meth:`OpenedDossier.trial_write`.
    """
    verify_scroll(scroll, dossier)
    journal = journal_factory(str(db_path), DOMAINS)
    opened = OpenedDossier(dossier, journal, mode=scroll["kind"], scroll=scroll)
    try:
        opened.replay(include_unknown=(scroll["kind"] == INSPECTION))
        yield opened
    finally:
        journal.db.close()
