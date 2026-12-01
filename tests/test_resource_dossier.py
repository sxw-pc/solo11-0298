"""资源调拨卷宗（resource dossier）端到端验收测试。

对应任务的三条要求，全部通过真实的 ``epoch_fence.engine.Journal.apply``
计量（``CountingJournal`` 子类或类级计数包装器）：

1. 把 ``fixtures/demo.json`` 的 32 笔 kiln 操作与 60 个其他名称的
   ``initialize`` 交错重放（另含第二个业务资源 ``kiln_b`` 的完整链与指定
   切点），按提案/观察/修复计划的身份链切出 kiln 卷宗，在空库开卷：
   开卷恰好 32 次 ``Journal.apply``（<= 36），保存真实多数提交
   （commit1: north+south；commit2: north+west 接回后）与副本接回历史。
   把先行票 vote1north 的提案改成同名不同号的悬空 ``batch9`` 后，开卷必须
   暴露闭合失败（31 次可证回放后拒卷），不得凭最终镜像发绿灯。
2. 同一已接回 kiln 底单上签发两种互不可用的卷：运维组+收货站的执行卷可在
   独立沙箱活化写入席位并完成一次合规 fencing 试写提交（prepare+2 票+commit
   = 4 次 apply）；保管方+复核员的查验卷只能逐张复验历史决定，试写被授权闸
   拒绝。把 bad_install 换成无可定位目标的旧拒绝 orphan_reject 后，执行卷
   不能活化（归属未证），查验卷仍逐张保留原拒绝 unknown_repair_plan 并标注
   归属未证。
3. 记录卷宗号与第一次试写摘要；来源合法推进 kiln 到新切点（term3 第三帧）
   后重开两侧 SQLite：旧执行卷仍回读切点 2 与首次试写摘要，同卷重试只
   命中 journal 缓存（4 次 apply 调用、零新帧）；新卷在全新空库从新切点重
   取 41 条闭合依赖，不携带旧临时库的多数票/试写帧。

另外保留并验证整库原始审计：混合库 106 笔收据 ``Journal.audit`` 与 CLI
``audit`` 均 verified。
"""

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from epoch_fence import chain, dossier as D
from epoch_fence.domain import DOMAINS
from epoch_fence.engine import Journal, digest
from tests.test_engine import fixture

ROOT = Path(__file__).resolve().parents[1]

KILN = "kiln"
SECOND_RESOURCE = "kiln_b"
CUT2_RECEIPT = "commit2"
GENESIS_KILN = "679b5fdbf17a8218b17f12c1971cc40b22f26639e96304bfb1919e9bce679ab5"
FRAME1_HASH = "6c056b9fc4cfd8386711de6cd2a1e2b61d88fc724b1c0f984e3eff2446d8ab06"
FRAME2_HASH = "c9781828e0bdbac90e5c3df5186bfec17b6728b508bf4964c2c173438c14fd24"
TOKEN_TERM2 = "4ee76b64a4a662cac0ea0d03c4054bd6f306831f89bf5bb4676325c415edd71c"

TRIAL_EDITS = [{"action": "put", "key": "mode", "value": "trial",
                "expect": {"value": "heat"}}]
EXEC_SIGNERS = {"ops": "ops-oncall-01", "receiving": "dock-receiver-07"}
INSPECTION_SIGNERS = {"custodian": "custodian-03", "reviewer": "reviewer-09"}

# demo 中 5 笔已保存的业务拒绝（收据号 -> 拒绝码）。
DEMO_REFUSALS = {
    "missing_lease_quorum": "lease_quorum_missing",
    "missing_write_quorum": "write_quorum_missing",
    "superseded": "superseded_or_unknown_token",
    "lagging_vote": "replica_not_at_checkpoint",
    "bad_install": "repair_proof_mismatch",
}


def companion_events(count=60):
    """60 个其他名称资源的 initialize 陪测记录。"""
    return [
        {"id": f"companion_init_{index:02d}", "op": "initialize",
         "data": {"resource": f"companion-{index:02d}"}}
        for index in range(count)
    ]


def interleave(demo_events, companions):
    """把 32 笔 demo 操作与 60 笔陪测 initialize 严格交错（C,D,C,D,...）。"""
    stream = []
    di = ci = 0
    while di < len(demo_events) or ci < len(companions):
        for _ in range(2):
            if ci < len(companions):
                stream.append(companions[ci])
                ci += 1
            if di < len(demo_events):
                stream.append(demo_events[di])
                di += 1
    return stream


def secondary_resource_events():
    """第二个业务资源 kiln_b 的完整合法链（配置→租约→栅栏→写入→多数提交）。

    用于证明卷宗身份切片不会把另一业务资源的无资源字段票/提交盲加进来。
    """
    resource = SECOND_RESOURCE
    voters = ["north", "south", "west"]
    fingerprint = digest([resource, 1, "lineB", 1, 11,
                          json.dumps(voters, sort_keys=True, separators=(",", ":"))])
    token = digest([fingerprint, 1, ["north", "south"]])
    genesis = chain.genesis(resource)
    batch_hash = digest(chain.frame(
        resource, 1, genesis, 1, "kb_batch1",
        chain.edits([{"action": "put", "key": "mode", "value": "warm"}])))
    return [
        {"id": "kb_council", "op": "configure",
         "data": {"resource": resource, "voters": voters, "max_lease": 20}},
        {"id": "kb_nom1", "op": "nominate",
         "data": {"resource": resource, "term": 1, "holder": "lineB", "start": 1, "stop": 11}},
        {"id": "kb_n_north", "op": "promise",
         "data": {"resource": resource, "term": 1, "voter": "north", "tick": 1,
                  "fingerprint": fingerprint}},
        {"id": "kb_n_south", "op": "promise",
         "data": {"resource": resource, "term": 1, "voter": "south", "tick": 1,
                  "fingerprint": fingerprint}},
        {"id": "kb_issue", "op": "issue",
         "data": {"resource": resource, "term": 1, "tick": 1}},
        {"id": "kb_init", "op": "initialize", "data": {"resource": resource}},
        {"id": "kb_enroll_n", "op": "enroll",
         "data": {"resource": resource, "voter": "north"}},
        {"id": "kb_enroll_s", "op": "enroll",
         "data": {"resource": resource, "voter": "south"}},
        {"id": "kb_enroll_w", "op": "enroll",
         "data": {"resource": resource, "voter": "west"}},
        {"id": "kb_fence", "op": "fence",
         "data": {"resource": resource, "token": token, "holder": "lineB", "tick": 1}},
        {"id": "kb_batch1", "op": "prepare",
         "data": {"resource": resource, "holder": "lineB", "token": token, "tick": 2,
                  "parent": genesis,
                  "edits": [{"action": "put", "key": "mode", "value": "warm"}]}},
        {"id": "kb_v_n", "op": "write_vote",
         "data": {"proposal": "kb_batch1", "hash": batch_hash, "voter": "north", "tick": 2}},
        {"id": "kb_v_s", "op": "write_vote",
         "data": {"proposal": "kb_batch1", "hash": batch_hash, "voter": "south", "tick": 2}},
        {"id": "kb_commit", "op": "commit",
         "data": {"proposal": "kb_batch1", "tick": 2}},
    ]


def mutated_dangling_vote(demo_events):
    """任务 1 变异：明确属于 kiln 的先行票 vote1north 改指同名不同号提案 batch9。"""
    mutated = copy.deepcopy(demo_events)
    for event in mutated:
        if event["id"] == "vote1north":
            event["data"]["proposal"] = "batch9"  # 与 batch1 同名根、不同提案号，且流中不存在
    return mutated


def mutated_orphan_repair(demo_events):
    """任务 2 变异：明确属 kiln 的失败修复收据 bad_install 换成无可定位目标的旧拒绝。"""
    mutated = copy.deepcopy(demo_events)
    for index, event in enumerate(mutated):
        if event["id"] == "bad_install":
            mutated[index] = {
                "id": "orphan_reject",
                "op": "install_repair",
                "data": {"plan": "plan_missing_9", "voter": "west",
                         "hash": "0" * 64, "image": {"mode": "dry"}, "discarded": []},
            }
    return mutated


def advance_to_cut3_events():
    """来源合法推进 kiln 到切点 3 的 9 笔事件。

    term3 租约/栅栏 + 第三帧；两张写入票的帧摘要占位，由调用方在 prepare
    成功后回填（与真实收据顺序一致）。
    """
    voters = ["north", "south", "west"]
    roster = json.dumps(voters, sort_keys=True, separators=(",", ":"))
    fingerprint = digest([KILN, 3, "lineC", 7, 17, roster])
    token = digest([fingerprint, 7, ["north", "south"]])
    return [
        {"id": "adv_nom3", "op": "nominate",
         "data": {"resource": KILN, "term": 3, "holder": "lineC", "start": 7, "stop": 17}},
        {"id": "adv_pn", "op": "promise",
         "data": {"resource": KILN, "term": 3, "voter": "north", "tick": 7,
                  "fingerprint": fingerprint}},
        {"id": "adv_ps", "op": "promise",
         "data": {"resource": KILN, "term": 3, "voter": "south", "tick": 7,
                  "fingerprint": fingerprint}},
        {"id": "adv_issue3", "op": "issue",
         "data": {"resource": KILN, "term": 3, "tick": 7}},
        {"id": "adv_fence3", "op": "fence",
         "data": {"resource": KILN, "token": token, "holder": "lineC", "tick": 7}},
        {"id": "adv_batch3", "op": "prepare",
         "data": {"resource": KILN, "holder": "lineC", "token": token, "tick": 8,
                  "parent": FRAME2_HASH,
                  "edits": [{"action": "put", "key": "mode", "value": "advance",
                             "expect": {"value": "heat"}}]}},
        {"id": "adv_v_n", "op": "write_vote",
         "data": {"proposal": "adv_batch3", "hash": "__BATCH3_HASH__",
                  "voter": "north", "tick": 8}},
        {"id": "adv_v_w", "op": "write_vote",
         "data": {"proposal": "adv_batch3", "hash": "__BATCH3_HASH__",
                  "voter": "west", "tick": 8}},
        {"id": "adv_commit3", "op": "commit",
         "data": {"proposal": "adv_batch3", "tick": 8}},
    ]


class CountingJournal(Journal):
    """真实 Journal 子类：逐次统计 ``apply`` 调用（计数发生在真实 apply 之前）。"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.apply_calls = 0

    def apply(self, event):
        self.apply_calls += 1
        return super().apply(event)


@contextmanager
def apply_counter():
    """类级计数包装器：计量对真实 ``Journal.apply`` 的全部调用。"""
    original = Journal.apply
    state = {"calls": 0}

    def counted(self_journal, event):
        state["calls"] += 1
        return original(self_journal, event)

    Journal.apply = counted
    try:
        yield state
    finally:
        Journal.apply = original


class ResourceDossierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="resource-dossier-", dir=ROOT)
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)

        self.demo = fixture("demo")
        self.companions = companion_events()
        self.secondary = secondary_resource_events()
        self.mixed = interleave(self.demo, self.companions)
        self.all_events = self.mixed + self.secondary

        self.source_db = self.dir / "source.sqlite"
        self.source = CountingJournal(self.source_db, DOMAINS)
        for event in self.all_events:
            self.source.apply(event)
        self.addCleanup(self._close_source)

    def _close_source(self):
        try:
            self.source.db.close()
        except Exception:
            pass

    def make_source(self, demo_events, filename):
        """用指定 demo 变体 + 60 陪测 + 第二资源重建一个整库源。"""
        journal = CountingJournal(self.dir / filename, DOMAINS)
        for event in interleave(demo_events, self.companions) + self.secondary:
            journal.apply(event)
        self.addCleanup(lambda: journal.db.close())
        return journal

    def export(self, source=None, cut=CUT2_RECEIPT):
        return D.export_dossier(source or self.source, KILN, cut_receipt=cut)

    def kiln_frame_rows(self, journal):
        return [dict(row) for row in journal.db.execute(
            "SELECT idx,term,parent,hash,voters,receipt FROM committed_frames "
            "WHERE resource=? ORDER BY idx", (KILN,))]

    # ------------------------------------------------------------------
    # 类别一：可开卷 —— 身份链切片、36 次事件预算、真实多数与接回历史
    # ------------------------------------------------------------------
    def test_01_dossier_closure_slice_opens_in_empty_db_within_budget(self):
        # 交错构造本身的规模：32 + 60 = 92，加上第二业务资源 14 笔 = 106。
        self.assertEqual(len(self.mixed), 92)
        self.assertEqual(len(self.companions), 60)
        self.assertEqual(self.source.apply_calls, 106)
        self.assertEqual(self.source.db.execute(
            "SELECT COUNT(*) FROM stores").fetchone()[0], 62)  # kiln + kiln_b + 60

        dossier = self.export()
        self.assertEqual(dossier["format"], D.DOSSIER_FORMAT)
        self.assertTrue(dossier["dossier_id"].startswith("DOS-kiln-"))
        self.assertEqual(dossier["resource"], KILN)
        self.assertTrue(dossier["closure"]["complete"])
        self.assertEqual(dossier["closure"]["slice_receipts"], 32)

        # 切片恰好是 demo 的 32 笔收据（含全部无 data.resource 的间接票/提交/修复）。
        entries = {item["receipt"]: item for item in dossier["receipts"]}
        self.assertEqual(set(entries), {event["id"] for event in self.demo})
        self.assertEqual(entries["vote1north"]["attribution"], "via_proposal")
        self.assertEqual(entries["vote1south"]["attribution"], "via_proposal")
        self.assertEqual(entries["commit1"]["attribution"], "via_proposal")
        self.assertEqual(entries["commit2"]["attribution"], "via_proposal")
        self.assertEqual(entries["plan_fork"]["attribution"], "via_observation")
        self.assertEqual(entries["bad_install"]["attribution"], "via_plan")
        self.assertEqual(entries["install_fork"]["attribution"], "via_plan")

        # 60 个陪测资源与 kiln_b 的 14 笔全部划为 foreign，绝不盲加。
        foreign_receipts = {item["receipt"]: item["resource"]
                            for item in dossier["closure"]["foreign"]}
        self.assertEqual(len(foreign_receipts), 74)
        self.assertTrue(all(rid.startswith("companion_") or rid.startswith("kb_")
                             for rid in foreign_receipts))
        self.assertNotIn("vote1north", foreign_receipts)

        # 卷宗落盘成可携带工件，清单摘要可校验；读回后在全新空库开卷。
        dossier_path = self.dir / "kiln_transfer_dossier.json"
        D.write_dossier(dossier_path, dossier)
        loaded = D.read_dossier(dossier_path)
        sandbox_db = self.dir / "empty_open.sqlite"
        with D.open_dossier(loaded, sandbox_db,
                            journal_factory=CountingJournal) as opened:
            # 真实 Journal.apply 次数：开卷只重演 32 张切片收据。
            self.assertEqual(opened.journal.apply_calls, 32)
            self.assertLessEqual(opened.journal.apply_calls, 36)
            self.assertEqual(opened.mismatches, [])

            store = dict(opened.journal.db.execute(
                "SELECT floor,token,clock,idx,hash,image FROM stores WHERE resource=?",
                (KILN,)).fetchone())
            self.assertEqual(store["idx"], 2)
            self.assertEqual(store["hash"], FRAME2_HASH)
            self.assertEqual(store["image"], json.dumps({"mode": "heat"},
                                                        sort_keys=True, separators=(",", ":")))
            self.assertEqual(store["token"], TOKEN_TERM2)

            frames = self.kiln_frame_rows(opened.journal)
            self.assertEqual([frame["idx"] for frame in frames], [1, 2])
            self.assertEqual(frames[0]["hash"], FRAME1_HASH)
            self.assertEqual(json.loads(frames[0]["voters"]), ["north", "south"])
            self.assertEqual(frames[0]["receipt"], "commit1")
            self.assertEqual(frames[1]["hash"], FRAME2_HASH)
            self.assertEqual(json.loads(frames[1]["voters"]), ["north", "west"])
            self.assertEqual(frames[1]["receipt"], "commit2")

            # 含副本接回历史：west 的分叉观察、修复计划、失败拒接与成功接回都在。
            observation = dict(opened.journal.db.execute(
                "SELECT classification,common,generation FROM observations "
                "WHERE observation='observe_fork'").fetchone())
            self.assertEqual(observation["classification"], "diverged")
            self.assertEqual(observation["common"], 1)
            plan = dict(opened.journal.db.execute(
                "SELECT status,installed_by,target_hash FROM repair_plans "
                "WHERE plan='plan_fork'").fetchone())
            self.assertEqual(plan["status"], "installed")
            self.assertEqual(plan["installed_by"], "install_fork")
            west = dict(opened.journal.db.execute(
                "SELECT generation,idx,hash,status FROM replicas "
                "WHERE resource=? AND voter='west'", (KILN,)).fetchone())
            self.assertEqual((west["generation"], west["idx"], west["hash"], west["status"]),
                             (1, 2, FRAME2_HASH, "ready"))

            # 每张原始拒绝都按原决定复现（真实多数提交结果也在 decisions 中）。
            for receipt, code in DEMO_REFUSALS.items():
                self.assertFalse(opened.decisions[receipt]["ok"], receipt)
                self.assertEqual(opened.decisions[receipt]["code"], code, receipt)
            self.assertEqual(opened.decisions["commit1"]["voters"], ["north", "south"])
            self.assertEqual(opened.decisions["commit2"]["voters"], ["north", "west"])

        # 开卷产物本身是一个完整可审计的真实 SQLite 日志库。
        with Journal(sandbox_db, DOMAINS) as reopened:
            audit = reopened.audit()
            self.assertTrue(audit["verified"], audit)
            self.assertEqual(audit["receipts"], 32)
            self.assertEqual(audit["decision_mismatches"], [])
            self.assertEqual(audit["divergent_tables"], [])

    # ------------------------------------------------------------------
    # 类别二：归属不明 / 闭合失败 —— 同名不同号提案的悬空先行票
    # ------------------------------------------------------------------
    def test_02_dangling_proposal_reference_exposes_closure_failure(self):
        mutated = mutated_dangling_vote(self.demo)
        source = self.make_source(mutated, "mutA_source.sqlite")
        # 变异整库自身仍可整库审计（拒绝是已保存业务决定）。
        self.assertTrue(source.audit()["verified"])

        dossier = self.export(source)
        self.assertFalse(dossier["closure"]["complete"])
        self.assertEqual(dossier["closure"]["slice_receipts"], 31)
        unknown = dossier["closure"]["unknown"]
        self.assertEqual(len(unknown), 1)
        self.assertEqual(unknown[0]["receipt"], "vote1north")
        self.assertEqual(unknown[0]["reason"], "unresolved_proposal:batch9")
        self.assertEqual(unknown[0]["reference"], [{"kind": "proposal", "target": "batch9"}])
        # 源库对该变异票的原始决定是 unknown_write_proposal。
        self.assertEqual(unknown[0]["result"]["code"], "unknown_write_proposal")

        # 源库最终镜像确实崩在创世点——但闸口不依赖最终镜像，而是身份闭合。
        store = source.db.execute(
            "SELECT idx,hash FROM stores WHERE resource=?", (KILN,)).fetchone()
        self.assertEqual(store["idx"], 0)
        self.assertEqual(store["hash"], GENESIS_KILN)
        self.assertEqual(source.db.execute(
            "SELECT COUNT(*) FROM committed_frames WHERE resource=?", (KILN,)).fetchone()[0], 0)

        # 实际开卷口：先真实重演可证切片（31 次 apply），随后闭合闸拒绝发卷。
        with apply_counter() as meter:
            with self.assertRaises(D.ClosureFailure) as caught:
                with D.open_dossier(dossier, self.dir / "mutA_open.sqlite"):
                    pass
        self.assertEqual(meter["calls"], 31)
        codes = {defect["code"] for defect in caught.exception.details["defects"]}
        self.assertIn("attribution_unproven", codes)
        self.assertIn("cut_not_materialized", codes)
        unknown_detail = caught.exception.details["defects"][0]["unknown"]
        self.assertEqual(unknown_detail[0]["receipt"], "vote1north")

        # 即使换执行卷送入开卷口，也不得活化写入席位（无试写 apply）。
        scroll = D.issue_scroll(dossier, D.EXECUTION, EXEC_SIGNERS)
        with D.open_scroll(dossier, scroll, self.dir / "mutA_scroll.sqlite",
                          journal_factory=CountingJournal) as opened:
            self.assertEqual(opened.journal.apply_calls, 31)
            self.assertFalse(opened.activatable)
            before = opened.journal.apply_calls
            with self.assertRaises(D.AttributionUnproven):
                opened.trial_write(prefix="mutA_trial", tick=9, edits=TRIAL_EDITS)
            self.assertEqual(opened.journal.apply_calls, before)
            self.assertEqual(self.kiln_frame_rows(opened.journal), [])

    # ------------------------------------------------------------------
    # 类别三：两种授权卷 —— 执行卷合规试写提交；查验卷只复验不可活化
    # ------------------------------------------------------------------
    def test_03_execution_scroll_trial_commits_but_inspection_scroll_is_readonly(self):
        dossier = self.export()
        execution = D.issue_scroll(dossier, D.EXECUTION, EXEC_SIGNERS,
                                   scroll_id="SCR-EXEC-ACCEPT")
        inspection = D.issue_scroll(dossier, D.INSPECTION, INSPECTION_SIGNERS,
                                     scroll_id="SCR-INSP-REVIEW")
        D.write_scroll(self.dir / "execution.json", execution)
        D.write_scroll(self.dir / "inspection.json", inspection)
        execution = D.read_scroll(self.dir / "execution.json")
        inspection = D.read_scroll(self.dir / "inspection.json")

        # ---- 查验卷：空库开卷 + 逐张历史决定复验 ----
        with D.open_scroll(dossier, inspection, self.dir / "inspection_sandbox.sqlite",
                           journal_factory=CountingJournal) as reviewed:
            self.assertEqual(reviewed.journal.apply_calls, 32)
            report = reviewed.inspection_report()
            self.assertEqual(report["authorization"], D.INSPECTION)
            self.assertEqual(report["receipts_checked"], 32)
            self.assertEqual(report["mismatches"], [])
            self.assertEqual(report["unproven"], [])
            decisions = {item["receipt"]: item for item in report["decisions"]}
            for receipt, code in DEMO_REFUSALS.items():
                self.assertEqual(decisions[receipt]["code"], code, receipt)
                self.assertFalse(decisions[receipt]["ok"])
            # 原始失败修复拒绝以 via_plan 身份被逐张复验保留。
            self.assertEqual(decisions["bad_install"]["attribution"], "via_plan")
            self.assertEqual(decisions["bad_install"]["code"], "repair_proof_mismatch")
            self.assertEqual(decisions["commit2"]["attribution"], "via_proposal")

            # 查验卷尝试活化席位：授权闸在任何 apply 之前拒绝，且无新帧。
            before = reviewed.journal.apply_calls
            with self.assertRaises(D.ScrollAuthorization) as caught:
                reviewed.trial_write(prefix="inspect_trial", tick=9, edits=TRIAL_EDITS)
            self.assertEqual(caught.exception.code,
                             "inspection_scroll_cannot_activate_seat")
            self.assertEqual(reviewed.journal.apply_calls, before)
            self.assertEqual(len(self.kiln_frame_rows(reviewed.journal)), 2)

        # ---- 执行卷：独立沙箱活化写入席位，一次合规 fencing 试写并提交 ----
        with D.open_scroll(dossier, execution, self.dir / "execution_sandbox.sqlite",
                           journal_factory=CountingJournal) as seated:
            self.assertEqual(seated.journal.apply_calls, 32)
            self.assertTrue(seated.activatable)

            before = seated.journal.apply_calls
            trial = seated.trial_write(prefix="dossier_trial", tick=9, edits=TRIAL_EDITS)
            # prepare + 两张合格副本票 + commit，共 4 次真实 apply。
            self.assertEqual(seated.journal.apply_calls - before, 4)
            self.assertTrue(trial["ok"], trial)
            commit = trial["commit"]
            self.assertEqual(commit["status"], "write_committed")
            self.assertEqual(commit["index"], 3)
            self.assertEqual(commit["voters"], ["north", "west"])
            self.assertRegex(commit["hash"], r"^[0-9a-f]{64}$")
            self.assertEqual(commit["image"], digest({"mode": "trial"}))
            trial_digest = commit["hash"]

            frames = self.kiln_frame_rows(seated.journal)
            self.assertEqual([frame["idx"] for frame in frames], [1, 2, 3])
            self.assertEqual(frames[2]["hash"], trial_digest)
            self.assertEqual(frames[2]["parent"], FRAME2_HASH)
            self.assertEqual(frames[2]["receipt"], "dossier_trial_commit")
            self.assertEqual(seated.journal.db.execute(
                "SELECT COUNT(*) FROM journal").fetchone()[0], 36)

        # 卷宗号与实际提交摘要留痕（任务要求“记下卷宗号和实际提交摘要”）。
        print(f"\n[REQ2/3] dossier_number={dossier['dossier_id']} "
              f"cut2={FRAME2_HASH} trial_commit_digest={trial_digest} "
              f"trial_image_digest={digest({'mode': 'trial'})}")

        # ---- 两种授权不能互用：角色集、封印、种类翻转均被拒 ----
        with self.assertRaises(D.ScrollAuthorization) as caught:
            D.issue_scroll(dossier, D.EXECUTION, INSPECTION_SIGNERS)
        self.assertEqual(caught.exception.code, "scroll_signer_roles_mismatch")
        with self.assertRaises(D.ScrollAuthorization) as caught:
            D.issue_scroll(dossier, D.INSPECTION, EXEC_SIGNERS)
        self.assertEqual(caught.exception.code, "scroll_signer_roles_mismatch")

        forged = copy.deepcopy(inspection)
        forged["kind"] = D.EXECUTION  # 未重新签名的种类翻转
        with self.assertRaises(D.ScrollAuthorization) as caught:
            with D.open_scroll(dossier, forged, self.dir / "forged.sqlite"):
                pass
        self.assertIn(caught.exception.code,
                      ("scroll_role_mismatch", "scroll_seal_invalid"))

        # 篡改卷宗清单摘要同样不可开卷。
        tampered_path = self.dir / "tampered_dossier.json"
        tampered_path.write_text(D.encode(dossier), encoding="utf-8")
        tampered = json.loads(tampered_path.read_text(encoding="utf-8"))
        tampered["receipts"][0]["result"] = {"ok": True, "receipt": "forged"}
        tampered_path.write_text(json.dumps(tampered), encoding="utf-8")
        with self.assertRaises(D.DossierError) as caught:
            D.read_dossier(tampered_path)
        self.assertEqual(caught.exception.code, "dossier_manifest_mismatch")

    # ------------------------------------------------------------------
    # 类别四（变异）：失败修复收据换成无可定位旧拒绝
    # 执行卷改变可活化性；查验卷保留原始拒绝并明确归属未证
    # ------------------------------------------------------------------
    def test_04_orphan_repair_refusal_blocks_execution_but_inspection_preserves_it(self):
        mutated = mutated_orphan_repair(self.demo)
        source = self.make_source(mutated, "mutB_source.sqlite")
        dossier = self.export(source)

        self.assertFalse(dossier["closure"]["complete"])
        self.assertEqual(dossier["closure"]["slice_receipts"], 31)
        unknown = dossier["closure"]["unknown"]
        self.assertEqual(len(unknown), 1)
        orphan = unknown[0]
        self.assertEqual(orphan["receipt"], "orphan_reject")
        self.assertEqual(orphan["reason"], "missing_plan:plan_missing_9")
        self.assertEqual(orphan["result"]["ok"], False)
        self.assertEqual(orphan["result"]["code"], "unknown_repair_plan")

        execution = D.issue_scroll(dossier, D.EXECUTION, EXEC_SIGNERS)
        inspection = D.issue_scroll(dossier, D.INSPECTION, INSPECTION_SIGNERS)

        # 执行卷：底单仍能重演到切点 2（install_fork 成功接回未受影响），
        # 但归属未证使活化结果从“可试写”变为“不可活化”，且不产生任何试写帧。
        with D.open_scroll(dossier, execution, self.dir / "mutB_exec.sqlite",
                           journal_factory=CountingJournal) as opened:
            self.assertEqual(opened.journal.apply_calls, 31)
            self.assertFalse(opened.activatable)
            frames = self.kiln_frame_rows(opened.journal)
            self.assertEqual([frame["hash"] for frame in frames], [FRAME1_HASH, FRAME2_HASH])
            before = opened.journal.apply_calls
            with self.assertRaises(D.AttributionUnproven) as caught:
                opened.trial_write(prefix="mutB_trial", tick=9, edits=TRIAL_EDITS)
            self.assertEqual(caught.exception.code, "resource_attribution_unproven")
            self.assertEqual(caught.exception.details["unknown"][0]["receipt"],
                             "orphan_reject")
            self.assertEqual(opened.journal.apply_calls, before)
            self.assertEqual(len(self.kiln_frame_rows(opened.journal)), 2)

        # 查验卷：31 张可证收据 + 1 张未证旧拒绝诊断重演 = 32 次 apply；
        # 原始拒绝被逐张复验保留，并明确标注归属未证。
        with D.open_scroll(dossier, inspection, self.dir / "mutB_inspection.sqlite",
                           journal_factory=CountingJournal) as reviewed:
            self.assertEqual(reviewed.journal.apply_calls, 32)
            report = reviewed.inspection_report()
            self.assertEqual(report["receipts_checked"], 32)
            self.assertEqual(report["mismatches"], [])
            self.assertEqual(len(report["unproven"]), 1)
            item = report["unproven"][0]
            self.assertEqual(item["receipt"], "orphan_reject")
            self.assertEqual(item["attribution"], "unproven")
            self.assertEqual(item["original_code"], "unknown_repair_plan")
            self.assertEqual(item["replayed_code"], "unknown_repair_plan")
            self.assertTrue(item["reverified"])
            decisions = {d["receipt"]: d for d in report["decisions"]}
            self.assertNotIn("bad_install", decisions)  # 已被替换
            self.assertEqual(decisions["install_fork"]["attribution"], "via_plan")
            # 查验授权依旧不能活化。
            before = reviewed.journal.apply_calls
            with self.assertRaises(D.ScrollAuthorization):
                reviewed.trial_write(prefix="mutB_inspect_trial", tick=9, edits=TRIAL_EDITS)
            self.assertEqual(reviewed.journal.apply_calls, before)
            self.assertEqual(len(self.kiln_frame_rows(reviewed.journal)), 2)

    # ------------------------------------------------------------------
    # 类别五：旧卷回读原切点与首次摘要、同卷重试幂等；新切点重新取闭合
    # ------------------------------------------------------------------
    def test_05_old_scroll_persistence_retry_and_new_cut_closure(self):
        dossier_v1 = self.export(cut=CUT2_RECEIPT)
        scroll_v1 = D.issue_scroll(dossier_v1, D.EXECUTION, EXEC_SIGNERS,
                                   scroll_id="SCR-LIFECYCLE-1")
        life_db = self.dir / "lifecycle_sandbox.sqlite"

        # 先开卷并完成切点 2 的试写，记下卷宗号与实际提交摘要。
        with D.open_scroll(dossier_v1, scroll_v1, life_db,
                           journal_factory=CountingJournal) as opened:
            self.assertEqual(opened.journal.apply_calls, 32)
            trial = opened.trial_write(prefix="life_trial", tick=9, edits=TRIAL_EDITS)
            self.assertTrue(trial["ok"], trial)
            trial_digest = trial["commit"]["hash"]
            self.assertEqual(trial["commit"]["index"], 3)
        dossier_number = dossier_v1["dossier_id"]
        print(f"\n[REQ3] old dossier_number={dossier_number} "
              f"first_trial_digest={trial_digest}")

        # 来源随后合法推进 kiln 至另一个切点（切点 3）。先关闭并重新打开源 SQLite。
        self.source.db.close()
        source2 = CountingJournal(self.source_db, DOMAINS)
        batch3_hash = None
        for event in advance_to_cut3_events():
            if event["id"] == "adv_batch3":
                prepared = source2.apply(event)
                self.assertTrue(prepared["ok"], prepared)
                batch3_hash = prepared["hash"]
            elif event["id"].startswith("adv_v_"):
                event["data"]["hash"] = batch3_hash
                result = source2.apply(event)
                self.assertTrue(result["ok"], result)
            else:
                result = source2.apply(event)
                self.assertTrue(result["ok"], result)
        advance_audit = source2.audit()
        self.assertTrue(advance_audit["verified"], advance_audit)
        self.assertEqual(advance_audit["receipts"], 115)  # 106 + 9
        cut3_hash = source2.db.execute(
            "SELECT hash FROM committed_frames WHERE resource=? AND idx=3",
            (KILN,)).fetchone()[0]
        self.assertEqual(cut3_hash, batch3_hash)
        cut3_commit = source2.db.execute(
            "SELECT voters,receipt FROM committed_frames WHERE resource=? AND idx=3",
            (KILN,)).fetchone()
        self.assertEqual(cut3_commit["receipt"], "adv_commit3")
        self.assertEqual(json.loads(cut3_commit["voters"]), ["north", "west"])

        # 重开旧执行卷与旧沙箱两侧 SQLite：旧卷仍回读原切点 2 与第一次试写摘要。
        with D.open_scroll(dossier_v1, scroll_v1, life_db,
                           journal_factory=CountingJournal) as reopened:
            self.assertEqual(reopened.journal.apply_calls, 32)  # 32 张缓存重演
            frames = {frame["idx"]: frame
                      for frame in self.kiln_frame_rows(reopened.journal)}
            self.assertEqual(frames[2]["hash"], FRAME2_HASH)
            self.assertEqual(frames[3]["hash"], trial_digest)
            self.assertEqual(frames[3]["receipt"], "life_trial_commit")
            self.assertEqual(scroll_v1["cut"]["hash"], FRAME2_HASH)

            # 同卷重试：4 次 apply 全部命中原收据缓存，不生成第二帧。
            before = reopened.journal.apply_calls
            retry = reopened.trial_write(prefix="life_trial", tick=9,
                                         edits=TRIAL_EDITS)
            self.assertEqual(reopened.journal.apply_calls - before, 4)
            self.assertTrue(retry["ok"])
            self.assertEqual(retry["commit"]["hash"], trial_digest)
            self.assertEqual(len(self.kiln_frame_rows(reopened.journal)), 3)
            self.assertEqual(reopened.journal.db.execute(
                "SELECT COUNT(*) FROM committed_frames WHERE receipt='life_trial_commit'"
            ).fetchone()[0], 1)
            self.assertEqual(reopened.journal.db.execute(
                "SELECT COUNT(*) FROM journal WHERE receipt LIKE 'life_trial_%'"
            ).fetchone()[0], 4)

        # 旧沙箱重开后整库审计依然 verified（32 卷宗收据 + 4 试写收据）。
        with Journal(life_db, DOMAINS) as sandbox_check:
            sandbox_audit = sandbox_check.audit()
            self.assertTrue(sandbox_audit["verified"], sandbox_audit)
            self.assertEqual(sandbox_audit["receipts"], 36)

        # 新卷只能从新切点重新取闭合依赖：41 条 kiln 收据，全新空库开卷，
        # 绝不沿用旧临时库的多数票或试写帧。
        dossier_v2 = self.export(source2, cut="adv_commit3")
        self.assertEqual(dossier_v2["closure"]["slice_receipts"], 41)  # 32 + 9
        self.assertTrue(dossier_v2["closure"]["complete"])
        self.assertNotEqual(dossier_v2["dossier_id"], dossier_number)
        self.assertEqual(dossier_v2["cut"]["hash"], cut3_hash)
        scroll_v2 = D.issue_scroll(dossier_v2, D.EXECUTION, EXEC_SIGNERS,
                                   scroll_id="SCR-LIFECYCLE-2")
        fresh_db = self.dir / "lifecycle_sandbox_new_cut.sqlite"
        with D.open_scroll(dossier_v2, scroll_v2, fresh_db,
                           journal_factory=CountingJournal) as fresh:
            self.assertEqual(fresh.journal.apply_calls, 41)
            frames = self.kiln_frame_rows(fresh.journal)
            self.assertEqual([frame["idx"] for frame in frames], [1, 2, 3])
            self.assertEqual(frames[1]["hash"], FRAME2_HASH)
            self.assertEqual(frames[2]["hash"], cut3_hash)
            self.assertEqual(json.loads(frames[2]["voters"]), ["north", "west"])
            self.assertEqual(fresh.journal.db.execute(
                "SELECT COUNT(*) FROM journal WHERE receipt LIKE 'life_trial_%'"
            ).fetchone()[0], 0)
            self.assertEqual(fresh.journal.db.execute(
                "SELECT COUNT(*) FROM committed_frames WHERE hash=?",
                (trial_digest,)).fetchone()[0], 0)

        source2.db.close()
        with Journal(self.source_db, DOMAINS) as final_source:
            final_audit = final_source.audit()
            self.assertTrue(final_audit["verified"], final_audit)
            self.assertEqual(final_audit["receipts"], 115)

    # ------------------------------------------------------------------
    # 类别六：整库原始审计保留 —— 真实 apply 全量重演 + 生产 CLI
    # ------------------------------------------------------------------
    def test_06_whole_database_original_audit_still_replays_every_receipt(self):
        # 构建整库时的真实 apply 次数就是全部收据数。
        self.assertEqual(self.source.apply_calls, 106)

        # Journal.audit 内部在内存库逐张 apply 原始收据；计数应为 106。
        with apply_counter() as meter:
            audit = self.source.audit()
        self.assertEqual(meter["calls"], 106)
        self.assertEqual(audit["verified"], True)
        self.assertEqual(audit["receipts"], 106)
        self.assertEqual(audit["decision_mismatches"], [])
        self.assertEqual(audit["divergent_tables"], [])

        # 生产 CLI 对同一混合多资源 SQLite 做整库审计，退出码 0。
        self.source.db.close()
        proc = subprocess.run(
            [sys.executable, "-B", "-m", "epoch_fence",
             "--db", str(self.source_db), "audit"],
            cwd=str(ROOT), capture_output=True, text=True, timeout=30)
        self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
        cli_audit = json.loads(proc.stdout)
        self.assertTrue(cli_audit["verified"], cli_audit)
        self.assertEqual(cli_audit["receipts"], 106)


if __name__ == "__main__":
    unittest.main(verbosity=2)
