# 租约纪元写入闸 · epoch-fence

离线模拟工业窑炉控制参数的多个写入者、资源存储和重启后的副本。签发新租约决定持权者，存储栅栏决定该权限是否已安装，独立写入法定人数决定具体批次是否能进入资源的规范分支。偏离分支的副本须证明修复后才有资格计入写入票。

Python 3.11+ 标准库，直接从仓库根目录运行。

```sh
python -B -m epoch_fence --db kiln.sqlite demo
python -B -m epoch_fence --db kiln.sqlite audit
python -B -m epoch_fence --db kiln.sqlite state
python -B -m unittest discover -s tests -t . -v
```

三个子系统可各用一份空库，从相应 `_normal.json` 开始，再执行 `_failure.json`。

```sh
python -B -m epoch_fence --db council.sqlite lease fixtures/lease_normal.json
python -B -m epoch_fence --db store.sqlite storage fixtures/storage_normal.json
python -B -m epoch_fence --db node.sqlite repair fixtures/repair_normal.json
```

所有批次文件均为 JSON 数组，元素为 `{ "id": "receipt", "op": "operation", "data": {} }`。`apply PATH` 接受混合操作并按顺序执行。`ok: false` 是已保存的业务拒绝，同收据重试始终得到原决定。纠正后的操作使用新收据。收据号冲突以退出码 2 结束批次，早先事务保持可查。`audit` 从原始收据在空库重建结果和业务状态，发现差异时退出码为 1。

## 租约法定人数

`configure` 为资源冻结 `voters` 与 `max_lease`。`nominate` 固定 `term`、`holder`、`start` 与 `stop`。`promise` 绑定资源、候选指纹、成员和 `tick`，每个成员每资源签发单调承诺。`issue` 只计入签发时可见的最新承诺，严格多数才能签发。提案、签发、使用窗口均可从收据复查，使用截至 `stop` 前。新租约立即代替旧租约，签发时刻不得早于已接收的存储时钟。

## 存储准入

`initialize` 保存资源创世摘要。`fence` 核对当前令牌、持有人、时刻，安装严格递增的纪元下界，并废弃低纪元尝试。`prepare` 还要求 `parent` 等于当前头，`edits` 中每个键只出现一次，`put` 携带 JSON 值，`remove` 删除键。可用 `expect: {"absent":true}` 或 `expect: {"value":...}` 对同一前置镜像执行原子比较。

`write_vote` 必须绑定 `proposal` 和帧 `hash`。副本须在写入成员表内、位于同一父检查点、具有当前副本代。`commit` 重新检查租约、栅栏、父检查点和可计入的写入票，在同一事务推进规范头、物化镜像和参与表决的副本，废弃同序号的其他提案。租约票不能充当写入票。

## 分支接回

`enroll` 为成员建立副本记录。`observe` 绑定新副本代、`anchor`、`anchor_hash` 和有序 `suffix`。从规范锚点恢复镜像并逐帧校验父摘要、序号、纪元和前置条件。比较后缀寻找最后共同检查点，分类为 current、lagging 或 diverged。即使提交的检查点恰好一致，更换副本代也使该成员原写入票失效。

`plan_repair` 固定共同检查点、需要丢弃的后缀和规范重放序列。`install_repair` 需要匹配目标头、最终镜像和丢弃清单；新头或新副本代会使旧计划失效。不能通过提交分叉写入来“合并”规范历史。演示中 west 带有离线的 `cool` 分叉，错误镜像使首次接回拒绝。修到 `dry` 后 west 才可参与当前纪元写入，下一帧由 north/west 确认，将规范镜像改为 `heat`。

## 供给切换编排（actuation）

`epoch_fence/actuation.py` 把规范链与独立切接器库接起来：`reconstruct_target(journal, resource, index)` 用 `chain.state_at` 从已提交的指定位置重建 `supply` 目标（`{service, on}`，也接受 `{"feed": ...}` 或扁平触点映射）；`Authorization` 声明不限先后的授权（允许路线、`bridge_available`、`bridge_quota`、`pause_allowed`）；`plan_routes`/`plan_program` 从**切接器当前真实状态**规划逐条合法动作，并给出 `(pause_steps, bridge_actions)` 代价与 Pareto 前沿。

两条路线都经过 `ContactorBank.command` 单步接口：连续服务路线为 `升桥(on bridge) → 切主(off primary) → 合备(on alternate) → 落桥(off bridge)`，全程 `service=true`；离线让位路线为 `pause → off primary → on alternate → resume`，真实暂停并以零借桥动作完成，桥额度台账不扣减。桥不可用或额度不足时桥路线被排除，方案随约束改变。

`Orchestrator`（别名 `ActuationOrchestrator`/`Actuator`）在独立临时库 `RunStore` 中持久化执行单（绑定 `target_index/target_head/目标镜像`，后续规范提交不会改写旧单）、逐步行进记录与银行机械回执。步票按 `order:seq:op:component` 确定性生成：银行已落盘而协调端未记进度时，恢复时重发同票同体，银行返回原收据而不重复动作；若现场已被新单合法改变，银行的前置状态校验会以 `contactor_state_changed` 拒绝旧计划硬发，旧回执仍只归属原单。`tests/test_actuation.py` 覆盖位置 2 逐条执行、后台升/落桥与全程未暂停观测、真实暂停接回与额度、双路线 Pareto 与桥约束、崩溃回放及位置 3 冷开新单的回执归属。

## 运行边界

这是依照收据顺序运行的单机模型。成员和资源标识来自合成输入，摘要用于绑定而非认证。业务时间是输入中的有界整数刻度。SQLite 保存应用态和收据。这里模拟法定人数规则与副本资格，使用固定成员表和完整资源日志。恢复证明来自外部副本的本地模拟报告，审计信任原始收据。
