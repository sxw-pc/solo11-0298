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

## 条件合帧

同一槽上的多张编辑工单可能相互实现前置条件（工单 A 要求 `x` 缺失并置 `x=1`，B 要求 `x=1` 并置 `y=7`），也可能互斥（C 同样要求 `x` 缺失并置 `x=2`）。普通 `prepare` 帧的所有 `expect` 都对帧首同一镜像做原子比较，无法把一串带中间状态的独立意图拼进一次多数提交。

`compound_plan` 以当前规范头镜像为唯一初态，枚举可串行的有序工单组，返回全部可行链、极大（即不可支配）选项、按 `purpose` 归并的目的方案、可作首步的工单以及两两冲突与方向；它只做分析，不建提案、不消耗规范位置。

`compound_prepare` 是操作员的实际合帧入口，仍走原写入栅栏：核对当前租约令牌、持有人、时刻与精确 `parent`。载荷 `orders` 是有序工单列表，每项为 `{"id": "A", "edits": [...], "purpose": "calibration"?}`；每张工单的前置条件按前序工单落出的**真实中间镜像**判定，编辑的 `expect` 除 `{"absent": true}`/`{"value": ...}` 外还可用 `{"key": "x", "value": 1}` 守卫另一个字段（工单级 `expect` 同理，须带 `key`）。整组被冻结为一个 `kind: "compound"` 的不可变帧，帧摘要即提案 `hash`；之后仍用原 `write_vote` 对该 hash 独立写票、原 `commit` 按严格多数提交。一次合帧只推进一个规范序号，物化镜像为整组终态；投票按 `proposal` 与帧 hash 绑定，旧单帧的票永远不能充当新合帧的票。

`compound_receipts`（别名 `compound_trace`、`compound_inspect`、`compound_status`、`get_compound`）从不可变合帧与规范历史重放，按当时顺序返回每张工单的 `before`/`after` 中间镜像和决定；重开数据库、或后续合法帧把字段改成别的值，都不会改写这些回执。同一收据重试由事务日志幂等返回原结果，不新增规范位置。修复分支的 `observe`、`plan_repair`、`install_repair` 经 `chain.apply_frame` 用同一套中间状态语义重放合帧，得到与规范帧相同的镜像。回归测试见 `tests/test_conditional_compound_write.py`。

## 分支接回

`enroll` 为成员建立副本记录。`observe` 绑定新副本代、`anchor`、`anchor_hash` 和有序 `suffix`。从规范锚点恢复镜像并逐帧校验父摘要、序号、纪元和前置条件。比较后缀寻找最后共同检查点，分类为 current、lagging 或 diverged。即使提交的检查点恰好一致，更换副本代也使该成员原写入票失效。

`plan_repair` 固定共同检查点、需要丢弃的后缀和规范重放序列。`install_repair` 需要匹配目标头、最终镜像和丢弃清单；新头或新副本代会使旧计划失效。不能通过提交分叉写入来“合并”规范历史。演示中 west 带有离线的 `cool` 分叉，错误镜像使首次接回拒绝。修到 `dry` 后 west 才可参与当前纪元写入，下一帧由 north/west 确认，将规范镜像改为 `heat`。

## 运行边界

这是依照收据顺序运行的单机模型。成员和资源标识来自合成输入，摘要用于绑定而非认证。业务时间是输入中的有界整数刻度。SQLite 保存应用态和收据。这里模拟法定人数规则与副本资格，使用固定成员表和完整资源日志。恢复证明来自外部副本的本地模拟报告，审计信任原始收据。
