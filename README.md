# Resumable Multipart Intake

制品上传方提交分段数、总字节数和 SHA-256，再将带序号及独立 SHA-256 的分段写入 SQLite。分段、manifest 和完成制品持久化，进程重开后可继续。相同分段重试幂等；不同内容占用相同序号则拒绝。只有编号连续齐全且总长度、总摘要吻合时，complete 才在一个 SQLite 事务中发布结果。缺段或校验失败不关闭上传；完成重试返回同一结果。

## 增量复用与底稿回收
已完成上传可作为字节底稿。`reuse_parts(upload_id, entries)` 一次接收 1–32 项 `(part_no, source_id, start, stop, sha256)`，按完整制品的半开区间定位（可跨来源原分段），仅当区间摘要吻合才登记；整批成功才确认，返回新增分段数。已接受条目的原样重试不算新增，即使来源已退役；同号不同条目或已有普通分段报冲突。`status` 的 `received_parts` 同时列出普通与复用分段，`put_part` 对复用分段提交相同内容返回 `duplicate`。

`retire_superseded(source_id, successor_id)` 由存储维护方调用。仅当 `successor_id` 是另一个可读的已完成上传，且其完成时确实使用过 `source_id` 的复用分段，才首次退役底稿；否则报 `no_verified_successor`，底稿仍可读。退役后原 ID 不能重新 begin、不能 complete，也不能再为新条目供字节；已确认的复用与重开后的目标完成不受影响。底稿载荷按未完成上传仍需区间的并集保留，最后一个依赖上传完成时清空。返回值仅为未完成复用保留的底稿逻辑字节数。同一对 ID 重试按当前状态返回，换 successor 重试报 `source_retired`。

```python
import hashlib
from multipart import MultipartStore

sha = lambda data: hashlib.sha256(data).hexdigest()
store = MultipartStore("incoming.sqlite")
store.begin("base", 2, 4, sha(b"abcd"))
store.put_part("base", 1, b"ab", sha(b"ab"))
store.put_part("base", 2, b"cd", sha(b"cd"))
store.complete("base")

store.begin("next", 2, 5, sha(b"abcd!"))
store.reuse_parts("next", [(1, "base", 0, 4, sha(b"abcd"))])  # 只发摘要，不重发 4 字节
store.put_part("next", 2, b"!", sha(b"!"))
store.complete("next")
retained = store.retire_superseded("base", "next")
```

## 流式封存与原子交付

`seal(upload_id) -> int` 供只用 `begin`/`put_part` 发送普通分段的上传方使用：逐段从库中读出并写入同一 SQLite 库内的 `zeroblob`（分块读取，不在内存中拼好整件制品），按 manifest 校验顺序拼接后的总长度与 SHA-256，成功返回总字节数。与 `complete` 语义一致：仅编号齐全且校验通过才算成功，之后重开仍为 `complete`，`status` 显示正确的 `result_size` 与空的 `received_parts`，重复 `seal` 或旧 `complete` 均返回同一制品。缺段或整件校验失败沿用 `complete` 的错误且上传保持开放、已收分段保留。`seal` 只封存仅含普通分段的开放上传；含复用分段的开放上传报 `stream_reuse_unsupported`，仍可走旧 `complete`。旧版库中已完成的制品无需重传，`seal` 直接返回其大小；未知或已退役 ID 沿用 `complete` 的 `unknown upload` / `source_retired`。

`export_file(upload_id, destination) -> int` 供部署进程取件：`destination` 为调用方独占的本地常规文件路径（字符串或返回字符串的 `os.PathLike`，可尚不存在，父目录已存在）。它在一次一致的事务快照中读取已完成且可读的制品（旧版库结果亦可），边读边用实际读出的总长度与 SHA-256 核对 manifest，全部读对并写成功后以 `os.replace` 原子呈现整件字节，返回写入量。开放或未知 ID 报 `not_published`，已退役报 `source_retired`，读出的字节与 manifest 不符报 `stored_digest_mismatch`；本地写出失败保留原 `OSError`。任何失败都保住原目标文件（原先不存在则仍不存在），清理本次临时输出，且不改变库中制品的可读性——解除限制后同一 ID 与路径可重试。

新入口对至多 128 MiB（含零字节）的制品、`seal` 对至多 256 段、每普通分段至多 1 MiB 生效，超限报 `stream_limits` 并保留开放状态与已收分段；ID 须为非空字符串，无效参数报 `ValueError`。封存与交付的内存受分段/工作缓冲限制（Linux 上封存或交付 72 MiB 制品的进程 RSS 峰值增量 ≤ 48 MiB）。旧入口的输入范围与行为不变，Python 3.9+ 调用不受影响。

```python
import hashlib
from multipart import MultipartStore

sha = lambda data: hashlib.sha256(data).hexdigest()
store = MultipartStore("builds.sqlite")
body = b"leftright"
store.begin("build", 2, len(body), sha(body))
store.put_part("build", 2, b"right", sha(b"right"))  # 分段可乱序到达
store.put_part("build", 1, b"left", sha(b"left"))
size = store.seal("build")                            # 逐段流式封存，返回总字节数
copied = store.export_file("build", "/srv/deploy/artifact.bin")  # 校验后原子替换
assert size == copied == len(body)
```

面向小型本地制品接收，分段与结果以 BLOB 放入单库；无网络 API、并发上传租约、过期清理或大对象流式写入。Python 3.11+，仅标准库。样例自制并写入临时数据库。

## 卷映射与冗余封存

`MultipartStore(path, *, volume_dirs=None)` 接受可选的卷映射：键是非空字符串卷 ID，值是已存在的本地专用目录，至多 8 个；每个目录代表一个独立故障域，同一目录（含相对路径别名）不能冒充多个域，否则报 `ValueError`。省略映射的库沿用全部旧行为。运维卸载卷后，用去掉对应 ID 的映射重开库即可：制品归属与状态仍在 SQLite，未挂载的卷一律视为不可用；单进程串行操作，不监听挂载变化。

`seal_redundant(upload_id, domains) -> int` 把只用 `begin`/`put_part` 送达的开放上传封存为卷上的保护件。`domains` 是 3 个互异卷 ID（无效参数报 `ValueError`），首次封存时三卷都须已配置。制品按 XOR 编码切成两个等长数据片和一个校验片（每卷一个载荷文件，任取两卷即可重建并按清单校验整件），整件大小窗口为 64 KiB–16 MiB，超限报 `stream_limits`；编号连续齐全、拼接长度与 SHA-256 均符合 manifest 才完成并返回字节数。分段数量/大小、缺段、整件校验、未知与已退役 ID 沿用普通 `seal` 约定；开放且含复用分段报 `stream_reuse_unsupported`。校验或写入失败后重开，上传仍开放、已收分段仍可用，卷上不留半成品。

封存后制品数据只存在卷目录内，独立的分片校验和与布局元数据留在原 SQLite；当前布局总载荷至多为原始大小的 1.5 倍（含编码填充，始终不超过两倍）。重开后 `status` 仍为 `complete`、`result_size` 正确、`received_parts` 为空；`complete` 返回原字节，`seal` 可查询完成大小，`export_file` 先重建并校验再原子交付。任何一个在用卷离线，仍能从其余卷取得经验证的字节；无法取得经验证内容时报 `redundancy_unavailable`，并保留已有部署文件。

`protected_layout(upload_id) -> dict[str, int]` 返回当前布局中各在用卷的载荷文件字节数；卷暂时离线时仍返回它在布局中的字节数，已替换的旧卷不再出现。缺少保护件报 `not_protected`。对已保护件用相同三卷集合重试 `seal_redundant` 返回原大小且不改变布局（即使其中一卷离线）；对旧式完成件或用不同三卷集合重试报 `protection_conflict`。保护件也可作为 `reuse_parts` 的来源，新登记与目标 `complete` 都能从降级但可读的来源取得正确区间；其物理回收留给后续工作，`retire_superseded` 以保护件为底稿时报 `protected_source`。

`repair_redundancy(upload_id, spares) -> dict[str, str]` 供运维修复：`spares` 是至多 5 个互异且已配置的候选备用卷 ID，可为空。全部在用卷健康且核验成功时返回 `{}` 并保持布局；恰有一个在用卷离线（或载荷损坏）时，从其余卷读出经验证的内容，选一个尚未承载该件的在线备用卷重建缺失分片，返回 `{离线卷ID: 替代卷ID}`，原卷可继续离线，重开后新布局生效并仍能再承受一次单卷离线。能恢复内容但没有可用备用卷报 `redundancy_no_spare`；两个及以上在用卷离线或恢复内容不符合清单报 `redundancy_unavailable`。修复失败保留原布局与可读性，且不改变制品 ID、清单、已确认复用关系或部署文件。

```python
import hashlib
import shutil
from multipart import MultipartStore, UploadError

sha = lambda data: hashlib.sha256(data).hexdigest()
vols = {f"v{i}": f"/srv/volumes/v{i}" for i in range(1, 4)}      # 三个故障域
store = MultipartStore("builds.sqlite", volume_dirs=vols)
body = b"..."  # 64 KiB–16 MiB
store.begin("build", 3, len(body), sha(body))
for no in (3, 1, 2):                                              # 分段可乱序到达
    store.put_part("build", no, part(no), sha(part(no)))
size = store.seal_redundant("build", ["v1", "v2", "v3"])         # 三卷各一个 XOR 分片
store.protected_layout("build")                                  # {'v1': .., 'v2': .., 'v3': ..}

# 运维卸载 v2 后，用去掉该 ID 的映射重开，部署仍交付原字节。
degraded = MultipartStore("builds.sqlite",
                          volume_dirs={"v1": vols["v1"], "v3": vols["v3"]})
degraded.export_file("build", "/srv/deploy/artifact.bin")        # 重建并按清单校验

# 没有备用卷时明确失败，原布局与可读性保留。
try:
    degraded.repair_redundancy("build", [])
except UploadError as exc:
    assert str(exc) == "redundancy_no_spare"

# 接入备用卷 v4 完成修复；重开后 v2 可永久缺席，新布局仍容忍单卷离线。
print(degraded.repair_redundancy("build", ["v4"]))               # {'v2': 'v4'}
```

## 两库整批迁移（handoff）

接收端更换本地 SQLite 库时，用 `UploadHandoff(source, target)` 把一批上传从旧库迁到新库；两端是同一台机器上不同文件的 `MultipartStore`。同一批次始终使用固定的 `handoff_id`、`upload_ids` 与两端路径，任一步骤都可在重开两端后继续。迁移只接管普通（仅 `begin`/`put_part`）上传，每批 1–16 个互异 ID，每件至多 64 段、每段至多 1 MiB，每端所选上传已收字节与清单总字节各至多 32 MiB。准备时源上传须为开放态，目标同名件可以不存在，或为清单相同且不含复用分段的普通开放上传。无效参数报 `ValueError`，超范围、状态或类型不适用报 `UploadError("handoff_unsupported")`。

- `prepare(handoff_id, upload_ids)` 绑定批次并保留目标已有确认。准备后源端仍能正常 `begin`/`put_part`/`complete`/`seal`（含普通重试），超出迁移大小窗口的新源分段按 `handoff_unsupported` 拒绝。目标上被选中的 ID 在激活前不接受 `begin`/`put_part`/`complete`/`seal`，报 `handoff_reserved`，`status` 只显示目标旧状态；登记复用分段、冗余封存或退役这些选中上传时，源端冻结前报 `handoff_unsupported`、冻结后报 `handoff_frozen`，目标预留期间报 `handoff_reserved`。未选中的上传不受影响。
- `copy_step(handoff_id, max_bytes)` 复制一轮分段，`max_bytes` 为 1–32 MiB 的正整数。返回 `{"copied_bytes": int, "parts": [(upload_id, part_no), ...]}`，报告本轮实际复制到目标暂存的完整分段与载荷字节数。分段不可拆分，单轮总复制量不超过预算；装不下的分段留到后续轮次，预算装不下任何待复制分段时返回零。允许零字节分段，此时以 `parts` 是否为空区分空操作与新确认。目标已有的相同分段和本批先前复制确认的相同分段不再传输。目标同编号不同分段报 `handoff_conflict`；实际长度或摘要不符报 `handoff_integrity`，该轮不确认这批字节。分轮暂存不改变目标公开状态。
- `freeze(handoff_id)` 冻结源端这一批的最终已确认分段与完成状态；目标原有分段与最终源确认冲突时报 `handoff_conflict`，源保持可写。`cancel(handoff_id)` 在冻结前解除目标预留并丢弃暂存，两端原有确认不变。冻结成功后不可取消，源端所选 ID 的推进类调用（含旧请求重放）均报 `handoff_frozen`；`status` 仍可读，冻结时已完成的制品仍可在源端 `export_file`。冻结后仍可用 `copy_step` 补齐确认。
- `activate(handoff_id)` 仅在源已冻结且源确认全部在目标后接管，否则报 `handoff_not_frozen` 或 `handoff_pending`。目标逐件合并两端确认：保留目标原有非冲突分段，再连同源已确认分段交给原有续传行为。源冻结时仍开放的上传接管后仍为开放（即使并集齐全也等待显式 `complete`）；源冻结时完成的上传用目标实际拥有的分段按编号独立复验整份清单，失败报 `handoff_integrity`，不会仅凭源的完成状态发布。任一件缺段/冲突/复验失败时整批保持激活前公开状态、目标预留仍在，可重开继续。成功后整批同时从目标原有入口可见，之后的 `put_part`、`complete`、`export_file` 不再读取源库。

同一 `handoff_id` 的相同准备、同阶段重复冻结、已成功的重复激活或重复取消均幂等；已取消批次不能恢复；已激活后 `copy_step` 返回零和空列表。未知批次报 `handoff_unknown`；批次 ID 对应不同两端/上传集合、所选 ID 与另一未结束批次冲突、或阶段禁止该操作时报 `handoff_conflict`。源在激活后保持冻结，其物理清理由运维另行处理。`demo.py` 之外的最小例子：

```python
import hashlib
from multipart import MultipartStore, UploadHandoff, UploadError

sha = lambda data: hashlib.sha256(data).hexdigest()
source = MultipartStore("old.sqlite")
target = MultipartStore("new.sqlite")
for store in (source, target):            # 同一清单，目标可已有部分确认
    store.begin("compiler", 4, 14, sha(b"ABrightcccEND!"))
source.put_part("compiler", 1, b"AB", sha(b"AB"))
source.put_part("compiler", 3, b"ccc", sha(b"ccc"))
target.put_part("compiler", 1, b"AB", sha(b"AB"))

handoff = UploadHandoff(source, target)
handoff.prepare("batch-1", ["compiler"])   # 绑批，目标上该 ID 进入预留
handoff.copy_step("batch-1", 3)            # 只搬目标尚缺的分段，预算 3 字节
source.put_part("compiler", 2, b"right", sha(b"right"))
source.put_part("compiler", 4, b"END!", sha(b"END!"))
source.seal("compiler")                    # 源端走旧封存路径

handoff.freeze("batch-1")                  # 源开始拒绝推进类写入
try:
    target.put_part("compiler", 1, b"AB", sha(b"AB"))
except UploadError as exc:
    assert str(exc) == "handoff_reserved"  # 目标仍预留，activate 前不可交付

# ... 进程可在此重开两端 ...
handoff.copy_step("batch-1", 32 * 1024 * 1024)   # 补齐冻结时确认的最后分段
handoff.activate("batch-1")                      # 整批一次性从目标入口接管
assert target.status("compiler")["state"] == "complete"
```

冻结前发现目标同编号不同分段时，`freeze` 报 `handoff_conflict` 而源保持可写；修正冲突（例如换批次或先清理目标错误分段）后重试 `freeze` 即可，或调用 `cancel` 解除预留、丢弃暂存，两端原有确认保持不变。

## 已发布制品盘点与退役限流

核对方需要分页读取已发布制品的 ID、大小与摘要，页面之间可能长时间停顿。`MultipartStore(path, *, inventory_retained_limit=None)` 的该关键字省略时行为完全照旧：`start_inventory()` 报 `UploadError("inventory_disabled")`。设为 0–128 的整数即开启（`bool` 与其他类型报 `ValueError`），表示本库当前最多为盘点保留多少条**已退役**的制品元数据。首次开启后，同一库的后续业务实例仍以开启方式打开；`UploadHandoff` 对每端使用其各自的库实例。

`start_inventory()` 返回一个盘点句柄，固定调用时库中已完成且未退役的制品集合与清单值。首次在库中启用时，先前已有的完成件按 SQLite `BINARY` 的 ID 顺序排在前面，此后新发布的接在后面；重开同一个库仍保持该顺序。同一实例最多 8 个尚未走完且未关闭的句柄，超过报 `inventory_busy`。盘点只保留元数据（大小、摘要、顺序），不复制整份清单，也不让旧载荷因盘点多留一份；句柄闲置时不持有读事务，外部连接可正常对 WAL 库做 checkpoint。

- `page(limit)` 的 `limit` 为 1–64，返回 `{"rows": tuple, "done": bool}`，每行是 `(upload_id, expected_size, expected_sha)`。按首次发布顺序推进，最后一页（含空清单第一页）为 `done=True`；读完自动归还句柄名额，继续翻页得到空元组与 `done=True`；只有成功返回才推进，失败可从同一位置重试。盘点期间后发布的制品不进入该句柄；已纳入的未读项即使后来退役，仍交付原清单值。
- `close()` 提前放弃未读部分并返回 `None`，可重复调用；关闭后翻页报 `inventory_closed`。
- 首次发布包括旧 `complete`、`seal`、`seal_redundant`，以及 `UploadHandoff.activate` 在目标库实际发布的完成件（整批成功时按原 `upload_ids` 顺序追加；暂存、失败的整批激活与接管后仍开放的件都不产生清单项）。重复封存、重复激活、降级读或修复卷都不重新排位。保护件按已完成的清单元数据列出，卸载卷不会让它消失；任何发布失败都不留下盘点可见项。

`retire_superseded` 的原语义不变。对符合原条件的首次退役，若仍有至少一个未关闭句柄尚未读到该底稿，就要占一条保留名额（同一元数据被多个句柄需要只占一条）；若新增会超限，报 `UploadError("inventory_retention_full")` 且本次退役不生效，原件仍可用旧入口读取。全部句柄都已读到、从未纳入该件或已关闭时不占额度，即使其他件已占满也能退役；最后一个需要的句柄翻过该项或关闭后立即归还名额，允许重试先前受限的退役。

```python
import hashlib
from multipart import MultipartStore, UploadError

sha = lambda data: hashlib.sha256(data).hexdigest()
store = MultipartStore("live.sqlite", inventory_retained_limit=1)   # 最多保留 1 条退役元数据
# ... base-a/base-b/base-c 及复用它们的 next、仍借用 base-b 的 borrower 已就绪 ...
handle = store.start_inventory()
try:
    handle.page(2)                             # 固定快照，稍后从原位置续读
except UploadError:
    pass
store.retire_superseded("base-b", "next")      # 抢占唯一保留名额
try:
    store.retire_superseded("base-a", "next")  # 名额已满
except UploadError as exc:
    assert str(exc) == "inventory_retention_full"
    store.complete("base-a")                   # 原件仍可读，稍后重试同一调用
for _ in range(10):
    page = handle.page(2)                       # 仍交付已退役 base-b 的原清单值
    if page["done"]:
        break
store.retire_superseded("base-a", "next")      # 句柄已翻过 base-a/已归还名额后成功
handle.close()
```

## 构建执行器的共享制品缓存与作业准入

`WorkerCache(store, cache_dir, capacity_bytes=...)` 让同一执行器的多项作业共享一份有限的本地制品缓存。`store` 是现有 `MultipartStore`，`cache_dir` 是由本实例独占的空目录；缓存与作业只在实例生命周期内有效，`close()` 释放所有作业并清空本实例的缓存（可重复调用）。关闭后的业务调用报 `cache_closed`。

`acquire(job_id, slots, max_fetch_bytes)` 接受有序的 `(role, upload_ids)` 序列（1–8 个不同角色，每角色 1–3 个互异候选）。内容身份是已发布清单的 `(expected_size, expected_sha)`：相同字节跨角色、作业和上传 ID 只占一次本地空间。选定的一套方案须让「现有作业必留内容 ∪ 本方案内容」放得进 `capacity_bytes`，且其中需新取的部分放得进本次额度；在所有可行方案里取新取字节最少者，相同则按各角色候选的零起点位置取字典序最小。成功返回 `{"bindings": dict, "attempted": tuple}`，`attempted` 按实际尝试顺序列出 `(upload_id, charged_bytes)`，缓存命中不列入。同一 `job_id` 用相同角色/候选顺序与额度重试返回原绑定和空 `attempted`；改变参数报 `cache_job_conflict`。最多 8 项作业，已有作业的重试优先，新作业超限报 `cache_job_limit`。

取件时按角色顺序兑现：新内容在首个需要它的角色处使用该角色选中的上传 ID 开始一次取件，**开始即按清单大小扣减额度**，即使随后校验失败也照扣不退。取出的字节必须与清单长度和 SHA-256 相符（普通完成件与可读保护件都支持）；若该 ID 的源数据读不出经验证的内容，则排除这个 ID 并重选整套方案，已发生的扣费不退。宿主本地缓存写入失败保留原 `OSError`，不当作源内容失败重选。一项作业一旦生效，就只从本地经验证的内容读取，上游离线也不影响。

`read(job_id, role, start, stop)` 从作业绑定的本地内容读取零起点半开区间（允许空区间，单次至多 1 MiB）。`release(job_id)` 结束作业并返回 `None`（可重复调用）；释放只减少引用，经验证内容仍留下供后续命中，最后引用它的作业释放后才具备淘汰资格。未知作业报 `cache_job_unknown`，作业内无此角色报 `cache_role_unknown`，越界报 `cache_range`。

无解时的三类异常都带 `attempted`：某角色已无合格候选报 `cache_unavailable`；全体角色仍有候选但都放不进容量（含必留内容）报 `cache_capacity`；其余（如需要的新取字节超出本次额度）报 `cache_fetch_budget`。初次无解时不取件、不淘汰；执行过取件后再失败时，未被作业引用的旧缓存可已淘汰，本次成功核验的内容也可留作热缓存。

```python
import hashlib
from multipart import MultipartStore, WorkerCache, UploadError

sha = lambda b: hashlib.sha256(b).hexdigest()
store = MultipartStore("/srv/builds.sqlite")
# ... runtime / symbols 等制品已通过 begin/put_part/seal 发布 ...
cache = WorkerCache(store, "/var/tmp/worker-cache", capacity_bytes=8 * 1024 * 1024)
got = cache.acquire(
    "job-7",
    [("runtime", ["runtime-a", "runtime-b"]), ("symbols", ["symbols-x"])],
    max_fetch_bytes=8 * 1024 * 1024)
print(got["bindings"], got["attempted"])        # 选中 ID 与本次实际扣费
data = cache.read("job-7", "runtime", 0, 4096)  # 只读所需小区间
cache.release("job-7")
cache.close()

# cache_capacity: 方案连同必留内容放不进容量；cache_fetch_budget: 需要的新取字节超额度。
# 取件一开始就扣费，源数据随后校验失败也不退回——同内容的其他合格 ID 仍可再选。
try:
    cache.acquire("job-8", [("runtime", ["runtime-a"])], 0)
except UploadError:
    pass                                           # 关闭后这里会得到 cache_closed
```


运行：python3 -m unittest discover -s tests -v；python3 demo.py；python3 tests/acceptance_handoff.py；python3 tests/acceptance_inventory.py；python3 tests/acceptance_cache.py；python3 tests/acceptance_budget.py（32,768 件旧库的工作量上限）。
