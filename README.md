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

面向小型本地制品接收，分段与结果以 BLOB 放入单库；无网络 API、并发上传租约、过期清理或大对象流式写入。Python 3.9+，仅标准库。样例自制并写入临时数据库。

运行：python3 -m unittest discover -s tests -v；python3 demo.py。
