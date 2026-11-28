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

面向小型本地制品接收，分段与结果以 BLOB 放入单库；无网络 API、并发上传租约、过期清理或大对象流式写入。Python 3.9+，仅标准库。样例自制并写入临时数据库。

运行：python3 -m unittest discover -s tests -v；python3 demo.py。
