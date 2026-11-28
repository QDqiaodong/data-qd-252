# Resumable Multipart Intake

制品上传方提交分段数、总字节数和 SHA-256，再将带序号及独立 SHA-256 的分段写入 SQLite。分段、manifest 和完成制品持久化，进程重开后可继续。相同分段重试幂等；不同内容占用相同序号则拒绝。只有编号连续齐全且总长度、总摘要吻合时，complete 才在一个 SQLite 事务中发布结果。缺段或校验失败不关闭上传；完成重试返回同一结果。

面向小型本地制品接收，分段与结果以 BLOB 放入单库；无网络 API、并发上传租约、过期清理或大对象流式写入。Python 3.9+，仅标准库。样例自制并写入临时数据库。

运行：python3 -m unittest discover -s tests -v；python3 demo.py。
