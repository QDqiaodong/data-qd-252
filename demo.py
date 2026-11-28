import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
from multipart import MultipartStore, UploadError


def main():
    payload = b"artifact:verified"; chunks = (payload[:9], payload[9:])
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "incoming.sqlite"; store = MultipartStore(path)
        store.begin("build-7", 2, len(payload), hashlib.sha256(payload).hexdigest())
        store.put_part("build-7", 2, chunks[1], hashlib.sha256(chunks[1]).hexdigest())
        store = MultipartStore(path)
        print(f"重开后已收分段：{store.status('build-7')['received_parts']}")
        try: store.complete("build-7")
        except UploadError as e: print(f"缺分段 → 不发布：{e}")
        store.put_part("build-7", 1, chunks[0], hashlib.sha256(chunks[0]).hexdigest())
        result = store.complete("build-7")
        assert result == payload and store.complete("build-7") == payload
        print(f"补齐后原子完成：{result.decode()}；重复完成返回同一制品")

        # 增量上传：只发送变更分段，其余字节复用已校验的已完成制品。
        base = b"abcXYZwxyzLMN"; pieces = (b"ab", b"cX", b"YZwx", b"yzLMN")
        store.begin("base", 4, len(base), hashlib.sha256(base).hexdigest())
        for no, piece in enumerate(pieces, 1):
            store.put_part("base", no, piece, hashlib.sha256(piece).hexdigest())
        store.complete("base")
        store.begin("next", 2, len(base) + 1, hashlib.sha256(base + b"!").hexdigest())
        store.reuse_parts("next", [(1, "base", 0, len(base), hashlib.sha256(base).hexdigest())])
        store.put_part("next", 2, b"!", hashlib.sha256(b"!").hexdigest())
        print(f"复用了 {store.status('next')['received_parts']}，新字节仅 1 个")
        assert store.complete("next") == base + b"!"
        retained = store.retire_superseded("base", "next")
        print(f"替代完成后退役底稿，仅为未完成上传保留 {retained} 字节")

        # 流式封存与原子交付：逐段写入库内 zeroblob，不拼整件。
        built = b"leftright"
        store.begin("build", 2, len(built), hashlib.sha256(built).hexdigest())
        store.put_part("build", 2, b"right", hashlib.sha256(b"right").hexdigest())
        store.put_part("build", 1, b"left", hashlib.sha256(b"left").hexdigest())
        size = store.seal("build")
        target = Path(tmp) / "deploy.bin"
        copied = MultipartStore(path).export_file("build", target)
        print(f"流式封存 {size} 字节并原子交付 {copied} 字节 -> {target.read_bytes()!r}")

if __name__ == "__main__": main()
