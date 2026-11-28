import hashlib
import shutil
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

        # 冗余封存：XOR 三分片落在三个故障域，单卷离线仍可校验交付。
        volumes = {f"v{i}": Path(tmp) / f"v{i}" for i in range(1, 5)}
        for directory in volumes.values():
            directory.mkdir()
        artifact = bytes((i * 37) & 0xFF for i in range(70000))  # 落在 64KiB–16MiB 窗口
        pieces = (artifact[:23334], artifact[23334:46667], artifact[46667:])
        redundant = MultipartStore(path, volume_dirs=volumes)
        redundant.begin("protected", 3, len(artifact), hashlib.sha256(artifact).hexdigest())
        for no in (3, 1, 2):
            redundant.put_part("protected", no, pieces[no - 1],
                               hashlib.sha256(pieces[no - 1]).hexdigest())
        size = redundant.seal_redundant("protected", ["v1", "v2", "v3"])
        print(f"冗余封存 {size} 字节，布局：{redundant.protected_layout('protected')}")
        assert redundant.repair_redundancy("protected", ["v4"]) == {}

        # 卸载 v2 后用精简映射重开：部署仍交付原字节；无备用卷时修复明确失败。
        shutil.move(str(volumes["v2"]), str(Path(tmp) / "v2-offline"))
        degraded = MultipartStore(path, volume_dirs={
            "v1": volumes["v1"], "v3": volumes["v3"], "v4": volumes["v4"]})
        delivered = Path(tmp) / "protected.bin"
        degraded.export_file("protected", delivered)
        assert delivered.read_bytes() == artifact
        try:
            degraded.repair_redundancy("protected", [])
        except UploadError as e:
            print(f"降级且无备用卷 -> {e}，原布局保持可读")
        mapping = degraded.repair_redundancy("protected", ["v4"])
        print(f"备用卷修复完成：{mapping}；重开后 v2 可永久离线")
        fixed = MultipartStore(path, volume_dirs={
            "v1": volumes["v1"], "v3": volumes["v3"], "v4": volumes["v4"]})
        assert fixed.complete("protected") == artifact

if __name__ == "__main__": main()
