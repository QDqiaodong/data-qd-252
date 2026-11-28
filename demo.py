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

if __name__ == "__main__": main()
