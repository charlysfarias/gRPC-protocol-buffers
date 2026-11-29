"""Teste de integração do RPC WatchFiles: snapshot inicial e notificação de upload."""
import hashlib
import sys
import tempfile
from concurrent import futures
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import grpc
import file_service_pb2 as pb2
import file_service_pb2_grpc as pb2_grpc
from server import FileService


def main():
    payload = b"arquivo enviado durante o teste de notificacao"
    digest = hashlib.sha256(payload).hexdigest()

    with tempfile.TemporaryDirectory(prefix="watch-files-test-") as storage:
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        pb2_grpc.add_FileServiceServicer_to_server(
            FileService(Path(storage), max_file_size=1024 * 1024), server
        )
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        channel = grpc.insecure_channel(f"127.0.0.1:{port}")
        stub = pb2_grpc.FileServiceStub(channel)
        watch = stub.WatchFiles(pb2.WatchFilesRequest(), timeout=10)
        try:
            initial = next(watch)
            assert len(initial.files) == 0, "o snapshot inicial deveria estar vazio"

            def upload_requests():
                yield pb2.UploadRequest(metadata=pb2.UploadMetadata(
                    filename="watch-test.txt",
                    expected_size=len(payload),
                    sha256=digest,
                ))
                yield pb2.UploadRequest(chunk=pb2.FileChunk(data=payload))

            result = stub.Upload(upload_requests(), timeout=10)
            assert result.success and result.sha256 == digest

            changed = next(watch)
            assert changed.revision > initial.revision
            assert [item.name for item in changed.files] == ["watch-test.txt"]
            print("WatchFiles: APROVADO (snapshot inicial + atualização após upload)")
        finally:
            watch.cancel()
            channel.close()
            server.stop(grace=0).wait()


if __name__ == "__main__":
    main()
