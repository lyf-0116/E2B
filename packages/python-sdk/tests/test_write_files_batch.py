"""Unit tests for the batch ``write_files`` collection, path merging and
single-file shape alignment.

The HTTP layer is replaced with ``httpx.MockTransport`` and the real
``Filesystem`` / ``AsyncFilesystem`` classes are constructed directly, so these
tests exercise the public ``write_files`` / ``write`` seam without a sandbox or
credentials.
"""

import re
from typing import Iterator, List, Optional

import httpx
import pytest
from packaging.version import Version

from e2b import FileNotFoundException, WriteFilesException
from e2b.connection_config import ConnectionConfig
from e2b.sandbox.filesystem.filesystem import SyncWriteEntry, WriteEntry
from e2b.sandbox_async.filesystem.filesystem import Filesystem as AsyncFilesystem
from e2b.sandbox_sync.filesystem.filesystem import Filesystem as SyncFilesystem


ENVD_VERSION = Version("0.6.9")
ENVD_URL = "http://sandbox.test"


def _write_info(path: str) -> dict:
    return {"name": path.rsplit("/", 1)[-1], "type": "file", "path": path}


class Recorder:
    """Mock /files handler recording request paths and raw bodies."""

    def __init__(
        self,
        fail_path: Optional[str] = None,
        status: int = 504,
        message: str = "simulated timeout",
    ) -> None:
        self.fail_path = fail_path
        self.status = status
        self.message = message
        self.paths: List[str] = []
        self.bodies: List[bytes] = []

    def _respond(self, request: httpx.Request, body: bytes) -> httpx.Response:
        path = request.url.params.get("path", "")
        self.paths.append(path)
        self.bodies.append(body)
        if path == self.fail_path:
            return httpx.Response(self.status, json={"message": self.message})
        content_type = request.headers.get("content-type", "")
        if "multipart/form-data" in content_type:
            filenames = [
                match.decode("utf-8")
                for match in re.findall(rb'filename="([^"]+)"', body)
            ]
            return httpx.Response(200, json=[_write_info(name) for name in filenames])
        return httpx.Response(200, json=[_write_info(path)])

    def sync_handler(self, request: httpx.Request) -> httpx.Response:
        return self._respond(request, request.read())

    async def async_handler(self, request: httpx.Request) -> httpx.Response:
        return self._respond(request, await request.aread())


def _sync_filesystem(handler) -> SyncFilesystem:
    client = httpx.Client(base_url=ENVD_URL, transport=httpx.MockTransport(handler))
    return SyncFilesystem(
        ENVD_URL,
        ENVD_VERSION,
        ConnectionConfig(request_timeout=0),
        client,
    )


def _async_filesystem(handler) -> AsyncFilesystem:
    client = httpx.AsyncClient(
        base_url=ENVD_URL, transport=httpx.MockTransport(handler)
    )
    return AsyncFilesystem(
        ENVD_URL,
        ENVD_VERSION,
        ConnectionConfig(request_timeout=0),
        client,
    )


class CountingChunks:
    """Sync byte-chunk iterable counting ``next`` calls (single-use stream)."""

    def __init__(self, chunks: List[bytes]) -> None:
        self._chunks = list(chunks)
        self.next_calls = 0

    def __iter__(self) -> Iterator[bytes]:
        return self

    def __next__(self) -> bytes:
        self.next_calls += 1
        if not self._chunks:
            raise StopIteration
        return self._chunks.pop(0)


def _twelve_paths() -> List[str]:
    return [f"batch_{index:02d}.txt" for index in range(12)]


def test_sync_write_files_reports_written_list_and_failures() -> None:
    paths = _twelve_paths()
    failing_path = paths[7]
    recorder = Recorder(fail_path=failing_path)
    filesystem = _sync_filesystem(recorder.sync_handler)
    files: List[SyncWriteEntry] = [
        SyncWriteEntry(path=path, data=f"content-{path}") for path in paths
    ]

    with pytest.raises(WriteFilesException) as exc_info:
        filesystem.write_files(files, use_octet_stream=True)

    error = exc_info.value
    # Every deduped entry is attempted, in input order, despite the failure.
    assert recorder.paths == paths
    assert [info.path for info in error.written] == [
        path for path in paths if path != failing_path
    ]
    assert len(error.failures) == 1
    failure = error.failures[0]
    assert failure.path == failing_path
    assert isinstance(failure.error, Exception)
    assert "simulated timeout" in str(failure.error)


def test_sync_write_files_success_returns_in_batch_order() -> None:
    paths = ["ok_0.txt", "ok_1.txt", "ok_2.txt"]
    recorder = Recorder()
    filesystem = _sync_filesystem(recorder.sync_handler)
    files: List[SyncWriteEntry] = [
        SyncWriteEntry(path=path, data="x") for path in paths
    ]

    infos = filesystem.write_files(files, use_octet_stream=True)

    assert [info.path for info in infos] == paths
    assert recorder.paths == paths


def test_sync_write_files_merges_duplicate_paths_to_last_entry() -> None:
    recorder = Recorder()
    filesystem = _sync_filesystem(recorder.sync_handler)

    dropped_started = 0

    def dropped_stream() -> Iterator[bytes]:
        nonlocal dropped_started
        dropped_started += 1
        yield b"DROPPED-FIRST"

    last_stream = CountingChunks([b"LAST-WINS"])
    files: List[SyncWriteEntry] = [
        SyncWriteEntry(path="dup.txt", data=dropped_stream()),
        SyncWriteEntry(path="other.txt", data="other-content"),
        SyncWriteEntry(path="dup.txt", data=last_stream),
    ]

    infos = filesystem.write_files(files, use_octet_stream=True)

    # One request per distinct path; first-seen order kept.
    assert recorder.paths == ["dup.txt", "other.txt"]
    assert recorder.bodies[0] == b"LAST-WINS"
    assert recorder.bodies[1] == b"other-content"
    # The dropped producer is never iterated (merge precedes body preparation).
    assert dropped_started == 0
    # The surviving single-use stream is consumed once (chunk + exhaustion).
    assert last_stream.next_calls == 2
    assert [info.path for info in infos] == ["dup.txt", "other.txt"]


def test_sync_write_files_deduplicates_multipart_body() -> None:
    recorder = Recorder()
    filesystem = _sync_filesystem(recorder.sync_handler)
    files: List[SyncWriteEntry] = [
        SyncWriteEntry(path="mp_dup.txt", data="first"),
        SyncWriteEntry(path="mp_one.txt", data="one"),
        SyncWriteEntry(path="mp_dup.txt", data="last"),
    ]

    infos = filesystem.write_files(files)

    assert len(recorder.paths) == 1
    body = recorder.bodies[0]
    assert body.count(b'filename="mp_dup.txt"') == 1
    assert body.count(b'filename="mp_one.txt"') == 1
    assert b"last" in body
    # The dropped first duplicate's content is never encoded.
    assert b"first" not in body
    assert len(infos) == 2


def test_sync_single_write_keeps_return_and_error_shape() -> None:
    recorder = Recorder()
    filesystem = _sync_filesystem(recorder.sync_handler)

    info = filesystem.write("only.txt", "hello", use_octet_stream=True)
    assert info.path == "only.txt"

    missing_recorder = Recorder(
        fail_path="missing.txt", status=404, message="not found"
    )
    missing_fs = _sync_filesystem(missing_recorder.sync_handler)
    with pytest.raises(FileNotFoundException, match="not found"):
        missing_fs.write("missing.txt", "x", use_octet_stream=True)


async def test_async_write_files_reports_written_list_and_failures() -> None:
    paths = _twelve_paths()
    failing_path = paths[7]
    recorder = Recorder(fail_path=failing_path)
    filesystem = _async_filesystem(recorder.async_handler)
    files: List[WriteEntry] = [
        WriteEntry(path=path, data=f"content-{path}") for path in paths
    ]

    with pytest.raises(WriteFilesException) as exc_info:
        await filesystem.write_files(files, use_octet_stream=True)

    error = exc_info.value
    assert recorder.paths == paths
    assert [info.path for info in error.written] == [
        path for path in paths if path != failing_path
    ]
    assert len(error.failures) == 1
    assert error.failures[0].path == failing_path
    assert "simulated timeout" in str(error.failures[0].error)


async def test_async_write_files_merges_duplicate_paths_to_last_entry() -> None:
    recorder = Recorder()
    filesystem = _async_filesystem(recorder.async_handler)
    files: List[WriteEntry] = [
        WriteEntry(path="dup.txt", data="first-buffer"),
        WriteEntry(path="other.txt", data="other-content"),
        WriteEntry(path="dup.txt", data="last-buffer"),
    ]

    infos = await filesystem.write_files(files, use_octet_stream=True)

    assert recorder.paths == ["dup.txt", "other.txt"]
    assert recorder.bodies[0] == b"last-buffer"
    assert recorder.bodies[1] == b"other-content"
    assert [info.path for info in infos] == ["dup.txt", "other.txt"]


async def test_async_single_write_unwraps_mapped_error() -> None:
    missing_recorder = Recorder(
        fail_path="missing.txt", status=404, message="not found"
    )
    filesystem = _async_filesystem(missing_recorder.async_handler)
    with pytest.raises(FileNotFoundException, match="not found"):
        await filesystem.write("missing.txt", "x", use_octet_stream=True)

    recorder = Recorder()
    ok_fs = _async_filesystem(recorder.async_handler)
    info = await ok_fs.write("only.txt", "hello", use_octet_stream=True)
    assert info.path == "only.txt"
