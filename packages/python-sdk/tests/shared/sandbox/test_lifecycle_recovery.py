import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import httpx
import pytest

import e2b.sandbox_async.sandbox_api as async_sandbox_api
import e2b.sandbox_sync.sandbox_api as sync_sandbox_api
from e2b import AsyncSandbox, Sandbox, SandboxNotFoundException
from e2b.api import ApiClient, AsyncApiClient

SANDBOX_ID = "sbx-lifecycle-recovery"


class ControlPlaneMock:
    def __init__(self) -> None:
        self.requests: List[httpx.Request] = []
        self.phase = "paused"
        self.connect_count = 0
        self.create_count = 0
        self.timeout_count = 0

    def detail(self, state: str) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        return {
            "templateID": "base",
            "sandboxID": SANDBOX_ID,
            "clientID": "test-client",
            "startedAt": (now - timedelta(minutes=1)).isoformat(),
            "endAt": (now + timedelta(hours=1)).isoformat(),
            "envdVersion": "0.2.4",
            "cpuCount": 1,
            "memoryMB": 512,
            "diskSizeMB": 1024,
            "state": state,
            "pausedRetentionSeconds": None,
            "expiresAt": None,
        }

    def connect_response(self) -> Dict[str, Any]:
        return {
            "templateID": "base",
            "sandboxID": SANDBOX_ID,
            "clientID": "test-client",
            "envdVersion": "0.2.4",
        }

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path

        if request.method == "GET" and path == f"/sandboxes/{SANDBOX_ID}":
            if self.phase == "paused":
                return httpx.Response(200, json=self.detail("paused"))
            if self.phase == "running":
                return httpx.Response(200, json=self.detail("running"))
            if self.phase == "recycled":
                return httpx.Response(
                    404, json={"code": 404, "message": "Sandbox not found"}
                )
            return httpx.Response(
                500, json={"code": 500, "message": "control plane unavailable"}
            )

        if request.method == "POST" and path == (f"/v2/sandboxes/{SANDBOX_ID}/connect"):
            self.connect_count += 1
            return httpx.Response(200, json=self.connect_response())

        if request.method == "POST" and path == "/v2/sandboxes":
            self.create_count += 1
            return httpx.Response(201, json=self.connect_response())

        if request.method == "POST" and path == f"/sandboxes/{SANDBOX_ID}/timeout":
            self.timeout_count += 1
            return httpx.Response(204)

        return httpx.Response(
            404, json={"message": f"unmocked {request.method} {path}"}
        )

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport = httpx.MockTransport(self.handler)
        monkeypatch.setattr(
            sync_sandbox_api,
            "get_api_client",
            lambda config, **kwargs: ApiClient(config, transport=transport, **kwargs),
        )
        monkeypatch.setattr(
            async_sandbox_api,
            "get_api_client",
            lambda config, **kwargs: AsyncApiClient(
                config, transport=transport, **kwargs
            ),
        )


@pytest.fixture
def control_plane(monkeypatch: pytest.MonkeyPatch) -> ControlPlaneMock:
    mock = ControlPlaneMock()
    mock.install(monkeypatch)
    return mock


def test_sync_classifies_paused_and_reconnects_same_id(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    status = Sandbox.classify_lifecycle(SANDBOX_ID, api_key=test_api_key)

    assert status.phase == "paused"
    assert status.sandbox_id == SANDBOX_ID
    assert status.info is not None
    assert status.info.state.value == "paused"
    assert status.error is None

    control_plane.requests.clear()

    started = time.perf_counter()
    recovered = Sandbox.reconnect(SANDBOX_ID, api_key=test_api_key)
    elapsed = time.perf_counter() - started

    assert recovered.sandbox_id == SANDBOX_ID
    assert control_plane.connect_count == 1
    assert control_plane.create_count == 0
    assert [request.url.path for request in control_plane.requests] == [
        f"/sandboxes/{SANDBOX_ID}",
        f"/v2/sandboxes/{SANDBOX_ID}/connect",
    ]
    assert elapsed < 6.0


async def test_async_classifies_paused_and_reconnects_same_id(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    status = await AsyncSandbox.classify_lifecycle(SANDBOX_ID, api_key=test_api_key)

    assert status.phase == "paused"
    assert status.info is not None
    assert status.info.state.value == "paused"

    started = time.perf_counter()
    recovered = await AsyncSandbox.reconnect(SANDBOX_ID, api_key=test_api_key)
    elapsed = time.perf_counter() - started

    assert recovered.sandbox_id == SANDBOX_ID
    assert control_plane.connect_count == 1
    assert control_plane.create_count == 0
    assert elapsed < 6.0


def test_sync_recycled_is_not_reconnected_or_rebuilt(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    control_plane.phase = "recycled"

    status = Sandbox.classify_lifecycle(SANDBOX_ID, api_key=test_api_key)
    assert status.phase == "recycled"
    assert isinstance(status.error, SandboxNotFoundException)

    with pytest.raises(SandboxNotFoundException):
        Sandbox.reconnect(SANDBOX_ID, api_key=test_api_key)

    assert control_plane.connect_count == 0
    assert control_plane.create_count == 0


async def test_async_recycled_is_not_reconnected_or_rebuilt(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    control_plane.phase = "recycled"

    status = await AsyncSandbox.classify_lifecycle(SANDBOX_ID, api_key=test_api_key)
    assert status.phase == "recycled"
    assert isinstance(status.error, SandboxNotFoundException)

    with pytest.raises(SandboxNotFoundException):
        await AsyncSandbox.reconnect(SANDBOX_ID, api_key=test_api_key)

    assert control_plane.connect_count == 0
    assert control_plane.create_count == 0


def test_sync_unknown_failure_is_not_guessed_as_pause(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    control_plane.phase = "unknown"

    status = Sandbox.classify_lifecycle(SANDBOX_ID, api_key=test_api_key, retries=0)
    assert status.phase == "unknown"
    assert status.error is not None
    assert getattr(status.error, "status_code", None) == 500

    with pytest.raises(Exception):
        Sandbox.reconnect(SANDBOX_ID, api_key=test_api_key, retries=0)

    assert control_plane.connect_count == 0
    assert control_plane.create_count == 0


async def test_async_unknown_failure_is_not_guessed_as_pause(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    control_plane.phase = "unknown"

    status = await AsyncSandbox.classify_lifecycle(
        SANDBOX_ID, api_key=test_api_key, retries=0
    )
    assert status.phase == "unknown"
    assert status.error is not None
    assert getattr(status.error, "status_code", None) == 500

    with pytest.raises(Exception):
        await AsyncSandbox.reconnect(SANDBOX_ID, api_key=test_api_key, retries=0)

    assert control_plane.connect_count == 0
    assert control_plane.create_count == 0


def test_sync_instance_ttl_and_local_deadline_refresh(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    sandbox = Sandbox.create("base", api_key=test_api_key)

    status = sandbox.classify_lifecycle()
    assert status.phase == "paused"

    reconnected = sandbox.reconnect()
    assert reconnected is sandbox
    assert control_plane.connect_count == 1

    remaining_seconds = sandbox.get_remaining_time()
    assert 3500 < remaining_seconds <= 3600
    assert sandbox.end_at is not None
    assert sandbox.end_at > datetime.now(timezone.utc) + timedelta(seconds=3500)

    before = datetime.now(timezone.utc)
    sandbox.set_timeout(60)
    after = datetime.now(timezone.utc)

    assert sandbox.end_at is not None
    assert before + timedelta(seconds=60) - timedelta(seconds=2) <= sandbox.end_at
    assert sandbox.end_at <= after + timedelta(seconds=60) + timedelta(seconds=2)
    assert control_plane.timeout_count == 1


async def test_async_instance_ttl_and_local_deadline_refresh(
    control_plane: ControlPlaneMock, test_api_key: str
) -> None:
    sandbox = await AsyncSandbox.create("base", api_key=test_api_key)

    status = await sandbox.classify_lifecycle()
    assert status.phase == "paused"

    reconnected = await sandbox.reconnect()
    assert reconnected is sandbox
    assert control_plane.connect_count == 1

    remaining_seconds = await sandbox.get_remaining_time()
    assert 3500 < remaining_seconds <= 3600
    assert sandbox.end_at is not None
    assert sandbox.end_at > datetime.now(timezone.utc) + timedelta(seconds=3500)

    before = datetime.now(timezone.utc)
    await sandbox.set_timeout(60)
    after = datetime.now(timezone.utc)

    assert sandbox.end_at is not None
    assert before + timedelta(seconds=60) - timedelta(seconds=2) <= sandbox.end_at
    assert sandbox.end_at <= after + timedelta(seconds=60) + timedelta(seconds=2)
    assert control_plane.timeout_count == 1
