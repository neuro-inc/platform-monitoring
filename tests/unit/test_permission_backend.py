from contextlib import AsyncExitStack
from typing import cast
from unittest.mock import Mock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from jose import jwt
from neuro_admin_client import AdminClient
from neuro_auth_client import AuthClient
from neuro_auth_client.security import setup_security
from yarl import URL

from platform_monitoring.api import (
    ADMIN_CLIENT_KEY,
    JOBS_SERVICE_KEY,
    MonitoringApiHandler,
    handle_exceptions,
)
from platform_monitoring.jobs_service import JobsService


@pytest.mark.parametrize(
    ("method", "path", "uris", "action", "success_status"),
    [
        (
            "GET",
            "/capacity",
            ["job://default/alice", "cluster://default/access"],
            "read",
            200,
        ),
        (
            "DELETE",
            "/job-id/log",
            ["job://default/org/project/job-id", "job://default/org/project/alias"],
            "write",
            204,
        ),
    ],
)
@pytest.mark.parametrize(
    ("admin_enabled", "outcome"),
    [
        (False, "deny"),
        (False, "allow-second"),
        (True, "allow-first"),
        (True, "allow-second"),
        (True, "deny"),
        (True, "invalid-token"),
        (True, "upstream-forbidden"),
    ],
)
async def test_job_permission_backends(
    method: str,
    path: str,
    uris: list[str],
    action: str,
    success_status: int,
    *,
    admin_enabled: bool,
    outcome: str,
) -> None:
    user_token = jwt.encode(
        {"identity": "alice"}, "test-signing-key", algorithm="HS256"
    )
    permissions = [{"uri": uri, "action": action} for uri in uris]
    verified: list[str] = []
    checked: list[str] = []

    async def verify_user(request: web.Request) -> web.Response:
        verified.append(request.headers["Authorization"])
        if request.headers["Authorization"] != f"Bearer {user_token}":
            raise web.HTTPUnauthorized()
        return web.json_response({"name": "alice"})

    async def evaluate_permissions(request: web.Request) -> web.Response:
        checked.append(request.path)
        assert request.headers["Authorization"] == "Bearer service-token"
        assert await request.json() == permissions
        if outcome == "upstream-forbidden":
            return web.json_response({"missing": permissions}, status=403)
        missing = {
            "allow-first": permissions[1:],
            "allow-second": permissions[:1],
        }.get(outcome, permissions)
        return web.json_response(
            {"missing": missing},
            status=403 if missing else 200,
            headers={"X-Apolo-Permissions-Evaluated": "true"},
        )

    upstream = web.Application()
    upstream.router.add_get("/api/v1/users/alice", verify_user)
    auth_path = "/api/v1/users/alice/permissions/check"
    admin_path = "/apis/admin/v1/users/alice/permissions/check"
    upstream.router.add_post(auth_path, evaluate_permissions)
    upstream.router.add_post(admin_path, evaluate_permissions)
    app = web.Application(middlewares=[handle_exceptions])
    config = Mock(cluster_name="default")
    jobs = Mock(spec=JobsService)
    jobs.get.return_value.uri = URL("job://default/org/project/job-id")
    jobs.get.return_value.name = "alias"
    jobs.get_available_jobs_counts.return_value = {}
    app[JOBS_SERVICE_KEY] = cast("JobsService", jobs)
    MonitoringApiHandler(app, config).register(app)

    async with AsyncExitStack() as stack:
        upstream_server = await stack.enter_async_context(TestServer(upstream))
        auth = await stack.enter_async_context(
            AuthClient(upstream_server.make_url("/"), "service-token")
        )
        await setup_security(app, auth)
        if admin_enabled:
            app[ADMIN_CLIENT_KEY] = await stack.enter_async_context(
                AdminClient(
                    base_url=upstream_server.make_url("/apis/admin/v1"),
                    service_token="service-token",
                )
            )
        client = await stack.enter_async_context(TestClient(TestServer(app)))
        token = user_token
        if outcome == "invalid-token":
            token = jwt.encode({"identity": "alice"}, "wrong-key", algorithm="HS256")
        async with client.request(
            method, path, headers={"Authorization": f"Bearer {token}"}
        ) as response:
            assert verified == [f"Bearer {token}"]
            if outcome == "invalid-token":
                assert response.status == 401
                assert not checked
            else:
                assert checked == [admin_path if admin_enabled else auth_path]
                if outcome == "deny":
                    assert response.status == 403
                    assert await response.json() == {"missing": permissions}
                elif outcome == "upstream-forbidden":
                    assert response.status == 502
                else:
                    assert response.status == success_status
