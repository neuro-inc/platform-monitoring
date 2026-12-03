import asyncio
import logging
import subprocess
import time
from dataclasses import dataclass
from typing import Any

import aiohttp
import pytest
from aiohttp.web import HTTPAccepted, HTTPNoContent, HTTPNotFound, HTTPOk
from yarl import URL

from .conftest_admin import ProjectUser


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PlatformApiEndpoints:
    url: URL

    @property
    def api_v1_endpoint(self) -> URL:
        return self.url / "api/v1"

    @property
    def platform_config_url(self) -> URL:
        return self.api_v1_endpoint / "config"

    @property
    def jobs_base_url(self) -> URL:
        return self.api_v1_endpoint / "jobs"

    def generate_job_url(self, job_id: str) -> URL:
        return self.jobs_base_url / job_id


def _kubectl(*args: str) -> str:
    result = subprocess.run(
        ("kubectl", *args), capture_output=True, text=True, timeout=60, check=False
    )
    return result.stdout + result.stderr


def _dump_job_state(namespace: str | None) -> None:
    commands: list[tuple[str, ...]] = [
        ("-n", "default", "get", "pods", "-o", "wide"),
        ("-n", "default", "logs", "-l", "service=platformapi", "--tail=500"),
        ("-n", "default", "logs", "-l", "service=platformapi-poller", "--tail=-1"),
    ]
    if namespace:
        commands = [
            ("-n", namespace, "get", "pods", "-o", "wide"),
            ("-n", namespace, "get", "events", "--sort-by=.lastTimestamp"),
            ("-n", namespace, "describe", "pods"),
            *commands,
        ]
    for args in commands:
        logger.error("$ kubectl %s\n%s", " ".join(args), _kubectl(*args))


class JobsClient:
    def __init__(
        self,
        platform_api: PlatformApiEndpoints,
        client: aiohttp.ClientSession,
        user: ProjectUser,
    ) -> None:
        self._platform_api = platform_api
        self._client = client
        self._user = user

    @property
    def user(self) -> ProjectUser:
        return self._user

    @property
    def headers(self) -> dict[str, str]:
        return self._user.headers

    async def get_job_by_id(self, job_id: str) -> dict[str, Any]:
        url = self._platform_api.generate_job_url(job_id)
        async with self._client.get(url, headers=self.headers) as response:
            response_text = await response.text()
            assert response.status == HTTPOk.status_code, response_text
            return await response.json()

    async def get_job_materialized_by_id(
        self,
        job_id: str,
    ) -> bool:
        url = self._platform_api.generate_job_url(job_id).with_query(
            _tests_check_materialized="True"
        )
        async with self._client.get(url, headers=self.headers) as response:
            response_text = await response.text()
            assert response.status == HTTPOk.status_code, response_text
            return (await response.json())["materialized"]

    async def run_job(self, job_submit: dict[str, Any]) -> tuple[str, str]:
        headers = self.headers
        url = self._platform_api.jobs_base_url
        job_submit["cluster_name"] = self._user.cluster_name
        job_submit["org_name"] = self._user.org_name
        job_submit["project_name"] = self._user.project_name
        async with self._client.post(url, headers=headers, json=job_submit) as response:
            assert response.status == HTTPAccepted.status_code, await response.text()
            result = await response.json()
            assert result["status"] in ["pending"]
            job_id = result["id"]
            if "name" in job_submit:
                assert result["name"] == job_submit["name"]
            namespace = result["namespace"]
        return job_id, namespace

    async def long_polling_by_job_id(
        self, job_id: str, status: str, interval_s: float = 0.5, max_time: float = 180
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        while True:
            response = await self.get_job_by_id(job_id)
            if response["status"] == status:
                return response
            await asyncio.sleep(max(interval_s, time.monotonic() - t0))
            current_time = time.monotonic() - t0
            if current_time > max_time:
                _dump_job_state(response.get("namespace"))
                pytest.fail(f"too long: {current_time:.3f} sec; resp: {response}")
            interval_s *= 1.5

    async def wait_job_dematerialized(
        self, job_id: str, interval_s: float = 0.5, max_time: float = 300
    ) -> None:
        t0 = time.monotonic()
        while True:
            is_materialized = await self.get_job_materialized_by_id(job_id)
            if not is_materialized:
                return
            await asyncio.sleep(max(interval_s, time.monotonic() - t0))
            current_time = time.monotonic() - t0
            if current_time > max_time:
                pytest.fail(f"too long: {current_time:.3f} sec;")
            interval_s *= 1.5

    async def delete_job(self, job_id: str, *, missing_ok: bool = False) -> None:
        url = self._platform_api.generate_job_url(job_id)
        async with self._client.delete(url, headers=self.headers) as response:
            if missing_ok and response.status == HTTPNotFound.status_code:
                return
            assert response.status == HTTPNoContent.status_code
