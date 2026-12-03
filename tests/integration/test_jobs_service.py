import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable

import aiohttp
import pytest
from apolo_api_client import ApiClient, Job, JobStatus
from apolo_kube_client import KubeClientSelector
from neuro_config_client import ConfigClient

from platform_monitoring.api import create_platform_api_client
from platform_monitoring.config import PlatformApiConfig
from platform_monitoring.container_runtime_client import ContainerRuntimeClientRegistry
from platform_monitoring.jobs_service import JobException, JobsService

from .conftest_admin import ProjectUser
from .jobs_client import JobsClient, PlatformApiEndpoints


JobFactory = Callable[[str, str | None, int], Awaitable[Job]]


@pytest.fixture
async def job_factory(
    jobs_client: JobsClient, platform_api_client: ApiClient
) -> AsyncIterator[JobFactory]:
    job_ids: list[str] = []

    async def _factory(image: str, command: str | None, memory: int) -> Job:
        container = {
            "image": image,
            "resources": {"cpu": 0.1, "memory": memory, "shm": False},
        }
        if command is not None:
            container["command"] = command
        job_id, _ = await jobs_client.run_job({"container": container})
        job_ids.append(job_id)
        return await platform_api_client.get_job(job_id)

    yield _factory

    for job_id in job_ids:
        await jobs_client.delete_job(job_id, missing_ok=True)


@pytest.mark.usefixtures("cluster_name")
class TestJobsService:
    @pytest.fixture
    async def user(self, regular_user1: ProjectUser) -> ProjectUser:
        return regular_user1

    @pytest.fixture
    def registry_host(self) -> str:
        return "localhost:5000"

    @pytest.fixture
    def image_tag(self) -> str:
        return str(uuid.uuid4())[:8]

    @pytest.fixture
    def jobs_client(
        self,
        platform_api_config: PlatformApiConfig,
        client: aiohttp.ClientSession,
        user: ProjectUser,
    ) -> JobsClient:
        return JobsClient(PlatformApiEndpoints(platform_api_config.url), client, user)

    @pytest.fixture
    async def platform_api_client(
        self, platform_api_config: PlatformApiConfig, user: ProjectUser
    ) -> AsyncIterator[ApiClient]:
        async with create_platform_api_client(
            platform_api_config.url, user.token
        ) as client:
            yield client

    @pytest.fixture
    async def jobs_service(
        self,
        platform_config_client: ConfigClient,
        platform_api_client: ApiClient,
        kube_client_selector: KubeClientSelector,
        container_runtime_client_registry: ContainerRuntimeClientRegistry,
        cluster_name: str,
    ) -> JobsService:
        return JobsService(
            config_client=platform_config_client,
            jobs_client=platform_api_client,
            kube_client_selector=kube_client_selector,
            container_runtime_client_registry=container_runtime_client_registry,
            cluster_name=cluster_name,
        )

    async def wait_for_job(
        self,
        job: Job,
        platform_api_client: ApiClient,
        status: JobStatus,
        *,
        timeout_s: float = 300.0,
    ) -> None:
        try:
            async with asyncio.timeout(timeout_s):
                while True:
                    job = await platform_api_client.get_job(job.id)
                    if job.status == status:
                        return
                    if job.status.is_finished:
                        pytest.fail(
                            f"Job {job.id} finished with status {job.status.value}"
                        )
                    await asyncio.sleep(1)
        except TimeoutError:
            pytest.fail(f"Job {job.id} did not reach status {status.value}")

    async def test_save_ok(
        self,
        job_factory: JobFactory,
        platform_api_client: ApiClient,
        jobs_service: JobsService,
        user: ProjectUser,
        registry_host: str,
        image_tag: str,
    ) -> None:
        memory = 32 * 1024**2
        job = await job_factory(
            "alpine:latest", "sh -c 'echo -n 123 > /test; sleep 15'", memory
        )
        await self.wait_for_job(job, platform_api_client, JobStatus.RUNNING)

        image = (
            f"{registry_host}/{user.org_name}/{user.project_name}/alpine:{image_tag}"
        )

        async with jobs_service.save(job, user, image) as it:
            async for _ in it:
                pass

        new_job = await job_factory(
            image, 'sh -c \'[ "$(cat /test)" = "123" ]\'', memory
        )
        await self.wait_for_job(
            new_job, platform_api_client, JobStatus.SUCCEEDED, timeout_s=60.0
        )

    async def test_save_no_tag(
        self,
        job_factory: JobFactory,
        platform_api_client: ApiClient,
        jobs_service: JobsService,
        user: ProjectUser,
        registry_host: str,
        image_tag: str,
    ) -> None:
        memory = 32 * 1024**2
        job = await job_factory(
            "alpine:latest",
            f"sh -c 'echo -n {image_tag} > /test; sleep 15'",
            memory,
        )
        await self.wait_for_job(job, platform_api_client, JobStatus.RUNNING)

        image = f"{registry_host}/{user.org_name}/{user.project_name}/alpine"

        async with jobs_service.save(job, user, image) as it:
            data = [json.loads(chunk) async for chunk in it]

        assert data[0]["status"] == "CommitStarted"
        assert data[0]["details"]["image"] == image

        assert data[1] == {"status": "CommitFinished"}

        assert "status" not in data[2]
        assert all(
            check_str in data[2]["error"] for check_str in ["Image", image, "not found"]
        )

    async def test_save_pending_job(
        self,
        job_factory: JobFactory,
        jobs_service: JobsService,
        user: ProjectUser,
        registry_host: str,
        image_tag: str,
    ) -> None:
        memory = 2**60
        job = await job_factory("alpine:latest", None, memory)

        image = (
            f"{registry_host}/{user.org_name}/{user.project_name}/alpine:{image_tag}"
        )

        with pytest.raises(JobException, match="is not running"):  # noqa: PT012
            async with jobs_service.save(job, user, image) as it:
                async for _ in it:
                    pass

    async def test_save_push_failure(
        self,
        job_factory: JobFactory,
        platform_api_client: ApiClient,
        jobs_service: JobsService,
        user: ProjectUser,
        image_tag: str,
    ) -> None:
        memory = 32 * 1024**2
        job = await job_factory("alpine:latest", "sh -c 'sleep 300'", memory)
        await self.wait_for_job(job, platform_api_client, JobStatus.RUNNING)

        registry_host = "unknown:5000"
        image = (
            f"{registry_host}/{user.org_name}/{user.project_name}/alpine:{image_tag}"
        )
        repository = f"{registry_host}/{user.org_name}/{user.project_name}/alpine"

        async with jobs_service.save(job, user, image) as it:
            data = [json.loads(chunk) async for chunk in it]
        assert len(data) == 4, str(data)

        assert data[0]["status"] == "CommitStarted"
        assert data[0]["details"]["image"] == f"{repository}:{image_tag}"
        assert re.match(r"\w{64}", data[0]["details"]["container"])

        assert data[1] == {"status": "CommitFinished"}

        msg = f"The push refers to repository [{repository}]"
        assert data[2]["status"] == msg

        assert "status" not in data[3]
        assert "Cannot connect to host unknown:5000" in data[3]["error"]

    async def test_save_commit_fails_with_exception(
        self,
        job_factory: JobFactory,
        platform_api_client: ApiClient,
        jobs_service: JobsService,
        user: ProjectUser,
        image_tag: str,
    ) -> None:
        memory = 32 * 1024**2
        job = await job_factory("alpine:latest", "sh -c 'sleep 300'", memory)
        await self.wait_for_job(job, platform_api_client, JobStatus.RUNNING)

        registry_host = "localhost:5000"
        image = (
            f"{registry_host}/{user.org_name}/{user.project_name}/"
            f"InvalidImageName:{image_tag}"
        )

        match = r"repository name .*must be lowercase"
        with pytest.raises(JobException, match=match):  # noqa: PT012
            async with jobs_service.save(job, user, image) as it:
                async for _ in it:
                    pass

    async def test_get_available_jobs_count(self, jobs_service: JobsService) -> None:
        result = await jobs_service.get_available_jobs_counts()
        assert result
        assert "cpu-small" in result
