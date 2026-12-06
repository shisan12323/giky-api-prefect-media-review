import asyncio
from importlib.metadata import entry_points
import json

import httpx
from prefect.testing.utilities import prefect_test_harness
import pytest

from prefect_giky_media_review import GikyApiCredentials, review_media_task

TASK_ID = "5f08bede-d94c-4b79-8933-43d86a322ce9"
FIXTURE_KEY = "synthetic-prefect-fixture"


def test_discoverable_as_collection():
    plugin = next(item for item in entry_points(group="prefect.collections") if item.name == "prefect_giky_media_review")
    assert plugin.load().GikyApiCredentials is GikyApiCredentials


def test_native_flow_against_synthetic_http(monkeypatch):
    calls = []
    replies = iter([
        (200, {"id": TASK_ID, "status": "succeeded", "prompt": "synthetic confidential", "output_url": "https://example.invalid/sample"}),
        (200, {"id": TASK_ID, "status": "needs_review"}),
        (429, {"reason": "synthetic private provider details"}),
        (200, {"id": "00000000-0000-0000-0000-000000000000", "status": "succeeded"}),
    ])

    def fake_send(request):
        calls.append(request)
        code, response = next(replies)
        return httpx.Response(code, json=response)

    def fake_client(self):
        return httpx.AsyncClient(
            base_url="https://gikyapi.com",
            headers={"Authorization": f"Bearer {self.api_key.get_secret_value()}"},
            follow_redirects=False,
            transport=httpx.MockTransport(fake_send),
        )

    monkeypatch.setattr(GikyApiCredentials, "get_client", fake_client)

    async def run():
        block_name = "giky-media-review-test"
        await GikyApiCredentials(api_key=FIXTURE_KEY).asave(block_name)
        complete = await review_media_task(block_name, TASK_ID)
        assert complete == {"taskId": TASK_ID, "state": "succeeded", "decision": "ready_for_review"}
        assert "confidential" not in json.dumps(complete)
        needs_review = await review_media_task(block_name, TASK_ID)
        assert needs_review["decision"] == "manual_check"
        with pytest.raises(RuntimeError, match="^Giky API rate limit reached$"):
            await review_media_task(block_name, TASK_ID)
        with pytest.raises(RuntimeError, match="different task ID"):
            await review_media_task(block_name, TASK_ID)
        with pytest.raises(ValueError, match="valid Giky task UUID"):
            await review_media_task(block_name, "invalid")
        assert len(calls) == 4
        assert all(request.method == "GET" and str(request.url) == f"https://gikyapi.com/v1/tasks/{TASK_ID}"
                   and request.headers["Authorization"] == f"Bearer {FIXTURE_KEY}" for request in calls)

    with prefect_test_harness():
        asyncio.run(run())
