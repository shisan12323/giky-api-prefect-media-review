"""Prefect credentials and a read-only media review flow for Giky API."""
from typing import ClassVar
from uuid import UUID

import httpx
from prefect import flow, task
from prefect.blocks.abstract import CredentialsBlock
from pydantic import SecretStr

DECISIONS = {
    "queued": "wait",
    "submitting": "wait",
    "running": "wait",
    "succeeded": "ready_for_review",
    "failed": "blocked",
    "needs_review": "manual_check",
}
ERRORS = {
    401: "Giky API key was rejected",
    403: "Giky API key cannot access this task",
    404: "Giky API task was not found",
    429: "Giky API rate limit reached",
}


class GikyApiCredentials(CredentialsBlock):
    """A saved Prefect block for a Giky API bearer credential."""

    _block_type_name: ClassVar[str] = "Giky API Media Review Credentials"
    _documentation_url: ClassVar[str] = "https://gikyapi.com/docs/"
    api_key: SecretStr

    def get_client(self) -> httpx.AsyncClient:
        """Return a client pointing to the fixed Giky API origin."""
        return httpx.AsyncClient(
            base_url="https://gikyapi.com",
            headers={"Authorization": f"Bearer {self.api_key.get_secret_value()}", "Accept": "application/json"},
            timeout=8.0,
            follow_redirects=False,
            trust_env=False,
        )


@task(name="Read Giky media task status", persist_result=False, retries=0)
async def read_task_status(credentials_block: str, task_id: str) -> str:
    """Read and validate one existing task. Keep credentials and raw responses inside the task."""
    try:
        expected = UUID(task_id)
    except ValueError:
        raise ValueError("Enter a valid Giky task UUID") from None

    credentials = await GikyApiCredentials.aload(credentials_block)
    async with credentials.get_client() as client:
        try:
            response = await client.get(f"/v1/tasks/{expected}")
        except httpx.RequestError:
            raise RuntimeError("Giky API status lookup could not connect") from None
    if response.status_code != 200:
        raise RuntimeError(ERRORS.get(response.status_code, "Giky API status lookup failed"))

    try:
        data = response.json()
        if not isinstance(data, dict):
            raise ValueError
        actual = UUID(data["id"])
        state = data["status"]
        if not isinstance(state, str) or state not in DECISIONS:
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError):
        raise RuntimeError("Giky API returned an invalid task status") from None
    if actual != expected:
        raise RuntimeError("Giky API returned a different task ID")
    return state


@flow(name="Giky media release review", persist_result=False)
async def review_media_task(credentials_block: str, task_id: str) -> dict[str, str]:
    """Return a safe decision for an existing task without approving or starting generation."""
    state = await read_task_status(credentials_block, task_id)
    return {"taskId": str(UUID(task_id)), "state": state, "decision": DECISIONS[state]}
