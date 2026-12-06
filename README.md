# Giky API media release review for Prefect

Use Prefect to check an existing [Giky API](https://gikyapi.com/) image or video task before a human review. The flow returns a small status record that other tasks can use to delay a release, route a completed job to a reviewer, or mark a failure for investigation.

## Install and configure

Install the wheel from the [publisher's v0.1.0 prerelease](https://github.com/shisan12323/giky-api-prefect-media-review/releases/tag/v0.1.0) into your Prefect environment. The collection was tested with Prefect 3.9.6.

Register the credentials block with `prefect block register -m prefect_giky_media_review` on your selected Prefect server. Save a **Giky API Media Review Credentials** block containing your own bearer key. Use the [Giky API documentation](https://gikyapi.com/docs/) to confirm the key and existing task ID. Pass the saved block name to the flow. Keep the key in the block and outside the flow parameters.

```python
import asyncio
from prefect_giky_media_review import review_media_task

review = asyncio.run(review_media_task("giky-media-access", "5f08bede-d94c-4b79-8933-43d86a322ce9"))
print(review)
```

The ID is synthetic. With a real, accessible and completed task you would see:

```json
{"taskId":"5f08bede-d94c-4b79-8933-43d86a322ce9","state":"succeeded","decision":"ready_for_review"}
```

The collection reads status and keeps prompts, asset URLs, and raw provider error bodies out of the result. A missing task, rejected key, or rate limit ends the status check with a clear error. Generation, if used elsewhere in the workflow, may consume credits.

The [verification run](https://github.com/shisan12323/giky-api-claude-code/actions/runs/47605211720) installed the actual wheel, loaded the Prefect collection entry point, saved a synthetic credential block to the local test server, and executed the real Prefect flow with an intercepted HTTP boundary. It did not require a Prefect Cloud workspace or a live Giky key.
