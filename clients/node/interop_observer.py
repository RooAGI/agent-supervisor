"""Cross-SDK observer used by the Node service end-to-end check."""

from __future__ import annotations

import asyncio
import sys

from agent_supervisor.service_client import (
    RegisteredAttempt,
    SupervisorServiceClient,
    SupervisorServiceRejected,
)


async def main() -> None:
    (
        socket_path,
        view_token_path,
        control_token_path,
        reporter_token,
        output_token,
        process_id,
        foreign_process_id,
        run_id,
        activity_id,
        attempt_id,
        generation_text,
    ) = sys.argv[1:]
    generation = int(generation_text)

    control = await SupervisorServiceClient.connect(
        socket_path, token_path=control_token_path, role="control"
    )
    view = await SupervisorServiceClient.connect(socket_path, token_path=view_token_path, role="view")
    snapshot = await view.snapshot()
    assert any(run.run_id == run_id for run in snapshot.runs)
    assert any(activity.activity_id == activity_id for activity in snapshot.activities)
    attempt = next(item for item in snapshot.attempts if item.attempt_id == attempt_id)
    assert attempt.generation == generation
    process = next(item for item in snapshot.processes if item.process_id == process_id)
    assert process.attempt_id == attempt_id and process.run_id == run_id
    subscription = await view.subscribe(
        epoch=snapshot.epoch, cursor=snapshot.cursor, attempt_id=attempt_id
    )
    try:
        await view.attach_process(process_id)
    except PermissionError:
        pass
    else:
        raise AssertionError("metadata-only view unexpectedly attached to process output")

    output = await SupervisorServiceClient.connect(socket_path, token=output_token, role="output")
    try:
        await output.attach_process(foreign_process_id)
    except SupervisorServiceRejected as error:
        assert error.code == "forbidden"
    else:
        raise AssertionError("process output capability attached to a different process")

    stream = await output.attach_process(process_id)
    saw_output = False
    try:
        async for event in stream.events():
            if event.type == "stdout" and event.data and b"interop-output" in event.data:
                saw_output = True
                break
    finally:
        await stream.close()
    assert saw_output, "output capability did not replay the process output"

    reporter = await SupervisorServiceClient.connect(socket_path, token=reporter_token, role="reporter")
    attempt_capability = RegisteredAttempt(attempt_id, generation, reporter_token, "unused")
    observed_attempt = await reporter.poll_attempt(attempt_capability)
    assert observed_attempt.cancellation == "delivered"
    replay_message = await asyncio.wait_for(subscription.next_message(), timeout=3)
    assert replay_message.event is not None
    assert replay_message.event.kind == "attemptCancelDelivered"
    assert replay_message.event.cursor > snapshot.cursor
    await reporter.report_attempt(
        attempt_capability,
        "cancelled",
        {"reasonCode": "cross_client_e2e"},
    )
    await subscription.close()
    print("cross-client snapshot, output replay, and scoped cancellation passed")


if __name__ == "__main__":
    asyncio.run(main())
