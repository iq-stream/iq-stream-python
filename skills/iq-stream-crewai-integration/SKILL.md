---
name: iq-stream-crewai-integration
description: Wires iq-stream-crewai into a Python application built with CrewAI (crews, flows, or agents kicked off directly), so that a run is published to an IQ-Stream server and the browser reads it over Server-Sent Events, keeps it when the connection drops and resumes it after a reload. Covers the publish() block around kickoff, AG-UI events or CrewAI's own events, token streaming, starting a run from a route in a worker, saving the answer before the close, flows paused for human feedback, cancellation, context propagation to threads, and the page. Use when the user asks to add IQ-Stream, or resumable or background streaming of a crew's or flow's output, to a CrewAI application.
---

# Integrating IQ-Stream with CrewAI

`iq-stream-crewai` (import `iq_stream_crewai`) publishes everything CrewAI emits inside a `with publish(...)` block (the model's tokens, tool calls and their results, tasks, flow steps) to one stream as it happens, as AG-UI events by default or as CrewAI's own events. It taps CrewAI's scoped stream sink, so several crews in one process never see each other's events, and nothing in the crew changes: no stream id goes into `inputs`. The block closes the stream with `end` when it exits normally and with `fail` when it raises.

This skill covers what the adapter adds. Configuring `IQClient`, minting tickets, keeping a run alive and the readers in the page belong to the core package: when the `iq-stream-integration` skill is available, read it too. This skill does not prescribe where the code goes: follow the application's conventions for routing, configuration, authentication, background work and file layout, and treat the snippets as the shape of each call.

The README of the installed version is the reference for anything not covered here:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream-crewai')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream-crewai

## The flow

1. The page posts the user's message to a route of the backend.
2. The route mints a ticket, hands the stream id to the code that runs the crew (a thread, a task, a queue job), and answers with the ticket at once.
3. That code enters `publish(iq, stream_id)`, kicks the crew or flow off, saves the result, and leaves the block, which sends the final event and the close line.
4. The page reads the stream; after the close it loads the saved answer from the backend.

## Before writing code

Read the application first; ask the user only what the code does not answer.

- **What is kicked off, and where?** Find the `crew.kickoff()`, `flow.kickoff()` or `agent.kickoff()` call (or their async forms). The block must enclose it. CrewAI serves no HTTP of its own, so the application has, or needs, a route that starts it in the background.
- **Where does it run?** A thread pool of the web process, an asyncio task, or a job queue worker. The block runs there, not in the route.
- **What does the page render with?** An AG-UI front end (CopilotKit, `StreamAgent`) takes the default protocol. A page that keeps its own state can take CrewAI's own events. There is no AI SDK (`useChat`) format.
- **Does the model stream tokens?** Without streaming each answer arrives as one block when the model call returns; `enable_token_streaming()` turns it on.
- **Where is the result saved?** The page loads it after the close, so it is saved inside the block.
- **Does a flow pause for human feedback** (`@human_feedback` with an asynchronous provider)? The stream ends there and the resumed flow is a new run.

## 1. Install

Add `iq-stream-crewai` with the application's package manager (it brings `iq-stream` and `ag-ui-protocol`). It needs `crewai` 1.15.2 or later, below 2, and Python 3.10 to 3.13. Configure one `IQClient` per process as the core skill describes (`IQ_STREAM_URL`, `IQ_STREAM_PUBLIC_URL`, `IQ_STREAM_APP_KEY`, `IQ_STREAM_APP_SECRET`).

## 2. Publish the run

The route answers with the ticket; the worker publishes:

```python
from iq_stream_crewai import publish

def answer(stream_id: str, thread_id: str, run_id: str, question: str) -> None:   # in a worker
    with publish(iq, stream_id, thread_id=thread_id, run_id=run_id):   # the request to the server opens now
        result = build_crew().kickoff(inputs={"question": question})
        save_answer(stream_id, result.raw)                               # before the close line
    # RUN_FINISHED then "end"; RUN_ERROR then "fail" if the block raised

# the route
ticket = iq.ticket()
submit_to_worker(answer, ticket.stream_id, ...)    # the application's executor or queue
return ticket.to_dict()
```

In asyncio the same object is used with `async with publish(...)` around `await crew.akickoff(...)`; it still uses the core's synchronous publisher, because CrewAI emits from worker threads.

The block may hold anything that makes CrewAI emit events: several kickoffs, a flow, an agent's kickoff, a `Crew(stream=True)` whose chunks the code iterates. With `StreamAgent` in the page, the route's body is AG-UI's `RunAgentInput`: pass its `thread_id` and `run_id` to `publish()` so the events carry the client's own ids, and take the question from its last user message. Without them, `thread_id` is the stream id and `run_id` a new uuid.

What to respect:

- **Save inside the block, after `kickoff()`.** CrewAI has finished its own writes when `kickoff()` returns; a tab that arrives after the close receives `gone` and loads the answer from the application.
- **Enter the block within 30 seconds** of the browser subscribing, or call `iq.reserve(stream_id)` in the route when the queue can be slower.
- **Turn token streaming on** where the page should render the answer as it is written: `enable_token_streaming(crew)` (or agents, or models), or `LLM(stream=True)`.
- **Work must run in the block's context to be published.** Work CrewAI starts is included, nested crews and delegated agents among it. Work the application hands to its own threads or pools from inside the block is not, unless it runs in a copy of the context: `pool.submit(contextvars.copy_context().run, crew.kickoff)`, or `asyncio.to_thread()`, which copies it.
- **Close lines.** A normal exit sends `RUN_FINISHED` then `end`. An exception sends `RUN_ERROR` (masked as `An error occurred.` unless `expose_errors=True`) then `fail`, and goes on unchanged. A cancelled `async with` block sends `RUN_FINISHED` with the `cancelled` outcome then `fail` (`close_on_cancel="end"` to keep it). A flow paused for human feedback returns `HumanFeedbackPending`, and the stream ends with `end` after a `RUN_FINISHED` with AG-UI's `interrupt` outcome whose interrupt `id` is the flow id (what `Flow.from_pending()` takes); the resumed flow is a new run on a new stream and a new ticket.
- **Large values are cut.** Tool results, task outputs and other text over `max_field_bytes` (16 KiB) are cut with a marker; long deltas are split to fit a frame.
- **Publishing never breaks the run.** When the publisher gives up, the crew goes on; the reason is in `run.publisher.error`, the adapter's own failures in `run.errors` (`with publish(...) as run:`). With `IQClient(on_error="raise")` the block raises the publisher's error when it exits normally, after the save.
- `run.send(data, event=None)` publishes a frame of the application's own, in order with the run's.

### CrewAI's own events

`publish(iq, stream_id, protocol="crewai")` publishes each event as a frame named after its CrewAI event type (`llm_stream_chunk`, `tool_usage_finished`, `task_completed`...), with JSON data. The page listens for the names it wants and keeps its own state; there is no front-end client for this format. `include=` and `exclude=` choose the event types the encoder sees (`EVENT_TYPES` lists them).

## 3. Resume and stop

Shape these like the application's routes, behind the same authorization, and record `conversation → stream id` while a run is in flight:

- **Resume:** `iq.ticket(stream_id)` for the run in flight, or an empty answer such as `204`.
- **Stop:** only an asyncio run can be cancelled: cancel the task that holds the `async with publish(...)` block. CrewAI's worker threads still run to completion, and what they emit after the block is not published. A sync kickoff cannot be stopped by the adapter.
- **After the close:** a route that returns the saved answer by stream id or conversation.

## 4. Keep the run alive

The worker that holds the block must live until it exits: a module-level executor or a job queue worker, as the core skill describes. A job's failure handler that never entered the block closes the stream with `iq.close_stream(stream_id)`. Tools run in silence; the core's keepalives hold the connection, so never publish heartbeats.

## 5. The page

- **AG-UI**: `new StreamAgent({ start: (input) => postToStartRoute(input) })` from `@iq-stream/iq-stream/ag-ui`, which posts the `RunAgentInput` and returns the ticket; CopilotKit takes it like an `HttpAgent`. A failed or cancelled run ends the agent's run once, on `RUN_ERROR` or the cancelled `RUN_FINISHED`. A paused flow reaches `onRunFinishedEvent` with `outcome: "interrupt"` and its `interrupts`.
- **`"crewai"`**: `subscribe(ticket.url, handlers, { events: ['llm_stream_chunk', 'tool_usage_finished', ...] })` from `@iq-stream/iq-stream/client`: named frames reach the page only when listed.

On `gone`, the page loads the saved answer from the backend.

## 6. Test

`publish()` takes a `RecordingPublisher` from `iq_stream.testing` instead of the client, and closes it when the block exits. Run the crew on a fake model (a `BaseLLM` subclass) so the test needs no network:

```python
publisher = RecordingPublisher()
with publish(publisher) as run:
    crew.kickoff(inputs={"question": "..."})
assert publisher.outcome == "end" and run.errors == []
```

By hand: reload mid-answer, stop an async run, and open a finished conversation.

## Checklist

- The route answers with a new ticket at once; the crew runs in a worker that enters `publish()` around `kickoff()`.
- The result is saved inside the block.
- Token streaming is on where the page renders text as it comes.
- Work handed to the application's own threads from inside the block runs in a copied context.
- The protocol matches the page: AG-UI with `StreamAgent`, or named CrewAI events with `subscribe()`.
- A paused flow resumes as a new run with a new ticket.
- Resume and stop routes exist when the page needs them, behind the application's authorization.
