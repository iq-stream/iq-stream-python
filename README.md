# iq-stream-python

Python packages for the [IQ-Stream server](https://iq-stream.dev), which relays an agent's answer from a backend to browsers over Server-Sent Events. The browser side, and the TypeScript publisher, are in [iq-stream-js](https://github.com/iq-stream/iq-stream-js).

| Package | Import | Python | |
| --- | --- | --- | --- |
| [`iq-stream`](packages/iq-stream/README.md) | `iq_stream` | 3.10 to 3.13 | The core client: tokens, tickets and the publisher, in synchronous code and in asyncio, and the testing kit the adapters use |
| [`iq-stream-langchain`](packages/iq-stream-langchain/README.md) | `iq_stream_langchain` | 3.10 to 3.13 | LangGraph graphs and LangChain `create_agent` agents, as LangGraph stream parts (read by `useStream`, and by the AI SDK's `useChat` through `@ai-sdk/langchain`), or as AG-UI events with the `[ag-ui]` extra |
| [`iq-stream-agno`](packages/iq-stream-agno/README.md) | `iq_stream_agno` | 3.10 to 3.13 | Agno agents, teams and workflows, as Agno's own event JSON or as AG-UI events (`[ag-ui]`), and an AgentOS interface (`[os]`) |
| [`iq-stream-crewai`](packages/iq-stream-crewai/README.md) | `iq_stream_crewai` | 3.10 to 3.13 | CrewAI crews, flows and agents, as AG-UI events or as CrewAI's own events |
| [`iq-stream-llamaindex`](packages/iq-stream-llamaindex/README.md) | `iq_stream_llamaindex` | 3.10 to 3.13 | LlamaIndex workflows, and agents with `[agents]`, as LlamaIndex's own events or as AG-UI events (`[ag-ui]`) |
| [`iq-stream-haystack`](packages/iq-stream-haystack/README.md) | `haystack_integrations.iq_stream` | 3.10 to 3.13 | Haystack agents and pipelines, as AG-UI events, AI SDK UI message chunks or Haystack's own chunks, and helpers for Hayhooks (`[hayhooks]`) |

The browser reads every format above with [`@iq-stream/iq-stream`](https://www.npmjs.com/package/@iq-stream/iq-stream): `StreamAgent` for AG-UI clients such as CopilotKit, `chatTransport` for the AI SDK's `useChat`, and the plain subscriber for the frameworks' own formats.

## How the packages relate

Each adapter is a thin layer over its framework's stream or callbacks and the core's publisher: it turns the framework's events into frames and calls `send()` and `close()`. The core owns everything that touches the wire (tokens, the held request, keepalives, resuming, the close line, and what to do with each answer of the server), so a fix to it reaches every adapter. An adapter depends on `iq-stream>=0.1.0,<0.2` and on its framework, and on nothing else; optional integrations such as AG-UI are extras.

The adapters follow the same rules and share their vocabulary, so moving from one framework to another changes the wrapping, not the behaviour. The stream closes with `end` only once the run completed and the answer was saved (inside the adapter's block or loop, or in its `before_close` hook, both of which run before the close line), and with `fail` otherwise. A cancelled run closes with `fail`, or with `end` when `close_on_cancel="end"` says the application keeps what was published. Where the framework stops a run to wait for a human, the leg ends with `end` and the browser is told why. Error text reaches the browser masked as "An error occurred." unless `expose_errors=True`. Frames over the server's limit are cut, split or left out as each README describes, never sent to be refused. Publishing never breaks the run: a frame that cannot be sent is dropped and reported to the adapter's hook where it has one (`on_dropped` in Agno and Haystack, `on_oversize` in LangChain), else logged without frame data, and a publisher that gives up leaves the run to be read to its end. `on_error` keeps the core's meaning everywhere: with a client opened with `on_error="raise"`, the publisher's error reaches the application, from the loop where the adapter wraps the framework's iterator (LangChain, Agno, LlamaIndex) and when the block is left where it wraps the run in a block (CrewAI, Haystack).

Each package is a project of its own, with its own `pyproject.toml`, `uv.lock` and virtual environment, and there is deliberately no uv workspace: a workspace resolves one set of versions for every member, and the frameworks pin conflicting versions of the same libraries (CrewAI resolves `pydantic 2.12.5` and `openai 2.x`, Haystack `openai 3.x`). One lockfile per package also lets each be tested against exactly the framework versions it was built for. During development an adapter takes the core from this repository:

```toml
[tool.uv.sources]
iq-stream = { path = "../iq-stream", editable = true }
```

Build backends ignore `tool.uv.sources`, so the wheel an adapter publishes depends on `iq-stream` from PyPI.

## Skills for coding agents

Each package has a skill that teaches a coding agent how to connect it to your application: configure the client, hand the browser its ticket, publish the agent's run and read it in the page.

| Skill | For |
| --- | --- |
| [iq-stream-integration](skills/iq-stream-integration/SKILL.md) | `iq-stream`, with any agent framework or your own code |
| [iq-stream-langchain-integration](skills/iq-stream-langchain-integration/SKILL.md) | `iq-stream-langchain` |
| [iq-stream-agno-integration](skills/iq-stream-agno-integration/SKILL.md) | `iq-stream-agno` |
| [iq-stream-crewai-integration](skills/iq-stream-crewai-integration/SKILL.md) | `iq-stream-crewai` |
| [iq-stream-llamaindex-integration](skills/iq-stream-llamaindex-integration/SKILL.md) | `iq-stream-llamaindex` |
| [iq-stream-haystack-integration](skills/iq-stream-haystack-integration/SKILL.md) | `iq-stream-haystack` |

Copy the folder of a skill into your agent's skills directory (`.claude/skills/` for Claude Code). The adapter skills build on the core one, so copy it too.

## Development

How to set up a package, run the test servers, add an adapter and release is in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT
