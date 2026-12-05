# Contributing

This repository holds six Python packages: the core, `packages/iq-stream`, and five adapters over its publisher (`iq-stream-langchain`, `iq-stream-agno`, `iq-stream-crewai`, `iq-stream-llamaindex`, `iq-stream-haystack`). Each is a project of its own, with its own `pyproject.toml`, `uv.lock` and virtual environment, and each is tested and released by itself. There is deliberately no uv workspace: the frameworks pin conflicting versions of the same libraries, and one lockfile per package tests each against exactly the framework versions it was built for (see [How the packages relate](README.md#how-the-packages-relate)).

The browser side, and the TypeScript publisher, are in [iq-stream-js](https://github.com/neuron-core/iq-stream-js).

## Development

You need [uv](https://docs.astral.sh/uv/), Python 3.10 to 3.13, and Docker for the integration tests. From a package's directory:

```sh
uv sync                                    # .venv with the dev group, from uv.lock
uv run ruff check . && uv run ruff format --check .
uv run pyright src                         # strict
uv run pytest tests/unit                   # no network, no Docker
uv run pytest tests/integration            # against the two servers below
uv build                                   # sdist and wheel into dist/
uv run --python 3.10 pytest tests/unit     # on another Python (uv rebuilds .venv for it)
```

An adapter takes the core from this repository (`iq-stream = { path = "../iq-stream", editable = true }` in its `[tool.uv.sources]`), so a change to the core reaches the adapters' tests without a release. Build backends ignore `tool.uv.sources`: the wheel an adapter publishes depends on `iq-stream` from PyPI.

### The test servers

The integration tests run against two real IQ-Stream servers: one with default settings on port 8080 and one with short timeouts and small limits on port 8081 (the settings of `iq_stream.testing.SHORT_SETTINGS`). Start and stop them from the repository's root:

```sh
python3 scripts/servers.py start           # in Docker, from IQ_STREAM_TEST_IMAGE (default ghcr.io/neuron-core/iq-stream:1)
python3 scripts/servers.py stop
```

The tests find servers by themselves: the ones `IQ_STREAM_TEST_URL` and `IQ_STREAM_TEST_SHORT_URL` name, else those answering on the two ports, else containers they start and remove. `IQ_STREAM_TEST_APP_KEY` and `IQ_STREAM_TEST_APP_SECRET` override the credentials (`demo-app`, `test-app-secret-0123456789abcdef0123`). The tests that kill or restart a server start a container of their own on a free port. An adapter's suite gets the same servers through the core's pytest plugin (`pytest_plugins = ["iq_stream.testing.pytest_plugin"]` in its `tests/conftest.py`); see the core's README.

### Front-end contract tests

The adapters' front-end contract tests feed what a real subscriber received to the real browser library, through the scripts in `tests/frontend/*.mjs`. Locally they skip unless `IQ_STREAM_JS_DIR` points at a checkout of [iq-stream-js](https://github.com/neuron-core/iq-stream-js) with its browser package built, and `node` is on the `PATH`:

```sh
git clone https://github.com/neuron-core/iq-stream-js /path/to/iq-stream-js
(cd /path/to/iq-stream-js && npm ci && npm run build -w packages/iq-stream)
IQ_STREAM_JS_DIR=/path/to/iq-stream-js uv run pytest tests/integration    # from an adapter's directory
```

### Conventions

- Lint and format with ruff (120 columns, Python 3.10 syntax); type-check `src` with pyright in strict mode. Each package carries these settings in its `pyproject.toml`.
- Warnings fail the tests (`filterwarnings = ["error"]`). When a framework warns about its own code, add an `ignore` for that one warning to the package's `[tool.pytest.ini_options]`, with a comment saying where it comes from, as the existing ones do.
- Every Python block of a package's README runs in its integration tests (`tests/integration/test_*readme*.py`), against a real server, after a prelude that defines what the README leaves to the application. An example you change or add must still run.
- Test files in `tests/unit/` and `tests/integration/` need names of their own: the two directories share one import path.
- `scripts/` uses the standard library only, since CI runs it before any package is installed, and is linted with the root `ruff.toml`. `SHORT_SETTINGS` in `scripts/servers.py` must stay equal to the core's; the core's `tests/unit/test_scripts.py` checks it.

## Layout

```
packages/
  iq-stream/                       the core
    src/iq_stream/
      _client.py                   IQClient: settings, stream ids, tokens and tickets, and the publishers it opens
      _core.py                     what a publisher takes from its client; where tests put a fake transport
      _writer.py                   the writer's state machine, shared by the two publishers
      _publisher.py                the synchronous publisher: the writer runs in a daemon thread
      _apublisher.py               the asyncio publisher: the writer is a task on the running loop
      _transport.py                what the writer needs from HTTP, over httpx
      _protocol.py, _answer.py     the wire protocol, and what each answer of the server means for a publisher
      _token.py, _frame.py         stream tokens; frames as NDJSON lines
      _interfaces.py               the publishers' surface as protocols, for code that takes a publisher
      _errors.py                   IQError, FrameTooLarge
      testing/                     the conformance kit: recording publishers, the test servers, subscribe(), the pytest plugin
    tests/unit/  tests/integration/
  iq-stream-<framework>/           an adapter
    src/<import path>/             iq_stream_<framework>, or haystack_integrations/iq_stream for Haystack
    tests/unit/                    no network, no Docker
    tests/integration/             against the servers, the README's blocks included
    tests/frontend/                the front-end contract scripts, run with node
    examples/                      (LlamaIndex, Haystack) the applications the integration tests serve
scripts/
  servers.py                       starts and stops the two test servers
  ci_matrix.py                     CI's matrices, from packages/*/pyproject.toml
```

## CI

CI (`.github/workflows/ci.yml`) runs, for every `packages/*/pyproject.toml`, lint, types, unit tests and the build on each Python its classifiers name, and the integration tests on the lowest and the highest; `scripts/ci_matrix.py` reads the list. It also runs each package's unit tests on its lowest Python against the lowest versions of its dependencies, which the package declares in `[tool.iq-stream] floor` (`uv sync --locked`, then `uv pip install` of those pins, then `uv run --no-sync pytest tests/unit`), so that the ranges published on PyPI are ranges that ran.

The adapters' integration jobs check out iq-stream-js and build its browser package for the front-end contract tests. CI pulls the server image with the workflow's own token, so the package on GitHub must give this repository read access (its settings, "Manage Actions access"), or be public.

## Adding an adapter

1. `packages/<name>/` with `pyproject.toml` (hatchling, the classifiers of the Pythons it supports, `iq-stream>=0.1.0,<0.2`, the `tool.uv.sources` entry above), `README.md`, a copy of `LICENSE`, `src/<import path>/py.typed`, `tests/conftest.py` with the core's pytest plugin, `tests/unit/` and `tests/integration/`, then `uv lock`.
2. In its `pyproject.toml`, the lowest version of each dependency whose range it states, which CI runs its unit tests against:

   ```toml
   [tool.iq-stream]
   floor = ["agno==2.9.0", "ag-ui-protocol==0.1.15"]
   ```

   Pin the versions you develop against in `uv.lock` only (`uv lock --upgrade-package`), not in `[tool.uv] constraint-dependencies`: `uv pip install` applies those from the package's directory, and an exact pin there makes the floor unsatisfiable.
3. Its entry in `.github/dependabot.yml`, and its row in the README's table.
4. Before its first release, its pending publisher on PyPI (below).

CI and releases pick it up from its directory.

## Releasing

Each package is released by itself, from GitHub Actions (`.github/workflows/release.yml`), when a tag `<package>@<version>` is pushed:

```sh
# set version = "0.1.1" in packages/iq-stream/pyproject.toml, then relock every package:
for package in packages/*/; do (cd "$package" && uv lock); done
git commit -am "iq-stream 0.1.1"
git tag iq-stream@0.1.1
git push origin main iq-stream@0.1.1
```

Relock every package, not only the one released: an adapter's `uv.lock` records the version of the core it takes from `../iq-stream`, and CI, which the release runs first, syncs each package with `--locked`.

The workflow checks the tag against the package's `pyproject.toml`, runs the whole of CI, builds with `uv build`, and publishes to PyPI by trusted publishing, with attestations: no PyPI token is stored anywhere. Then it makes a GitHub Release of the tag, with the files PyPI got and, as notes, the commits that touched the package since its previous tag; if only that job fails, re-run it, since PyPI already has the package. A pre-release version in PEP 440's terms (`0.2.0b1`, `0.2.0rc1`) is published as such: pip installs it only when asked for it, and its GitHub Release is marked a pre-release. When an adapter needs a newer core, release the core first and raise the adapter's range; a core `0.2.0` needs a release of every adapter, whose ranges stop at `<0.2`.

PyPI never takes the same version twice, even after the release is deleted. A broken release is yanked on PyPI (which keeps it for those who pinned it) and followed by the next patch version.

### A package's first release

Trusted publishing needs, once per package, a publisher on PyPI. Before the project exists there, add a pending publisher (pypi.org, your account, Publishing, GitHub):

| Field | Value |
| --- | --- |
| PyPI Project Name | the package's name: `iq-stream`, `iq-stream-agno`, ... |
| Owner | `neuron-core` |
| Repository name | `iq-stream-python` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

The first publish creates the project, owned by the account that added the publisher. A pending publisher does not reserve the name, so publish soon after adding it.

Every package's pending publisher names the same repository, workflow and environment, so PyPI cannot tell them apart. A release uses whichever matching pending publisher PyPI finds first and creates that project, and if that is not the package being released the upload fails with "Non-user identities cannot create new projects". To keep releases predictable, keep a single pending publisher at a time: the one for the package about to be released. PyPI attaches every project it creates this way to one shared trusted publisher, so once all the projects exist, releases of any package need no pending publisher at all.

The repository needs the environment `pypi` (its settings, Environments). Add required reviewers to it to approve each release before it uploads, and limit it to the release tags: under "Deployment branches and tags", "Selected branches and tags", add the rule `*@*` with ref type **Tag**. The form's default is Branch, and a branch rule rejects every release with "Tag ... is not allowed to deploy to pypi due to environment protection rules".

Then:

- Release the core before any adapter that needs its version: an adapter installed from PyPI resolves `iq-stream` there.
- Push at most three tags at once. GitHub creates no push event for tags when more than three are pushed together, and the release would not start.
- If the publish job fails with `invalid-publisher`, the publisher on PyPI does not match the workflow. Correct it on PyPI and re-run the failed jobs; the tag stays as it is.
