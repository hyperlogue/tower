# Tower

<p align="center">
  <img src="assets/tower.svg" alt="Tower Icon" width="160" height="160">
</p>

<p align="center">
  <strong>The Headless Session Management & Observability Layer for AI Coding Agents</strong><br>
  Connect web applications, desktop UIs, and workflow engines to local coding agent harnesses and interactive TUIs.
</p>

---

## Overview

AI coding agents thrive in terminal environments (TUIs), but connecting them to modern web applications, dashboards, and orchestrators traditionally requires brittle terminal scraping, orphaned processes, and zero observability.

**Tower** bridges this gap. Built in pure Rust (edition 2024) with its own terminal emulator and multiplexer, Tower serves as the headless control plane between your frontends and local agent harnesses. It provides real-time session streaming, native ACP forwarding, message approvals, Git worktree isolation, and crash resilience.

```
┌────────────────────────────────────────────────────────┐
│             Web App / UI / Allgather Cloud             │
└───────────┬────────────────────────────────┬───────────┘
            │ JSON-RPC / SSE (Loopback HTTP)  │ Shared PTY Attach
            ▼                                ▼
┌────────────────────────┐      ┌────────────────────────┐
│      tower daemon      │◄────►│  tower-terminal-pool   │
│ (State, Rules, Events) │      │ (PTY Multiplex Engine) │
└───────────┬────────────┘      └───────────┬────────────┘
            │                               │
            ├───────────────┬───────────────┤
            ▼               ▼               ▼
     [ Claude Code ]   [  Codex  ]   [ Other TUIs ]
```

## Highlights

- **Universal Harness Support**: Managed launchers for Claude Code, Codex, Reasonix, Kimi Code, Grok Build, OpenCode, Pi, Antigravity, and omp.
- **Headless & Shared Attachment**: Run agents headless in the background, stream ANSI snapshots over JSON-RPC/HTTP to your webapp, or attach multiple concurrent operators with zero disruption (`Ctrl-Space`, `Ctrl-Q`).
- **Transparent ACP Proxy**: Run ACP agents over stdio or through Allgather. Tower forwards native protocol frames, observes session status, and owns process lifecycle; the client handles transcripts, permissions, and forms.
- **Real-Time Observability**: Loopback HTTP and SSE stream state deltas, tool activity, and instant `needs_attention` flags (waiting for input, approval required, or unexpected exit).
- **Enterprise Governance**: Granular message routing rules, private UDS tokens, and audited message approvals.
- **Isolated Worktree Lifecycle**: Two-phase (prepare/execute) Git worktree operations prevent repository corruption, with forwarded SSH-agent support.
- **Upgrades That Keep Conversations**: Terminal sessions run in the multiplexer, so restarting or upgrading the daemon leaves them untouched. Upgrading the multiplexer itself (`tower-cli pool upgrade`) restarts its sessions, which resume their conversations.
- **Fleet Sync**: Optional Allgather pairing for remote status projection and centralized policy enforcement.

## Architecture

Tower operates via three companion binaries installed on `PATH`:
- **`tower`**: Core background daemon, SQLite state store, governance rules, and JSON-RPC API server.
- **`tower-terminal-pool`**: Dedicated terminal multiplexer managing PTY lifecycles and in-memory scrollback.
- **`tower-cli`**: Command-line management client for session control, inspection, and administration.

## Quick Start

### Build & Install

Requirements: **Rust 1.100.0+** (edition 2024) and a C compiler, or the pinned Nix shell:

```sh
# Enter development shell (or: direnv allow)
nix develop

# Build workspace binaries
cargo build --workspace --all-targets --locked
```

After updating dependencies, run `python3 scripts/check-dependency-age.py` to verify the seven-day cooldown for Cargo packages, Nix flake inputs, and CI actions.

### Persistent Service Setup

Register Tower with your system supervisor (systemd on Linux, launchd on macOS):

```sh
tower-cli daemon install

# Linux: allow background services to run without an active login session
loginctl enable-linger "$USER"
```

State is persisted in `$XDG_STATE_HOME/tower` (`~/.local/state/tower/tower.db`).

## Usage

### 1. Launching and Attaching to Sessions

Ensure target agent CLIs are available on `PATH`.

For Antigravity, run `tower-cli hooks install antigravity` once as the user
running the agent on each host. Tower checks for the plugin before launch or
resume. If disabled, run `agy plugin enable tower` on that host.

The plugin lives in `~/.gemini/config/plugins/tower/` (or under `$GEMINI_DIR`).
It uses the helper supplied by each Tower session, so ordinary Tower upgrades
need no reinstall. Standalone `agy` sessions ignore the hooks. To remove the
plugin, run `tower-cli hooks uninstall antigravity` (user scope only).

```sh
# Launch an agent session (attaches interactively by default)
tower-cli launch claude --cwd "$PWD"
tower-cli launch codex --cwd "$PWD"

# Launch headless (ideal for WebApp backends) or in native terminal mode
tower-cli launch claude --headless --cwd "$PWD"
tower-cli launch codex --mode native --cwd "$PWD"

# List Codex threads available to resume on this host’s configured app-server
tower-cli agents conversations --mode app-server

# Attach to an existing session (detach with Ctrl-Space, then Ctrl-Q)
tower-cli attach SESSION_ID
```

Session targets accept a Tower ID, a unique Tower ID prefix, or
`<harness>:<native-session-id>`. The native ID is matched in full.
For example, `tower-cli get "claude:$NATIVE_ID"` looks up the Claude session.

An operator can grant a live session permission to start and control its own
children. The session uses its existing Tower agent credential.

```sh
tower-cli grants add "claude:$NATIVE_ID" terminal:control acp:control
tower-cli grants list "claude:$NATIVE_ID"
# Inside the granted session, start a fresh terminal and leave it unattached.
tower-cli launch claude --protocol terminal --cwd "$PWD"
# From the operator's shell, revoke terminal control.
tower-cli grants revoke "claude:$NATIVE_ID" terminal:control
```

Terminal control permits launching and stopping terminal children. ACP control
permits opening and using the caller's own ACP connections. Revocation takes
effect on subsequent requests. Running children keep running. Grants end with
the registration or managed generation, and children need their own grants.

For an automated close, save `id` and `generation` from `tower-cli --json launch`
and pass both to `tower-cli kill SESSION_ID --generation GENERATION`. Resume and
restart keep the session ID and assign a fresh generation. A delayed close for
the previous generation returns `generation_mismatch`. RPC clients can use
`session.kill_if_generation` with `id` and `expected_generation` when `hello`
advertises `sessions.kill-if-generation.v1`.

`agents conversations --mode native` reads the host’s Codex rollouts. Omitting
`--mode` includes both Codex sources. RPC clients can check `hello` for
`sessions.conversations-mode.v1` before passing `mode` to `conversation.list`.

### Native ACP clients

Install an ACP-speaking agent executable independently of Tower. The default
commands are `claude-agent-acp` for `claude-code` and `codex-acp` for `codex`.
Configure an ACP client to launch Tower as its stdio agent endpoint:

```sh
tower-cli acp claude-code --cwd "$PWD"
tower-cli acp codex --cwd "$PWD"
```

Override or add agent commands in `$XDG_CONFIG_HOME/tower/config.toml`
(default `~/.config/tower/config.toml`):

```toml
[acp.agents]
claude-code = ["claude-agent-acp"]
codex = ["codex-acp"]
custom-agent = ["my-acp-agent", "--stdio"]
```

Only installed commands are advertised. The ACP client sends `initialize`,
`session/new` or `session/load`, prompts, configuration changes, and replies.
Tower forwards their JSON unchanged and does not validate form schemas or answer
agent requests. Closing or terminating `tower-cli acp` stops its agent process
group. The stdio endpoint uses the local socket's `acp.connect` operation, which
owns the agent until that socket disconnects. Direct RPC clients can instead use
`acp.open` and close the agent explicitly with `acp.close`.

This replaces the old managed ACP and Codex app-server control protocols.
Upgrade Tower and Allgather together; older structured clients are rejected.
Existing history is retained, but old executions cannot continue through the new
protocol. Start a new ACP session after upgrading. A later proxy restart closes
that connection; explicitly resume with `session/load` when the agent supports
it. Prompts are never replayed automatically. Terminal sessions and messaging
continue to use their existing interfaces.

### 2. Session Observability & Snapshots

Capture real-time UI states and monitor agent health:

```sh
# List active and unmanaged sessions
tower-cli ls

# Capture an ANSI terminal screen snapshot for web rendering
tower-cli snapshot SESSION_ID --json

# Query host health diagnostics (CPU, memory, disk availability)
tower-cli host metrics

# Clear resolved attention flags
tower-cli attention clear SESSION_ID

# Flag a session for follow-up until it works again or is cleared
tower-cli attention raise SESSION_ID

# Stream real-time agent lifecycle and messaging events
tower-cli events

# Log the timing of every terminal session's work; `off` logs only slow work
tower-terminal-pool debug on
```

The terminal pool logs one `perf` line for a session whenever some of its work
in the last ten seconds was slow: processing output, redrawing a client,
resizing, a snapshot, a client that fell behind, or input its program did not
read. The lines are in `pool.log` under `~/.local/state/tower/logs/`, or in the
journal of the pool's service.

Tower records recent session working directories on the host. Clients use their
own filesystem transport (for example, SSH) to browse directories, complete paths,
and check picker input. They pass the selected working directory to `session.open`.

For a terminal launcher, call `tower-cli rpc session.launch_options '{}'` once
per host to list installed harnesses, model IDs and effort levels. The daemon
shares the result for five minutes. Claude Code uses versioned IDs and effort
levels from its local model catalog. A host without a readable catalog
offers the Claude default until Claude Code populates the cache. Codex uses
its local model cache or queries a running app-server. Discovery never starts a
harness. An empty model list leaves the harness defaults in effect.

When `session.launch-options.v1` is advertised, a fresh `session.open` can include
`model` and `effort` from that catalog. For example, pass
`{"harness":"claude-code","cwd":"~","model":"claude-fable-5-2","effort":"high"}`.
Omit either override for its default. Selecting effort requires a model with
that level. Tower rejects unsupported choices before reserving a session.

### 3. Messaging & Approvals

On a standalone host, use `tower-cli send` to message a local session.
Paired hosts accept message delivery only from their authenticated Allgather
connection. Direct CLI, MCP, and RPC sends are disabled while paired,
including while Allgather is offline.

```sh
# Send a message to an active terminal agent session. A busy session takes
# it after the turn it is running; Antigravity takes it into that turn.
tower-cli send SESSION_ID "Investigate and fix the failing test suite."

# Add the message to the running turn instead (Claude Code, Antigravity and
# Codex app-server sessions)
tower-cli send --steer SESSION_ID "Stop: that branch is already merged."

# Inspect and resolve pending message approvals
tower-cli approval status APPROVAL_ID
tower-cli approve APPROVAL_ID
tower-cli approve APPROVAL_ID --deny

# Add access-control rules
tower-cli rules add --from "harness:codex" --to "cwd:~/work" --action allow
```

### 4. Git Worktrees and VCS

Perform safe Git operations using reviewed execution plans:

```sh
# Register an existing repository or working copy
tower-cli checkout register "$PWD"

# Prepare and execute an isolated worktree creation plan
tower-cli vcs prepare CHECKOUT_ID checkout.create \
  --options '{"name":"feature","target":{"kind":"new_branch","branch":"feature"}}'
tower-cli vcs execute PLAN_ID

# Authenticate Git push/pull using a forwarded SSH agent
tower-cli vcs prepare CHECKOUT_ID push --auth ssh-agent
tower-cli vcs execute PLAN_ID
```

For Git LFS repositories, install `git-lfs` on the Tower host. Tower uploads
outgoing LFS objects before updating the remote branch. Repository hooks stay
disabled. Tower supports the default LFS endpoint for the reviewed Git remote
and rejects separate LFS endpoints and repositories with `.lfsconfig`.

### 5. Remote Pairing with Allgather (Optional)

```sh
tower-cli login https://allgather.example
tower-cli rpc allgather.status
tower-cli logout
```

## Configuration

On startup, Tower creates `~/.config/tower/config.toml` (under
`$XDG_CONFIG_HOME` when set) if the file is missing. Its
`[policy].default_rules` list allows messages and session control from the
local human and from Allgather. Other senders default to `ask`. Edit the list
and restart the daemon to change the defaults. CLI overrides and remembered
approvals take precedence. Use `tower-cli rules ls` to inspect the effective
rule lists.

Pairing issues a machine credential with `read` access to Allgather. Tower
controls incoming operations locally with `[allgather].scopes` and its ACL.
The default permits `send`, `acp:control`, and `terminal:control`. Restart
Tower after a config change to advertise its current permissions on reconnect.

For older pairings and `login --read-only`, Tower initializes an editable
permission list in `tower/peers/<credential-fingerprint>.toml` under the
config directory. These entries restrict the host-wide permissions for that
peer. Edit the list and restart Tower to change access on the same credential.

A paired Allgather server that offers transcript sync also receives a copy of
the session files of Claude Code, Codex, and Antigravity: those modified in
the last three days at first, and everything written afterwards.
`tower-cli transcripts status` shows how much is left to upload and which
files could not be mirrored; the server is told the same.
`tower-cli transcripts backfill --since 2026-01-31` or `--all` sends older
files, has the server's copies checked again, and offers once more the
files the server refused. To leave sessions out by working directory, or to
switch the copy off:

```toml
[allgather.transcripts]
enabled = true
lookback_days = 3
exclude = ["~/private", "~/clients/*"]
```

An excluded directory covers everything below it. While any directory is
excluded, a session is uploaded only once its working directory is known: a
Claude Code or Codex session when its log names it, an Antigravity session
when Antigravity records it. A session with no recorded working directory is
not uploaded. Restart Tower after a config change.

Other configuration examples:

```toml
[terminal]
scrollback_lines = 3000
scrollback_megabytes = 8

[vcs]
worktree_root = "~/worktrees"

[messaging]
pair_per_minute = 6
outgoing_per_minute = 30

[http]
enabled = true
port = 7878

[[event_sinks]]
kind = "webhook"
target = "http://127.0.0.1:9000/hook"
topics = ["approvals", "sessions"]
```

## Verification

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked --document-private-items
```

To run one of the `tower` package's test binaries, name the package by version,
because the dependency tree also contains the unrelated `tower` crate:

```sh
cargo test -p tower@0.1.0 --test agents
```

## Workspace Crates

- **`tower`**: Executables (`tower`, `tower-cli`, `tower-terminal-pool`).
- **`tower-server`**: Core daemon for registry, governance, approvals, and HTTP/SSE.
- **`tower-pool`** / **`tower-pool-proto`**: Terminal multiplexer and IPC protocol.
- **`tower-terminal`**: Terminal backend adapter and PTY attach client.
- **`tower-sessions`**: Interfaces a session backend implements, and the session types they share.
- **`tower-launcher`**: Per-session agent supervisor and the API for programs that embed it.
- **`tower-agents`**: Launchers, hooks, and adapters for nine harnesses.
- **`tower-runtime`**: ACP process proxy, terminal lifecycle, and execution journal.
- **`tower-vcs`**: Git repository and worktree lifecycle management.
- **`tower-store`**: SQLite state persistence, policy snapshots, and sync state.
- **`tower-pal`**: Platform abstractions for terminal, IPC, and processes.
- **`tower-clipboard`**: Image clipboard transfer broker.
- **`tower-allgather`**: Allgather configuration, endpoint validation, and pairing codes.
- **`tower-protocol`**: Public local JSON-RPC contract and types; its `framing` feature adds the socket framing.
- **`tower-client`**: Client for the daemon's local socket, used by `tower-cli` and other programs.

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

Harness integrations adapt portions of Captain Miao; see [LICENSE-CAPTAIN-MIAO](LICENSE-CAPTAIN-MIAO).
