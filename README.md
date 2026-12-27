# go-adk-acpagent

[![test](https://github.com/metalagman/go-adk-acpagent/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/metalagman/go-adk-acpagent/actions/workflows/test.yml)
[![lint](https://github.com/metalagman/go-adk-acpagent/actions/workflows/lint.yml/badge.svg?branch=main)](https://github.com/metalagman/go-adk-acpagent/actions/workflows/lint.yml)
[![security](https://github.com/metalagman/go-adk-acpagent/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/metalagman/go-adk-acpagent/actions/workflows/security.yml)
[![release](https://github.com/metalagman/go-adk-acpagent/actions/workflows/release.yml/badge.svg)](https://github.com/metalagman/go-adk-acpagent/actions/workflows/release.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/metalagman/go-adk-acpagent/v3.svg)](https://pkg.go.dev/github.com/metalagman/go-adk-acpagent/v3)
[![License](https://img.shields.io/github/license/metalagman/go-adk-acpagent)](LICENSE)
[![Version](https://img.shields.io/github/v/tag/metalagman/go-adk-acpagent?label=version)](https://github.com/metalagman/go-adk-acpagent/tags)

**Run ACP-compatible coding agents as Google ADK `agent.Agent`
implementations.**

`go-adk-acpagent/v3` connects Google ADK v2 to an ACP agent over a
local subprocess, a custom stream, WebSocket or Streamable HTTP. It binds ACP
sessions to ADK sessions and emits events for streamed text, thoughts, tool
calls, usage, plans and provider errors.

See [transports and v2 migration](docs/transports.md) for the experimental
remote profiles and authorization through a supplied `*http.Client`.

## What You Get

| Capability | Behavior |
| --- | --- |
| ADK agent | Implements the ADK `agent.Agent` interface. |
| ACP lifecycle | Owns one initialized connection per agent instance. |
| Session binding | Creates, stores, reuses, and resumes ACP sessions through ADK session state. |
| Event mapping | Converts ACP updates into ADK events and state deltas. |
| Structured prompts | Preserves ordered ADK content and negotiates optional image/audio/embedded-resource blocks from ACP `initialize` capabilities; file data falls back to baseline resource links. |
| Permissions | Maps protocol callbacks into ADK-facing `PermissionRequest` values handled by `PermissionHandler`. |
| Session config | Applies ACP session-bound values such as model, mode, or thought level. |
| MCP forwarding | Sends configured MCP servers to ACP session creation and resume calls. |
| Diagnostics | Uses `*slog.Logger` for adapter logs and a separate writer for provider stderr. |

## Try It With OpenCode

```sh
go get github.com/metalagman/go-adk-acpagent/v3
```

```go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"

	acpagent "github.com/metalagman/go-adk-acpagent/v3"
	"github.com/metalagman/go-adk-acpagent/v3/stdio"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/runner"
	"google.golang.org/adk/v2/session"
	"google.golang.org/genai"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx := context.Background()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	// 1. Create the ACP-backed ADK agent.
	agentRuntime, err := acpagent.New(ctx, acpagent.Config{
		Name:       "opencode",
		Dial:       stdio.Command{Args: []string{"opencode", "acp"}, Dir: "/workspace", Stderr: io.Discard}.Dial,
		WorkingDir: "/workspace",
		Logger:     logger,
	})
	if err != nil {
		return fmt.Errorf("create ACP agent: %w", err)
	}
	defer func() {
		if err := agentRuntime.Close(); err != nil {
			log.Printf("close ACP agent: %v", err)
		}
	}()

	// 2. Wire the agent into an ADK runner.
	sessionService := session.InMemoryService()
	r, err := runner.New(runner.Config{
		AppName:        "opencode-app",
		Agent:          agentRuntime,
		SessionService: sessionService,
	})
	if err != nil {
		return fmt.Errorf("create runner: %w", err)
	}

	// 3. Create an ADK session.
	sess, err := sessionService.Create(ctx, &session.CreateRequest{
		AppName: "opencode-app",
		UserID:  "user-1",
	})
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}

	// 4. Run a turn and stream events.
	prompt := genai.NewContentFromText("Explain this codebase", genai.RoleUser)
	for ev, err := range r.Run(ctx, "user-1", sess.Session.ID(), prompt, agent.RunConfig{}) {
		if err != nil {
			return fmt.Errorf("run turn: %w", err)
		}
		if ev.Content != nil {
			for _, part := range ev.Content.Parts {
				if part.Text != "" && !part.Thought {
					fmt.Print(part.Text)
				}
			}
		}
	}
	fmt.Println()
	return nil
}
```

## Provider Commands

| Provider | Command |
| --- | --- |
| OpenCode | `[]string{"opencode", "acp"}` |
| Codex | `[]string{"npx", "-y", "@normahq/codex-acp-bridge@latest"}` |
| Claude Code | `[]string{"npx", "-y", "@zed-industries/claude-code-acp@latest"}` |
| Pi | `[]string{"npx", "-y", "pi-acp"}` |
| Generic ACP | Any executable that speaks ACP on stdin/stdout. |

Runnable examples are available for [OpenCode](examples/opencode),
[Codex](examples/codex), [Claude Code](examples/claude), and
[Pi](examples/pi).

## Configuration Cheatsheet

| Field | Purpose |
| --- | --- |
| `Name` | Required, stable identity per backend profile. |
| `Dial` | Required factory for a new ACP stream. |
| `LazyInitialization` | Defer connection setup and initialize until the first invocation or model inspection. |
| `InitializeTimeout` | Bound gate wait, connection setup, and initialize independently. Zero inherits `SetupTimeout`. Negative values are invalid. |
| `SetupTimeout` | Bound session attachment; default initialize budget when `InitializeTimeout` is zero. |
| `WorkingDir` | Default absolute session path on the agent host. |
| `Logger` | Adapter diagnostics through `*slog.Logger`. |
| `stdio.Command.Stderr` | Separate subprocess diagnostics. |
| `PermissionHandler` | Application decision point for generic agent permission requests. |
| `SessionConfig` | ACP session config values applied through `session/set_config_option`. |
| `DesiredModel` | Optional semantic model preference, resolved from the ACP option categorized as `Model` before prompting. |
| `MCPServers` | MCP servers forwarded to ACP sessions. |
| `Instruction` / `GlobalInstruction` | ADK-style instructions prepended to prompts. |
| `ReasoningEffort` | Provider reasoning effort metadata when supported. |
| `OutputKey` | ADK state key for the final visible model output. |

Import the ACP provider error helpers from the `acperror` package.

```go
import "github.com/metalagman/go-adk-acpagent/v3/acperror"
```

## Documentation By Task

| Task | Start here |
| --- | --- |
| Understand lifecycle | [Concepts](docs/concepts.md) |
| Understand ACP-to-ADK event mapping | [Event mapping](docs/event-mapping.md) |
| Choose a provider command | [Provider recipes](docs/provider-recipes.md) |
| Manage cwd, session metadata, config values, plans, and output state | [Session state](docs/session-state.md) |
| Debug startup, JSON-RPC streams, permissions, and provider errors | [Troubleshooting](docs/troubleshooting.md) |

## Startup And Attachment Budgets

Set independent budgets when cold initialize needs more time than session
attachment:

```go
Config{
    Name:               "opencode",
    Dial:               stdio.Command{Args: []string{"opencode", "acp"}}.Dial,
    WorkingDir:         "/workspace",
    LazyInitialization: true,
    InitializeTimeout: 60 * time.Second,
    SetupTimeout:      10 * time.Second,
}
```

`InitializeTimeout` covers waiting for initialization already in progress,
connection setup, and the ACP initialize handshake. It applies to eager and lazy
initialization. Zero inherits `SetupTimeout` for compatibility. If both are
zero, only caller and lifecycle cancellation/deadlines limit initialization.
Negative values are rejected before launch. Earlier caller deadlines and
application cancellation still win.

`SetupTimeout` continues to bound session/new and session/resume attachment
and related setup RPCs. Neither duration limits prompts or the lifetime of a
healthy connection. A successful client survives the initialization deadline and
request cancellation, and later invocations reuse it. Lazy mode still performs
no connection setup until invocation or model inspection.

Call `Close` during shutdown. For stdio, cleanup closes stdin, allows 200ms for graceful
exit, kills the owned immediate child if needed, and waits up to 5s more. An
exceptional stalled process wait returns an explicit cleanup-timeout error.
The original reaper remains responsible until the wait finishes. Initialization
errors retain their cancellation/deadline cause, including when cleanup adds
an error. Command wrapper descendants remain outside the immediate-child
ownership contract.

## Production Notes

- Pass the application lifecycle context to `New` and call `Close` at shutdown.
- Debug and trace logs omit prompt and update payload content. They retain
  structural diagnostics such as content-block types, counts, and byte lengths.
  Provider stderr remains separately controlled by `stdio.Command.Stderr`.
- Keep ACP protocol messages on stdout and provider logs on stderr.
- Use `DesiredModel` for semantic model selection. Use `SessionConfig` for
  other session-bound mode, thought-level, or provider-specific choices. Use `SelectSessionConfigValue` for select options
  and `BooleanSessionConfigValue` for boolean options.
- Treat `SessionStateKey` as adapter-owned except for documented `_meta`,
  `config_values`, and cwd overrides.

## Tests

```sh
task test-race
task coverage
task examples:check
```

CI requires at least 95% total statement coverage.

Provider integration tests are opt-in and require installed commands and credentials.

```sh
task test:integration:codex
task test:integration:opencode
```
