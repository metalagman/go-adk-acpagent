# Provider Recipes

For local providers, import `github.com/metalagman/go-adk-acpagent/v3`
as `acpagent` and `github.com/metalagman/go-adk-acpagent/v3/stdio` as
`stdio`. Each snippet assumes a lifecycle context named `ctx`. Check the
error and call `agentRuntime.Close()` on shutdown after successful creation.

`stdio.Command` controls the executable, process directory, environment
and stderr. A nil `Env` inherits the parent environment. An empty slice
clears it. Choose a distinct `Name` for each independent profile. The ACP
session uses `WorkingDir` unless an ADK session overrides it. For a remote
agent, see [Transports](transports.md).

## OpenCode

```go
cmd := stdio.Command{
	Args:   []string{"opencode", "acp"},
	Dir:    "/workspace",
	Stderr: os.Stderr,
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "opencode",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	Logger:     logger,
})
```

OpenCode supports ACP directly through `opencode acp`. Optional model or mode
selection should use ACP session config values exposed by your installed
OpenCode ACP agent.

## Codex

```go
cmd := stdio.Command{
	Args:   []string{"npx", "-y", "@normahq/codex-acp-bridge@latest"},
	Dir:    "/workspace",
	Stderr: os.Stderr,
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "codex",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	Logger:     logger,
})
```

Use `ReasoningEffort` for Codex ACP agents that support Codex reasoning
metadata. The adapter sends reasoning effort through
`session/new._meta.codex.config`.

## Claude Code

```go
cmd := stdio.Command{
	Args:   []string{"npx", "-y", "@zed-industries/claude-code-acp@latest"},
	Dir:    "/workspace",
	Stderr: os.Stderr,
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "claude",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	Logger:     logger,
})
```

Claude Code ACP is started through the Zed ACP wrapper. Keep the npm package
version pinned in production if reproducibility matters.

## Pi

```go
cmd := stdio.Command{
	Args:   []string{"npx", "-y", "pi-acp"},
	Dir:    "/workspace",
	Stderr: os.Stderr,
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "pi",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	Logger:     logger,
})
```

`pi-acp` is the ACP wrapper for the Pi coding agent. Install and configure Pi
separately with `@earendil-works/pi-coding-agent`, then run the wrapper with
`npx -y pi-acp`. If `pi-acp` is globally installed, `cmd.Args` can be
`[]string{"pi-acp"}` instead.

Pin the npm package version in production if reproducibility matters. Pi
session model selection uses the ACP `model` config option with values
advertised as `provider/model`. Pi thinking level uses the ACP `thought_level`
config option with values `off`, `minimal`, `low`, `medium`, `high`, or
`xhigh`.

## Generic ACP

Use this for any local executable or script that implements ACP over stdio.

```go
cmd := stdio.Command{
	Args:   []string{"/usr/local/bin/my-acp-agent", "--stdio"},
	Dir:    "/workspace",
	Stderr: os.Stderr,
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "local",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	Logger:     logger,
})
```

The command must speak ACP on stdin/stdout. Keep provider logs on stderr so they
do not corrupt the JSON-RPC stream.

## MCP Servers

ACP agents that accept MCP server definitions can receive them through
`Config.MCPServers`.

```go
cmd := stdio.Command{
	Args: []string{"opencode", "acp"},
	Dir:  "/workspace",
}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "opencode",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	MCPServers: map[string]acpagent.MCPServerConfig{
		"tools": {
			Type: acpagent.MCPServerTypeStdio,
			Cmd:  []string{"my-mcp-server"},
			Args: []string{"--stdio"},
		},
	},
})
```

The MCP transport (stdio, HTTP, or SSE) is independent of the ACP stream.
The ACP agent needs access to the configured MCP executable or endpoint.
