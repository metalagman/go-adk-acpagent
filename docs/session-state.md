# Session State

The adapter uses ADK session state as the source of truth for ACP session
binding and per-session overrides.

## Keys

`CWDStateKey` (`"cwd"`) overrides the ACP session working directory for one ADK
session.

`SessionStateKey` (`"acp_session_v3"`) stores the ACP binding and options.
A binding for an agent named `work` can look like this.

```go
map[string]any{
	"owner":      "work",
	"session_id": "provider-session-id",
	"config_values": []map[string]string{
		{"id": "mode", "value": "build"},
	},
	"meta": map[string]any{"codex": map[string]any{}},
}
```

`PlanStateKey` (`"acp_plan"`) stores the latest ACP plan snapshot projected from
ACP `session/update.plan` notifications.

## Upgrading from v2

Keep your ADK session service and event history. Version 3 leaves the old
`acp_session` entry untouched and ignores all its IDs, including parked IDs
and IDs without an owner. The first turn creates a fresh ACP session and
writes its binding to `acp_session_v3`. Provider-side conversation memory
does not transfer. Set any required metadata under the new key.

## Lifecycle

`Config.Name` is the only identity within an ADK session. Use a different
name for each independent profile, and keep that name stable across restarts.
Changing the command, credentials, working directory or model leaves the
identity unchanged. Choose names that contain no secrets.

When B takes over from A, the adapter parks A's binding under `parked`,
keyed by name. Returning to A restores its own binding. The adapter retains
up to eight inactive bindings, evicting the oldest first. An unowned ID is
never resumed. Use a fresh ADK session or clear the entire v3 binding when
resetting a conversation.

If the ACP agent supports `session/resume`, the adapter uses the stored ACP
session ID to resume after recoverable prompt failures. If the stored ACP
session is stale, the adapter creates a new ACP session and updates the ADK
state.

The ADK adapter avoids `session/load` during recovery because it replays
prior history. Low-level clients can call `Client.LoadSession` explicitly.

## Working Directory

`Config.WorkingDir` is the default ACP session cwd. Set `CWDStateKey` in ADK
session state to override it for a specific ADK session.

```go
state := map[string]any{
	acpagent.CWDStateKey: "/workspace/service-a",
}
```

Supply an absolute path valid on the agent host. A non-string override or
blank path fails before the session request. The adapter forwards the path
unchanged, without resolving it or checking the local filesystem. The agent
host determines whether it is accessible. For stdio, `stdio.Command.Dir`
sets the local process directory independently.

## Metadata

Set `SessionStateKey.meta` to send provider metadata to ACP `session/new._meta`
and `session/resume._meta`.

```go
state := map[string]any{
	acpagent.SessionStateKey: map[string]any{
		"meta": map[string]any{
			"codex": map[string]any{
				"approvalMode": "manual",
			},
		},
	},
}
```

For new sessions, adapter-provided instructions are added under
`_meta.codex.baseInstructions` and `_meta.codex.developerInstructions` only
when those fields are not already present.

## Session Config Values

For model selection, prefer `Config.DesiredModel`. The adapter discovers the select option categorized as `Model` and uses its
advertised option ID. A nil pointer leaves selection to the provider. A non-nil
blank value is rejected before dialing. Before prompting, a nonempty
preference is inspected and, when needed, applied once and verified.
An unavailable or uncertain result prevents the prompt. The preference and its
verification belong to the running agent. Supply the desired value again
when creating a new agent after a restart.

`Config.SessionConfig` is applied through ACP `session/set_config_option`.
Use it for literal-ID ACP session-bound choices such as mode, thought level, or
provider-specific controls.

```go
cmd := stdio.Command{Args: []string{"opencode", "acp"}}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "work",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	SessionConfig: []acpagent.SessionConfigValue{
		acpagent.SelectSessionConfigValue("mode", "build"),
		acpagent.BooleanSessionConfigValue("fast_mode", true),
	},
})
```

Explicit `Config.SessionConfig` entries override persisted values with the same
option ID. Persisted values are retained for IDs omitted from configuration.
The adapter persists non-model current values returned from ACP `session/new`,
`session/resume`, `session/set_config_option`, and
`session/update.config_option`. Model descriptors, observations, desired
preferences, and verification state stay with the running agent. Other select values
are stored as
`{"id":"mode","value":"..."}`; boolean values are stored as
`{"id":"fast_mode","type":"boolean","value":true}`.

## Output State

Set `Config.OutputKey` to store the final visible model output in the ADK event
state delta for the invocation.

```go
cmd := stdio.Command{Args: []string{"opencode", "acp"}}
agentRuntime, err := acpagent.New(ctx, acpagent.Config{
	Name:       "work",
	Dial:       cmd.Dial,
	WorkingDir: "/workspace",
	OutputKey:  "last_agent_output",
})
```

Partial streaming events do not write `OutputKey`.

## Pending Creation Fence

Lazy initialization or a positive `SetupTimeout` protects session creation by
recording `SessionStateKey.attachment_indeterminate=true` before entering
`session/new`. Failure to record that intent prevents the call. A context ending
after call entry leaves the fence: the remote side may have created a session,
and neither ordinary resend nor constructing another Agent may replay creation.
Owner-aware resolution still applies; another owner's session is never reused.
The retained fence is checked before lazy dialing.

A successful response records the known remote ID and clears pending creation
before post-attachment configuration. A later configuration timeout therefore
retains that known identity rather than declaring creation unknown. Existing
non-context failure handling can clear pending intent and permit a subsequent
attempt; this is not an exhaustive claim that every SDK error proves remote
rejection. SDK v0.13.5 does not expose a reliable sent/accepted discriminator.
A locally pre-ended invocation starts no new call or pending intent. A
cancellation racing a recorded intent leaves the conservative fence intact.

An established fence becomes the failed terminal event described in
[Event mapping](event-mapping.md#indeterminate-conversation-attachment), without
clearing history, plans, output state or identity. The host owns its explicit
supported reset/new-conversation action and may create a fresh local lifetime;
this adapter does not reset automatically or promise physical remote-history
deletion.
