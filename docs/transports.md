# Connecting an ACP agent in v3

The application chooses the backend, credentials and working directory. Use
one stable, non-secret `Config.Name` per backend identity within an ADK
session. The library uses this name to find saved ACP sessions. Reusing a
name for an unrelated account could expose that account to the wrong ID.

## Migrating from v2

1. Change the project import path from `github.com/metalagman/go-adk-acpagent/v2`
   to `github.com/metalagman/go-adk-acpagent/v3`, including `acperror`.
   Google ADK stays on v2.
2. Replace both old constructors with `acpagent.New(lifecycle, cfg)`. Supply
   `Name` and `Dial`. Remove `Context`, `SessionOwner` and the ignored
   `Config.SessionService`. The runner still needs its ADK session service.
3. Move process settings to `stdio.Command`. Set `Dir` to the process
   directory and `WorkingDir` to the absolute path in the agent's filesystem.
   To match an old configuration that used the same path, set both.
4. Preserve the ADK history. The first v3 turn creates a fresh ACP session.
   Neither live nor parked IDs under `acp_session` are sent to the provider.
   V3 writes `acp_session_v3`. Existing provider memory is not migrated.
   Move any application-supplied metadata to the new key explicitly.
   Back up the session store before upgrading. Rollback uses the v2 binary
   and its snapshot.

## Choosing a transport

```go
cmd := stdio.Command{
    Args: []string{"opencode", "acp"},
    Dir:  "/opt/agent",
}
a, err := acpagent.New(ctx, acpagent.Config{
    Name:       "reviewer",
    WorkingDir: "/work/repo",
    Dial:       cmd.Dial,
})
if err != nil {
    return err
}
defer a.Close()
```

A nil `Env` inherits the environment at process launch. An empty non-nil
slice clears it. Supply `Stderr` for provider diagnostics. Keep arguments and
environment immutable while the dialer is in use.

The [remote example](../examples/remote/main.go) accepts an HTTPS endpoint
and uses the same authorized client for either experimental transport.

```go
ep := remote.Endpoint{URL: "https://agent.example/acp", Client: authorizedClient}
cfg := acpagent.Config{
    Name:       "remote-reviewer",
    WorkingDir: "/work/repo",
    Dial:       ep.DialWebSocket,
}
// To select Streamable HTTP, set cfg.Dial = ep.DialHTTP.
```

Use the complete endpoint URL. There is no discovery, redirect following or
automatic fallback. A connection ID describes a transport connection. ACP
session IDs are separate. The experimental implementation follows the
[ACP transport RFD](https://agentclientprotocol.com/rfds/streamable-http-websocket-transport)
through its 2026-10-30 revision.

| Method | Connection behavior |
| --- | --- |
| `DialWebSocket` | HTTP Upgrade, then one JSON-RPC object per text message. Use HTTPS or WSS for TLS. |
| `DialHTTP` | HTTP/2. The first write sends initialize and opens a connection SSE stream. Each session has a separate SSE stream. POST 202 acknowledges receipt. The reply arrives on SSE. Close attempts one DELETE with a two-second deadline. |

The SDK-facing stream uses UTF-8 JSON objects separated by LF. Each message
may contain up to 10 MiB minus one byte. A WebSocket array gets one invalid
request error. Binary messages are ignored. Streamable HTTP bounds outstanding
request routes to 1024 per direction. An unexpected SSE disconnect or invalid
session route fails the connection. Cancelling an individual prompt does not
close other sessions.

### Authorization

Pass a configured `*http.Client` to `Endpoint.Client`. Its transport handles
authentication, TLS, proxies and token refresh. It must honor request contexts,
support the chosen protocol and preserve the writable body on a 101 response.
A refreshed token is used on subsequent HTTP requests. WebSocket authentication
takes place on the next Upgrade. Handle 401 and 403 in the application.
Avoid middleware that retries commands after ambiguous network failures.

A nil client uses Go defaults. Without an explicit cookie jar, each connection
uses a private one. Provide a dedicated jar for each identity if sticky routing
must survive reconnection. The application retains ownership of the client.
Its timeout also applies to the entire SSE response. For long streams use
`Timeout: 0`. The adapter limits WebSocket upgrades, writes, HTTP POSTs and
the wait for SSE headers to 30 seconds each. An established SSE stream can
remain idle. Provide credentials only to a trusted TLS endpoint.

## Supplying your own stream

A `DialFunc` opens one new `io.ReadWriteCloser` per attempt. Its context
controls opening. Successful connections outlive that context. Support
concurrent reads and writes. Close must unblock both. The dialer cleans up
failed attempts. Lazy initialization can be tried again on a later call.

The lower-level client accepts an already-open stream. It owns the stream
only after construction succeeds. Its context controls the client lifetime.

```go
client, err := acpagent.NewClient(ctx, stream, acpagent.ClientConfig{})
if err != nil {
    _ = stream.Close()
    return err
}
defer client.Close()
_, err = client.Initialize(ctx)
return err
```

A broken connection has no automatic replay. Open a fresh connection,
initialize it and restore the session explicitly if the provider supports
it. Delivery of updates during the disconnect is not guaranteed.
