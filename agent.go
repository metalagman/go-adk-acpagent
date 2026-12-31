package acpagent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/metalagman/go-adk-acpagent/v3/acperror"
	adkagent "google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/session"
	"google.golang.org/genai"
)

// DialFunc opens a new full-duplex ACP stream for each attempt. ctx governs
// opening only. Close must interrupt both a blocked read and a blocked write.
// On failure the dialer is responsible for its resources.
type DialFunc func(ctx context.Context) (io.ReadWriteCloser, error)

// Config configures an ACP-backed ADK agent.
type Config struct {
	// Dial opens a stream for a single initialization attempt.
	Dial DialFunc
	// LazyInitialization defers dialing and Initialize until the first invocation.
	LazyInitialization bool
	// InitializeTimeout bounds gate waiting, dialing and ACP initialize.
	// Zero inherits SetupTimeout, including its zero/no-extra-deadline behavior.
	// Negative values are invalid. It does not limit session attachment, prompts
	// or the lifetime of a successfully initialized client.
	InitializeTimeout time.Duration
	// SetupTimeout bounds session attachment RPCs and is the default initialize
	// budget when InitializeTimeout is zero. Zero preserves the caller's deadline.
	// This does not limit prompts or connection lifetime.
	SetupTimeout time.Duration
	// Name is the required stable agent identity in an ADK session.
	// Choose a unique, non-secret name for each distinct backend profile.
	Name string
	// Description describes the agent's purpose.
	Description string
	// BeforeAgentCallbacks are standard ADK lifecycle callbacks invoked before
	// the ACP-backed run starts.
	BeforeAgentCallbacks []adkagent.BeforeAgentCallback
	// AfterAgentCallbacks are standard ADK lifecycle callbacks invoked after
	// the ACP-backed run completes.
	AfterAgentCallbacks []adkagent.AfterAgentCallback
	// SessionConfig contains explicit ACP session configuration values applied
	// after session/new or session/resume. Configured values take precedence
	// over persisted values with the same option ID.
	SessionConfig []SessionConfigValue
	// StrictSessionConfig replays only explicit options and verifies the complete result before prompting.
	StrictSessionConfig bool
	// DesiredModel is an optional semantic model preference. It is matched to
	// the ACP option categorized as Model, never to a literal option ID. A
	// non-nil blank value is invalid.
	DesiredModel *string
	// Instruction is the optional instruction applied to each invocation.
	Instruction string
	// GlobalInstruction is the optional global instruction applied before
	// Instruction.
	GlobalInstruction string
	// ReasoningEffort selects the provider reasoning effort when supported.
	ReasoningEffort string
	// InstructionProvider dynamically provides [Config.Instruction] content.
	// When set, this takes precedence over [Config.Instruction].
	InstructionProvider InstructionProvider
	// GlobalInstructionProvider dynamically provides
	// [Config.GlobalInstruction] content. When set, this takes precedence over
	// [Config.GlobalInstruction].
	GlobalInstructionProvider InstructionProvider
	// SystemInstructions is deprecated and kept for backward compatibility.
	// Use Instruction instead.
	SystemInstructions string
	// ClientName is the name reported to the ACP server during initialization.
	ClientName string
	// ClientVersion is the version reported to the ACP server during initialization.
	ClientVersion string
	// WorkingDir is the absolute session path on the agent host, unless
	// overridden by CWDStateKey. It is never resolved on the client host.
	WorkingDir string
	// PermissionHandler decides generic agent permission requests at the ADK boundary.
	PermissionHandler PermissionHandler
	// Logger is the slog logger to use for this agent.
	// Trace-level records include protocol metadata but omit prompt content.
	Logger *slog.Logger
	// MCPServers is the map of MCP server configurations.
	MCPServers map[string]MCPServerConfig
	// OutputKey stores the final visible model output in session state delta for this invocation.
	// When set, the final non-partial turn-complete event includes
	// event.Actions.StateDelta[OutputKey] = final visible output text.
	OutputKey string
}

// Agent maps ACP sessions on a single connection to ADK sessions.
type Agent struct {
	adkagent.Agent

	client                    *Client
	lifecycle                 context.Context
	dial                      DialFunc
	protectAttachments        bool
	cancelLifecycle           context.CancelFunc
	clientConfig              ClientConfig
	setupTimeout              time.Duration
	initializeTimeout         time.Duration
	initializationGate        chan struct{}
	closed                    bool
	workingDir                string
	sessionConfig             []SessionConfigValue
	strictSessionConfig       bool
	reasoningEffort           string
	outputKey                 string
	instruction               string
	globalInstruction         string
	instructionProvider       InstructionProvider
	globalInstructionProvider InstructionProvider
	logger                    logger
	mcpServers                []acp.McpServer
	promptSupport             promptSupport
	ownerKey                  string
	attachmentGeneration      string
	desiredModel              string
	modelRegistry             *modelRegistry
}

type promptRunResult struct {
	promptResult       *PromptResult
	finalOutput        string
	latestPlanSnapshot map[string]any
	terminalError      *terminalPromptError
	providerError      *acperror.ProviderError
	requestError       *acp.RequestError
	consumerStopped    bool
	control            *sessionControlState
	controlUpdated     bool
	releaseOperation   func()
}

func (r *promptRunResult) release() {
	if r == nil || r.releaseOperation == nil {
		return
	}
	r.releaseOperation()
	r.releaseOperation = nil
}

const (
	defaultAgentDescription = "ACP coding agent exposed through ADK"
)

var _ adkagent.Agent = (*Agent)(nil)

// New creates an ACP-backed ADK agent. ctx controls the agent lifetime.
// By default New opens the stream and initializes the protocol immediately.
// With LazyInitialization the first run or model inspection does this instead.
// Always call Close to release the agent.
func New(ctx context.Context, cfg Config) (*Agent, error) {
	if ctx == nil {
		return nil, errors.New("context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	desiredModel := ""
	if cfg.DesiredModel != nil {
		desiredModel = strings.TrimSpace(*cfg.DesiredModel)
		if desiredModel == "" {
			return nil, errors.New("desired model must not be blank")
		}
	}
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("agent name is required")
	}
	if strings.TrimSpace(cfg.Description) == "" {
		cfg.Description = defaultAgentDescription
	}

	l := newLogger(cfg.Logger, "acpagent.agent").withContext(ctx)

	if cfg.Dial == nil {
		return nil, errors.New("acp dial is required")
	}
	if cfg.InitializeTimeout < 0 {
		return nil, errors.New("initialize timeout must not be negative")
	}
	if cfg.InitializeTimeout == 0 {
		cfg.InitializeTimeout = cfg.SetupTimeout
	}
	if cfg.SetupTimeout < 0 {
		return nil, errors.New("setup timeout must not be negative")
	}
	attachmentGeneration, err := newAttachmentGeneration()
	if err != nil {
		return nil, fmt.Errorf("create attachment generation: %w", err)
	}
	mcpServers, err := convertMCPServers(cfg.MCPServers)
	if err != nil {
		return nil, fmt.Errorf("convert mcp servers: %w", err)
	}
	lifecycle, cancelLifecycle := context.WithCancel(ctx)
	clientConfig := ClientConfig{
		ClientName: cfg.ClientName, ClientVersion: cfg.ClientVersion,
		PermissionHandler: protocolPermissionHandler(cfg.PermissionHandler), Logger: cfg.Logger,
	}

	a := &Agent{
		lifecycle:                 lifecycle,
		dial:                      cfg.Dial,
		protectAttachments:        cfg.LazyInitialization || cfg.SetupTimeout > 0,
		cancelLifecycle:           cancelLifecycle,
		clientConfig:              clientConfig,
		setupTimeout:              cfg.SetupTimeout,
		initializeTimeout:         cfg.InitializeTimeout,
		initializationGate:        make(chan struct{}, 1),
		workingDir:                cfg.WorkingDir,
		ownerKey:                  cfg.Name,
		attachmentGeneration:      attachmentGeneration,
		strictSessionConfig:       cfg.StrictSessionConfig,
		sessionConfig:             normalizeSessionConfigValues(cfg.SessionConfig),
		reasoningEffort:           strings.TrimSpace(cfg.ReasoningEffort),
		outputKey:                 strings.TrimSpace(cfg.OutputKey),
		instruction:               normalizeInstruction(cfg.Instruction, cfg.SystemInstructions),
		globalInstruction:         strings.TrimSpace(cfg.GlobalInstruction),
		instructionProvider:       cfg.InstructionProvider,
		globalInstructionProvider: cfg.GlobalInstructionProvider,
		logger:                    l,
		mcpServers:                mcpServers,
		desiredModel:              desiredModel,
		modelRegistry:             newModelRegistry(),
	}
	base, err := adkagent.New(adkagent.Config{
		Name:                 cfg.Name,
		Description:          cfg.Description,
		BeforeAgentCallbacks: cfg.BeforeAgentCallbacks,
		Run:                  a.run,
		AfterAgentCallbacks:  cfg.AfterAgentCallbacks,
	})
	if err != nil {
		err = fmt.Errorf("create adk acp agent: %w", err)
		cancelLifecycle()
		return nil, err
	}
	a.Agent = base
	if !cfg.LazyInitialization {
		if err := a.ensureInitialized(ctx); err != nil {
			cancelLifecycle()
			return nil, err
		}
	}
	return a, nil
}

// Close shuts down the underlying ACP client.
func (a *Agent) Close() error {
	if a.modelRegistry != nil {
		a.modelRegistry.close()
	}
	a.cancelLifecycle()
	a.initializationGate <- struct{}{}
	defer func() { <-a.initializationGate }()
	a.closed = true
	if a.client != nil {
		if err := a.client.Close(); err != nil {
			return fmt.Errorf("close acp client: %w", err)
		}
	}
	return nil
}

func (a *Agent) setupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if a.setupTimeout > 0 {
		return context.WithTimeout(ctx, a.setupTimeout)
	}
	return context.WithCancel(ctx)
}

func (a *Agent) ensureInitialized(ctx context.Context) (resultErr error) {
	var startup context.Context
	var cancel context.CancelFunc
	if a.initializeTimeout > 0 {
		startup, cancel = context.WithTimeout(ctx, a.initializeTimeout)
	} else {
		startup, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	phase, method, outcome := "initialization_gate", "", "not_attempted"
	started := time.Now()
	l := a.invocationLogger(ctx)
	defer func() {
		a.logSetupPhase(startup, ctx, l, phase, method, outcome, started, a.initializeTimeout, resultErr)
	}()
	// Lifecycle cancellation applies while queued, launching, and initializing.
	stopLifecycle := context.AfterFunc(a.lifecycle, cancel)
	defer stopLifecycle()
	select {
	case a.initializationGate <- struct{}{}:
	case <-startup.Done():
		return startup.Err()
	case <-a.lifecycle.Done():
		return a.lifecycle.Err()
	}
	defer func() { <-a.initializationGate }()
	if a.closed {
		return errors.New("acp agent is closed")
	}
	if err := a.lifecycle.Err(); err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
		return err
	}
	if a.client != nil {
		outcome = "ready"
		return nil
	}

	a.logSetupPhase(startup, ctx, l, phase, method, "admitted", started, a.initializeTimeout, nil)
	phase, method, outcome, started = "dial", "", "attempted_unknown", time.Now()
	stream, err := a.dial(startup)
	if err != nil {
		return fmt.Errorf("initialize acp client: %w", err)
	}
	if stream == nil {
		return errors.New("initialize acp client: dial returned nil stream")
	}
	if cause := startup.Err(); cause != nil {
		return errors.Join(cause, stream.Close())
	}
	client, err := NewClient(a.lifecycle, stream, a.clientConfig)
	if err != nil {
		_ = stream.Close()
		return err
	}
	stopStartup := context.AfterFunc(startup, func() { _ = client.Close() })
	a.logSetupPhase(startup, ctx, l, phase, method, "connected", started, a.initializeTimeout, nil)
	phase, method, outcome, started = "initialize", "initialize", "attempted_unknown", time.Now()
	resp, err := client.Initialize(startup)
	stopStartup()
	// Cancellation can race a successful response. Never publish that client.
	if cause := startup.Err(); cause != nil {
		err = cause
	}
	if cause := a.lifecycle.Err(); cause != nil {
		err = cause
	}
	if err != nil {
		return closeClientAfterError(client, fmt.Errorf("initialize acp client: %w", err), "close acp client after initialize failure")
	}
	outcome = "ready"
	a.client = client
	a.promptSupport = promptSupportFromCapabilities(resp.AgentCapabilities.PromptCapabilities)
	return nil
}

func (a *Agent) run(ctx adkagent.InvocationContext) iter.Seq2[*session.Event, error] {
	return func(yield func(*session.Event, error) bool) {
		if err := a.invocationContextError(ctx); err != nil {
			yield(nil, err)
			return
		}
		admission, err := a.modelRegistry.acquire(ctx, ctx.Session())
		if err != nil {
			yield(nil, boundedModelAdmissionError(err))
			return
		}
		defer admission.release()
		yield = a.stampOwnership(ctx, yield)
		cfg, err := a.resolveSessionConfig(ctx)
		if err != nil {
			yield(nil, err)
			return
		}
		if cfg.attachmentIndeterminate {
			now := time.Now()
			a.logSetupPhase(ctx, ctx, a.invocationLogger(ctx), "attachment_preflight", "", "retained_unknown", now, a.setupTimeout, ErrSessionAttachmentIndeterminate)
			a.yieldAttachmentError(ctx, ErrSessionAttachmentIndeterminate, yield)
			return
		}
		if err := a.ensureInitialized(ctx); err != nil {
			yield(nil, err)
			return
		}
		baseLogger := a.invocationLogger(ctx)

		prompt, err := promptContentBlocks(ctx.UserContent(), a.promptSupport)
		if err != nil {
			yield(nil, err)
			return
		}

		adkSessionID := ctx.Session().ID()
		logCtx, logger := a.sessionLogger(ctx, baseLogger, adkSessionID)

		remote, err := a.ensureRemoteSessionHeld(ctx, logCtx, logger, yield, admission, cfg)
		if err != nil {
			a.yieldAttachmentError(ctx, err, yield)
			return
		}
		if a.yieldSessionConfigError(ctx, logger, remote, yield) {
			return
		}
		promptForRun := prompt
		if remote.fresh {
			promptForRun = prependInstructionsToContent(remote.firstPromptInstructions, prompt)
		}
		stateEvent := session.NewEvent(ctx, ctx.InvocationID())
		a.persistSessionStateDelta(stateEvent, remote.id, remote.metaJSON, remote.configValues, remote.control)
		if len(stateEvent.Actions.StateDelta) > 0 {
			a.logADKEvent(logger, stateEvent, "yielding acp session state event")
			if !yield(stateEvent, nil) {
				return
			}
		}

		result, err := a.runPromptOnce(ctx, logCtx, logger, remote.id, promptForRun, yield)
		if result.controlUpdated {
			if result.control != nil {
				admission.observeCurrent(result.control)
			} else {
				admission.invalidateVerification()
			}
		}
		remote.applyPromptControl(result.control)
		if result.consumerStopped {
			result.release()
			return
		}
		if err != nil && isACPSessionNotFoundError(err) {
			result.release()
			recovered, recoverErr := a.recoverRemoteSessionHeld(ctx, logCtx, logger, err, yield, admission)
			if recoverErr != nil {
				a.yieldAttachmentError(ctx, recoverErr, yield)
				return
			}
			remote = recovered
			if a.yieldSessionConfigError(ctx, logger, remote, yield) {
				return
			}
			promptForRun = prompt
			if remote.fresh {
				promptForRun = prependInstructionsToContent(remote.firstPromptInstructions, prompt)
			}
			stateEvent := session.NewEvent(ctx, ctx.InvocationID())
			a.persistSessionStateDelta(stateEvent, remote.id, remote.metaJSON, remote.configValues, remote.control)
			if len(stateEvent.Actions.StateDelta) > 0 {
				a.logADKEvent(logger, stateEvent, "yielding recovered acp session state event")
				if !yield(stateEvent, nil) {
					return
				}
			}
			result, err = a.runPromptOnce(ctx, logCtx, logger, remote.id, promptForRun, yield)
			if result.controlUpdated {
				if result.control != nil {
					admission.observeCurrent(result.control)
				} else {
					admission.invalidateVerification()
				}
			}
			remote.applyPromptControl(result.control)
			if result.consumerStopped {
				result.release()
				return
			}
		}
		defer result.release()
		if err != nil {
			yield(nil, err)
			return
		}
		ev := session.NewEvent(ctx, ctx.InvocationID())
		if result.promptResult != nil && result.promptResult.Err == nil {
			ev.FinishReason = mapACPStopReasonToFinishReason(result.promptResult.Response.StopReason)
			ev.UsageMetadata = mapACPUsageToUsageMetadata(result.promptResult.Usage)
			copyACPProviderErrorMetadata(ev, result.promptResult.Response.Meta)
		}
		if result.finalOutput != "" {
			ev.Content = genai.NewContentFromText(result.finalOutput, genai.RoleModel)
		}
		switch {
		case result.providerError != nil:
			copyACPRequestError(ev, result.providerError, result.requestError)
		case result.terminalError != nil:
			ev.ErrorMessage = result.terminalError.Message
			ev.ErrorCode = result.terminalError.Code
		case result.promptResult != nil && ev.ErrorMessage == "":
			if promptMetaErr, ok := terminalPromptErrorFromPromptMeta(result.promptResult.Response.Meta); ok {
				ev.ErrorMessage = promptMetaErr.Message
				ev.ErrorCode = promptMetaErr.Code
			}
		}
		if result.latestPlanSnapshot != nil {
			ev.Actions.StateDelta[PlanStateKey] = result.latestPlanSnapshot
		}
		a.persistSessionStateDelta(ev, remote.id, remote.metaJSON, remote.configValues, remote.control)
		a.maybeSaveOutputToState(ev, result.finalOutput)
		ev.TurnComplete = true
		a.logADKEvent(logger, ev, "yielding final turn complete event")
		if !yield(ev, nil) {
			return
		}
	}
}

const attachmentIndeterminateCode = "acp_session_attachment_indeterminate"
const attachmentIndeterminateMessage = "The provider conversation attachment outcome is unknown and it cannot safely continue. Reset or start a new conversation using your application's supported action before continuing. This does not confirm deletion of remote history."

func (a *Agent) invocationContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return errors.Join(err, context.Cause(ctx))
	}
	if a.lifecycle != nil && a.lifecycle.Err() != nil {
		return errors.Join(a.lifecycle.Err(), context.Cause(a.lifecycle))
	}
	return nil
}

func (a *Agent) yieldAttachmentError(ctx adkagent.InvocationContext, err error, yield func(*session.Event, error) bool) {
	if cause := a.invocationContextError(ctx); cause != nil {
		yield(nil, cause)
		return
	}
	if !errors.Is(err, ErrSessionAttachmentIndeterminate) {
		yield(nil, err)
		return
	}
	event := session.NewEvent(ctx, ctx.InvocationID())
	event.TurnComplete = true
	event.ErrorCode = attachmentIndeterminateCode
	event.ErrorMessage = attachmentIndeterminateMessage
	event.CustomMetadata = map[string]any{acperror.ProviderErrorMetadataKey: (&acperror.ProviderError{Kind: acperror.KindUnknown, Scope: acperror.ScopeSession, Code: attachmentIndeterminateCode, Message: attachmentIndeterminateMessage}).Metadata()}
	yield(event, nil)
}

func (a *Agent) yieldSessionConfigError(ctx adkagent.InvocationContext, logger logger, remote remoteSession, yield func(*session.Event, error) bool) bool {
	if remote.configError == nil {
		return false
	}
	ev := session.NewEvent(ctx, ctx.InvocationID())
	ev.ErrorMessage = remote.configError.Error()
	a.persistSessionStateDelta(ev, remote.id, remote.metaJSON, remote.configValues, remote.control)
	ev.TurnComplete = true
	a.logADKEvent(logger, ev, "yielding acp session config error event")
	yield(ev, nil)
	return true
}

func (a *Agent) runPromptOnce(ctx adkagent.InvocationContext, logCtx context.Context, logger logger, remoteSessionID string, prompt []acp.ContentBlock, yield func(*session.Event, error) bool) (promptRunResult, error) {
	logger.Debug().
		Str("acp_session_id", remoteSessionID).
		Int("prompt_blocks", len(prompt)).
		Interface("prompt_block_summary", promptBlockLogs(prompt)).
		Msg("starting adk invocation")

	updates, resultCh, release, err := a.client.promptWithContentHeld(logCtx, remoteSessionID, prompt)
	if err != nil {
		return promptRunResult{}, err
	}
	out := promptRunResult{releaseOperation: release}

	var finalText strings.Builder
	for updates != nil || resultCh != nil {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case ext, ok := <-updates:
			if !ok {
				updates = nil
				continue
			}
			if terminalErr, ok := terminalPromptErrorFromNotification(ext); ok {
				out.terminalError = terminalErr
			}
			ev, ok := mapACPUpdateToEvent(ctx, logger, ctx.InvocationID(), ext)
			if !ok {
				continue
			}
			if update := ext.Update.ConfigOptionUpdate; update != nil {
				out.control, _ = classifyModelDescriptor(update.ConfigOptions, a.attachmentGeneration)
				out.controlUpdated = true
			}
			if ext.Update.AgentMessageChunk != nil {
				finalText.WriteString(contentVisibleText(ev.Content))
			}
			if planSnapshot, ok := ev.Actions.StateDelta[PlanStateKey].(map[string]any); ok {
				out.latestPlanSnapshot = planSnapshot
			}
			a.logADKEvent(logger, ev, "yielding adk event")
			if !yield(ev, nil) {
				out.consumerStopped = true
				return out, nil
			}
		case result, ok := <-resultCh:
			if !ok {
				resultCh = nil
				continue
			}
			out.promptResult = &result
			resultCh = nil
		}
	}

	if out.promptResult != nil && out.promptResult.Err != nil {
		if providerErr, reqErr, ok := acperror.FromRequestError(out.promptResult.Err); ok {
			out.providerError = providerErr
			out.requestError = reqErr
			out.finalOutput = finalText.String()
			return out, nil
		}
		return out, out.promptResult.Err
	}

	logger.Debug().
		Str("acp_session_id", remoteSessionID).
		Msg("completed adk invocation")

	out.finalOutput = finalText.String()
	return out, nil
}

func (a *Agent) invocationLogger(ctx context.Context) logger {
	return loggerFromContext(ctx, a.logger, "acpagent.agent")
}

func (a *Agent) sessionLogger(ctx context.Context, base logger, adkSessionID string) (context.Context, logger) {
	logger := base.with(
		"session_id", adkSessionID,
		"adk_session_id", adkSessionID,
	)
	return contextWithLogger(ctx, logger), logger
}

func (a *Agent) logADKEvent(logger logger, ev *session.Event, msg string) {
	if ev == nil || !logger.enabled(levelTrace) {
		return
	}
	logEvent := logger.Trace().
		Str("invocation_id", ev.InvocationID).
		Bool("partial", ev.Partial).
		Bool("turn_complete", ev.TurnComplete)

	if ev.FinishReason != "" {
		logEvent = logEvent.Str("finish_reason", string(ev.FinishReason))
	}
	if ev.Content != nil {
		logEvent = logEvent.Bool("has_content", true)
	}
	logEvent.Msg(msg)
}
