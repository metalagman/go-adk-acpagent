package acpagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	acp "github.com/coder/acp-go-sdk"
	"io"
)

// SDK v0.13.5 omits session.configOptions from InitializeRequest. Each SDK
// write is a complete envelope. Preserve all other parameters and framing.
type capabilityWriter struct{ io.Writer }

func (w capabilityWriter) Write(p []byte) (int, error) {
	if !bytes.Contains(p, []byte(`"initialize"`)) {
		return w.Writer.Write(p)
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(p, &envelope) != nil || string(envelope["method"]) != `"initialize"` {
		return w.Writer.Write(p)
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal(envelope["params"], &params); err != nil {
		return 0, err
	}
	caps := map[string]json.RawMessage{}
	if raw := params["clientCapabilities"]; len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &caps); err != nil {
			return 0, err
		}
	}
	caps["session"] = json.RawMessage(`{"configOptions":{"boolean":{}}}`)
	params["clientCapabilities"], _ = json.Marshal(caps)
	envelope["params"], _ = json.Marshal(params)
	payload, err := json.Marshal(envelope)
	if err != nil {
		return 0, err
	}
	n, err := w.Writer.Write(append(payload, '\n'))
	if err != nil {
		return 0, err
	}
	if n != len(payload)+1 {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}

func (a *Agent) applyRecipe(admission *modelAdmission, ctx context.Context, sessionID string, values []SessionConfigValue, options []acp.SessionConfigOption, modes *acp.SessionModeState, required []SessionConfigValue) ([]SessionConfigValue, []acp.SessionConfigOption, error) {
	if !a.strictSessionConfig {
		return a.client.applySessionConfigRequiredWithOptions(ctx, sessionID, values, options, modes, required)
	}
	return a.client.replayOptions(ctx, sessionID, options, required, admission.desired(a.desiredModel))
}

func (c *Client) replayOptions(ctx context.Context, sessionID string, options []acp.SessionConfigOption, required []SessionConfigValue, desired string) ([]SessionConfigValue, []acp.SessionConfigOption, error) {
	models := modelConfigOptionIDs(options)
	var ordered []SessionConfigValue
	if desired != "" {
		control, ok := classifyModelDescriptor(options, "recipe")
		if !ok || !control.hasModel(desired) {
			return nil, options, ErrDesiredModelRejected
		}
		ordered = append(ordered, SelectSessionConfigValue(control.modelOptionID, desired))
	} else {
		for _, v := range required {
			if _, ok := models[v.ID]; ok {
				ordered = append(ordered, v)
			}
		}
	}
	for _, v := range required {
		if _, ok := models[v.ID]; !ok {
			ordered = append(ordered, v)
		}
	}
	for _, v := range ordered {
		opt := findSessionConfigOption(options, v.ID)
		if !availableOption(opt, v) {
			return nil, options, fmt.Errorf("acp session config option %q unavailable", v.ID)
		}
		if sessionConfigOptionMatches(v, *opt) {
			continue
		}
		req, err := buildSetSessionConfigOptionRequest(sessionID, v.ID, v, *opt)
		if err != nil {
			return nil, options, err
		}
		resp, err := c.SetSessionConfigOption(ctx, req)
		if err != nil {
			return nil, options, fmt.Errorf("set acp session config option %q: %w", v.ID, err)
		}
		options = resp.ConfigOptions
	}
	for _, v := range ordered {
		opt := findSessionConfigOption(options, v.ID)
		if !availableOption(opt, v) || !sessionConfigOptionMatches(v, *opt) {
			return nil, options, fmt.Errorf("acp session config option %q not confirmed", v.ID)
		}
	}
	return ordered, options, nil
}

func availableOption(opt *acp.SessionConfigOption, v SessionConfigValue) bool {
	return opt != nil && ((opt.Boolean != nil && v.BoolValue != nil) || (opt.Select != nil && v.BoolValue == nil && probeChoice(opt.Select.Options, v.Value)))
}
