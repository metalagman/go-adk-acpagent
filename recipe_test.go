package acpagent

import (
	"bytes"
	"strings"
	"testing"
)

func TestReplayOptions(t *testing.T) {
	for _, tc := range []struct{ desired, response, wantErr string }{
		{"new", "", ""}, {"", "", ""}, {"new", "old", "not confirmed"}, {"other", "", "rejected"},
	} {
		t.Run(tc.desired+"-"+tc.response, func(t *testing.T) {
			client, err := newTestClient(t.Context(), testClientConfig{Command: helperCommandWithEnv(t, map[string]string{
				"GO_CURRENT_SESSION_MODEL": "old", "GO_SESSION_MODELS": "old,new", "GO_EXPECT_SESSION_MODEL": "new", "GO_SET_CONFIG_OPTION_RESPONSE_MODEL": tc.response,
				"GO_EXPECT_BOOLEAN_CONFIG_ID": "flag", "GO_CURRENT_BOOLEAN_CONFIG_VALUE": "true", "GO_EXPECT_BOOLEAN_CONFIG_VALUE": "false",
			})})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestCloser(t, client)
			if _, err := client.Initialize(t.Context()); err != nil {
				t.Fatal(err)
			}
			resp, err := client.NewSessionWithMeta(t.Context(), t.TempDir(), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			model := "new"
			if tc.desired != "" {
				model = "old"
			}
			values := []SessionConfigValue{BooleanSessionConfigValue("flag", false), SelectSessionConfigValue("model", model)}
			got, _, err := client.replayOptions(t.Context(), string(resp.SessionId), resp.ConfigOptions, values, tc.desired)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %s, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil || len(got) != 2 || got[0].Value != "new" || got[1].BoolValue == nil || *got[1].BoolValue {
				t.Fatalf("replay: %v %v", got, err)
			}
		})
	}
}

func TestInitializeBooleanCapability(t *testing.T) {
	var buf bytes.Buffer
	p := []byte(`{"method":"initialize","params":{"clientCapabilities":{"fs":{}}}}`)
	n, err := (capabilityWriter{&buf}).Write(p)
	if n != len(p) || err != nil || !strings.Contains(buf.String(), `"boolean":{}`) || !strings.Contains(buf.String(), `"fs":{}`) {
		t.Fatalf("write: %s %v", buf.String(), err)
	}
}
