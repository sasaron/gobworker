package ecsprotect_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/ecsprotect"
	"github.com/sasaron/gobworker/internal/worker"
)

var _ worker.Protector = (*ecsprotect.Protection)(nil)

// agent stands in for the ECS agent: it records the request body and answers enabled.
func agent(t *testing.T, enabled bool, got map[string]any) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/task-protection/v1/state" {
			t.Errorf("request = %s %s, want PUT /task-protection/v1/state", r.Method, r.URL.Path)
		}
		b, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(b, &got); err != nil {
			t.Errorf("can't read the request body: %v", err)
		}
		_, _ = fmt.Fprintf(w, `{"protection":{"ProtectionEnabled":%t}}`, enabled)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Protect rounds the expiry up to minutes and accepts only an enabled answer.
func TestProtection_Protect(t *testing.T) {
	for name, tt := range map[string]struct{ enabled, wantErr bool }{
		"enabled":     {true, false},
		"not enabled": {false, true},
	} {
		t.Run(name, func(t *testing.T) {
			got := map[string]any{}
			srv := agent(t, tt.enabled, got)
			err := ecsprotect.New(srv.URL).Protect(t.Context(), 90*time.Second)
			if (err != nil) != tt.wantErr {
				t.Errorf("Protect() error = %v, wantErr %t", err, tt.wantErr)
			}
			if got["ProtectionEnabled"] != true || got["ExpiresInMinutes"] != float64(2) {
				t.Errorf("request body = %v, want protection for 2 minutes", got)
			}
		})
	}
}

// Unprotect sends no expiry and accepts only a disabled answer.
func TestProtection_Unprotect(t *testing.T) {
	for name, tt := range map[string]struct{ enabled, wantErr bool }{
		"disabled":     {false, false},
		"not disabled": {true, true},
	} {
		t.Run(name, func(t *testing.T) {
			got := map[string]any{}
			srv := agent(t, tt.enabled, got)
			err := ecsprotect.New(srv.URL).Unprotect(t.Context())
			if (err != nil) != tt.wantErr {
				t.Errorf("Unprotect() error = %v, wantErr %t", err, tt.wantErr)
			}
			if _, ok := got["ExpiresInMinutes"]; got["ProtectionEnabled"] != false || ok {
				t.Errorf("request body = %v, want only disabling", got)
			}
		})
	}
}
