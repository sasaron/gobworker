// Package ecsprotect sets Amazon ECS task scale-in protection through the ECS agent endpoint, so a
// task isn't stopped by scale-in while a job runs.
package ecsprotect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

const callTimeout = 10 * time.Second

// Protection is a worker.Protector for the ECS task the process runs in.
type Protection struct {
	client *http.Client
	url    string
}

// New takes the agent URI that ECS sets in ECS_AGENT_URI.
func New(agentURI string) *Protection {
	return &Protection{client: &http.Client{Timeout: callTimeout}, url: agentURI + "/task-protection/v1/state"}
}

// FromEnv returns the protection of this task, or false outside ECS. It returns the interface, so
// that outside ECS Deps.Protector is a nil interface and not a typed nil.
func FromEnv() (worker.Protector, bool) {
	uri := os.Getenv("ECS_AGENT_URI")
	if uri == "" {
		return nil, false
	}
	return New(uri), true
}

type state struct {
	ProtectionEnabled bool `json:"ProtectionEnabled"`
	ExpiresInMinutes  int  `json:"ExpiresInMinutes,omitempty"`
}

type response struct {
	Protection *struct {
		ProtectionEnabled bool `json:"ProtectionEnabled"`
	} `json:"protection"`
	Failure *struct {
		Reason string `json:"Reason"`
	} `json:"failure"`
	Error *struct {
		Code    string `json:"Code"`
		Message string `json:"Message"`
	} `json:"error"`
}

// Bounds of one ECS task protection.
const (
	MinProtect = time.Minute
	MaxProtect = 48 * time.Hour
)

// Limits are the ECS bounds on one protection.
func (p *Protection) Limits() (minimum, maximum time.Duration) {
	return MinProtect, MaxProtect
}

// Protect rounds d up to minutes. Each call sets the expiry anew.
func (p *Protection) Protect(ctx context.Context, d time.Duration) error {
	minutes := int((d + time.Minute - 1) / time.Minute)
	return p.put(ctx, state{ProtectionEnabled: true, ExpiresInMinutes: minutes})
}

// Unprotect ends the task's protection.
func (p *Protection) Unprotect(ctx context.Context) error {
	return p.put(ctx, state{ProtectionEnabled: false})
}

// put checks that the state the agent returns is the one sent.
func (p *Protection) put(ctx context.Context, s state) error {
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, p.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("ecsprotect: can't change task protection: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("ecsprotect: can't read the response: %w", err)
	}
	var r response
	if err := json.Unmarshal(b, &r); err != nil {
		return fmt.Errorf("ecsprotect: can't read the response (%d): %w", res.StatusCode, err)
	}
	switch {
	case r.Failure != nil:
		return fmt.Errorf("ecsprotect: task protection refused: %s", r.Failure.Reason)
	case r.Error != nil:
		return fmt.Errorf("ecsprotect: task protection failed: %s: %s", r.Error.Code, r.Error.Message)
	case r.Protection == nil:
		return fmt.Errorf("ecsprotect: response has no protection (%d)", res.StatusCode)
	case r.Protection.ProtectionEnabled != s.ProtectionEnabled:
		return errors.New("ecsprotect: task protection differs from the request")
	}
	return nil
}
