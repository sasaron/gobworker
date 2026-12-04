package ecsprotect_test

import (
	"testing"

	"github.com/sasaron/gobworker/pkg/ecsprotect"
)

// Outside ECS there is no agent to protect the task.
func TestFromEnv_NoAgentURI_NotFound(t *testing.T) {
	t.Setenv("ECS_AGENT_URI", "")
	if p, ok := ecsprotect.FromEnv(); ok || p != nil {
		t.Errorf("FromEnv() = %v, %v, want nil, false", p, ok)
	}
}
