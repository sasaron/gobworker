// Package ecsprotect sets Amazon ECS task scale-in protection through the ECS agent endpoint, so a
// task isn't stopped by scale-in while a job runs.
package ecsprotect

import (
	"github.com/sasaron/gobworker/internal/ecsprotect"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

// Bounds of one ECS task protection.
const (
	MinProtect = ecsprotect.MinProtect
	MaxProtect = ecsprotect.MaxProtect
)

// FromEnv returns the protector of the ECS task the process runs in, or a nil Protector and false
// outside ECS. It sets protection through the agent URI that ECS sets in ECS_AGENT_URI.
func FromEnv() (gobworker.Protector, bool) { return ecsprotect.FromEnv() }
