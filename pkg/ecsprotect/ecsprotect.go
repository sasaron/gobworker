// Package ecsprotect sets Amazon ECS task scale-in protection through the ECS agent endpoint, so a
// task isn't stopped by scale-in while a job runs. The types here are aliases of the types in
// internal/ecsprotect, which document their methods.
package ecsprotect

import "github.com/sasaron/gobworker/internal/ecsprotect"

// Bounds of one ECS task protection.
const (
	MinProtect = ecsprotect.MinProtect
	MaxProtect = ecsprotect.MaxProtect
)

// Protection is a gobworker.Protector for the ECS task the process runs in.
type Protection = ecsprotect.Protection

// FromEnv returns the protection of this task, or false outside ECS.
func FromEnv() (*Protection, bool) { return ecsprotect.FromEnv() }
