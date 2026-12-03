package bitfab

import (
	"context"
	"io"
)

// ScenarioRegistry is the replay registry, under a name for running scenarios.
// It is the same type, so a registry built under either name works with
// RunReplayCLI and RunScenarioCLI.
type ScenarioRegistry = ReplayRegistry

// NewScenarioRegistry creates an empty project registry. It is NewReplayRegistry
// under a name for running scenarios.
func NewScenarioRegistry() *ScenarioRegistry {
	return NewReplayRegistry()
}

// RunScenarioCLI is RunReplayCLI under a name for running scenarios: it takes
// the same arguments and flags and returns the same result.
func RunScenarioCLI(ctx context.Context, registry *ScenarioRegistry, args []string, stdout, stderr io.Writer) (any, error) {
	return RunReplayCLI(ctx, registry, args, stdout, stderr)
}

// RunScenario runs a trace function's scenarios. It is Replay under a name for
// running scenarios: the same arguments, result, and errors.
func (c *Client) RunScenario(
	ctx context.Context,
	traceFunctionKey string,
	fn any,
	options *ReplayOptions,
) (ReplayResult, error) {
	return c.Replay(ctx, traceFunctionKey, fn, options)
}

// RunScenario runs this Function's scenarios. It is Function.Replay under a
// name for running scenarios: the same arguments, result, and errors.
func (f *Function) RunScenario(ctx context.Context, fn any, options *ReplayOptions) (ReplayResult, error) {
	return f.Replay(ctx, fn, options)
}
