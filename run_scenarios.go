package bitfab

import (
	"context"
	"io"
)

// ScenarioRegistry is a project-owned collection of trace functions that a
// compiled scenario runner command runs scenarios for. ReplayRegistry is its
// deprecated name and the same type, so a registry built under either name
// works with RunScenariosCLI.
type ScenarioRegistry = ReplayRegistry

// NewScenarioRegistry creates an empty project registry.
func NewScenarioRegistry() *ScenarioRegistry {
	return NewReplayRegistry()
}

// RunScenariosCLI executes a compiled project's scenario runner command and
// writes machine-readable results. The first argument selects the pipeline;
// subsequent arguments match the other SDK registry CLIs. RunReplayCLI is its
// deprecated name.
func RunScenariosCLI(ctx context.Context, registry *ScenarioRegistry, args []string, stdout, stderr io.Writer) (any, error) {
	return RunReplayCLI(ctx, registry, args, stdout, stderr)
}

// RunScenarios runs a trace function's scenarios: it fetches recorded traces,
// runs their inputs through fn, and creates an experiment.
//
// fn may optionally take context.Context as its first parameter. Its remaining
// parameters and return values stay fully typed; recorded JSON is decoded into
// those parameter types. A final error return is treated as the item's trace
// error. Each invocation is wrapped in a root Bitfab span under
// traceFunctionKey. Replay is its deprecated name.
func (c *Client) RunScenarios(
	ctx context.Context,
	traceFunctionKey string,
	fn any,
	options *ReplayOptions,
) (ReplayResult, error) {
	return c.Replay(ctx, traceFunctionKey, fn, options)
}

// RunScenarios runs this Function's scenarios through fn. Function.Replay is
// its deprecated name.
func (f *Function) RunScenarios(ctx context.Context, fn any, options *ReplayOptions) (ReplayResult, error) {
	return f.Replay(ctx, fn, options)
}
