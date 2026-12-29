package bitfab

import (
	"context"
	"net/url"
)

// AssertionsClient reads and writes the assertions on scenarios. Reach it
// through Client.Assertions.
type AssertionsClient struct {
	httpClient *httpClient
}

// ScenarioAssertionsResult is a scenario's assertions and the run they are
// written against.
type ScenarioAssertionsResult struct {
	ScenarioID string `json:"scenarioId"`
	// TraceID is the run the scenario's assertions are written against, or nil
	// when the scenario has not run yet.
	TraceID    *string          `json:"traceId"`
	Assertions []TraceAssertion `json:"assertions"`
}

// ScenarioAssertionsUpdate is one scenario's assertions in a batch save.
type ScenarioAssertionsUpdate struct {
	ScenarioID string
	Assertions []SaveAssertion
}

// SaveScenarioAssertionsParams saves assertions on one scenario. Source defaults to agent.
type SaveScenarioAssertionsParams struct {
	ScenarioID string
	Assertions []SaveAssertion
	Source     TraceAssertionSource
	// SkipGuidedRewrite saves each assertion's text exactly as sent, with no
	// check. By default Bitfab checks the text against the writing rules
	// in the background after the save and, when it bundles two claims, hides a
	// condition, points at a value instead of stating it, names an id from the
	// recorded run, or cannot be measured, rewrites it in place.
	SkipGuidedRewrite bool
}

// SaveScenarioAssertionsAllParams saves an atomic batch of assertions across
// scenarios. Source defaults to agent.
type SaveScenarioAssertionsAllParams struct {
	Updates []ScenarioAssertionsUpdate
	Source  TraceAssertionSource
	// SkipGuidedRewrite saves each assertion's text exactly as sent, with no
	// check. By default Bitfab checks the text against the writing rules
	// in the background after the save and, when it bundles two claims, hides a
	// condition, points at a value instead of stating it, names an id from the
	// recorded run, or cannot be measured, rewrites it in place.
	SkipGuidedRewrite bool
}

// ArchiveScenarioAssertionsParams retires a scenario's assertions by ID without deleting them.
type ArchiveScenarioAssertionsParams struct {
	ScenarioID   string
	AssertionIDs []string
}

func scenarioAssertionsPath(scenarioID, suffix string) string {
	return "/api/sdk/scenarios/" + url.PathEscape(scenarioID) + "/assertions" + suffix
}

// Get reads the scenario's assertions, each with the latest Rewrite report on its text.
func (a *AssertionsClient) Get(ctx context.Context, scenarioID string) (*ScenarioAssertionsResult, error) {
	var result ScenarioAssertionsResult
	if err := a.httpClient.get(ctx, scenarioAssertionsPath(scenarioID, ""), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// Save creates or updates assertions on one scenario, as SaveAll describes. A
// new assertion needs the InvariantID it checks, and a scenario that has not
// run yet is refused. Saving assertions yourself will be deprecated soon:
// Bitfab will create them from your invariants and scenarios.
func (a *AssertionsClient) Save(ctx context.Context, params SaveScenarioAssertionsParams) ([]TraceAssertion, error) {
	return a.SaveAll(ctx, SaveScenarioAssertionsAllParams{
		Updates:           []ScenarioAssertionsUpdate{{ScenarioID: params.ScenarioID, Assertions: params.Assertions}},
		Source:            params.Source,
		SkipGuidedRewrite: params.SkipGuidedRewrite,
	})
}

// SaveAll creates or updates assertions on at most 500 scenarios, 50 assertions
// per scenario, and 1000 assertions in total. The server validates and saves
// the whole batch atomically, with the text as sent, and returns the assertions
// in the order sent. An empty update list returns an empty slice without a
// request.
//
// A new assertion needs the InvariantID it checks. The whole batch is refused
// when a scenario is unknown or has not run yet, or when an assertion ID
// belongs to another scenario.
//
// Unless SkipGuidedRewrite is set, each assertion that carries text comes back
// with Rewrite.Status AssertionRewritePending, and Bitfab checks it against the
// writing rules in the background and rewrites it in place when it breaks one,
// usually within a minute. Read the result later with Get, and save each of
// its SeparateAssertions as its own assertion.
//
// Saving assertions yourself will be deprecated soon: Bitfab will create them
// from your invariants and scenarios.
func (a *AssertionsClient) SaveAll(ctx context.Context, params SaveScenarioAssertionsAllParams) ([]TraceAssertion, error) {
	if len(params.Updates) == 0 {
		return []TraceAssertion{}, nil
	}
	updates := make([]map[string]any, 0, len(params.Updates))
	for _, update := range params.Updates {
		assertions, err := assertionPayloads(update.Assertions)
		if err != nil {
			return nil, err
		}
		updates = append(updates, map[string]any{"scenarioId": update.ScenarioID, "assertions": assertions})
	}
	return postAssertionUpdates(ctx, a.httpClient, "/api/sdk/scenarios/assertions", updates, params.Source, params.SkipGuidedRewrite)
}

// Archive hides the specified assertions on the scenario from subsequent reads
// and returns the IDs it archived.
func (a *AssertionsClient) Archive(ctx context.Context, params ArchiveScenarioAssertionsParams) ([]string, error) {
	return postAssertionArchive(ctx, a.httpClient, scenarioAssertionsPath(params.ScenarioID, "/archive"), params.AssertionIDs)
}
