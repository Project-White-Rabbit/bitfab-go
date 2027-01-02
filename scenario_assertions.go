package bitfab

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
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

// AssertionSort is the order Assertions.List returns assertions in.
type AssertionSort string

const (
	// AssertionSortNewest lists the newest assertions first. It is the default.
	AssertionSortNewest AssertionSort = "newest"
	// AssertionSortLeastJitter lists the assertions whose attempts agree most
	// often first, and those with nothing to compare last.
	AssertionSortLeastJitter AssertionSort = "least_jitter"
	// AssertionSortMostJitter lists the assertions whose attempts agree least
	// often first, and those with nothing to compare last.
	AssertionSortMostJitter AssertionSort = "most_jitter"
)

// AssertionJitter is how often an assertion got both a pass and a fail across
// the attempts of one experiment, over its latest 10 experiments with several
// attempts. It is counted in the background, a few minutes after an
// experiment's verdicts arrive.
type AssertionJitter struct {
	// Experiments gave the assertion a verdict on two or more attempts, 10 at
	// most.
	Experiments int `json:"experiments"`
	// DifferingExperiments of those gave it both a pass and a fail.
	DifferingExperiments int `json:"differingExperiments"`
}

// ListedAssertion is an assertion returned by Assertions.List, with its jitter.
type ListedAssertion struct {
	TraceAssertion
	Jitter AssertionJitter `json:"jitter"`
}

// UnmarshalJSON reads the assertion and its jitter.
func (listed *ListedAssertion) UnmarshalJSON(data []byte) error {
	var extra struct {
		Jitter AssertionJitter `json:"jitter"`
	}
	if err := json.Unmarshal(data, &extra); err != nil {
		return err
	}
	listed.Jitter = extra.Jitter
	return json.Unmarshal(data, &listed.TraceAssertion)
}

// AssertionPage is one page of assertions. Pass NextCursor back as Cursor while
// HasMore is true.
type AssertionPage struct {
	Assertions []ListedAssertion `json:"assertions"`
	NextCursor *string           `json:"nextCursor"`
	HasMore    bool              `json:"hasMore"`
}

// ListAssertionsParams narrows Assertions.List. Every field is optional.
type ListAssertionsParams struct {
	// Statuses keeps assertions in any of these. Empty means every status.
	Statuses         []AssertionStatus
	TraceFunctionKey string
	// CategoryID can be "unfiled" for assertions in no category.
	CategoryID  string
	InvariantID string
	ScenarioID  string
	// Dirty set to true keeps only the assertions whose scenario or invariant
	// changed after they were written, and false only the others. Nil keeps both.
	Dirty *bool
	// Sort defaults to AssertionSortNewest.
	Sort AssertionSort
	// Limit is 1 to 100. Zero means 25.
	Limit int
	// Cursor is NextCursor from the page before, with the same filters and sort.
	Cursor string
}

func scenarioAssertionsPath(scenarioID, suffix string) string {
	return "/api/sdk/scenarios/" + url.PathEscape(scenarioID) + "/assertions" + suffix
}

// List returns one page of assertions across scenarios matching params, newest
// first unless Sort says otherwise.
func (a *AssertionsClient) List(ctx context.Context, params ListAssertionsParams) (*AssertionPage, error) {
	statuses := make([]string, len(params.Statuses))
	for index, status := range params.Statuses {
		statuses[index] = string(status)
	}
	query := url.Values{}
	for key, value := range map[string]string{
		"statuses":         strings.Join(statuses, ","),
		"traceFunctionKey": params.TraceFunctionKey,
		"categoryId":       params.CategoryID,
		"invariantId":      params.InvariantID,
		"scenarioId":       params.ScenarioID,
		"sort":             string(params.Sort),
		"cursor":           params.Cursor,
	} {
		if value != "" {
			query.Set(key, value)
		}
	}
	if params.Dirty != nil {
		query.Set("dirty", strconv.FormatBool(*params.Dirty))
	}
	if params.Limit != 0 {
		query.Set("limit", strconv.Itoa(params.Limit))
	}
	endpoint := "/api/sdk/assertions"
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	var page AssertionPage
	if err := a.httpClient.get(ctx, endpoint, &page); err != nil {
		return nil, err
	}
	return &page, nil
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
