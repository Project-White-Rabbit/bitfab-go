package bitfab

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type TraceSearchParams struct {
	CallerMetadata map[string]string
	Name           string
	NameContains   string
	// ExperimentID limits results to the replay traces this experiment produced.
	ExperimentID string
	// TraceFunctionKey alone lists that function's traces.
	TraceFunctionKey string
	// CreatedAfter and CreatedBefore bound the trace's creation time, both
	// inclusive, and cannot be the only filter.
	CreatedAfter  *time.Time
	CreatedBefore *time.Time
	Cursor        string
	Limit         int
}

type TraceSearchEntry struct {
	ID               string            `json:"id"`
	TraceFunctionKey *string           `json:"traceFunctionKey"`
	Name             *string           `json:"name"`
	Status           string            `json:"status"`
	CreatedAt        string            `json:"createdAt"`
	CallerMetadata   map[string]string `json:"callerMetadata"`
	// ExperimentID is the experiment that produced this trace, or nil for a captured trace.
	ExperimentID *string `json:"experimentId"`
	// DurationMs is the trace's wall-clock time, or nil when it has no end time.
	DurationMs *int64 `json:"durationMs"`
	// Tokens is the token usage summed across the trace, or nil when none was recorded.
	Tokens *TokenUsage `json:"tokens"`
	// Properties are this trace's properties keyed by property name, empty
	// when none is saved. GetPropertyValues reads each value's kind and options.
	Properties map[string]PropertyValueByName `json:"properties"`
}

type TraceSearchResult struct {
	Traces     []TraceSearchEntry `json:"traces"`
	NextCursor *string            `json:"nextCursor"`
	HasMore    bool               `json:"hasMore"`
}

type TracesClient struct {
	httpClient *httpClient
}

func (t *TracesClient) Search(ctx context.Context, params TraceSearchParams) (*TraceSearchResult, error) {
	payload := map[string]any{}
	if len(params.CallerMetadata) > 0 {
		payload["callerMetadata"] = params.CallerMetadata
	}
	if params.Name != "" {
		payload["name"] = params.Name
	}
	if params.NameContains != "" {
		payload["nameContains"] = params.NameContains
	}
	if params.ExperimentID != "" {
		payload["experimentId"] = params.ExperimentID
	}
	if params.TraceFunctionKey != "" {
		payload["traceFunctionKey"] = params.TraceFunctionKey
	}
	if params.CreatedAfter != nil {
		payload["createdAfter"] = params.CreatedAfter.Format(time.RFC3339Nano)
	}
	if params.CreatedBefore != nil {
		payload["createdBefore"] = params.CreatedBefore.Format(time.RFC3339Nano)
	}
	if params.Cursor != "" {
		payload["cursor"] = params.Cursor
	}
	if params.Limit != 0 {
		payload["limit"] = params.Limit
	}
	response, err := t.httpClient.request(ctx, "/api/sdk/traces/search", payload, 0)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("bitfab: decode trace search response: %w", err)
	}
	var result TraceSearchResult
	if err := json.Unmarshal(encoded, &result); err != nil {
		return nil, fmt.Errorf("bitfab: decode trace search response: %w", err)
	}
	return &result, nil
}
