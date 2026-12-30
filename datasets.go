package bitfab

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

// Dataset is a named bucket of traces scoped to one trace function.
// Experiments run against it.
type Dataset struct {
	ID               string  `json:"id"`
	TraceFunctionKey string  `json:"traceFunctionKey"`
	Name             string  `json:"name"`
	Description      *string `json:"description"`
	TraceCount       int     `json:"traceCount"`
	CreatedAt        string  `json:"createdAt"`
	UpdatedAt        string  `json:"updatedAt"`
	// Golden is true when the dataset is marked golden for the whole
	// organization as a trusted reference set, which lists it first in the
	// Bitfab app, and false otherwise.
	Golden bool `json:"golden"`
	// Archived is true when the dataset is archived, which hides it from the
	// Bitfab app's dataset list and from List unless IncludeArchived is set,
	// and false otherwise.
	Archived bool `json:"archived"`
}

// SaveDatasetParams names the dataset to create or update. An empty
// Description leaves an existing description untouched unless ClearDescription
// is true, which sends an explicit empty description. Setting a nonempty
// Description together with ClearDescription is rejected.
type SaveDatasetParams struct {
	TraceFunctionKey string
	Name             string
	Description      string
	ClearDescription bool
	// Golden marks the dataset as golden for the whole organization when it
	// points to true and unmarks it when it points to false. Nil leaves it as
	// it is.
	Golden *bool
	// Archived archives the dataset when it points to true and unarchives it
	// when it points to false. Nil leaves it as it is.
	Archived *bool
}

// UpdateDatasetParams changes an existing dataset in place. An empty Name
// leaves the name untouched. An empty Description leaves the description
// untouched unless ClearDescription is true, which sends an explicit empty
// description. Setting a nonempty Description together with ClearDescription
// is rejected, as is leaving every field at its zero value.
type UpdateDatasetParams struct {
	Name             string
	Description      string
	ClearDescription bool
	// Golden marks the dataset as golden for the whole organization when it
	// points to true and unmarks it when it points to false. Nil leaves it as
	// it is.
	Golden *bool
	// Archived archives the dataset when it points to true and unarchives it
	// when it points to false. Nil leaves it as it is.
	Archived *bool
}

// SaveDatasetResult reports whether Save created the dataset or updated an
// existing one.
type SaveDatasetResult struct {
	Dataset Dataset `json:"dataset"`
	Created bool    `json:"created"`
}

// ListDatasetsParams scopes List to one trace function when TraceFunctionKey
// is set; the zero value lists every unarchived dataset in the organization.
type ListDatasetsParams struct {
	TraceFunctionKey string
	// IncludeArchived also returns archived datasets when true. False leaves
	// them out.
	IncludeArchived bool
}

// DatasetTraceIDs is the membership of a dataset.
type DatasetTraceIDs struct {
	DatasetID string   `json:"datasetId"`
	TraceIDs  []string `json:"traceIds"`
}

// DatasetTraceAssertions is one dataset trace's assertions: what
// Traces.GetAssertions returns for that trace, plus the TraceID they belong to.
type DatasetTraceAssertions struct {
	TraceID string `json:"traceId"`
	TraceAssertionsResult
}

// AddDatasetTracesResult reports partial acceptance of an AddTraces call.
type AddDatasetTracesResult struct {
	Dataset                Dataset  `json:"dataset"`
	AddedTraceIDs          []string `json:"addedTraceIds"`
	AlreadyPresentTraceIDs []string `json:"alreadyPresentTraceIds"`
	SkippedTraceIDs        []string `json:"skippedTraceIds"`
}

// RemoveDatasetTracesResult reports which traces left the dataset.
type RemoveDatasetTracesResult struct {
	Dataset            Dataset  `json:"dataset"`
	RemovedTraceIDs    []string `json:"removedTraceIds"`
	NotPresentTraceIDs []string `json:"notPresentTraceIds"`
}

// DatasetsClient creates, reads, and modifies datasets for the authenticated
// organization, the same operations the Bitfab MCP dataset tools expose to a
// coding agent. Reach it as Client.Datasets.
type DatasetsClient struct {
	httpClient *httpClient
}

func datasetPath(datasetID, suffix string) string {
	return "/api/sdk/datasets/" + url.PathEscape(datasetID) + suffix
}

func decodeDatasetResponse(response map[string]any, target any) error {
	encoded, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("bitfab: decode dataset response: %w", err)
	}
	if err := json.Unmarshal(encoded, target); err != nil {
		return fmt.Errorf("bitfab: decode dataset response: %w", err)
	}
	return nil
}

func (d *DatasetsClient) post(ctx context.Context, endpoint string, payload map[string]any, target any) error {
	response, err := d.httpClient.request(ctx, endpoint, payload, 0)
	if err != nil {
		return err
	}
	return decodeDatasetResponse(response, target)
}

// Save creates a dataset, or updates the one already named this way under the
// same trace function. The result reports which happened.
func (d *DatasetsClient) Save(ctx context.Context, params SaveDatasetParams) (*SaveDatasetResult, error) {
	if params.ClearDescription && params.Description != "" {
		return nil, fmt.Errorf("bitfab: cannot set Description and ClearDescription together")
	}
	payload := map[string]any{
		"traceFunctionKey": params.TraceFunctionKey,
		"name":             params.Name,
	}
	if params.Description != "" || params.ClearDescription {
		payload["description"] = params.Description
	}
	if params.Golden != nil {
		payload["golden"] = *params.Golden
	}
	if params.Archived != nil {
		payload["archived"] = *params.Archived
	}
	var result SaveDatasetResult
	if err := d.post(ctx, "/api/sdk/datasets", payload, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// List returns the organization's datasets, scoped to one trace function
// when params.TraceFunctionKey is set. Archived datasets are left out unless
// params.IncludeArchived is true. Fetches all pages automatically.
func (d *DatasetsClient) List(ctx context.Context, params ListDatasetsParams) ([]Dataset, error) {
	query := url.Values{"limit": {"100"}}
	if params.TraceFunctionKey != "" {
		query.Set("traceFunctionKey", params.TraceFunctionKey)
	}
	if params.IncludeArchived {
		query.Set("includeArchived", "true")
	}
	datasets := make([]Dataset, 0)
	for {
		var response struct {
			Datasets   []Dataset `json:"datasets"`
			NextCursor *string   `json:"nextCursor"`
		}
		if err := d.httpClient.get(ctx, "/api/sdk/datasets?"+query.Encode(), &response); err != nil {
			return nil, err
		}
		datasets = append(datasets, response.Datasets...)
		if response.NextCursor == nil {
			return datasets, nil
		}
		query.Set("cursor", *response.NextCursor)
	}
}

// Get fetches one dataset by id. A dataset outside this organization fails
// with a 404.
func (d *DatasetsClient) Get(ctx context.Context, datasetID string) (*Dataset, error) {
	var response struct {
		Dataset Dataset `json:"dataset"`
	}
	if err := d.httpClient.get(ctx, datasetPath(datasetID, ""), &response); err != nil {
		return nil, err
	}
	return &response.Dataset, nil
}

// Update renames a dataset, changes its description, or marks it golden or
// archived, keeping its id and traces. A blank name, or a name already used by another dataset on the
// same trace function, fails with a 400. A dataset outside this organization
// fails with a 404.
func (d *DatasetsClient) Update(ctx context.Context, datasetID string, params UpdateDatasetParams) (*Dataset, error) {
	if params.ClearDescription && params.Description != "" {
		return nil, fmt.Errorf("bitfab: cannot set Description and ClearDescription together")
	}
	payload := map[string]any{}
	if params.Name != "" {
		payload["name"] = params.Name
	}
	if params.Description != "" || params.ClearDescription {
		payload["description"] = params.Description
	}
	if params.Golden != nil {
		payload["golden"] = *params.Golden
	}
	if params.Archived != nil {
		payload["archived"] = *params.Archived
	}
	if len(payload) == 0 {
		return nil, fmt.Errorf("bitfab: provide Name, Description, Golden, and/or Archived to update")
	}
	var response struct {
		Dataset Dataset `json:"dataset"`
	}
	if err := d.httpClient.requestMethodInto(ctx, http.MethodPatch, datasetPath(datasetID, ""), payload, &response); err != nil {
		return nil, err
	}
	return &response.Dataset, nil
}

// ListTraces returns the ids of every trace in the dataset, the same
// membership a run with DatasetID selects. Fetches all pages automatically.
func (d *DatasetsClient) ListTraces(ctx context.Context, datasetID string) (*DatasetTraceIDs, error) {
	result := DatasetTraceIDs{TraceIDs: make([]string, 0)}
	query := url.Values{"limit": {"100"}}
	for {
		var page struct {
			DatasetTraceIDs
			NextCursor *string `json:"nextCursor"`
		}
		if err := d.httpClient.get(ctx, datasetPath(datasetID, "/traces")+"?"+query.Encode(), &page); err != nil {
			return nil, err
		}
		result.DatasetID = page.DatasetID
		result.TraceIDs = append(result.TraceIDs, page.TraceIDs...)
		if page.NextCursor == nil {
			return &result, nil
		}
		query.Set("cursor", *page.NextCursor)
	}
}

// GetAssertions returns every assertion on the dataset's traces, with one
// entry per trace in the order ListTraces returns them, including traces with
// none. Each entry is what Traces.GetAssertions returns for that trace plus its
// TraceID: draft, confirmed, and rejected assertions alike, with or without a
// category. Reads 100 traces per request and fetches every page.
func (d *DatasetsClient) GetAssertions(ctx context.Context, datasetID string) ([]DatasetTraceAssertions, error) {
	traces := make([]DatasetTraceAssertions, 0)
	query := url.Values{"limit": {"100"}}
	for {
		var page struct {
			Traces     []DatasetTraceAssertions `json:"traces"`
			NextCursor *string                  `json:"nextCursor"`
		}
		if err := d.httpClient.get(ctx, datasetPath(datasetID, "/assertions")+"?"+query.Encode(), &page); err != nil {
			return nil, err
		}
		traces = append(traces, page.Traces...)
		if page.NextCursor == nil {
			return traces, nil
		}
		query.Set("cursor", *page.NextCursor)
	}
}

// AddTraces adds traces to the dataset (1 to 100 ids per call). Traces outside
// the organization or under another trace function are reported in
// SkippedTraceIDs rather than failing the call.
func (d *DatasetsClient) AddTraces(ctx context.Context, datasetID string, traceIDs []string) (*AddDatasetTracesResult, error) {
	var result AddDatasetTracesResult
	if err := d.post(ctx, datasetPath(datasetID, "/traces"), map[string]any{"traceIds": traceIDs}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// RemoveTraces removes traces from the dataset. The traces themselves are
// never deleted.
func (d *DatasetsClient) RemoveTraces(ctx context.Context, datasetID string, traceIDs []string) (*RemoveDatasetTracesResult, error) {
	var result RemoveDatasetTracesResult
	if err := d.post(ctx, datasetPath(datasetID, "/removeTraces"), map[string]any{"traceIds": traceIDs}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}
