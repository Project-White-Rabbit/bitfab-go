package bitfab

// TODO: Ankur => rename invariants to behaviors here and on the route when the product does

import (
	"context"
	"fmt"
	"net/url"
)

const invariantsPath = "/api/sdk/invariants"

// Invariant is an expected behavior of one trace function: what should or
// should not happen whenever a run of it is in a given situation.
type Invariant struct {
	ID               string `json:"id"`
	TraceFunctionKey string `json:"traceFunctionKey"`
	// Input is the situation a run is in, such as "A client asks to move a
	// scheduled call." It is nil only on an invariant saved before invariants
	// had two parts.
	Input *string `json:"input"`
	// ExpectedOutcome is what should or should not happen in that situation,
	// such as "Proposes two new times."
	ExpectedOutcome string `json:"expectedOutcome"`
	CreatedAt       string `json:"createdAt"`
	UpdatedAt       string `json:"updatedAt"`
}

// SaveInvariantParams creates an invariant or updates ID in place.
// Parts left empty are not sent, so an edit keeps them as they are.
type SaveInvariantParams struct {
	// ID edits that invariant. Leave it empty to create one.
	ID string
	// TraceFunctionKey is the trace function the invariant belongs to. It is
	// always required.
	TraceFunctionKey string
	// Input is the situation a run is in, such as "A client asks to move a
	// scheduled call." It is required to create.
	Input string
	// ExpectedOutcome is what should or should not happen in that situation,
	// such as "Proposes two new times." It is required to create.
	ExpectedOutcome string
}

// InvariantsClient manages the expected behaviors of trace functions.
type InvariantsClient struct {
	httpClient *httpClient
}

// Save creates an invariant or updates ID in place, and returns it as stored.
//
// Without ID, both Input and ExpectedOutcome are required. With ID, only the
// parts that are set change. A missing TraceFunctionKey, or a create missing
// either part, is refused before any request is sent.
func (i *InvariantsClient) Save(ctx context.Context, params SaveInvariantParams) (*Invariant, error) {
	if params.TraceFunctionKey == "" {
		return nil, fmt.Errorf("bitfab: saving an invariant needs TraceFunctionKey")
	}
	if params.ID == "" && (params.Input == "" || params.ExpectedOutcome == "") {
		return nil, fmt.Errorf("bitfab: creating an invariant needs Input and ExpectedOutcome, pass ID to edit one")
	}
	if params.ID != "" && params.Input == "" && params.ExpectedOutcome == "" {
		return nil, fmt.Errorf("bitfab: editing an invariant needs Input, ExpectedOutcome, or both")
	}
	payload := map[string]any{"traceFunctionKey": params.TraceFunctionKey}
	if params.ID != "" {
		payload["id"] = params.ID
	}
	if params.Input != "" {
		payload["input"] = params.Input
	}
	if params.ExpectedOutcome != "" {
		payload["expectedOutcome"] = params.ExpectedOutcome
	}
	var response struct {
		Invariant Invariant `json:"invariant"`
	}
	if err := i.httpClient.requestInto(ctx, invariantsPath, payload, &response); err != nil {
		return nil, err
	}
	return &response.Invariant, nil
}

// List returns the invariants of the trace function traceFunctionKey, newest
// first and at most the newest 200, leaving out archived ones. An empty key is refused before any request is sent.
func (i *InvariantsClient) List(ctx context.Context, traceFunctionKey string) ([]Invariant, error) {
	if traceFunctionKey == "" {
		return nil, fmt.Errorf("bitfab: listing invariants needs a trace function key")
	}
	query := url.Values{"traceFunctionKey": {traceFunctionKey}}
	var response struct {
		Invariants []Invariant `json:"invariants"`
	}
	if err := i.httpClient.get(ctx, invariantsPath+"?"+query.Encode(), &response); err != nil {
		return nil, err
	}
	return response.Invariants, nil
}
