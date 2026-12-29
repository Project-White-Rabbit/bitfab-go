package bitfab

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func invariantJSON() map[string]any {
	return map[string]any{
		"id": "invariant-1", "traceFunctionKey": "scheduling-agent",
		"input": "A client asks to move a scheduled call.", "expectedOutcome": "Proposes two new times.",
		"createdAt": "2026-12-28T00:00:00Z", "updatedAt": "2026-12-28T01:00:00Z",
	}
}

func wantInvariant() Invariant {
	input := "A client asks to move a scheduled call."
	return Invariant{
		ID: "invariant-1", TraceFunctionKey: "scheduling-agent",
		Input: &input, ExpectedOutcome: "Proposes two new times.",
		CreatedAt: "2026-12-28T00:00:00Z", UpdatedAt: "2026-12-28T01:00:00Z",
	}
}

func TestInvariants_SaveSendsOnlyThePartsSet(t *testing.T) {
	cases := []struct {
		name     string
		params   SaveInvariantParams
		wantBody map[string]any
	}{
		{
			name: "create",
			params: SaveInvariantParams{TraceFunctionKey: "scheduling-agent",
				Input: "A client asks to move a scheduled call.", ExpectedOutcome: "Proposes two new times."},
			wantBody: map[string]any{"traceFunctionKey": "scheduling-agent",
				"input": "A client asks to move a scheduled call.", "expectedOutcome": "Proposes two new times."},
		},
		{
			name:     "edit input",
			params:   SaveInvariantParams{ID: "invariant-1", TraceFunctionKey: "scheduling-agent", Input: "A client cancels."},
			wantBody: map[string]any{"id": "invariant-1", "traceFunctionKey": "scheduling-agent", "input": "A client cancels."},
		},
		{
			name:     "edit expected outcome",
			params:   SaveInvariantParams{ID: "invariant-1", TraceFunctionKey: "scheduling-agent", ExpectedOutcome: "Does not send the email."},
			wantBody: map[string]any{"id": "invariant-1", "traceFunctionKey": "scheduling-agent", "expectedOutcome": "Does not send the email."},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newDatasetsServer(t, func(datasetRequest) any { return map[string]any{"invariant": invariantJSON()} })
			client := NewClient("test-key", WithServiceURL(server.URL))
			saved, err := client.Invariants.Save(context.Background(), tc.params)
			if err != nil || saved == nil || !reflect.DeepEqual(*saved, wantInvariant()) {
				t.Fatalf("Save = %+v, %v", saved, err)
			}
			requests := server.recorded()
			if len(requests) != 1 || requests[0].method != http.MethodPost || requests[0].path != "/api/sdk/invariants" ||
				!reflect.DeepEqual(requests[0].body, tc.wantBody) {
				t.Fatalf("requests = %+v, want body %+v", requests, tc.wantBody)
			}
		})
	}
}

func TestInvariants_ListReadsOneTraceFunctionAndKeepsAMissingInputNil(t *testing.T) {
	withoutInput := invariantJSON()
	withoutInput["id"] = "invariant-2"
	withoutInput["input"] = nil
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"invariants": []any{invariantJSON(), withoutInput}}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	listed, err := client.Invariants.List(context.Background(), "support agent&x=1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	wantWithoutInput := wantInvariant()
	wantWithoutInput.ID = "invariant-2"
	wantWithoutInput.Input = nil
	if !reflect.DeepEqual(listed, []Invariant{wantInvariant(), wantWithoutInput}) {
		t.Fatalf("List = %+v", listed)
	}
	request := server.recorded()[0]
	if request.method != http.MethodGet || request.path != "/api/sdk/invariants" ||
		request.query != "traceFunctionKey=support+agent%26x%3D1" {
		t.Fatalf("request = %+v", request)
	}
}

func TestInvariants_RefusesMissingArgumentsBeforeRequest(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return map[string]any{} })
	client := NewClient("test-key", WithServiceURL(server.URL))
	cases := map[string]struct {
		params SaveInvariantParams
		names  string
	}{
		"create without key":              {SaveInvariantParams{Input: "A client cancels.", ExpectedOutcome: "Confirms."}, "TraceFunctionKey"},
		"edit without key":                {SaveInvariantParams{ID: "invariant-1", Input: "A client cancels."}, "TraceFunctionKey"},
		"create without input":            {SaveInvariantParams{TraceFunctionKey: "scheduling-agent", ExpectedOutcome: "Confirms."}, "Input"},
		"create without expected outcome": {SaveInvariantParams{TraceFunctionKey: "scheduling-agent", Input: "A client cancels."}, "ExpectedOutcome"},
		"edit with neither part":          {SaveInvariantParams{ID: "invariant-1", TraceFunctionKey: "scheduling-agent"}, "editing an invariant"},
	}
	for name, tc := range cases {
		saved, err := client.Invariants.Save(context.Background(), tc.params)
		if err == nil || saved != nil || !strings.HasPrefix(err.Error(), "bitfab: ") || !strings.Contains(err.Error(), tc.names) {
			t.Errorf("%s: saved = %+v, err = %v", name, saved, err)
		}
	}
	if listed, err := client.Invariants.List(context.Background(), ""); err == nil || listed != nil {
		t.Errorf("List without a key = %+v, %v", listed, err)
	}
	if len(server.recorded()) != 0 {
		t.Fatalf("requests = %+v", server.recorded())
	}
}

func TestInvariants_ReturnsTheServersReasonWhenRefused(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"Invariant not found"}`))
	}))
	t.Cleanup(server.Close)
	client := NewClient("test-key", WithServiceURL(server.URL))
	saved, saveErr := client.Invariants.Save(context.Background(), SaveInvariantParams{
		ID: "invariant-1", TraceFunctionKey: "scheduling-agent", Input: "A client cancels.",
	})
	listed, listErr := client.Invariants.List(context.Background(), "scheduling-agent")
	if saved != nil || listed != nil {
		t.Fatalf("saved = %+v, listed = %+v", saved, listed)
	}
	for _, err := range []error{saveErr, listErr} {
		if err == nil || !strings.Contains(err.Error(), "Invariant not found") {
			t.Errorf("err = %v", err)
		}
	}
}
