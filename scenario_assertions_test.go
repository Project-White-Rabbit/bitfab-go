package bitfab

import (
	"context"
	"net/http"
	"reflect"
	"testing"
)

func TestScenarioAssertions_Save(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		row := rewriteRow("a1", "Lands before 9am", "pending")
		row["scenarioId"] = "scenario-1"
		return map[string]any{"assertions": []any{row}}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	saved, err := client.Assertions.Save(context.Background(), SaveScenarioAssertionsParams{
		ScenarioID: "scenario-1",
		Assertions: []SaveAssertion{{InvariantID: "invariant-1", Assertion: "Lands before 9am"}},
	})
	if err != nil || len(saved) != 1 || saved[0].ID != "a1" {
		t.Fatalf("Save = %+v, %v", saved, err)
	}
	if saved[0].ScenarioID == nil || *saved[0].ScenarioID != "scenario-1" {
		t.Fatalf("ScenarioID = %v", saved[0].ScenarioID)
	}
	if saved[0].Rewrite == nil || saved[0].Rewrite.Status != AssertionRewritePending {
		t.Fatalf("Rewrite = %+v", saved[0].Rewrite)
	}
	requests := server.recorded()
	if len(requests) != 1 || requests[0].method != http.MethodPost || requests[0].path != "/api/sdk/scenarios/assertions" {
		t.Fatalf("requests = %+v", requests)
	}
	want := map[string]any{
		"source":        "agent",
		"guidedRewrite": true,
		"updates": []any{map[string]any{"scenarioId": "scenario-1", "assertions": []any{
			map[string]any{"invariantId": "invariant-1", "assertion": "Lands before 9am"},
		}}},
	}
	if !reflect.DeepEqual(requests[0].body, want) {
		t.Fatalf("body = %#v, want %#v", requests[0].body, want)
	}
}

func TestScenarioAssertions_SaveAll(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"assertions": []any{
			map[string]any{"id": "a1", "traceId": "trace-1", "scenarioId": "scenario-1", "assertion": "Lands before 9am"},
			map[string]any{"id": "a2", "traceId": "trace-2", "scenarioId": nil, "assertion": "Costs under $300"},
		}}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	saved, err := client.Assertions.SaveAll(context.Background(), SaveScenarioAssertionsAllParams{
		Source:            TraceAssertionHuman,
		SkipGuidedRewrite: true,
		Updates: []ScenarioAssertionsUpdate{
			{ScenarioID: "scenario-1", Assertions: []SaveAssertion{{ID: "a1", Assertion: "Lands before 9am", ClearCategoryID: true}}},
			{ScenarioID: "scenario-2", Assertions: []SaveAssertion{{InvariantID: "invariant-2", Assertion: "Costs under $300"}}},
		},
	})
	if err != nil || len(saved) != 2 || saved[0].ID != "a1" || saved[1].ID != "a2" {
		t.Fatalf("SaveAll = %+v, %v", saved, err)
	}
	if saved[0].ScenarioID == nil || *saved[0].ScenarioID != "scenario-1" || saved[1].ScenarioID != nil {
		t.Fatalf("scenario IDs = %v, %v", saved[0].ScenarioID, saved[1].ScenarioID)
	}
	requests := server.recorded()
	if len(requests) != 1 || requests[0].method != http.MethodPost || requests[0].path != "/api/sdk/scenarios/assertions" {
		t.Fatalf("requests = %+v", requests)
	}
	want := map[string]any{
		"source":        "human",
		"guidedRewrite": false,
		"updates": []any{
			map[string]any{"scenarioId": "scenario-1", "assertions": []any{
				map[string]any{"id": "a1", "assertion": "Lands before 9am", "category_id": nil},
			}},
			map[string]any{"scenarioId": "scenario-2", "assertions": []any{
				map[string]any{"invariantId": "invariant-2", "assertion": "Costs under $300"},
			}},
		},
	}
	if !reflect.DeepEqual(requests[0].body, want) {
		t.Fatalf("body = %#v, want %#v", requests[0].body, want)
	}
}

func TestScenarioAssertions_SaveAllEmptyMakesNoRequest(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return map[string]any{} })
	client := NewClient("test-key", WithServiceURL(server.URL))
	saved, err := client.Assertions.SaveAll(context.Background(), SaveScenarioAssertionsAllParams{})
	if err != nil || saved == nil || len(saved) != 0 || len(server.recorded()) != 0 {
		t.Fatalf("SaveAll = %#v, %v, requests = %+v", saved, err, server.recorded())
	}
}

func TestScenarioAssertions_Get(t *testing.T) {
	var traceID any = "trace-1"
	server := newDatasetsServer(t, func(datasetRequest) any {
		row := rewriteRow("a1", "Lands before 9am", "rewritten")
		row["scenarioId"] = "scenario-1"
		return map[string]any{"scenarioId": "scenario-1", "traceId": traceID, "assertions": []any{row}}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	read, err := client.Assertions.Get(context.Background(), "scenario-1")
	if err != nil || read.ScenarioID != "scenario-1" || read.TraceID == nil || *read.TraceID != "trace-1" {
		t.Fatalf("Get = %+v, %v", read, err)
	}
	if len(read.Assertions) != 1 || read.Assertions[0].Rewrite == nil || read.Assertions[0].Rewrite.Status != AssertionRewriteRewritten {
		t.Fatalf("assertions = %+v", read.Assertions)
	}
	traceID = nil
	notRun, err := client.Assertions.Get(context.Background(), "scenario-1")
	if err != nil || notRun.TraceID != nil {
		t.Fatalf("Get = %+v, %v", notRun, err)
	}
	request := server.recorded()[0]
	if request.method != http.MethodGet || request.path != "/api/sdk/scenarios/scenario-1/assertions" {
		t.Fatalf("request = %+v", request)
	}
	if scenarioAssertionsPath("a/b", "") != "/api/sdk/scenarios/a%2Fb/assertions" {
		t.Fatal("scenario ID was not escaped")
	}
}

func TestScenarioAssertions_Archive(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"archived": []string{"a1"}}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	archived, err := client.Assertions.Archive(context.Background(), ArchiveScenarioAssertionsParams{
		ScenarioID: "scenario-1", AssertionIDs: []string{"a1"},
	})
	if err != nil || !reflect.DeepEqual(archived, []string{"a1"}) {
		t.Fatalf("Archive = %+v, %v", archived, err)
	}
	request := server.recorded()[0]
	if request.method != http.MethodPost || request.path != "/api/sdk/scenarios/scenario-1/assertions/archive" ||
		!reflect.DeepEqual(request.body, map[string]any{"assertionIds": []any{"a1"}}) {
		t.Fatalf("request = %+v", request)
	}
}

func TestScenarioAssertions_List(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{
			"assertions": []any{map[string]any{
				"id": "a1", "assertion": "Books once", "category_id": "c1",
				"jitter": map[string]any{
					"experiments": 8, "differingExperiments": 3,
				},
			}},
			"nextCursor": "next", "hasMore": true,
		}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	dirty := false
	page, err := client.Assertions.List(context.Background(), ListAssertionsParams{
		Statuses:         []AssertionStatus{AssertionStatusDraft, AssertionStatusConfirmed},
		TraceFunctionKey: "book flight",
		Dirty:            &dirty,
		Sort:             AssertionSortLeastJitter,
		Limit:            10,
		Cursor:           "abc",
	})
	if err != nil || !page.HasMore || page.NextCursor == nil || *page.NextCursor != "next" || len(page.Assertions) != 1 {
		t.Fatalf("List = %+v, %v", page, err)
	}
	listed := page.Assertions[0]
	if listed.ID != "a1" || listed.CategoryID == nil || *listed.CategoryID != "c1" ||
		listed.Jitter.Experiments != 8 || listed.Jitter.DifferingExperiments != 3 {
		t.Fatalf("listed = %+v", listed)
	}
	if _, err := client.Assertions.List(context.Background(), ListAssertionsParams{}); err != nil {
		t.Fatal(err)
	}
	requests := server.recorded()
	want := "cursor=abc&dirty=false&limit=10&sort=least_jitter&statuses=draft%2Cconfirmed&traceFunctionKey=book+flight"
	if requests[0].path != "/api/sdk/assertions" || requests[0].query != want || requests[1].query != "" {
		t.Fatalf("requests = %+v", requests)
	}
}
