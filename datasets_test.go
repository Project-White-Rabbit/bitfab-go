package bitfab

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const testDatasetID = "11111111-1111-4111-8111-111111111111"

func testDataset() map[string]any {
	return map[string]any{
		"id":               testDatasetID,
		"traceFunctionKey": "checkout-agent",
		"name":             "Refund failures",
		"description":      nil,
		"traceCount":       2,
		"graders":          []any{},
		"createdAt":        "2026-08-30T00:00:00.000Z",
		"updatedAt":        "2026-08-30T00:00:00.000Z",
	}
}

func testRerun(status string) map[string]any {
	var result any
	if status == "completed" {
		result = map[string]any{"tracesGraded": 2, "gradersRun": 1}
	}
	return map[string]any{
		"id":        "22222222-2222-4222-8222-222222222222",
		"status":    status,
		"graderIds": []string{"33333333-3333-4333-8333-333333333333"},
		"progress":  nil,
		"result":    result,
		"error":     nil,
		"createdAt": "2026-08-30T00:00:00.000Z",
		"updatedAt": "2026-08-30T00:00:00.000Z",
	}
}

type datasetRequest struct {
	method string
	path   string
	query  string
	body   map[string]any
}

type datasetsServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []datasetRequest
	respond  func(r datasetRequest) any
}

func newDatasetsServer(t *testing.T, respond func(r datasetRequest) any) *datasetsServer {
	t.Helper()
	s := &datasetsServer{respond: respond}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("Authorization = %q, want Bearer test-key", r.Header.Get("Authorization"))
		}
		rec := datasetRequest{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery}
		if r.Method == http.MethodPost || r.Method == http.MethodPatch {
			_ = json.NewDecoder(r.Body).Decode(&rec.body)
		}
		s.mu.Lock()
		s.requests = append(s.requests, rec)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.respond(rec))
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *datasetsServer) recorded() []datasetRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]datasetRequest(nil), s.requests...)
}

func TestDatasets_ExposedOnClient(t *testing.T) {
	client := NewClient("test-key")
	if client.Datasets == nil {
		t.Fatal("client.Datasets is nil")
	}
}

func TestDatasets_SaveOmitsEmptyDescription(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"dataset": testDataset(), "created": true}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	result, err := client.Datasets.Save(context.Background(), SaveDatasetParams{
		TraceFunctionKey: "checkout-agent",
		Name:             "Refund failures",
	})
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if !result.Created || result.Dataset.ID != testDatasetID {
		t.Errorf("result = %+v", result)
	}
	req := server.recorded()[0]
	if req.method != http.MethodPost || req.path != "/api/sdk/datasets" {
		t.Errorf("request = %s %s", req.method, req.path)
	}
	if _, present := req.body["description"]; present {
		t.Errorf("description must be omitted, body = %v", req.body)
	}
	if req.body["traceFunctionKey"] != "checkout-agent" || req.body["name"] != "Refund failures" {
		t.Errorf("body = %v", req.body)
	}
}

func TestDatasets_SaveClearsDescriptionExplicitly(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		dataset := testDataset()
		dataset["description"] = ""
		return map[string]any{"dataset": dataset, "created": false}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Datasets.Save(context.Background(), SaveDatasetParams{
		TraceFunctionKey: "checkout-agent", Name: "Refund failures", ClearDescription: true,
	})
	if err != nil || result.Created || result.Dataset.Description == nil || *result.Dataset.Description != "" {
		t.Fatalf("Save = %+v, %v", result, err)
	}
	if value, present := server.recorded()[0].body["description"]; !present || value != "" {
		t.Fatalf("description = %v, present = %t", value, present)
	}
	_, err = client.Datasets.Save(context.Background(), SaveDatasetParams{
		TraceFunctionKey: "checkout-agent", Name: "Refund failures", Description: "new", ClearDescription: true,
	})
	if err == nil || len(server.recorded()) != 1 {
		t.Fatalf("conflicting description accepted: %v", err)
	}
}

func TestDatasets_UpdateSendsOnlyGivenFields(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		dataset := testDataset()
		if name, ok := r.body["name"].(string); ok {
			dataset["name"] = name
		}
		if description, ok := r.body["description"]; ok {
			dataset["description"] = description
		}
		return map[string]any{"dataset": dataset}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	renamed, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Name: "Refund regressions"})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if renamed.ID != testDatasetID || renamed.Name != "Refund regressions" {
		t.Errorf("dataset = %+v", renamed)
	}
	req := server.recorded()[0]
	if req.method != http.MethodPatch || req.path != "/api/sdk/datasets/"+testDatasetID {
		t.Errorf("request = %s %s", req.method, req.path)
	}
	if len(req.body) != 1 || req.body["name"] != "Refund regressions" {
		t.Errorf("body = %v", req.body)
	}

	described, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Description: "Refunds the agent got wrong"})
	if err != nil || described.Description == nil || *described.Description != "Refunds the agent got wrong" {
		t.Fatalf("Update = %+v, %v", described, err)
	}
	if body := server.recorded()[1].body; len(body) != 1 || body["description"] != "Refunds the agent got wrong" {
		t.Errorf("body = %v", body)
	}
}

func TestDatasets_UpdateClearsDescriptionExplicitly(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		dataset := testDataset()
		dataset["description"] = ""
		return map[string]any{"dataset": dataset}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	updated, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{ClearDescription: true})
	if err != nil || updated.Description == nil || *updated.Description != "" {
		t.Fatalf("Update = %+v, %v", updated, err)
	}
	body := server.recorded()[0].body
	if value, present := body["description"]; !present || value != "" {
		t.Fatalf("description = %v, present = %t", value, present)
	}
	if _, present := body["name"]; present {
		t.Errorf("name must be omitted, body = %v", body)
	}
}

func TestDatasets_UpdateRejectsWithoutRequest(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"dataset": testDataset()}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	_, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{})
	if err == nil || !strings.Contains(err.Error(), "provide Name, Description, Golden, and/or Archived") {
		t.Fatalf("empty params error = %v", err)
	}
	_, err = client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Description: "new", ClearDescription: true})
	if err == nil {
		t.Fatal("conflicting description accepted")
	}
	if got := len(server.recorded()); got != 0 {
		t.Fatalf("requests = %d, want 0", got)
	}
}

func TestDatasets_UpdateSendsGoldenAlone(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		dataset := testDataset()
		dataset["golden"] = r.body["golden"]
		return map[string]any{"dataset": dataset}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	golden := true
	updated, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Golden: &golden})
	if err != nil || !updated.Golden {
		t.Fatalf("Update = %+v, %v", updated, err)
	}
	if body := server.recorded()[0].body; len(body) != 1 || body["golden"] != true {
		t.Errorf("body = %v", body)
	}
}

func TestDatasets_SaveSendsGoldenOnlyWhenSet(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		dataset := testDataset()
		if golden, ok := r.body["golden"].(bool); ok {
			dataset["golden"] = golden
		}
		return map[string]any{"dataset": dataset, "created": false}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	mark, unmark := true, false
	cases := []struct {
		name    string
		golden  *bool
		present bool
		want    bool
	}{
		{"nil omits golden", nil, false, false},
		{"true marks golden", &mark, true, true},
		{"false unmarks golden", &unmark, true, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := client.Datasets.Save(context.Background(), SaveDatasetParams{
				TraceFunctionKey: "checkout-agent", Name: "Refund failures", Golden: tc.golden,
			})
			if err != nil {
				t.Fatalf("Save: %v", err)
			}
			value, present := server.recorded()[i].body["golden"]
			if present != tc.present {
				t.Fatalf("golden present = %t, want %t, body = %v", present, tc.present, server.recorded()[i].body)
			}
			if present && value != tc.want {
				t.Errorf("golden = %v, want %t", value, tc.want)
			}
			if result.Dataset.Golden != tc.want {
				t.Errorf("Dataset.Golden = %t, want %t", result.Dataset.Golden, tc.want)
			}
		})
	}
}

func TestDatasets_GoldenDecodesAndDefaultsToFalse(t *testing.T) {
	var decoded struct {
		Datasets []Dataset `json:"datasets"`
	}
	golden := testDataset()
	golden["golden"] = true
	encoded, err := json.Marshal(map[string]any{"datasets": []any{golden, testDataset()}})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Datasets[0].Golden || decoded.Datasets[1].Golden {
		t.Errorf("Golden = %t, %t, want true, false", decoded.Datasets[0].Golden, decoded.Datasets[1].Golden)
	}
}

func TestDatasets_UpdateSendsArchivedAlone(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		dataset := testDataset()
		dataset["archived"] = r.body["archived"]
		return map[string]any{"dataset": dataset}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	archive, unarchive := true, false
	archived, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Archived: &archive})
	if err != nil || !archived.Archived {
		t.Fatalf("Update = %+v, %v", archived, err)
	}
	if body := server.recorded()[0].body; len(body) != 1 || body["archived"] != true {
		t.Errorf("body = %v", body)
	}
	restored, err := client.Datasets.Update(context.Background(), testDatasetID, UpdateDatasetParams{Archived: &unarchive})
	if err != nil || restored.Archived {
		t.Fatalf("Update = %+v, %v", restored, err)
	}
	if body := server.recorded()[1].body; len(body) != 1 || body["archived"] != false {
		t.Errorf("body = %v", body)
	}
}

func TestDatasets_SaveSendsArchivedOnlyWhenSet(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		dataset := testDataset()
		if archived, ok := r.body["archived"].(bool); ok {
			dataset["archived"] = archived
		}
		return map[string]any{"dataset": dataset, "created": false}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	archive, unarchive := true, false
	cases := []struct {
		name     string
		archived *bool
		present  bool
		want     bool
	}{
		{"nil omits archived", nil, false, false},
		{"true archives", &archive, true, true},
		{"false unarchives", &unarchive, true, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := client.Datasets.Save(context.Background(), SaveDatasetParams{
				TraceFunctionKey: "checkout-agent", Name: "Refund failures", Archived: tc.archived,
			})
			if err != nil {
				t.Fatalf("Save: %v", err)
			}
			value, present := server.recorded()[i].body["archived"]
			if present != tc.present {
				t.Fatalf("archived present = %t, want %t, body = %v", present, tc.present, server.recorded()[i].body)
			}
			if present && value != tc.want {
				t.Errorf("archived = %v, want %t", value, tc.want)
			}
			if result.Dataset.Archived != tc.want {
				t.Errorf("Dataset.Archived = %t, want %t", result.Dataset.Archived, tc.want)
			}
		})
	}
}

func TestDatasets_ArchivedDecodesAndDefaultsToFalse(t *testing.T) {
	var decoded struct {
		Datasets []Dataset `json:"datasets"`
	}
	archived := testDataset()
	archived["archived"] = true
	encoded, err := json.Marshal(map[string]any{"datasets": []any{archived, testDataset()}})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Datasets[0].Archived || decoded.Datasets[1].Archived {
		t.Errorf("Archived = %t, %t, want true, false", decoded.Datasets[0].Archived, decoded.Datasets[1].Archived)
	}
}

func TestDatasets_ListSendsIncludeArchivedOnEveryPage(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		query, _ := url.ParseQuery(r.query)
		dataset := testDataset()
		if query.Get("cursor") == "" {
			dataset["archived"] = true
			return map[string]any{"datasets": []any{dataset}, "nextCursor": "page-2"}
		}
		return map[string]any{"datasets": []any{dataset}, "nextCursor": nil}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	datasets, err := client.Datasets.List(context.Background(), ListDatasetsParams{IncludeArchived: true})
	if err != nil || len(datasets) != 2 || !datasets[0].Archived || datasets[1].Archived {
		t.Fatalf("List = %+v, %v", datasets, err)
	}
	requests := server.recorded()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(requests))
	}
	for i, req := range requests {
		query, _ := url.ParseQuery(req.query)
		if query.Get("includeArchived") != "true" {
			t.Errorf("page %d query = %q, want includeArchived=true", i, req.query)
		}
	}
	if query, _ := url.ParseQuery(requests[1].query); query.Get("cursor") != "page-2" {
		t.Errorf("second page query = %q", requests[1].query)
	}
}

func TestDatasets_ListAndGet(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		if r.path == "/api/sdk/datasets" {
			return map[string]any{"datasets": []any{testDataset()}}
		}
		if r.path == "/api/sdk/datasets/"+testDatasetID+"/traces" {
			return map[string]any{"datasetId": testDatasetID, "traceIds": []string{"a", "b"}}
		}
		return map[string]any{"dataset": testDataset()}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	ctx := context.Background()

	all, err := client.Datasets.List(ctx, ListDatasetsParams{})
	if err != nil || len(all) != 1 || all[0].TraceCount != 2 {
		t.Fatalf("List = %+v, %v", all, err)
	}
	if _, err := client.Datasets.List(ctx, ListDatasetsParams{TraceFunctionKey: "checkout agent"}); err != nil {
		t.Fatalf("List scoped: %v", err)
	}
	got, err := client.Datasets.Get(ctx, testDatasetID)
	if err != nil || got.Name != "Refund failures" || got.Description != nil {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	traces, err := client.Datasets.ListTraces(ctx, testDatasetID)
	if err != nil || len(traces.TraceIDs) != 2 {
		t.Fatalf("ListTraces = %+v, %v", traces, err)
	}

	requests := server.recorded()
	if requests[0].query != "limit=100" {
		t.Errorf("unscoped list query = %q", requests[0].query)
	}
	if requests[1].query != "limit=100&traceFunctionKey=checkout+agent" {
		t.Errorf("scoped list query = %q", requests[1].query)
	}
	if requests[2].path != "/api/sdk/datasets/"+testDatasetID {
		t.Errorf("get path = %q", requests[2].path)
	}
}

func TestDatasets_MembershipAndGraderEndpoints(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{
			"dataset":       testDataset(),
			"addedTraceIds": []string{"t1"},
		}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	ctx := context.Background()

	added, err := client.Datasets.AddTraces(ctx, testDatasetID, []string{"t1"})
	if err != nil || len(added.AddedTraceIDs) != 1 {
		t.Fatalf("AddTraces = %+v, %v", added, err)
	}
	if _, err := client.Datasets.RemoveTraces(ctx, testDatasetID, []string{"t1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Datasets.AddGraders(ctx, testDatasetID, []string{"g1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Datasets.RemoveGraders(ctx, testDatasetID, []string{"g1"}); err != nil {
		t.Fatal(err)
	}

	base := "/api/sdk/datasets/" + testDatasetID
	want := []struct {
		path string
		key  string
	}{
		{base + "/traces", "traceIds"},
		{base + "/removeTraces", "traceIds"},
		{base + "/graders", "graderIds"},
		{base + "/removeGraders", "graderIds"},
	}
	requests := server.recorded()
	for i, w := range want {
		if requests[i].method != http.MethodPost || requests[i].path != w.path {
			t.Errorf("request %d = %s %s, want POST %s", i, requests[i].method, requests[i].path, w.path)
		}
		if _, ok := requests[i].body[w.key]; !ok {
			t.Errorf("request %d body = %v, want key %s", i, requests[i].body, w.key)
		}
	}
}

func TestDatasets_RerunGradersPollsUntilCompleted(t *testing.T) {
	polls := 0
	server := newDatasetsServer(t, func(r datasetRequest) any {
		if r.method == http.MethodPost {
			return map[string]any{"run": testRerun("pending"), "joinedExisting": false}
		}
		polls++
		return map[string]any{"run": testRerun("completed")}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	result, err := client.Datasets.RerunGraders(context.Background(), testDatasetID, RerunGradersOptions{})
	if err != nil {
		t.Fatalf("RerunGraders: %v", err)
	}
	if result.Run.Status != GraderRerunCompleted || result.Run.Result == nil || result.Run.Result.TracesGraded != 2 {
		t.Errorf("result = %+v", result)
	}
	requests := server.recorded()
	if len(requests[0].body) != 0 {
		t.Errorf("start body = %v, want empty", requests[0].body)
	}
	if polls != 1 || requests[1].query != "runId="+testRerun("pending")["id"].(string) {
		t.Errorf("polls = %d, query = %q", polls, requests[1].query)
	}
}

func TestDatasets_RerunGradersReturnsAtOnceWhenStartIsCompleted(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"run": testRerun("completed"), "joinedExisting": true}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	result, err := client.Datasets.RerunGraders(context.Background(), testDatasetID, RerunGradersOptions{
		GraderIDs: []string{"g1"},
	})
	if err != nil {
		t.Fatalf("RerunGraders: %v", err)
	}
	if !result.JoinedExisting || result.Run.Status != GraderRerunCompleted {
		t.Errorf("result = %+v", result)
	}
	requests := server.recorded()
	if len(requests) != 1 {
		t.Errorf("requests = %d, want 1", len(requests))
	}
	if ids, _ := requests[0].body["graderIds"].([]any); len(ids) != 1 || ids[0] != "g1" {
		t.Errorf("body = %v", requests[0].body)
	}
}

func TestDatasets_RerunGradersReturnsErrorWhenErrored(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		run := testRerun("errored")
		run["error"] = "grader crashed"
		return map[string]any{"run": run, "joinedExisting": false}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	result, err := client.Datasets.RerunGraders(context.Background(), testDatasetID, RerunGradersOptions{})
	var rerunErr *GraderRerunError
	if !errors.As(err, &rerunErr) {
		t.Fatalf("err = %v, want *GraderRerunError", err)
	}
	if result != nil || rerunErr.Run.Status != GraderRerunErrored {
		t.Errorf("result = %+v, run = %+v", result, rerunErr.Run)
	}
	if !strings.Contains(err.Error(), testDatasetID) || !strings.Contains(err.Error(), "grader crashed") {
		t.Errorf("message = %q", err.Error())
	}
}

func TestDatasets_RerunGradersReturnsTimeoutError(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		if r.method == http.MethodPost {
			return map[string]any{"run": testRerun("pending"), "joinedExisting": false}
		}
		return map[string]any{"run": testRerun("running")}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))

	result, err := client.Datasets.RerunGraders(context.Background(), testDatasetID, RerunGradersOptions{
		Timeout: 5 * time.Millisecond,
	})
	var timeoutErr *GraderRerunTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("err = %v, want *GraderRerunTimeoutError", err)
	}
	if result != nil || timeoutErr.Run.Status != GraderRerunRunning {
		t.Errorf("result = %+v, run = %+v", result, timeoutErr.Run)
	}
	if !strings.Contains(err.Error(), "GetGraderRerun") {
		t.Errorf("message = %q", err.Error())
	}
}

func TestDatasets_RerunGradersStopsOnContextCancel(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{"run": testRerun("pending"), "joinedExisting": false}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	started := time.Now()
	result, err := client.Datasets.RerunGraders(ctx, testDatasetID, RerunGradersOptions{})
	if !errors.Is(err, context.DeadlineExceeded) || result != nil {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Errorf("returned after %s, want prompt return on cancel", elapsed)
	}
}

func TestDatasets_GetGraderRerun(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		if r.query == "" {
			return map[string]any{"run": nil}
		}
		return map[string]any{"run": testRerun("completed")}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	ctx := context.Background()

	active, err := client.Datasets.GetGraderRerun(ctx, testDatasetID, "")
	if err != nil || active != nil {
		t.Fatalf("active = %+v, %v", active, err)
	}
	byID, err := client.Datasets.GetGraderRerun(ctx, testDatasetID, "r1")
	if err != nil || byID == nil || byID.Status != GraderRerunCompleted {
		t.Fatalf("byID = %+v, %v", byID, err)
	}
	if server.recorded()[1].query != "runId=r1" {
		t.Errorf("query = %q", server.recorded()[1].query)
	}
}

func TestDatasets_ListPages(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any {
		query, _ := url.ParseQuery(r.query)
		if query.Get("limit") != "100" || query.Get("traceFunctionKey") != "checkout agent" {
			t.Errorf("query = %v", query)
		}
		if query.Get("cursor") == "" {
			return map[string]any{"datasets": []any{testDataset()}, "nextCursor": "date|id +"}
		}
		if query.Get("cursor") != "date|id +" {
			t.Errorf("cursor = %q", query.Get("cursor"))
		}
		second := testDataset()
		second["id"] = "second"
		return map[string]any{"datasets": []any{second}, "nextCursor": nil}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	rows, err := client.Datasets.List(context.Background(), ListDatasetsParams{TraceFunctionKey: "checkout agent"})
	if err != nil || len(rows) != 2 || rows[1].ID != "second" {
		t.Fatalf("List = %v, %v", rows, err)
	}
	if len(server.recorded()) != 2 {
		t.Fatal("expected two requests")
	}
}

func TestDatasets_ListEmpty(t *testing.T) {
	server := newDatasetsServer(t, func(r datasetRequest) any { return map[string]any{"datasets": []any{}, "nextCursor": nil} })
	client := NewClient("test-key", WithServiceURL(server.URL))
	rows, err := client.Datasets.List(context.Background(), ListDatasetsParams{})
	if err != nil || len(rows) != 0 {
		t.Fatalf("List = %v, %v", rows, err)
	}
}

func TestDatasets_ListTracePages(t *testing.T) {
	for _, scenario := range []string{"pages", "empty", "failure"} {
		t.Run(scenario, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.URL.Path != "/api/sdk/datasets/"+testDatasetID+"/traces" || r.URL.Query().Get("limit") != "100" {
					t.Errorf("unexpected request %s", r.URL)
				}
				if scenario == "empty" {
					_ = json.NewEncoder(w).Encode(map[string]any{"datasetId": testDatasetID, "traceIds": []string{}, "nextCursor": nil})
					return
				}
				if requests == 1 {
					_ = json.NewEncoder(w).Encode(map[string]any{"datasetId": testDatasetID, "traceIds": []string{"a"}, "nextCursor": "next| +"})
					return
				}
				if r.URL.Query().Get("cursor") != "next| +" {
					t.Errorf("unexpected cursor %s", r.URL)
				}
				if scenario == "failure" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"datasetId": testDatasetID, "traceIds": []string{"b"}, "nextCursor": nil})
			}))
			defer server.Close()
			client := NewClient("test-key", WithServiceURL(server.URL))
			result, err := client.Datasets.ListTraces(context.Background(), testDatasetID)
			if scenario == "failure" {
				if err == nil || result != nil {
					t.Fatalf("expected error without partial data, got %+v, %v", result, err)
				}
				return
			}
			if err != nil || result.DatasetID != testDatasetID {
				t.Fatalf("unexpected result %+v, %v", result, err)
			}
			if scenario == "empty" {
				if len(result.TraceIDs) != 0 || requests != 1 {
					t.Fatalf("unexpected empty result %+v", result)
				}
			} else if len(result.TraceIDs) != 2 || result.TraceIDs[0] != "a" || result.TraceIDs[1] != "b" || requests != 2 {
				t.Fatalf("unexpected pages %+v", result)
			}
		})
	}
}

func TestDatasets_ListLaterPageFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"datasets": []any{testDataset()}, "nextCursor": "next"})
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "Forbidden"})
	}))
	defer server.Close()
	client := NewClient("test-key", WithServiceURL(server.URL))
	rows, err := client.Datasets.List(context.Background(), ListDatasetsParams{})
	if err == nil || rows != nil {
		t.Fatalf("expected an error without partial results, got %v, %v", rows, err)
	}
}

func TestDatasets_GetAssertionsFollowsEveryPage(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/api/sdk/datasets/"+testDatasetID+"/assertions" || r.URL.Query().Get("limit") != "100" {
			t.Errorf("unexpected request %s", r.URL)
		}
		if requests == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"datasetId": testDatasetID,
				"traces": []any{map[string]any{
					"traceId":       "a",
					"assertions":    []any{map[string]any{"id": "x", "traceId": "a", "assertion": "Lands before 9am", "approvalState": "pending"}},
					"inheritedFrom": nil,
					"generation":    nil,
				}},
				"nextCursor": "a",
				"hasMore":    true,
			})
			return
		}
		if r.URL.Query().Get("cursor") != "a" {
			t.Errorf("unexpected cursor %s", r.URL)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"datasetId": testDatasetID,
			"traces": []any{map[string]any{
				"traceId":       "b",
				"assertions":    []any{},
				"inheritedFrom": nil,
				"generation":    nil,
			}},
			"nextCursor": nil,
			"hasMore":    false,
		})
	}))
	defer server.Close()
	client := NewClient("test-key", WithServiceURL(server.URL))

	traces, err := client.Datasets.GetAssertions(context.Background(), testDatasetID)

	if err != nil || requests != 2 || len(traces) != 2 {
		t.Fatalf("GetAssertions = %+v, %v after %d requests", traces, err, requests)
	}
	if traces[0].TraceID != "a" || len(traces[0].Assertions) != 1 || traces[0].Assertions[0].ID != "x" {
		t.Errorf("first trace = %+v", traces[0])
	}
	if traces[1].TraceID != "b" || len(traces[1].Assertions) != 0 {
		t.Errorf("second trace = %+v", traces[1])
	}
}
