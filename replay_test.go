package bitfab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type replayTestServerState struct {
	mu           sync.Mutex
	startBody    map[string]any
	spans        []map[string]any
	traces       []map[string]any
	statusCalls  int
	completeErr  bool
	startReply   map[string]any
	completeBody map[string]any
}

func replayTestHandler(t *testing.T, state *replayTestServerState, items []map[string]any) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, request *http.Request) {
		switch {
		case request.URL.Path == "/api/sdk/replay/start":
			var body map[string]any
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatalf("decode start body: %v", err)
			}
			state.mu.Lock()
			state.startBody = body
			state.mu.Unlock()
			reply := map[string]any{
				"experimentId":  "run-1",
				"experimentUrl": "/experiments/run-1",
				"testRunId":     "run-1",
				"testRunUrl":    "/experiments/run-1",
			}
			if state.startReply != nil {
				reply = state.startReply
			}
			reply["items"] = items
			writeReplayTestJSON(t, w, reply)
		case strings.HasPrefix(request.URL.Path, "/api/sdk/spans/") && strings.HasSuffix(request.URL.Path, "/raw"):
			spanID := strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/api/sdk/spans/"), "/raw")
			input := map[string]any{
				"source-span-1": []any{"alpha", float64(2)},
				"source-span-2": []any{"beta", float64(3)},
			}[spanID]
			if input == nil {
				http.Error(w, "missing span", http.StatusNotFound)
				return
			}
			writeReplayTestJSON(t, w, map[string]any{
				"id":      spanID,
				"traceId": "source-trace-" + spanID,
				"rawData": map[string]any{"span_data": map[string]any{
					"input":  input,
					"output": "old-" + spanID,
				}},
			})
		case request.URL.Path == legacySpanPath:
			var payload map[string]any
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Fatalf("decode span payload: %v", err)
			}
			state.mu.Lock()
			state.spans = append(state.spans, payload)
			state.mu.Unlock()
		case request.URL.Path == legacyTracePath:
			var payload map[string]any
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Fatalf("decode trace payload: %v", err)
			}
			state.mu.Lock()
			state.traces = append(state.traces, payload)
			state.mu.Unlock()
		case request.URL.Path == "/api/sdk/replay/status":
			state.mu.Lock()
			state.statusCalls++
			state.mu.Unlock()
			writeReplayTestJSON(t, w, map[string]any{"traceIds": state.traceIDs()})
		case request.URL.Path == "/api/sdk/replay/complete":
			var body map[string]any
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatalf("decode complete body: %v", err)
			}
			state.mu.Lock()
			state.completeBody = body
			state.mu.Unlock()
			if state.completeErr {
				http.Error(w, "completion failed", http.StatusInternalServerError)
				return
			}
			traceIDs := state.traceIDs()
			tokens := map[string]any{}
			for _, traceID := range traceIDs {
				tokens[traceID] = map[string]any{"input": 4, "output": 2, "cached": 0, "total": 6}
			}
			writeReplayTestJSON(t, w, map[string]any{
				"id":         "run-1",
				"status":     "completed",
				"traceIds":   traceIDs,
				"tokens":     tokens,
				"traceCount": len(traceIDs),
			})
		default:
			http.NotFound(w, request)
		}
	}
}

func (state *replayTestServerState) traceIDs() map[string]string {
	state.mu.Lock()
	defer state.mu.Unlock()
	traceIDs := make(map[string]string, len(state.traces))
	for _, trace := range state.traces {
		localID, _ := trace["id"].(string)
		if localID != "" {
			traceIDs[localID] = "server-" + localID
		}
	}
	return traceIDs
}

func writeReplayTestJSON(t *testing.T, writer http.ResponseWriter, value any) {
	t.Helper()
	writer.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(writer).Encode(value); err != nil {
		t.Fatalf("encode response: %v", err)
	}
}

func replayItems() []map[string]any {
	return []map[string]any{
		{
			"originalTraceId": "original-trace-1",
			"originalSpanId":  "source-span-1",
			"durationMs":      12,
			"tokens":          map[string]any{"input": 1, "output": 2, "cached": 0, "total": 3},
			"model":           "old-model",
		},
		{
			"sourceTraceId": "original-trace-2",
			"sourceSpanId":  "source-span-2",
			"durationMs":    20,
		},
	}
}

func TestReplayRunsTypedFunctionAndPersistsResults(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()

	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	var started []ReplayItemStartProgress
	var finished []ReplayItemFinishProgress
	var callbackMu sync.Mutex
	resultPath := filepath.Join(t.TempDir(), "replay", "result.json")
	t.Setenv("BITFAB_REPLAY_RESULT_PATH", resultPath)

	result, err := client.Replay(
		context.Background(),
		"typed-workflow",
		func(ctx context.Context, name string, count int) (string, error) {
			if GetCurrentTrace(ctx) == nil {
				return "", errors.New("missing replay trace context")
			}
			return fmt.Sprintf("%s:%d", name, count), nil
		},
		&ReplayOptions{
			CodeChange:        CodeChangeSkip,
			ExperimentGroupID: "group-1",
			Limit:             2,
			MaxConcurrency:    2,
			OnItemStart: func(progress ReplayItemStartProgress) {
				callbackMu.Lock()
				defer callbackMu.Unlock()
				started = append(started, progress)
			},
			OnItemFinish: func(progress ReplayItemFinishProgress) {
				callbackMu.Lock()
				defer callbackMu.Unlock()
				finished = append(finished, progress)
			},
		},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	if got, want := []any{result.Items[0].Result, result.Items[1].Result}, []any{"alpha:2", "beta:3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("results = %#v, want %#v", got, want)
	}
	if result.ExperimentID != "run-1" || result.ExperimentURL != server.URL+"/experiments/run-1" {
		t.Fatalf("result identity = %#v", result)
	}
	if result.TestRunID != result.ExperimentID || result.TestRunURL != result.ExperimentURL {
		t.Fatalf("deprecated result aliases = %#v", result)
	}
	for _, item := range result.Items {
		if item.TraceID == nil || !strings.HasPrefix(*item.TraceID, "server-") {
			t.Errorf("trace ID = %v, want server mapping", item.TraceID)
		}
		if item.Tokens == nil || item.Tokens.Total == nil || *item.Tokens.Total != 6 {
			t.Errorf("tokens = %#v, want replay total 6", item.Tokens)
		}
	}
	if len(started) != 2 || len(finished) != 2 || finished[1].Completed != 2 {
		t.Fatalf("callbacks started=%d finished=%#v", len(started), finished)
	}
	for _, progress := range finished {
		if progress.Item.TraceID == nil || !strings.HasPrefix(*progress.Item.TraceID, "server-") {
			t.Errorf("finish callback trace ID = %v, want server mapping", progress.Item.TraceID)
		}
	}
	serialized, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatalf("read replay result file: %v", err)
	}
	if !strings.HasSuffix(string(serialized), "\n") || !strings.Contains(string(serialized), `"originalTraceId":"original-trace-1"`) {
		t.Fatalf("result file = %q", serialized)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if state.startBody["traceFunctionKey"] != "typed-workflow" || state.startBody["limit"] != float64(2) {
		t.Errorf("start body = %#v", state.startBody)
	}
	if len(state.spans) != 2 || len(state.traces) != 2 {
		t.Fatalf("captured spans=%d traces=%d", len(state.spans), len(state.traces))
	}
	if state.statusCalls != 0 {
		t.Fatalf("status endpoint calls=%d, want acknowledgment-only persistence", state.statusCalls)
	}
	for _, span := range state.spans {
		if span["experimentId"] != "run-1" || span["testRunId"] != "run-1" {
			t.Errorf("span omitted experiment ID keys: %#v", span)
		}
		rawSpan := span["rawSpan"].(map[string]any)
		if rawSpan["input_source_span_id"] == nil {
			t.Errorf("span omitted input source: %#v", span)
		}
	}
	for _, trace := range state.traces {
		if trace["experimentId"] != "run-1" || trace["testRunId"] != "run-1" {
			t.Errorf("trace omitted experiment ID keys: %#v", trace)
		}
	}
}

type lockedLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func TestReplayCompletesWithOneWarningPerUnconfirmedReplay(t *testing.T) {
	state := &replayTestServerState{}
	base := replayTestHandler(t, state, replayItems())
	legacy := newLegacyCarrierServer(t, base)
	defer legacy.Close()
	var interrupted atomic.Bool
	var clockSkew atomic.Int64
	previousClock := replayClock
	replayClock = func() time.Time { return time.Now().Add(time.Duration(clockSkew.Load())) }
	defer func() { replayClock = previousClock }()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case otelTracesEndpoint:
			legacy.Config.Handler.ServeHTTP(httptest.NewRecorder(), r)
			http.Error(w, "rejected", http.StatusBadRequest)
		case "/api/sdk/replay/status":
			clockSkew.Add(int64(replayPersistenceTimeout / 2))
			writeReplayTestJSON(t, w, map[string]any{"traceIds": map[string]string{}})
		case "/api/sdk/replay/interrupt":
			interrupted.Store(true)
			writeReplayTestJSON(t, w, map[string]any{})
		default:
			base(w, r)
		}
	}))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	logged := &lockedLogBuffer{}
	previousOutput, previousFlags := log.Writer(), log.Flags()
	log.SetOutput(logged)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(previousOutput)
		log.SetFlags(previousFlags)
	}()

	result, err := client.Replay(
		context.Background(),
		"typed-workflow",
		func(ctx context.Context, name string, count int) (string, error) {
			return fmt.Sprintf("%s:%d", name, count), nil
		},
		&ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, Limit: 2, MaxConcurrency: 2},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	for _, item := range result.Items {
		if item.Error != nil {
			t.Fatalf("item %s errored: %s", item.OriginalTraceID, *item.Error)
		}
	}
	state.mu.Lock()
	completed := state.completeBody != nil
	state.mu.Unlock()
	if !completed {
		t.Fatal("the run never called complete_replay")
	}
	if interrupted.Load() {
		t.Fatal("the run was interrupted")
	}
	output := logged.String()
	for _, label := range []string{"original-trace-1#0", "original-trace-2#0"} {
		want := "[bitfab] scenario run " + label + " could not confirm all spans reached Bitfab within 30s. The run continues; Bitfab will show this run as capture incomplete.\n"
		if strings.Count(output, want) != 1 {
			t.Fatalf("want exactly one %q in:\n%s", want, output)
		}
	}
}

func TestReplayReadsExperimentIDAndFallsBackToLegacyKeys(t *testing.T) {
	cases := map[string]struct {
		reply  map[string]any
		wantID string
	}{
		"experiment keys only": {map[string]any{"experimentId": "exp-1", "experimentUrl": "/experiments/exp-1"}, "exp-1"},
		"legacy keys only":     {map[string]any{"testRunId": "exp-1", "testRunUrl": "/experiments/exp-1"}, "exp-1"},
		"experiment keys win": {map[string]any{
			"experimentId": "exp-1", "experimentUrl": "/experiments/exp-1",
			"testRunId": "old-1", "testRunUrl": "/experiments/old-1",
		}, "exp-1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			state := &replayTestServerState{startReply: tc.reply}
			server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()[:1]))
			defer server.Close()
			client := newTestClient(server.URL)
			defer client.Close(5 * time.Second)
			result, err := client.Replay(context.Background(), "typed-workflow", func(name string, count int) string { return name }, &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, Limit: 1})
			if err != nil {
				t.Fatalf("Replay returned error: %v", err)
			}
			wantURL := server.URL + "/experiments/" + tc.wantID
			if result.ExperimentID != tc.wantID || result.ExperimentURL != wantURL || result.TestRunID != tc.wantID || result.TestRunURL != wantURL {
				t.Fatalf("result identity = %#v", result)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if state.completeBody["experimentId"] != tc.wantID || state.completeBody["testRunId"] != tc.wantID {
				t.Fatalf("complete body = %#v", state.completeBody)
			}
		})
	}
}

func TestReplayStartResponseWithoutExperimentIDFails(t *testing.T) {
	state := &replayTestServerState{startReply: map[string]any{}}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()[:1]))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	_, err := client.Replay(context.Background(), "typed-workflow", func(name string, count int) string { return name }, &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, Limit: 1})
	if err == nil || !strings.Contains(err.Error(), "omitted the experiment ID") {
		t.Fatalf("err = %v", err)
	}
}

func TestReplayOnExperimentStartFiresOnceBeforeFirstItem(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	var events []string
	var experiments []ReplayExperimentStart
	var mu sync.Mutex
	_, err := client.Replay(
		context.Background(),
		"typed-workflow",
		func(name string, count int) string { return name },
		&ReplayOptions{
			CodeChange:        CodeChangeSkip,
			ExperimentGroupID: "group-1",
			Limit:             2,
			MaxConcurrency:    2,
			OnExperimentStart: func(event ReplayExperimentStart) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, "experiment")
				experiments = append(experiments, event)
			},
			OnItemStart: func(ReplayItemStartProgress) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, "item")
			},
		},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	if want := []string{"experiment", "item", "item"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if want := (ReplayExperimentStart{ExperimentID: "run-1", ExperimentURL: server.URL + "/experiments/run-1"}); experiments[0] != want {
		t.Fatalf("experiment = %#v, want %#v", experiments[0], want)
	}
}

func TestReplayOnExperimentStartFiresOnDryRunAndSurvivesPanic(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(time.Second)
	calls := 0
	result, err := client.Replay(context.Background(), "dry", func(string, int) {}, &ReplayOptions{
		CodeChange:        CodeChangeSkip,
		ExperimentGroupID: "group-1",
		DryRun:            true,
		OnExperimentStart: func(event ReplayExperimentStart) {
			calls++
			if event.ExperimentID != "run-1" {
				t.Errorf("experiment ID = %q, want run-1", event.ExperimentID)
			}
			panic("callback failure")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(result.Items) != 2 {
		t.Fatalf("calls = %d, items = %d", calls, len(result.Items))
	}
}

func TestReplayDryRunAsksForNoExperimentAndNeverTouchesOne(t *testing.T) {
	state := &replayTestServerState{startReply: map[string]any{
		"experimentId":  nil,
		"experimentUrl": nil,
		"testRunId":     nil,
		"testRunUrl":    nil,
	}}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(time.Second)
	started := false
	result, err := client.Replay(context.Background(), "dry", func(string, int) { t.Error("dry run executed") }, &ReplayOptions{
		CodeChange:        CodeChangeSkip,
		ExperimentGroupID: "group-1",
		DryRun:            true,
		OnExperimentStart: func(ReplayExperimentStart) { started = true },
	})
	if err != nil {
		t.Fatal(err)
	}
	if state.startBody["dryRun"] != true {
		t.Fatalf("start body did not ask for a dry run: %v", state.startBody)
	}
	if result.ExperimentID != "" || result.ExperimentURL != "" || len(result.Items) != 2 {
		t.Fatalf("unexpected dry run result: %+v", result)
	}
	if started || state.completeBody != nil || state.statusCalls != 0 {
		t.Fatalf("dry run touched an experiment: started=%v complete=%v status=%d", started, state.completeBody, state.statusCalls)
	}
}

func TestReplayAdaptsInputsAndIsolatesFunctionErrors(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	type request struct {
		Name  string
		Count int
	}
	result, err := client.Replay(
		context.Background(),
		"adapted-workflow",
		func(input request) (string, error) {
			if input.Name == "beta" {
				return "", errors.New("beta is rejected")
			}
			return fmt.Sprintf("%s:%d", input.Name, input.Count), nil
		},
		&ReplayOptions{
			CodeChange:        CodeChangeSkip,
			ExperimentGroupID: "group-1",
			AdaptInputs: func(inputs []any, ctx AdaptContext) ([]any, error) {
				if ctx.OriginalTraceID == "" || len(inputs) != 2 {
					return nil, errors.New("missing adaptation context")
				}
				return []any{map[string]any{"Name": inputs[0], "Count": inputs[1]}}, nil
			},
		},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	if result.Items[0].Result != "alpha:2" || result.Items[0].Error != nil {
		t.Fatalf("successful item = %#v", result.Items[0])
	}
	if result.Items[0].RunnerError != nil || result.Items[0].ReplayError != nil {
		t.Fatalf("successful item runner errors = %v, %v", result.Items[0].RunnerError, result.Items[0].ReplayError)
	}
	if result.Items[1].TraceError == nil || result.Items[1].RunnerError != nil || result.Items[1].ReplayError != nil || result.Items[1].Error == nil {
		t.Fatalf("errored item = %#v", result.Items[1])
	}
	serialized, err := SerializeReplayResult(result)
	if err != nil {
		t.Fatalf("SerializeReplayResult: %v", err)
	}
	if !strings.Contains(serialized, `"traceError":{"message":"beta is rejected"`) || !strings.Contains(serialized, `"replayError":null`) || !strings.Contains(serialized, `"runnerError":null`) {
		t.Fatalf("serialized errors = %s", serialized)
	}
}

func TestReplayItemErrorCarriesTheDeepestCause(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.Replay(
		context.Background(),
		"wrapped-error-workflow",
		func(name string, count int) (string, error) {
			if name == "beta" {
				return "", &queryError{query: "select 1", err: pgTimeout{}}
			}
			return name, nil
		},
		&ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	want := "failed query: select 1 (caused by: Connection terminated due to connection timeout)"
	if result.Items[1].Error == nil || *result.Items[1].Error != want {
		t.Fatalf("item error = %v, want %q", result.Items[1].Error, want)
	}
	serialized, err := SerializeReplayResult(result)
	if err != nil {
		t.Fatalf("SerializeReplayResult: %v", err)
	}
	if !strings.Contains(serialized, `"code":"08006"`) {
		t.Fatalf("serialized errors = %s", serialized)
	}
}

func TestReplayPreservesItemsWhenCompletionFails(t *testing.T) {
	state := &replayTestServerState{completeErr: true}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()[:1]))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	_, err := client.Replay(
		context.Background(),
		"completion-workflow",
		func(name string, count int) string { return fmt.Sprintf("%s:%d", name, count) },
		&ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip},
	)
	var replayErr *ReplayError
	if !errors.As(err, &replayErr) {
		t.Fatalf("error = %T %v, want *ReplayError", err, err)
	}
	if replayErr.ExperimentID != "run-1" || len(replayErr.Items) != 1 || replayErr.Items[0].Result != "alpha:2" {
		t.Fatalf("ReplayError = %#v", replayErr)
	}
	if replayErr.TestRunID != replayErr.ExperimentID || replayErr.TestRunURL != replayErr.ExperimentURL || !strings.HasSuffix(replayErr.ExperimentURL, "/experiments/run-1") {
		t.Fatalf("ReplayError experiment identity = %#v", replayErr)
	}
}

func TestReplayOmitsExperimentGroupNameWhenUnset(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	options := &ReplayOptions{TraceIDs: []string{"trace-1"}, ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip}
	if _, err := client.Replay(context.Background(), "group-workflow", func() {}, options); err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if state.startBody["experimentGroupId"] != "group-1" {
		t.Errorf("start body experimentGroupId = %#v", state.startBody["experimentGroupId"])
	}
	if _, present := state.startBody["experimentGroupName"]; present {
		t.Errorf("start body should omit experimentGroupName: %#v", state.startBody)
	}
	if _, present := state.startBody["baselineExperimentId"]; present {
		t.Errorf("start body should omit baselineExperimentId: %#v", state.startBody)
	}
}

func TestReplayRefusesExperimentGroupNameWithoutID(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unexpected", http.StatusInternalServerError)
	}))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	options := &ReplayOptions{TraceIDs: []string{"trace-1"}, ExperimentGroupName: "Prompt sweep", CodeChange: CodeChangeSkip}
	_, err := client.Replay(context.Background(), "group-workflow", func() {}, options)
	if err == nil || !strings.Contains(err.Error(), "ExperimentGroupName requires ExperimentGroupID") {
		t.Fatalf("Replay error = %v", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("requests sent = %d, want 0", got)
	}
}

func TestNormalizeReplayOptions(t *testing.T) {
	resolved, err := normalizeReplayOptions(nil)
	if err != nil {
		t.Fatalf("normalize defaults: %v", err)
	}
	if resolved.Limit != defaultReplayLimit || resolved.MaxConcurrency != defaultReplayConcurrency {
		t.Fatalf("defaults = %#v", resolved)
	}
	if _, err := normalizeReplayOptions(&ReplayOptions{TraceIDs: []string{}}); err == nil {
		t.Fatal("empty trace IDs should fail")
	}
	if _, err := normalizeReplayOptions(&ReplayOptions{Limit: maxReplayLimit + 1}); err == nil {
		t.Fatal("oversized limit should fail")
	}
}

func TestReplayCallableInputShapes(t *testing.T) {
	tests := []struct {
		name      string
		fn        any
		raw       any
		want      []any
		wantError bool
	}{
		{
			name: "zero arguments with no recorded input",
			fn:   func() {},
			raw:  nil,
			want: []any{},
		},
		{
			name:      "zero arguments reject recorded input",
			fn:        func() {},
			raw:       "unexpected",
			wantError: true,
		},
		{
			name: "one scalar argument",
			fn:   func(string) {},
			raw:  "hello",
			want: []any{"hello"},
		},
		{
			name: "one slice argument preserves the whole value",
			fn:   func([]string) {},
			raw:  []any{"alpha", "beta"},
			want: []any{[]any{"alpha", "beta"}},
		},
		{
			name: "multiple arguments",
			fn:   func(string, int) {},
			raw:  []any{"hello", float64(2)},
			want: []any{"hello", float64(2)},
		},
		{
			name:      "multiple arguments reject scalar input",
			fn:        func(string, int) {},
			raw:       "hello",
			wantError: true,
		},
		{
			name: "variadic argument accepts scalar input",
			fn:   func(values ...string) {},
			raw:  "hello",
			want: []any{"hello"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			callable, err := prepareReplayCallable(test.fn)
			if err != nil {
				t.Fatalf("prepareReplayCallable: %v", err)
			}
			got, err := callable.inputs(test.raw)
			if test.wantError {
				if err == nil {
					t.Fatalf("inputs(%#v) succeeded, want error", test.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("inputs(%#v): %v", test.raw, err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("inputs(%#v) = %#v, want %#v", test.raw, got, test.want)
			}
		})
	}
}

func TestReplayCallableInvokeRecoversPanic(t *testing.T) {
	callable, err := prepareReplayCallable(func() string {
		panic("broken workflow")
	})
	if err != nil {
		t.Fatalf("prepareReplayCallable: %v", err)
	}
	result, err := callable.invoke(context.Background(), nil)
	if err == nil || err.Error() != "panic in function: broken workflow" {
		t.Fatalf("invoke result=%#v error=%v", result, err)
	}
}

func TestPrepareReplayCallableRejectsNonFinalError(t *testing.T) {
	_, err := prepareReplayCallable(func() (error, string) { return nil, "result" })
	if err == nil {
		t.Fatal("non-final error return should fail")
	}
}

func TestReplayReportsTheGitStateItRanFrom(t *testing.T) {
	t.Setenv("GIT_CEILING_DIRECTORIES", "")

	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	options := &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip}
	if _, err := client.Replay(context.Background(), "commit-workflow", func() {}, options); err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	git, ok := state.startBody["git"].(map[string]any)
	if !ok {
		t.Fatalf("start body carried no git state: %#v", state.startBody)
	}
	for _, field := range []string{"commitSha", "baseSha", "experimentSha"} {
		sha, _ := git[field].(string)
		if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(sha) {
			t.Errorf("git %s = %#v, want a full sha", field, git[field])
		}
	}
}

func TestReplayOmitsGitStateWhenSwitchedOff(t *testing.T) {
	t.Setenv(disableGitStateEnv, "1")

	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	options := &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip}
	if _, err := client.Replay(context.Background(), "commit-workflow", func() {}, options); err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if _, present := state.startBody["git"]; present {
		t.Errorf("start body should omit git state: %#v", state.startBody)
	}
}

func TestReplaySendsExperimentOptionsAndExplicitTraceIDs(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	_, err := client.Replay(
		context.Background(),
		"options-workflow",
		func() {},
		&ReplayOptions{
			CodeChange:            CodeChangeManual,
			TraceIDs:              []string{"trace-1", "trace-2"},
			Name:                  "candidate",
			Notes:                 "forced the new-checkout flag on",
			Metadata:              map[string]string{"schedule": "eod"},
			CodeChangeDescription: "try the new prompt",
			CodeChangeFiles: []CodeChangeFile{{
				Path:   "prompt.go",
				Before: "old",
				After:  "new",
			}},
			ExperimentGroupID:    "group-1",
			ExperimentGroupName:  "Prompt sweep",
			BaselineExperimentID: "experiment-0",
			DatasetID:            "dataset-1",
			GraderIDs:            []string{"grader-1"},
		},
	)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if _, present := state.startBody["limit"]; present {
		t.Errorf("start body should omit limit with trace IDs: %#v", state.startBody)
	}
	for key, want := range map[string]any{
		"name":                  "candidate",
		"notes":                 "forced the new-checkout flag on",
		"codeChangeDescription": "try the new prompt",
		"experimentGroupId":     "group-1",
		"experimentGroupName":   "Prompt sweep",
		"baselineExperimentId":  "experiment-0",
		"datasetId":             "dataset-1",
	} {
		if state.startBody[key] != want {
			t.Errorf("start body %s = %#v, want %#v", key, state.startBody[key], want)
		}
	}
	if got := state.startBody["traceIds"].([]any); len(got) != 2 {
		t.Errorf("trace IDs = %#v", got)
	}
	if got := state.startBody["graderIds"].([]any); len(got) != 1 {
		t.Errorf("grader IDs = %#v", got)
	}
	if got := state.startBody["codeChangeFiles"].([]any); len(got) != 1 {
		t.Errorf("code change files = %#v", got)
	}
	if got, _ := state.startBody["metadata"].(map[string]any); len(got) != 1 || got["schedule"] != "eod" {
		t.Errorf("metadata = %#v", state.startBody["metadata"])
	}
}

func TestReplayOmitsMetadataWhenUnset(t *testing.T) {
	for _, metadata := range []map[string]string{nil, {}} {
		state := &replayTestServerState{}
		server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
		client := newTestClient(server.URL)
		_, err := client.Replay(context.Background(), "options-workflow", func() {}, &ReplayOptions{
			CodeChange:        CodeChangeSkip,
			ExperimentGroupID: "group-1",
			TraceIDs:          []string{"trace-1"},
			Metadata:          metadata,
		})
		client.Close(5 * time.Second)
		server.Close()
		if err != nil {
			t.Fatalf("Replay returned error: %v", err)
		}
		state.mu.Lock()
		_, present := state.startBody["metadata"]
		state.mu.Unlock()
		if present {
			t.Errorf("start body should omit metadata %#v", metadata)
		}
	}
}

func TestReplayJudgesAssertionsByDefault(t *testing.T) {
	for _, tc := range []struct {
		name    string
		skip    bool
		judge   bool
		present bool
	}{
		{"default sends judgeAssertions", false, false, true},
		{"skip omits judgeAssertions", true, false, false},
		{"skip wins over the deprecated judge option", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &replayTestServerState{}
			server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
			defer server.Close()
			client := newTestClient(server.URL)
			defer client.Close(5 * time.Second)

			options := &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, SkipAssertionJudging: tc.skip, JudgeAssertions: tc.judge}
			if _, err := client.Replay(context.Background(), "judge-workflow", func() {}, options); err != nil {
				t.Fatalf("Replay returned error: %v", err)
			}

			state.mu.Lock()
			defer state.mu.Unlock()
			value, present := state.startBody["judgeAssertions"]
			if present != tc.present || (present && value != true) {
				t.Fatalf("judgeAssertions = %#v (present %v), want present %v", value, present, tc.present)
			}
		})
	}
}

func replayStartInvocation(t *testing.T, options *ReplayOptions) map[string]any {
	t.Helper()
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	if _, err := client.Replay(context.Background(), "invocation-workflow", func() {}, options); err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	invocation, _ := state.startBody["invocation"].(map[string]any)
	return invocation
}

func TestReplayStartsWithoutAnInvocationWhenBuildingItPanics(t *testing.T) {
	previous := buildInvocation
	buildInvocation = func(*ReplayOptions) map[string]any { panic("boom") }
	t.Cleanup(func() { buildInvocation = previous })
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.Replay(context.Background(), "invocation-workflow", func() {}, &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, Name: "baseline"})
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if _, present := state.startBody["invocation"]; present {
		t.Fatalf("start body carried an invocation: %#v", state.startBody["invocation"])
	}
	if state.startBody["name"] != "baseline" || result.ExperimentID == "" {
		t.Fatalf("start body = %#v, result = %#v", state.startBody, result)
	}
}

func TestReplayReportsTheOptionsTheCallerPassedAsFlags(t *testing.T) {
	clearInvocationEnvironment(t)
	invocation := replayStartInvocation(t, &ReplayOptions{
		CodeChange:        CodeChangeSkip,
		ExperimentGroupID: "group-1",
		Name:              "baseline",
		MaxConcurrency:    2,
		DatasetIDs:        []string{"ds-1"},
		Metadata:          map[string]string{"team": "search", "owner": "ada"},
		OnItemStart:       func(ReplayItemStartProgress) {},
	})
	want := map[string]any{
		"code-change":         "skip",
		"experiment-group-id": "group-1",
		"name":                "baseline",
		"concurrency":         float64(2),
		"dataset-ids":         []any{"ds-1"},
		"metadata":            []any{"owner", "team"},
		"on-item-start":       true,
	}
	if !reflect.DeepEqual(invocation["flags"], want) {
		t.Fatalf("flags = %#v, want %#v", invocation["flags"], want)
	}
	if !reflect.DeepEqual(invocation["sdk"], map[string]any{"language": "go", "version": Version}) || invocation["environment"] != "local" {
		t.Fatalf("invocation = %#v", invocation)
	}
}

func TestReplayReportsTheCommandLineFlagsWhenTheCLIStartedIt(t *testing.T) {
	invocation := replayStartInvocation(t, &ReplayOptions{
		CodeChange:        CodeChangeSkip,
		ExperimentGroupID: "group-1",
		Limit:             2,
		cliFlags:          map[string]any{"limit": 2, "dry-run": true},
	})
	want := map[string]any{"limit": float64(2), "dry-run": true}
	if !reflect.DeepEqual(invocation["flags"], want) {
		t.Fatalf("flags = %#v, want %#v", invocation["flags"], want)
	}
}

func TestReplayReportsTheCloudRunner(t *testing.T) {
	clearInvocationEnvironment(t)
	t.Setenv("BITFAB_REPLAY_EXECUTION_TARGET", "hosted")
	invocation := replayStartInvocation(t, &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip})
	if invocation["environment"] != "cloud_replay" {
		t.Fatalf("environment = %#v", invocation["environment"])
	}
}

func TestReplayDeprecatedJudgeAssertionsSendsJudgingAndWarnsOnce(t *testing.T) {
	resetWarnOnce()
	defer resetWarnOnce()
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(previous)

	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	for range 2 {
		options := &ReplayOptions{ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, JudgeAssertions: true}
		if _, err := client.Replay(context.Background(), "judge-workflow", func() {}, options); err != nil {
			t.Fatalf("Replay returned error: %v", err)
		}
		state.mu.Lock()
		got := state.startBody["judgeAssertions"]
		state.mu.Unlock()
		if got != true {
			t.Fatalf("judgeAssertions = %#v, want true", got)
		}
	}
	if count := strings.Count(logs.String(), judgeAssertionsDeprecation); count != 1 {
		t.Fatalf("deprecation warnings = %d, want 1; logs: %s", count, logs.String())
	}
}

func clearAgentSessionEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "AGENT_SESSION_ID"} {
		t.Setenv(name, "")
	}
}

func replayStartBody(t *testing.T, options *ReplayOptions) map[string]any {
	t.Helper()
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, nil))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)
	if _, err := client.Replay(context.Background(), "group-workflow", func() {}, options); err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.startBody
}

func TestReplayRefusesAMissingExperimentGroupBeforeAnyRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unexpected", http.StatusInternalServerError)
	}))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	for _, groupID := range []string{"", "   "} {
		options := &ReplayOptions{TraceIDs: []string{"trace-1"}, ExperimentGroupID: groupID, CodeChange: CodeChangeSkip}
		_, err := client.Replay(context.Background(), "group-workflow", func() {}, options)
		if err == nil || err.Error() != "bitfab: "+experimentGroupRequiredMessage {
			t.Fatalf("Replay error for group %q = %v", groupID, err)
		}
	}
	if !strings.Contains(experimentGroupRequiredMessage, "experiment group id is required. An experiment group is one series of experiments testing one thing.") || !strings.HasSuffix(experimentGroupRequiredMessage, " To run without a group, set SkipExperimentGroup.") {
		t.Fatalf("message = %q", experimentGroupRequiredMessage)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("requests sent = %d, want 0", got)
	}
}

func TestReplayDryRunNeedsNoExperimentGroup(t *testing.T) {
	clearAgentSessionEnv(t)
	body := replayStartBody(t, &ReplayOptions{TraceIDs: []string{"trace-1"}, DryRun: true, CodeChange: CodeChangeSkip})
	if body["dryRun"] != true || body["requireExperimentGroup"] != true {
		t.Fatalf("start body = %#v", body)
	}
	if _, present := body["experimentGroupId"]; present {
		t.Fatalf("dry run sent an experiment group: %#v", body)
	}
}

func TestReplayAlwaysAsksTheServerToRequireAnExperimentGroup(t *testing.T) {
	clearAgentSessionEnv(t)
	body := replayStartBody(t, &ReplayOptions{TraceIDs: []string{"trace-1"}, ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip})
	if body["requireExperimentGroup"] != true || body["experimentGroupId"] != "group-1" {
		t.Fatalf("start body = %#v", body)
	}
	if _, present := body["agentSessionId"]; present {
		t.Fatalf("start body sent an agent session id with none known: %#v", body)
	}
}

func TestReplaySkipExperimentGroupOmitsTheGroupRequirement(t *testing.T) {
	clearAgentSessionEnv(t)
	body := replayStartBody(t, &ReplayOptions{TraceIDs: []string{"trace-1"}, SkipExperimentGroup: true, CodeChange: CodeChangeSkip})
	for _, key := range []string{"requireExperimentGroup", "experimentGroupId", "experimentGroupName"} {
		if _, present := body[key]; present {
			t.Fatalf("skipped group still sent %s: %#v", key, body)
		}
	}
}

func TestReplayRefusesSkipExperimentGroupWithAGroupBeforeAnyRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unexpected", http.StatusInternalServerError)
	}))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	want := "bitfab: SkipExperimentGroup cannot be combined with ExperimentGroupID or ExperimentGroupName"
	for _, options := range []*ReplayOptions{
		{TraceIDs: []string{"trace-1"}, SkipExperimentGroup: true, ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip},
		{TraceIDs: []string{"trace-1"}, SkipExperimentGroup: true, ExperimentGroupName: "Prompt sweep", CodeChange: CodeChangeSkip},
	} {
		_, err := client.Replay(context.Background(), "group-workflow", func() {}, options)
		if err == nil || err.Error() != want {
			t.Fatalf("Replay error for %+v = %v", options, err)
		}
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("requests sent = %d, want 0", got)
	}
}

func TestReplaySendsTheAgentSessionID(t *testing.T) {
	tests := []struct {
		name     string
		explicit string
		env      map[string]string
		want     string
	}{
		{name: "option wins over every env var", explicit: "  option-session  ", env: map[string]string{"CLAUDE_CODE_SESSION_ID": "claude", "CODEX_THREAD_ID": "codex", "AGENT_SESSION_ID": "agent"}, want: "option-session"},
		{name: "claude code first", env: map[string]string{"CLAUDE_CODE_SESSION_ID": "claude", "CODEX_THREAD_ID": "codex", "AGENT_SESSION_ID": "agent"}, want: "claude"},
		{name: "codex next", env: map[string]string{"CLAUDE_CODE_SESSION_ID": " ", "CODEX_THREAD_ID": "codex", "AGENT_SESSION_ID": "agent"}, want: "codex"},
		{name: "agent session last", env: map[string]string{"AGENT_SESSION_ID": " agent "}, want: "agent"},
		{name: "none known", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clearAgentSessionEnv(t)
			for name, value := range test.env {
				t.Setenv(name, value)
			}
			body := replayStartBody(t, &ReplayOptions{TraceIDs: []string{"trace-1"}, ExperimentGroupID: "group-1", CodeChange: CodeChangeSkip, AgentSessionID: test.explicit})
			got, present := body["agentSessionId"]
			if test.want == "" {
				if present {
					t.Fatalf("agentSessionId = %#v, want absent", got)
				}
				return
			}
			if got != test.want {
				t.Fatalf("agentSessionId = %#v, want %q", got, test.want)
			}
		})
	}
}

func TestReplayRefusesAnAgentSessionIDOver255Characters(t *testing.T) {
	_, err := normalizeReplayOptions(&ReplayOptions{AgentSessionID: strings.Repeat("a", 256)})
	if err == nil || !strings.Contains(err.Error(), "AgentSessionID must be at most 255 characters") {
		t.Fatalf("error = %v", err)
	}
}
