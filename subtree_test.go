package bitfab

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func subtreeClient(t *testing.T) (*Client, func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var spans []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			defer gz.Close()
			reader = gz
		}
		body, _ := io.ReadAll(reader)
		mu.Lock()
		for _, carrier := range decodeOtlpCarriers(t, body) {
			spans = append(spans, carrier.payload)
		}
		mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	c := newTestClient(server.URL)
	t.Cleanup(func() { c.Close(time.Second); server.Close() })
	return c, func() []map[string]any { mu.Lock(); defer mu.Unlock(); return append([]map[string]any(nil), spans...) }
}

func autoTestCall(ctx context.Context, symbol string, fn func() int) (result int) {
	node := EnterAutoNode(ctx, symbol, symbol, nil, []any{&result})
	if node != nil {
		defer func() {
			p := recover()
			node.End(p)
			if p != nil {
				panic(p)
			}
		}()
		if node.Mocked() {
			node.AssignMock()
			return
		}
	}
	return fn()
}

func TestSubtree_NestedMirrorsAndReparenting(t *testing.T) {
	c, requests := subtreeClient(t)
	no := false
	if err := c.Node("hidden", NodeOptions{Capture: &no}); err != nil {
		t.Fatal(err)
	}
	_, err := c.Trace(context.Background(), "outer", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "inner", func(ctx context.Context) (any, error) {
			return autoTestCall(ctx, "hidden", func() int { return autoTestCall(ctx, "leaf", func() int { return 7 }) }), nil
		}, TraceOptions{})
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	var spans []map[string]any
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			spans = append(spans, raw)
		}
	}
	if len(spans) != 5 {
		t.Fatalf("spans = %#v", spans)
	}
	var innerRoot, innerCopy map[string]any
	for _, span := range spans {
		data := span["span_data"].(map[string]any)
		if data["name"] == "hidden" {
			t.Fatal("hidden node emitted")
		}
		if data["name"] == "inner" {
			if span["parent_id"] == nil {
				innerRoot = span
			} else {
				innerCopy = span
			}
		}
	}
	if innerRoot == nil || innerCopy == nil {
		t.Fatalf("missing linked roots: %#v", spans)
	}
	if innerCopy["span_data"].(map[string]any)["nested_trace_id"] != innerRoot["trace_id"] {
		t.Fatal("missing nested link")
	}
	for _, span := range spans {
		if span["span_data"].(map[string]any)["name"] == "leaf" && span["parent_id"] != innerRoot["id"] && span["parent_id"] != innerCopy["id"] {
			t.Fatal("child was not reparented")
		}
	}
}

func TestSubtree_FinalizerDeadlineAndManagedRoot(t *testing.T) {
	c, requests := subtreeClient(t)
	release := make(chan struct{})
	ctx := withManagedTraceRoot(context.Background())
	value, err := c.Span(ctx, "managed", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "managed", func(context.Context) (any, error) { return "actual", nil }, TraceOptions{Finalize: func(any) (any, error) { <-release; return "recorded", nil }})
	}, WithInput("original input"))
	if value != "actual" || err != nil {
		t.Fatalf("result=%v, %v", value, err)
	}
	if c.FlushTraces(time.Millisecond) {
		t.Fatal("flush ignored finalizer")
	}
	close(release)
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	spanCount, traceCount := 0, 0
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			spanCount++
			if raw["span_data"].(map[string]any)["output"] != "recorded" {
				t.Fatalf("raw=%#v", raw)
			}
			if raw["span_data"].(map[string]any)["input"] != "original input" {
				t.Fatalf("managed input = %#v", raw)
			}
			if request["rootTraceFunctionKey"] != "managed" {
				t.Fatal("root key")
			}
		}
		if request["completed"] == true {
			traceCount++
		}
	}
	if spanCount != 1 || traceCount != 1 {
		t.Fatalf("spans=%d traces=%d", spanCount, traceCount)
	}
}

func TestSubtree_LimitsAndMixedGuard(t *testing.T) {
	c, requests := subtreeClient(t)
	zero := 0
	_, err := c.Trace(context.Background(), "limited", func(ctx context.Context) (any, error) {
		autoTestCall(ctx, "child", func() int { return 1 })
		_, err := c.Span(ctx, "wrong", func(context.Context) (any, error) { t.Fatal("mixed body ran"); return nil, nil })
		var mixed *MixedTracingError
		if !errors.As(err, &mixed) {
			t.Fatalf("mixed error=%v", err)
		}
		return 1, nil
	}, TraceOptions{MaxCapturedSubtreeSpans: &zero})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	spans := 0
	for _, request := range requests() {
		if request["rawSpan"] != nil {
			spans++
		}
	}
	if spans != 1 {
		t.Fatalf("spans=%d", spans)
	}
}

func TestSubtree_MockOverrideAndGoroutineContext(t *testing.T) {
	c, _ := subtreeClient(t)
	if err := c.Node("leaf", NodeOptions{Finalize: func(any) (any, error) { t.Error("mock output was finalized again"); return nil, nil }}); err != nil {
		t.Fatal(err)
	}
	replay := &replayContext{mockTree: &mockTree{spans: map[string]mockSpan{}}, callCounters: map[string]int{}, mockStrategy: MockNone, mockOverrides: []MockOverride{{Match: func(SpanNodeMeta) bool { return true }, Value: 9}}}
	ctx := withReplayContext(context.Background(), replay)
	_, err := c.Trace(ctx, "root", func(ctx context.Context) (any, error) {
		result := make(chan int, 1)
		snapshot := CaptureAutoContext()
		go RunAutoContext(snapshot, func() { result <- autoTestCall(nil, "leaf", func() int { t.Error("mocked body ran"); return 0 }) })
		if value := <-result; value != 9 {
			t.Fatalf("value=%d", value)
		}
		return nil, nil
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSubtree_RejectsUncapturedMockNode(t *testing.T) {
	c, _ := subtreeClient(t)
	yes, no := true, false
	if err := c.Node("leaf", NodeOptions{Capture: &no, MockOnReplay: &yes}); err == nil {
		t.Fatal("uncaptured mock node was accepted")
	}
}

func TestSubtree_ReplayCanMockAbsorbedNestedRoot(t *testing.T) {
	c, _ := subtreeClient(t)
	replay := &replayContext{mockTree: &mockTree{spans: map[string]mockSpan{}}, callCounters: map[string]int{}, mockStrategy: MockNone, mockOverrides: []MockOverride{{Match: func(node SpanNodeMeta) bool { return node.SpanName == "nested" }, Value: 4}}}
	ctx := withReplayContext(context.Background(), replay)
	value, err := c.Trace(ctx, "root", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "nested", func(context.Context) (any, error) { t.Error("mocked nested root ran"); return 0, nil }, TraceOptions{})
	}, TraceOptions{})
	if value != 4 || err != nil {
		t.Fatalf("value=%v error=%v", value, err)
	}
}

func TestSubtree_SeedNestedRootStaysInOwnedTrace(t *testing.T) {
	c, requests := subtreeClient(t)
	ctx := withManagedTraceRoot(context.WithValue(context.Background(), seedContextKey{}, &seedContext{traceID: randomUUID()}))
	_, err := c.Span(ctx, "seed", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "seed", func(ctx context.Context) (any, error) {
			return c.Trace(ctx, "nested", func(ctx context.Context) (any, error) {
				return autoTestCall(ctx, "leaf", func() int { return 1 }), nil
			}, TraceOptions{})
		}, TraceOptions{})
	})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	traceIDs := map[any]bool{}
	spanCount, completions := 0, 0
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			spanCount++
			traceIDs[raw["trace_id"]] = true
		}
		if request["completed"] == true {
			completions++
		}
	}
	if len(traceIDs) != 1 || spanCount != 3 || completions != 1 {
		t.Fatalf("traces=%v spans=%d completions=%d", traceIDs, spanCount, completions)
	}
}

func TestSubtree_FinalizerFailurePreservesReturnAndPanic(t *testing.T) {
	c, requests := subtreeClient(t)
	if err := c.Node("leaf", NodeOptions{Finalize: func(any) (any, error) { panic("finalizer") }}); err != nil {
		t.Fatal(err)
	}
	value, err := c.Trace(context.Background(), "root", func(ctx context.Context) (any, error) {
		return autoTestCall(ctx, "leaf", func() int { return 3 }), nil
	}, TraceOptions{})
	if value != 3 || err != nil {
		t.Fatalf("value=%v err=%v", value, err)
	}
	func() {
		defer func() {
			if recover() != "original" {
				t.Error("panic changed")
			}
		}()
		_, _ = c.Trace(context.Background(), "panic", func(context.Context) (any, error) { panic("original") }, TraceOptions{})
	}()
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	found := false
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			data := raw["span_data"].(map[string]any)
			if data["name"] == "leaf" {
				found = data["error"] == "finalize failed: finalizer"
			}
		}
	}
	if !found {
		t.Fatal("finalizer failure was not recorded")
	}
}

func TestSubtree_UnfinishedTaskClosesOnceWithoutLateFinalizer(t *testing.T) {
	c, requests := subtreeClient(t)
	if err := c.Node("slow", NodeOptions{Finalize: func(any) (any, error) { t.Error("late finalizer ran"); return nil, nil }}); err != nil {
		t.Fatal(err)
	}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	_, err := c.Trace(context.Background(), "root", func(context.Context) (any, error) {
		snapshot := CaptureAutoContext()
		go RunAutoContext(snapshot, func() {
			defer close(done)
			autoTestCall(nil, "slow", func() int { close(started); <-release; return 1 })
		})
		<-started
		return nil, nil
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	<-done
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	count := 0
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			data := raw["span_data"].(map[string]any)
			if data["name"] == "slow" {
				count++
				if data["error"] == nil {
					t.Fatal("unfinished node missing error")
				}
			}
		}
	}
	if count != 1 {
		t.Fatalf("slow nodes=%d", count)
	}
}

func TestSubtree_NodeGuardUnderOptInSpan(t *testing.T) {
	c, _ := subtreeClient(t)
	if err := c.Node("leaf", NodeOptions{}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, ok := recover().(*MixedTracingError); !ok {
			t.Fatal("node inside span did not raise mixed tracing error")
		}
	}()
	_, _ = c.Span(context.Background(), "root", func(ctx context.Context) (any, error) {
		return autoTestCall(ctx, "leaf", func() int { t.Error("mixed node body ran"); return 1 }), nil
	})
}

func TestSubtree_CloseTimeoutStillClosesTransport(t *testing.T) {
	c, requests := subtreeClient(t)
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	_, err := c.Trace(context.Background(), "root", func(context.Context) (any, error) { return 1, nil }, TraceOptions{Finalize: func(v any) (any, error) { <-release; return v, nil }})
	if err != nil {
		t.Fatal(err)
	}
	if c.Close(time.Millisecond) {
		t.Fatal("close ignored unfinished finalizer")
	}
	if c.shouldRecord(context.Background()) || c.CaptureEnabled() {
		t.Fatal("timed out close left recording enabled")
	}
	close(release)
	if !c.waitAutoFinalizers(time.Second) {
		t.Fatal("finalizer did not finish")
	}
	_, _ = c.Trace(context.Background(), "later", func(context.Context) (any, error) { return 2, nil }, TraceOptions{})
	if len(requests()) != 0 {
		t.Fatal("closed client sent a span")
	}
}

type subtreePanicError struct{}

func (*subtreePanicError) Error() string { panic("error formatter failed") }

func TestSubtree_BrokenErrorFormatterDoesNotChangeResult(t *testing.T) {
	c, _ := subtreeClient(t)
	original := &subtreePanicError{}
	value, err := c.Trace(context.Background(), "root", func(context.Context) (any, error) { return 7, original }, TraceOptions{})
	if value != 7 || err != original {
		t.Fatal("instrumentation changed the application result")
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
}

type planMarshalCounter struct{ calls *atomic.Int32 }

func (m planMarshalCounter) MarshalJSON() ([]byte, error) {
	m.calls.Add(1)
	return []byte(`"counted"`), nil
}

func loadContentOffPlan(t *testing.T, c *Client, off map[string][]string) {
	t.Helper()
	t.Setenv("BITFAB_DISABLE_SIM_PLAN", "")
	var nodes []any
	for key, names := range off {
		for _, name := range names {
			nodes = append(nodes, map[string]any{"traceFunctionKey": key, "name": name, "captureContent": false})
		}
	}
	body := map[string]any{"nodes": nodes}
	plan := newSimulationPlan(func() (map[string]any, error) { return body, nil }, true)
	parsed, err := parseSimulationPlan(body)
	if err != nil {
		t.Fatal(err)
	}
	plan.contentOff = parsed
	plan.refreshAfter = time.Now().Add(time.Hour)
	c.httpClient.simulationPlan.stop()
	c.httpClient.simulationPlan = plan
}

func planTestNode(ctx context.Context, name string, calls *atomic.Int32) (result planMarshalCounter, err error) {
	node := EnterAutoNode(ctx, name, name, []any{planMarshalCounter{calls}}, []any{&result, &err})
	if node != nil {
		defer node.End(nil)
	}
	return planMarshalCounter{calls}, errors.New(name + " failed")
}

func sentSpansByName(requests []map[string]any) map[string][]map[string]any {
	byName := map[string][]map[string]any{}
	for _, request := range requests {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			data := raw["span_data"].(map[string]any)
			name, _ := data["name"].(string)
			byName[name] = append(byName[name], data)
		}
	}
	return byName
}

func TestSimulationPlan_SpanUnderTurnedOffCallsCarriesNearestCapturedAncestor(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"lanes": {"gated_invoke", "lane_call"}})

	_, err := c.Span(context.Background(), "lanes", func(ctx context.Context) (any, error) {
		return c.Span(ctx, "lanes", func(ctx context.Context) (any, error) {
			return c.Span(ctx, "lanes", func(ctx context.Context) (any, error) {
				for _, lane := range []string{"authority", "claims"} {
					_, _ = c.Span(ctx, "lanes", func(ctx context.Context) (any, error) {
						return c.Span(ctx, "lanes", func(context.Context) (any, error) {
							return lane, nil
						}, WithName("critique"))
					}, WithName("lane_call"))
				}
				return nil, nil
			}, WithName("gated_invoke"))
		}, WithName("confirm_outbound"))
	}, WithName("process"))
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}

	var confirmOutboundSpanID string
	var critiques []map[string]any
	for _, request := range requests() {
		raw, ok := request["rawSpan"].(map[string]any)
		if !ok {
			continue
		}
		data, _ := raw["span_data"].(map[string]any)
		switch name, _ := data["name"].(string); name {
		case "gated_invoke", "lane_call":
			t.Fatalf("%q was sent even though the plan turned its capture off", name)
		case "confirm_outbound":
			confirmOutboundSpanID, _ = raw["id"].(string)
		case "critique":
			critiques = append(critiques, raw)
		}
	}

	if confirmOutboundSpanID == "" {
		t.Fatal("confirm_outbound was not sent")
	}
	if len(critiques) != 2 {
		t.Fatalf("expected 2 critique spans, got %d", len(critiques))
	}
	for _, raw := range critiques {
		if parent, _ := raw["parent_id"].(string); parent == confirmOutboundSpanID {
			t.Error("critique recorded confirm_outbound as its parent; the recorded chain should be untouched")
		}
		if ancestor, _ := raw["nearest_captured_ancestor_id"].(string); ancestor != confirmOutboundSpanID {
			t.Errorf("nearest_captured_ancestor_id = %q, want %q", ancestor, confirmOutboundSpanID)
		}
	}
}

func TestSimulationPlan_SpanWhoseParentWasSentCarriesNoNearestCapturedAncestor(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{})

	_, err := c.Span(context.Background(), "plain", func(ctx context.Context) (any, error) {
		return c.Span(ctx, "plain", func(context.Context) (any, error) {
			return "done", nil
		}, WithName("helper"))
	}, WithName("process"))
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}

	for _, request := range requests() {
		raw, ok := request["rawSpan"].(map[string]any)
		if !ok {
			continue
		}
		if _, present := raw["nearest_captured_ancestor_id"]; present {
			t.Error("a span whose own parent was sent carried a nearest captured ancestor")
		}
	}
}

func autoCallChain(ctx context.Context, names ...string) {
	if len(names) == 0 {
		return
	}
	node := EnterAutoNode(ctx, names[0], names[0], nil, nil)
	if node != nil {
		defer node.End(nil)
		ctx = node.Context()
	}
	autoCallChain(ctx, names[1:]...)
}

func tracedAutoChain(t *testing.T, off []string, names ...string) map[string]map[string]any {
	t.Helper()
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"orders": off})
	_, err := c.Trace(context.Background(), "orders", func(ctx context.Context) (any, error) {
		autoCallChain(ctx, names...)
		return nil, nil
	}, TraceOptions{Name: "process"})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	sent := map[string]map[string]any{}
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			name, _ := raw["span_data"].(map[string]any)["name"].(string)
			sent[name] = raw
		}
	}
	for _, name := range off {
		if _, ok := sent[name]; ok {
			t.Fatalf("%q was sent even though the plan turned its capture off", name)
		}
	}
	return sent
}

func TestSubtree_CallUnderCaptureOffCallCarriesNearestCapturedAncestor(t *testing.T) {
	sent := tracedAutoChain(t, []string{"helper"}, "kept", "helper", "leaf")
	kept, leaf := sent["kept"], sent["leaf"]
	if kept == nil || leaf == nil {
		t.Fatalf("kept or leaf was not sent: %v", sent)
	}
	if leaf["parent_id"] == kept["id"] {
		t.Error("leaf recorded kept as its parent; the recorded chain should be untouched")
	}
	if ancestor, _ := leaf["nearest_captured_ancestor_id"].(string); ancestor != kept["id"] {
		t.Errorf("nearest_captured_ancestor_id = %q, want %q", ancestor, kept["id"])
	}
}

func TestSubtree_CallWhoseParentIsKeptCarriesNoNearestCapturedAncestor(t *testing.T) {
	sent := tracedAutoChain(t, []string{"helper"}, "kept", "leaf")
	leaf := sent["leaf"]
	if leaf == nil || leaf["parent_id"] != sent["kept"]["id"] {
		t.Fatalf("leaf was not sent under kept: %v", sent)
	}
	if _, present := leaf["nearest_captured_ancestor_id"]; present {
		t.Error("a call whose own parent was sent carried a nearest captured ancestor")
	}
}

func TestSubtree_CallUnderOnlyCaptureOffCallsFallsBackToTheRoot(t *testing.T) {
	sent := tracedAutoChain(t, []string{"helper", "inner"}, "helper", "inner", "leaf")
	root, leaf := sent["process"], sent["leaf"]
	if root == nil || leaf == nil {
		t.Fatalf("root or leaf was not sent: %v", sent)
	}
	if ancestor, _ := leaf["nearest_captured_ancestor_id"].(string); ancestor != root["id"] {
		t.Errorf("nearest_captured_ancestor_id = %q, want root %q", ancestor, root["id"])
	}
}

func TestSimulationPlan_LoadedPlanNeverBuildsContentOffContent(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"planned": {"secret"}, "optin": {"secret-span", "secret-start"}, "managed": {"managed"}})
	var secretCalls, publicCalls atomic.Int32
	_, err := c.Trace(context.Background(), "planned", func(ctx context.Context) (any, error) {
		_, _ = planTestNode(ctx, "secret", &secretCalls)
		_, _ = planTestNode(ctx, "public", &publicCalls)
		return nil, nil
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Span(context.Background(), "optin", func(context.Context) (any, error) {
		return planMarshalCounter{&secretCalls}, errors.New("secret-span failed")
	}, WithName("secret-span"), WithInput(planMarshalCounter{&secretCalls}))
	_, active := c.Start(context.Background(), "optin", "secret-start", WithInput(planMarshalCounter{&secretCalls}))
	active.SetOutput(planMarshalCounter{&secretCalls})
	active.SetError(errors.New("secret-start failed"))
	active.End()
	_, _ = c.Span(withManagedTraceRoot(context.Background()), "managed", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "managed", func(context.Context) (any, error) { return planMarshalCounter{&secretCalls}, nil }, TraceOptions{})
	}, WithInput(planMarshalCounter{&secretCalls}))
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	if calls := secretCalls.Load(); calls != 0 {
		t.Errorf("content-off values were serialized %d times", calls)
	}
	if publicCalls.Load() == 0 {
		t.Error("listed sibling content was never built")
	}
	byName := sentSpansByName(requests())
	for _, name := range []string{"secret", "secret-span", "secret-start", "managed"} {
		if len(byName[name]) != 1 {
			t.Fatalf("%s spans = %#v", name, byName[name])
		}
		data := byName[name][0]
		for _, field := range []string{"input", "output", "input_meta", "output_meta", "input_serialized", "output_serialized"} {
			if _, ok := data[field]; ok {
				t.Errorf("%s carried %s", name, field)
			}
		}
		if data["content_off_by_simulation_plan"] != true {
			t.Errorf("%s missing content-off marker: %#v", name, data)
		}
		if name != "managed" && data["error"] != name+" failed" {
			t.Errorf("%s lost error: %#v", name, data)
		}
	}
	if len(byName["public"]) != 1 {
		t.Fatalf("public spans = %#v", byName["public"])
	}
	public := byName["public"][0]
	if public["input"] == nil || public["output"] == nil || public["content_off_by_simulation_plan"] != nil || public["error"] != "public failed" {
		t.Errorf("public span lost content: %#v", public)
	}
}

func TestSubtree_ContentOffSpansAreNotSentOrCountedInCompletion(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"limited": {"secret"}})
	var traceID string
	counts, truncation := traceAndCount(t, c, requests, "limited", TraceOptions{}, func(ctx context.Context) {
		traceID = GetCurrentSpan(ctx).TraceID()
		callAuto(ctx, "public", 1)
		callAuto(ctx, "secret", 3)
		callAuto(ctx, "public", 2)
	})
	if counts["secret"] != 0 || counts["public"] != 3 || counts["limited"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation != nil {
		t.Fatalf("truncation = %#v", truncation)
	}
	completions := 0
	for _, request := range requests() {
		if trace, _ := request["rawTrace"].(map[string]any); trace != nil && trace["id"] == traceID && request["expectedSpanCount"] != nil {
			completions++
			if request["expectedSpanCount"] != float64(4) {
				t.Fatalf("expected span count = %v, want 4", request["expectedSpanCount"])
			}
		}
	}
	if completions != 1 {
		t.Fatalf("completions = %d, want 1", completions)
	}
}

func TestSubtree_DeclaredNodeIgnoresContentOffPlan(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"override": {"shared"}})
	if err := c.Node("declared-shared", NodeOptions{Name: "shared"}); err != nil {
		t.Fatal(err)
	}
	counts, _ := traceAndCount(t, c, requests, "override", TraceOptions{}, func(ctx context.Context) {
		promptTestNode(ctx, "declared-shared")
		promptTestNode(ctx, "shared")
	})
	if counts["shared"] != 1 || counts["override"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	data := sentSpansByName(requests())["shared"][0]
	if data["function_name"] != "declared-shared" || data["input"] == nil || data["output"] == nil || data["prompt"] != "declared-shared prompt" || data["content_off_by_simulation_plan"] != nil {
		t.Fatalf("declared node = %#v", data)
	}
}

func TestSubtree_NestedTraceRecordIgnoresContentOffPlan(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"outer": {"inner"}})
	counts, _ := traceAndCount(t, c, requests, "outer", TraceOptions{}, func(ctx context.Context) {
		_, _ = c.Trace(ctx, "inner-key", func(context.Context) (any, error) { return "private", nil }, TraceOptions{Name: "inner", Input: []any{"private"}})
	})
	if counts["inner"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	for _, data := range sentSpansByName(requests())["inner"] {
		if data["nested_trace_id"] == nil {
			continue
		}
		if data["input"] == nil || data["output"] != "private" || data["content_off_by_simulation_plan"] != nil || data["nested_trace_function_key"] != "inner-key" || data["nested_root_span_id"] == nil {
			t.Fatalf("nested trace record = %#v", data)
		}
		return
	}
	t.Fatal("nested trace record was not sent")
}

func TestSubtree_ContentOffSpanChildrenKeepOriginalParent(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"parented": {"secret"}})
	var secretID string
	counts, _ := traceAndCount(t, c, requests, "parented", TraceOptions{}, func(ctx context.Context) {
		autoNestedCall(ctx, "secret", func(ctx context.Context) {
			secretID = GetCurrentSpan(ctx).ID()
			callAuto(ctx, "public", 1)
		})
	})
	if counts["secret"] != 0 || counts["public"] != 1 || counts["parented"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	for _, request := range requests() {
		raw, _ := request["rawSpan"].(map[string]any)
		if raw != nil && raw["span_data"].(map[string]any)["name"] == "public" && (secretID == "" || raw["parent_id"] != secretID) {
			t.Fatalf("public parent = %v, want %q", raw["parent_id"], secretID)
		}
	}
}

func autoTraceTruncation(requests []map[string]any, traceID any) map[string]any {
	for _, request := range requests {
		trace, _ := request["rawTrace"].(map[string]any)
		if trace == nil || request["traceId"] != traceID && trace["id"] != traceID {
			continue
		}
		metadata, _ := trace["metadata"].(map[string]any)
		if _, ok := metadata["bitfab.truncated_by"]; ok {
			return metadata
		}
	}
	return nil
}

func traceAndCount(t *testing.T, c *Client, requests func() []map[string]any, key string, opts TraceOptions, body func(context.Context)) (map[string]int, map[string]any) {
	t.Helper()
	var traceID string
	_, err := c.Trace(context.Background(), key, func(ctx context.Context) (any, error) {
		traceID = GetCurrentSpan(ctx).TraceID()
		body(ctx)
		return nil, nil
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(10 * time.Second) {
		t.Fatal("flush")
	}
	counts := map[string]int{}
	sent := requests()
	for _, request := range sent {
		if raw, ok := request["rawSpan"].(map[string]any); ok && raw["trace_id"] == traceID {
			name, _ := raw["span_data"].(map[string]any)["name"].(string)
			counts[name]++
		}
	}
	return counts, autoTraceTruncation(sent, traceID)
}

func callAuto(ctx context.Context, symbol string, times int) {
	for i := 0; i < times; i++ {
		autoTestCall(ctx, symbol, func() int { return i })
	}
}

func TestSubtree_DefaultMaxCapturedSubtreeSpansCapsDiscoveredSpans(t *testing.T) {
	c, requests := subtreeClient(t)
	counts, truncation := traceAndCount(t, c, requests, "discovered-default", TraceOptions{}, func(ctx context.Context) {
		callAuto(ctx, "discovered", 520)
	})
	if counts["discovered"] != 500 || counts["discovered-default"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_captured_subtree_spans" || truncation["bitfab.dropped_spans"] != float64(20) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_ContentOffSpansDoNotCountTowardSubtreeLimit(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"hidden": {"secret", "secret-declared"}})
	for _, symbol := range []string{"declared", "secret-declared"} {
		if err := c.Node(symbol, NodeOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	subtree := 20
	counts, truncation := traceAndCount(t, c, requests, "hidden", TraceOptions{MaxCapturedSubtreeSpans: &subtree}, func(ctx context.Context) {
		callAuto(ctx, "secret", 30)
		callAuto(ctx, "discovered", 25)
		callAuto(ctx, "secret-declared", 10)
		callAuto(ctx, "declared", 60)
		callAuto(ctx, "secret", 5)
		callAuto(ctx, "secret-declared", 5)
	})
	if counts["secret"] != 0 || counts["discovered"] != subtree || counts["secret-declared"] != 15 || counts["declared"] != 60 || counts["hidden"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_captured_subtree_spans" || truncation["bitfab.dropped_spans"] != float64(5) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_ManyDeclaredNodesAllRecord(t *testing.T) {
	c, requests := subtreeClient(t)
	if err := c.Node("declared", NodeOptions{}); err != nil {
		t.Fatal(err)
	}
	counts, truncation := traceAndCount(t, c, requests, "many", TraceOptions{}, func(ctx context.Context) {
		callAuto(ctx, "declared", 10050)
		callAuto(ctx, "discovered", 520)
	})
	if counts["declared"] != 10050 || counts["discovered"] != 500 || counts["many"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_captured_subtree_spans" || truncation["bitfab.dropped_spans"] != float64(20) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_NegativeTraceLimitsAreRejected(t *testing.T) {
	c, _ := subtreeClient(t)
	negative := -1
	for _, opts := range []TraceOptions{{MaxCapturedSubtreeSpans: &negative}, {MaxPayloadBytesPerFunction: &negative}} {
		if _, err := c.Trace(context.Background(), "negative", func(context.Context) (any, error) { t.Fatal("body ran"); return nil, nil }, opts); err == nil {
			t.Fatalf("negative limit was accepted: %#v", opts)
		}
	}
}

func TestSubtree_MaxCapturedSubtreeSpansIsStrictUnderConcurrency(t *testing.T) {
	c, requests := subtreeClient(t)
	loadContentOffPlan(t, c, map[string][]string{"strict": {"secret", "secret-declared"}})
	for _, symbol := range []string{"declared", "secret-declared"} {
		if err := c.Node(symbol, NodeOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	limit := 10
	counts, truncation := traceAndCount(t, c, requests, "strict", TraceOptions{MaxCapturedSubtreeSpans: &limit}, func(ctx context.Context) {
		var wg sync.WaitGroup
		for _, symbol := range []string{"declared", "discovered", "discovered-other", "secret", "secret-declared"} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				callAuto(ctx, symbol, 20)
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				_, _ = c.Trace(ctx, "nested", func(ctx context.Context) (any, error) { return i, nil }, TraceOptions{})
			}
		}()
		wg.Wait()
	})
	if counts["discovered"]+counts["discovered-other"] != limit || counts["declared"] != 20 || counts["secret-declared"] != 20 || counts["nested"] != 5 || counts["secret"] != 0 || counts["strict"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_captured_subtree_spans" || truncation["bitfab.dropped_spans"] != float64(2*20-limit) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func autoNestedCall(ctx context.Context, symbol string, fn func(context.Context)) {
	node := EnterAutoNode(ctx, symbol, symbol, nil, nil)
	if node != nil {
		defer node.End(nil)
		ctx = node.Context()
	}
	fn(ctx)
}

func descendAuto(ctx context.Context, remaining int) {
	autoNestedCall(ctx, "descend", func(ctx context.Context) {
		if remaining > 0 {
			descendAuto(ctx, remaining-1)
		}
	})
}

func TestSubtree_RecordsDiscoveredCallsAtAnyDepth(t *testing.T) {
	c, requests := subtreeClient(t)
	counts, truncation := traceAndCount(t, c, requests, "unbounded-depth", TraceOptions{}, func(ctx context.Context) {
		descendAuto(ctx, 99)
	})
	if counts["descend"] != 100 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != nil {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_TruncationMetadataNamesLimitsAndDroppedCount(t *testing.T) {
	c, requests := subtreeClient(t)
	captured, payload := 4, 3000
	chunk := strings.Repeat("x", 1000)
	counts, truncation := traceAndCount(t, c, requests, "truncated", TraceOptions{MaxCapturedSubtreeSpans: &captured, MaxPayloadBytesPerFunction: &payload}, func(ctx context.Context) {
		for i := 0; i < 5; i++ {
			autoChunkCall(ctx, "keyOf", chunk)
		}
		callAuto(ctx, "discovered", 4)
	})
	if counts["truncated"] != 1 || counts["keyOf"] != 3 || counts["discovered"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_captured_subtree_spans,max_payload_bytes_per_function" || truncation["bitfab.dropped_spans"] != float64(5) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_UntruncatedTraceCarriesNoTruncationMetadata(t *testing.T) {
	c, requests := subtreeClient(t)
	var traceID string
	_, err := c.Trace(context.Background(), "whole", func(ctx context.Context) (any, error) {
		traceID = GetCurrentSpan(ctx).TraceID()
		GetCurrentTrace(ctx).SetMetadata(map[string]any{"ticket": "T-1"})
		callAuto(ctx, "child", 3)
		return nil, nil
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	found := false
	for _, request := range requests() {
		trace, _ := request["rawTrace"].(map[string]any)
		if trace == nil || trace["id"] != traceID {
			continue
		}
		found = true
		metadata, _ := trace["metadata"].(map[string]any)
		if metadata["ticket"] != "T-1" || len(metadata) != 1 {
			t.Fatalf("metadata = %#v", metadata)
		}
	}
	if !found {
		t.Fatal("trace completion was not sent")
	}
}

func TestSubtree_DroppedCallsPastLimitSkipTraceStateLockAndAllocations(t *testing.T) {
	c, _ := subtreeClient(t)
	if err := c.Node("declared", NodeOptions{}); err != nil {
		t.Fatal(err)
	}
	limit := 0
	_, err := c.Trace(context.Background(), "cheap", func(ctx context.Context) (any, error) {
		autoNestedCall(ctx, "declared", func(ctx context.Context) {
			scope := currentAutoScope(ctx)
			root := scope.frames[0].root
			parent := scope.frames[0].parent
			if node := EnterAutoNode(ctx, "dropped", "dropped", nil, nil); node != nil {
				t.Error("a call dropped by MaxCapturedSubtreeSpans still built an invocation handle")
			}
			traceStateStore.Lock()
			done := make(chan float64)
			go func() {
				done <- testing.AllocsPerRun(1000, func() {
					if r, limited := root.add(parent, "dropped", "function", "dropped", nil, simulationPlanApplies, false); r != nil || !limited {
						t.Error("call past MaxCapturedSubtreeSpans was recorded")
					}
				})
			}()
			select {
			case allocs := <-done:
				traceStateStore.Unlock()
				if allocs != 0 {
					t.Errorf("dropped call allocated %v times", allocs)
				}
			case <-time.After(5 * time.Second):
				traceStateStore.Unlock()
				<-done
				t.Error("dropped call waited on the trace state lock")
			}
			if root.truncatedBy.Load() != truncatedByMaxCapturedSubtreeSpans || root.droppedSpans.Load() < 1001 {
				t.Errorf("truncatedBy=%d dropped=%d", root.truncatedBy.Load(), root.droppedSpans.Load())
			}
		})
		return nil, nil
	}, TraceOptions{MaxCapturedSubtreeSpans: &limit})
	if err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSubtree_DroppedCallPastMaxCapturedSubtreeSpans(b *testing.B) {
	c := newTestClient("http://127.0.0.1:1")
	defer c.Close(time.Second)
	if err := c.Node("declared", NodeOptions{}); err != nil {
		b.Fatal(err)
	}
	limit := 0
	_, _ = c.Trace(context.Background(), "bench", func(ctx context.Context) (any, error) {
		autoNestedCall(ctx, "declared", func(ctx context.Context) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				autoTestCall(ctx, "dropped", func() int { return 0 })
			}
		})
		return nil, nil
	}, TraceOptions{MaxCapturedSubtreeSpans: &limit})
}

type skipProbeDepthKey struct{}

func enterSkipProbe(ctx context.Context, symbol string, outputs []any) (context.Context, *AutoNode) {
	node := EnterAutoNode(ctx, symbol, symbol[strings.LastIndex(symbol, ".")+1:], nil, outputs)
	if node == nil {
		return ctx, nil
	}
	return node.Context(), node
}

func skipProbeAsyncRoot(ctx context.Context) (result any, err error) {
	ctx, node := enterSkipProbe(ctx, AutoFunctionSymbol("skipProbeAsyncRoot"), []any{&result, &err})
	if node != nil {
		defer func() {
			p := recover()
			node.End(p)
			if p != nil {
				panic(p)
			}
		}()
	}
	if ctx.Value(skipProbeDepthKey{}) != nil {
		return 1, nil
	}
	done := make(chan struct{})
	inner := context.WithValue(ctx, skipProbeDepthKey{}, 1)
	time.AfterFunc(0, func() { _, _ = skipProbeAsyncRoot(inner); close(done) })
	<-done
	return 0, nil
}

func skipProbeRecursive(ctx context.Context) (result any, err error) {
	ctx, node := enterSkipProbe(ctx, AutoFunctionSymbol("skipProbeRecursive"), []any{&result, &err})
	if node != nil {
		defer func() {
			p := recover()
			node.End(p)
			if p != nil {
				panic(p)
			}
		}()
	}
	depth, _ := ctx.Value(skipProbeDepthKey{}).(int)
	if depth < 2 {
		return skipProbeRecursive(context.WithValue(ctx, skipProbeDepthKey{}, depth+1))
	}
	return depth, nil
}

func skipProbeAgent(ctx context.Context) (result any, err error) {
	_, node := enterSkipProbe(ctx, AutoFunctionSymbol("skipProbeAgent"), []any{&result, &err})
	if node != nil {
		defer func() {
			p := recover()
			node.End(p)
			if p != nil {
				panic(p)
			}
		}()
	}
	return 7, nil
}

func flushedRawSpans(t *testing.T, c *Client, requests func() []map[string]any) []map[string]any {
	t.Helper()
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	var spans []map[string]any
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			spans = append(spans, raw)
		}
	}
	return spans
}

func rawSpanNames(spans []map[string]any) []string {
	var names []string
	for _, span := range spans {
		names = append(names, span["span_data"].(map[string]any)["name"].(string))
	}
	sort.Strings(names)
	return names
}

func TestSubtree_RootCalledAgainOnUninstrumentedGoroutineIsRecorded(t *testing.T) {
	c, requests := subtreeClient(t)
	if _, err := c.Trace(context.Background(), "async-root", skipProbeAsyncRoot, TraceOptions{}); err != nil {
		t.Fatal(err)
	}
	spans := flushedRawSpans(t, c, requests)
	if got := rawSpanNames(spans); !reflect.DeepEqual(got, []string{"skipProbeAsyncRoot", "skipProbeAsyncRoot"}) {
		t.Fatalf("names = %v", got)
	}
	var root map[string]any
	for _, span := range spans {
		if span["parent_id"] == nil || span["parent_id"] == "" {
			root = span
		}
	}
	for _, span := range spans {
		if span["parent_id"] != nil && span["parent_id"] != "" && span["parent_id"] != root["id"] {
			t.Fatalf("goroutine call was not parented under the root: %#v", spans)
		}
	}
}

func TestSubtree_PlainRootRecordsOnce(t *testing.T) {
	c, requests := subtreeClient(t)
	if _, err := c.Trace(context.Background(), "agent-root", skipProbeAgent, TraceOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := rawSpanNames(flushedRawSpans(t, c, requests)); !reflect.DeepEqual(got, []string{"skipProbeAgent"}) {
		t.Fatalf("names = %v", got)
	}
}

func TestSubtree_RootRecursionIsRecorded(t *testing.T) {
	c, requests := subtreeClient(t)
	if _, err := c.Trace(context.Background(), "recursive-root", skipProbeRecursive, TraceOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := rawSpanNames(flushedRawSpans(t, c, requests)); !reflect.DeepEqual(got, []string{"skipProbeRecursive", "skipProbeRecursive", "skipProbeRecursive"}) {
		t.Fatalf("names = %v", got)
	}
}

func TestSubtree_SpanOverConfiguredNodeRecordsOnceAndNodeAppliesUnderTrace(t *testing.T) {
	c, requests := subtreeClient(t)
	if err := c.Node(skipProbeAgent, NodeOptions{Name: "AgentNode", Type: "agent"}); err != nil {
		t.Fatal(err)
	}
	result, err := c.Span(context.Background(), "explicit-agent", skipProbeAgent)
	if err != nil || result != 7 {
		t.Fatalf("result=%v err=%v", result, err)
	}
	if got := rawSpanNames(flushedRawSpans(t, c, requests)); !reflect.DeepEqual(got, []string{"explicit-agent"}) {
		t.Fatalf("span names = %v", got)
	}
	_, err = c.Trace(context.Background(), "outer", func(ctx context.Context) (any, error) { return skipProbeAgent(ctx) }, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := rawSpanNames(flushedRawSpans(t, c, requests)); !reflect.DeepEqual(got, []string{"AgentNode", "explicit-agent", "outer"}) {
		t.Fatalf("trace names = %v", got)
	}
}

func skipProbeNodeRoot(ctx context.Context) (result any, err error) {
	ctx, node := enterSkipProbe(ctx, AutoFunctionSymbol("skipProbeNodeRoot"), []any{&result, &err})
	if node != nil {
		defer func() {
			p := recover()
			node.End(p)
			if p != nil {
				panic(p)
			}
		}()
	}
	return autoTestCall(ctx, "leaf", func() int { return 3 }), nil
}

func nodeRootClient(t *testing.T) (*Client, func() []map[string]any) {
	t.Helper()
	c, requests := subtreeClient(t)
	if err := c.Node(skipProbeNodeRoot, NodeOptions{Name: "NodeName", Type: "guardrail"}); err != nil {
		t.Fatal(err)
	}
	return c, requests
}

func spanTreeLines(spans []map[string]any) []string {
	names := map[any]string{}
	for _, span := range spans {
		names[span["id"]] = span["span_data"].(map[string]any)["name"].(string)
	}
	var lines []string
	for _, span := range spans {
		data := span["span_data"].(map[string]any)
		parent := "<root>"
		if id := span["parent_id"]; id != nil && id != "" {
			parent = names[id]
		}
		lines = append(lines, fmt.Sprintf("%s:%s <- %s", data["name"], data["type"], parent))
	}
	sort.Strings(lines)
	return lines
}

func spansByTrace(spans []map[string]any) map[any][]map[string]any {
	traces := map[any][]map[string]any{}
	for _, span := range spans {
		traces[span["trace_id"]] = append(traces[span["trace_id"]], span)
	}
	return traces
}

var nodeRootTraceOptions = TraceOptions{Name: "RootName", Type: "agent"}

func TestSubtree_RootWithNodeSettingsRecordsOneRootSpan(t *testing.T) {
	c, requests := nodeRootClient(t)
	if _, err := c.Trace(context.Background(), "root-key", skipProbeNodeRoot, nodeRootTraceOptions); err != nil {
		t.Fatal(err)
	}
	got := spanTreeLines(flushedRawSpans(t, c, requests))
	want := []string{"RootName:agent <- <root>", "leaf:function <- RootName"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tree = %v", got)
	}
}

func TestSubtree_RootWithNodeSettingsNestedInAnotherRootRecordsOneLinkedCopy(t *testing.T) {
	c, requests := nodeRootClient(t)
	_, err := c.Trace(context.Background(), "outer", func(ctx context.Context) (any, error) {
		return c.Trace(ctx, "root-key", skipProbeNodeRoot, nodeRootTraceOptions)
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	traces := spansByTrace(flushedRawSpans(t, c, requests))
	if len(traces) != 2 {
		t.Fatalf("traces = %v", traces)
	}
	var outer, nested []map[string]any
	for _, spans := range traces {
		if len(spans) == 3 {
			outer = spans
		} else {
			nested = spans
		}
	}
	if got := spanTreeLines(outer); !reflect.DeepEqual(got, []string{"RootName:function <- outer", "leaf:function <- RootName", "outer:custom <- <root>"}) {
		t.Fatalf("outer tree = %v", got)
	}
	if got := spanTreeLines(nested); !reflect.DeepEqual(got, []string{"RootName:agent <- <root>", "leaf:function <- RootName"}) {
		t.Fatalf("nested tree = %v", got)
	}
	for _, span := range outer {
		data := span["span_data"].(map[string]any)
		if data["name"] == "RootName" && data["nested_trace_id"] != nested[0]["trace_id"] {
			t.Fatalf("copy is not linked to the nested trace: %#v", data)
		}
	}
}

func TestSubtree_NodeSettingsApplyWhenCalledDirectlyBeneathAnotherRoot(t *testing.T) {
	c, requests := nodeRootClient(t)
	_, err := c.Trace(context.Background(), "outer", func(ctx context.Context) (any, error) { return skipProbeNodeRoot(ctx) }, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := spanTreeLines(flushedRawSpans(t, c, requests))
	want := []string{"NodeName:guardrail <- outer", "leaf:function <- NodeName", "outer:custom <- <root>"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tree = %v", got)
	}
}

func callJevNode(ctx context.Context) (result string) {
	node := EnterAutoNode(ctx, "callJev", "callJev", nil, []any{&result})
	if node != nil {
		defer node.End(nil)
		ctx = node.Context()
	}
	GetCurrentSpan(ctx).AddContext(map[string]any{"model": "jev-1.13.0", "inputTokens": 1000})
	GetCurrentSpan(ctx).SetPrompt("jev prompt")
	return "kept"
}

func runNestedLlmShape(t *testing.T) map[string]map[string]map[string]any {
	t.Helper()
	c, requests := subtreeClient(t)
	if err := c.Node("callJev", NodeOptions{Name: "JevCall", Type: "llm"}); err != nil {
		t.Fatal(err)
	}
	_, err := c.Trace(context.Background(), "outer-judge", func(ctx context.Context) (any, error) {
		GetCurrentSpan(ctx).AddContext(map[string]any{"model": "gemini", "inputTokens": 5})
		return c.Trace(ctx, "inner-screen", func(ctx context.Context) (any, error) {
			GetCurrentSpan(ctx).AddContext(map[string]any{"model": "screen-model", "inputTokens": 7})
			return callJevNode(ctx), nil
		}, TraceOptions{Name: "Screen", Type: "agent"})
	}, TraceOptions{Name: "Judge", Type: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	var spans []map[string]any
	for _, request := range requests() {
		if raw, ok := request["rawSpan"].(map[string]any); ok {
			spans = append(spans, raw)
		}
	}
	var outerTraceID any
	for _, span := range spans {
		if span["span_data"].(map[string]any)["name"] == "Judge" {
			outerTraceID = span["trace_id"]
		}
	}
	byTrace := map[string]map[string]map[string]any{"outer": {}, "inner": {}}
	for _, span := range spans {
		data := span["span_data"].(map[string]any)
		side := "inner"
		if span["trace_id"] == outerTraceID {
			side = "outer"
		}
		byTrace[side][data["name"].(string)] = data
	}
	return byTrace
}

func TestSubtree_NestedCopyKeepsContextsAndPrompt(t *testing.T) {
	spans := runNestedLlmShape(t)
	innerCall, outerCopy := spans["inner"]["JevCall"], spans["outer"]["JevCall"]
	if innerCall == nil || outerCopy == nil {
		t.Fatalf("missing JevCall spans: %#v", spans)
	}
	if fmt.Sprint(innerCall["contexts"]) != "[map[inputTokens:1000 model:jev-1.13.0]]" {
		t.Fatalf("inner contexts = %#v", innerCall["contexts"])
	}
	if !reflect.DeepEqual(outerCopy["contexts"], innerCall["contexts"]) {
		t.Fatalf("outer copy contexts = %#v, inner = %#v", outerCopy["contexts"], innerCall["contexts"])
	}
	if outerCopy["prompt"] != "jev prompt" || innerCall["prompt"] != "jev prompt" {
		t.Fatalf("prompts = %#v / %#v", outerCopy["prompt"], innerCall["prompt"])
	}
	innerRoot, outerLink := spans["inner"]["Screen"], spans["outer"]["Screen"]
	if outerLink == nil || outerLink["nested_trace_id"] == nil {
		t.Fatalf("missing link span: %#v", outerLink)
	}
	if fmt.Sprint(innerRoot["contexts"]) != "[map[inputTokens:7 model:screen-model]]" {
		t.Fatalf("inner root contexts = %#v", innerRoot["contexts"])
	}
	if !reflect.DeepEqual(outerLink["contexts"], innerRoot["contexts"]) {
		t.Fatalf("link contexts = %#v, inner root = %#v", outerLink["contexts"], innerRoot["contexts"])
	}
}

func TestSubtree_NestedCopyLeavesOuterRootContexts(t *testing.T) {
	spans := runNestedLlmShape(t)
	outerRoot := spans["outer"]["Judge"]
	if fmt.Sprint(outerRoot["contexts"]) != "[map[inputTokens:5 model:gemini]]" {
		t.Fatalf("outer root contexts = %#v", outerRoot["contexts"])
	}
	if outerRoot["prompt"] != nil {
		t.Fatalf("outer root prompt = %#v", outerRoot["prompt"])
	}
}

func autoChunkCall(ctx context.Context, symbol, chunk string) (result int) {
	node := EnterAutoNode(ctx, symbol, symbol, []any{chunk}, []any{&result})
	if node != nil {
		defer node.End(nil)
		if node.Mocked() {
			node.AssignMock()
			return
		}
	}
	return len(chunk)
}

func TestSubtree_PayloadBytesPerFunctionStopsLoopHelperAndKeepsOthers(t *testing.T) {
	c, requests := subtreeClient(t)
	limit := 3000
	chunk := strings.Repeat("x", 1000)
	total := 0
	counts, truncation := traceAndCount(t, c, requests, "payload-loop-agent", TraceOptions{MaxPayloadBytesPerFunction: &limit}, func(ctx context.Context) {
		for i := 0; i < 10; i++ {
			total += autoChunkCall(ctx, "keyOf", chunk) + autoTestCall(ctx, "small", func() int { return i })
		}
	})
	if total != 10_045 {
		t.Fatalf("total = %d", total)
	}
	if counts["keyOf"] != 3 || counts["small"] != 10 || counts["payload-loop-agent"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if truncation["bitfab.truncated_by"] != "max_payload_bytes_per_function" || truncation["bitfab.dropped_spans"] != float64(7) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_PayloadBytesPerFunctionStartsEachRootCallEmpty(t *testing.T) {
	c, requests := subtreeClient(t)
	limit := 3000
	chunk := strings.Repeat("x", 1000)
	for run := 0; run < 2; run++ {
		counts, _ := traceAndCount(t, c, requests, "payload-per-root-agent", TraceOptions{MaxPayloadBytesPerFunction: &limit}, func(ctx context.Context) {
			for i := 0; i < 4; i++ {
				autoChunkCall(ctx, "keyOf", chunk)
			}
		})
		if counts["keyOf"] != 3 {
			t.Fatalf("run %d counts = %#v", run, counts)
		}
	}
}

func TestSubtree_PayloadBytesPerFunctionRecordsEveryDeclaredNodeCall(t *testing.T) {
	c, requests := subtreeClient(t)
	if err := c.Node("declaredKey", NodeOptions{}); err != nil {
		t.Fatal(err)
	}
	limit := 3000
	chunk := strings.Repeat("x", 1000)
	total := 0
	counts, truncation := traceAndCount(t, c, requests, "payload-declared-agent", TraceOptions{MaxPayloadBytesPerFunction: &limit}, func(ctx context.Context) {
		for i := 0; i < 10; i++ {
			total += autoChunkCall(ctx, "declaredKey", chunk)
		}
	})
	if total != 10_000 || counts["declaredKey"] != 10 {
		t.Fatalf("total = %d, counts = %#v", total, counts)
	}
	if truncation != nil {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func TestSubtree_PayloadBytesPerFunctionDefaultsToTwoHundredFiftyMillion(t *testing.T) {
	c, requests := subtreeClient(t)
	chunk := strings.Repeat("x", 7_000_000)
	total := 0
	counts, truncation := traceAndCount(t, c, requests, "payload-default-agent", TraceOptions{}, func(ctx context.Context) {
		for i := 0; i < 40; i++ {
			total += autoChunkCall(ctx, "keyOf", chunk)
		}
	})
	if total != 280_000_000 || counts["keyOf"] != 36 {
		t.Fatalf("total = %d, counts = %#v", total, counts)
	}
	if truncation["bitfab.truncated_by"] != "max_payload_bytes_per_function" || truncation["bitfab.dropped_spans"] != float64(4) {
		t.Fatalf("truncation = %#v", truncation)
	}
}

func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	resetWarnOnce()
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() {
		log.SetOutput(previous)
		resetWarnOnce()
	})
	return &output
}

func TestSubtree_EachLimitWarnsOncePerTraceKey(t *testing.T) {
	spanLimit := 2
	payloadLimit := 3000
	chunk := strings.Repeat("x", 1000)
	cases := []struct {
		key   string
		opts  TraceOptions
		limit string
		body  func(context.Context)
	}{
		{"warn-span-limit-agent", TraceOptions{MaxCapturedSubtreeSpans: &spanLimit}, "max_captured_subtree_spans", func(ctx context.Context) {
			for i := 0; i < 4; i++ {
				autoTestCall(ctx, "leaf", func() int { return i })
			}
		}},
		{"warn-payload-limit-agent", TraceOptions{MaxPayloadBytesPerFunction: &payloadLimit}, "max_payload_bytes_per_function", func(ctx context.Context) {
			for i := 0; i < 10; i++ {
				autoChunkCall(ctx, "keyOf", chunk)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.limit, func(t *testing.T) {
			c, requests := subtreeClient(t)
			output := captureWarnings(t)
			for i := 0; i < 2; i++ {
				_, truncation := traceAndCount(t, c, requests, tc.key, tc.opts, tc.body)
				if truncation["bitfab.truncated_by"] != tc.limit {
					t.Fatalf("truncation = %#v", truncation)
				}
			}
			if got := strings.Count(output.String(), fmt.Sprintf("%q hit an automatic subtree capture limit", tc.key)); got != 1 {
				t.Fatalf("warnings = %d, output = %q", got, output.String())
			}
		})
	}
}

func TestMixedTracingErrorRemediesNeverRecommendSpan(t *testing.T) {
	cases := map[string]string{
		"span":  "configure the function with Client.Node instead",
		"trace": "Make the caller a Client.Trace root as well",
		"node":  "Make the caller a Client.Trace root",
	}
	for entered, remedy := range cases {
		active := "trace"
		if entered != "span" {
			active = "span"
		}
		message := (&MixedTracingError{Entered: entered, Active: active}).Error()
		if !strings.HasPrefix(message, "bitfab: cannot enter "+entered+" instrumentation inside "+active+" instrumentation. ") {
			t.Fatalf("%s: message=%q", entered, message)
		}
		if !strings.Contains(message, remedy) || !strings.Contains(message, "Span and Start are deprecated") {
			t.Fatalf("%s: message=%q", entered, message)
		}
	}
}
