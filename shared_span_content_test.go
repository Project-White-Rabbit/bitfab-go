package bitfab

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	sharedCallKey      = "whole-call"
	sharedTurnKey      = "one-turn"
	sharedContentPath  = "testdata/shared_span_content.json"
	recordContentEnv   = "WRITE_SHARED_SPAN_CONTENT"
	sharedLookUpSymbol = "look_up"
)

type sharedCustomer struct {
	Name  string    `json:"name"`
	Since time.Time `json:"since"`
}

type preparedCounter struct {
	prepared *atomic.Int32
}

func (c preparedCounter) MarshalJSON() ([]byte, error) {
	callers := make([]uintptr, 64)
	frames := runtime.CallersFrames(callers[:runtime.Callers(1, callers)])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, ".capValueSized") {
			c.prepared.Add(1)
		}
		if !more {
			return []byte(`"counted"`), nil
		}
	}
}

func lookUp(ctx context.Context, request any, reply any, failure error) (result any, err error) {
	node := EnterAutoNode(ctx, sharedLookUpSymbol, sharedLookUpSymbol, []any{request, 3}, []any{&result, &err})
	if node != nil {
		defer func() { node.End(nil) }()
	}
	return reply, failure
}

func inBothTraces(t *testing.T, c *Client, body func(context.Context)) {
	t.Helper()
	_, err := c.Trace(context.Background(), sharedCallKey, func(ctx context.Context) (any, error) {
		return c.Trace(ctx, sharedTurnKey, func(ctx context.Context) (any, error) {
			body(ctx)
			return "done", nil
		}, TraceOptions{})
	}, TraceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(5 * time.Second) {
		t.Fatal("spans were not delivered")
	}
}

func lookUpSpans(spans []map[string]any) []map[string]any {
	var found []map[string]any
	for _, payload := range spans {
		raw, ok := payload["rawSpan"].(map[string]any)
		if !ok {
			continue
		}
		data := raw["span_data"].(map[string]any)
		if data["name"] == sharedLookUpSymbol {
			found = append(found, map[string]any{
				"rootTraceFunctionKey": payload["rootTraceFunctionKey"],
				"errors":               payload["errors"],
				"spanShape":            payload[spanShapeField],
				"spanData":             data,
			})
		}
	}
	sort.Slice(found, func(i, j int) bool {
		return found[i]["rootTraceFunctionKey"].(string) < found[j]["rootTraceFunctionKey"].(string)
	})
	return found
}

func withoutIDs(t *testing.T, spans []map[string]any) any {
	t.Helper()
	body, err := json.Marshal(spans)
	if err != nil {
		t.Fatal(err)
	}
	body = regexp.MustCompile(`"goroutine_id":\d+|"thread_id":\d+`).ReplaceAll(body, []byte(`"thread_id":0`))
	var plain any
	if err := json.Unmarshal(body, &plain); err != nil {
		t.Fatal(err)
	}
	return plain
}

func TestSharedSpanContent_KeepsBothPayloads(t *testing.T) {
	rich := map[string]any{
		"messages": []any{map[string]any{"role": "user", "content": "héllo <b>"}},
		"customer": sharedCustomer{Name: "Ada", Since: time.Date(2020, 5, 6, 0, 0, 0, 0, time.UTC)},
		"bytes":    []byte{1, 2, 3},
	}
	scenarios := map[string]struct {
		contentOffIn string
		request      any
		reply        any
		failure      error
	}{
		"rich values":                  {request: rich, reply: rich},
		"a failed call":                {request: rich, failure: errors.New("no city")},
		"an oversized input":           {request: strings.Repeat("x", MaxSerializedValueBytes+1), reply: 1},
		"an oversized output":          {request: 1, reply: strings.Repeat("x", MaxSerializedValueBytes+1)},
		"a value JSON cannot hold":     {request: map[string]any{"run": func() {}, "city": "Paris"}, reply: 1},
		"content off in the call only": {contentOffIn: sharedCallKey, request: rich, reply: rich},
		"content off in the turn only": {contentOffIn: sharedTurnKey, request: rich, reply: rich},
	}
	recorded := map[string]any{}
	writing := os.Getenv(recordContentEnv) != ""
	if !writing {
		body, err := os.ReadFile(sharedContentPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &recorded); err != nil {
			t.Fatal(err)
		}
	}
	for name, scenario := range scenarios {
		t.Run(name, func(t *testing.T) {
			c, requests := subtreeClient(t)
			copies := 2
			if scenario.contentOffIn != "" {
				copies = 1
				loadContentOffPlan(t, c, map[string][]string{scenario.contentOffIn: {sharedLookUpSymbol}})
			}
			inBothTraces(t, c, func(ctx context.Context) {
				_, _ = lookUp(ctx, scenario.request, scenario.reply, scenario.failure)
			})
			spans := lookUpSpans(requests())
			if len(spans) != copies {
				t.Fatalf("got %d copies, want %d", len(spans), copies)
			}
			sent := withoutIDs(t, spans)
			if writing {
				recorded[name] = sent
				return
			}
			if !reflect.DeepEqual(sent, recorded[name]) {
				t.Fatalf("payloads changed:\n got %v\nwant %v", sent, recorded[name])
			}
		})
	}
	if writing {
		body, err := json.MarshalIndent(recorded, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(sharedContentPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(sharedContentPath, append(body, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSharedSpanContent_PreparesInputAndOutputOnce(t *testing.T) {
	c, requests := subtreeClient(t)
	var input, output atomic.Int32
	inBothTraces(t, c, func(ctx context.Context) {
		_, _ = lookUp(ctx, preparedCounter{&input}, preparedCounter{&output}, nil)
	})
	if copies := len(lookUpSpans(requests())); copies != 2 {
		t.Fatalf("got %d copies, want 2", copies)
	}
	if input.Load() != 1 || output.Load() != 1 {
		t.Fatalf("prepared input %d times and output %d times, want once each", input.Load(), output.Load())
	}
}

func TestSharedSpanContent_PreparesAChangedValueAgain(t *testing.T) {
	c, requests := subtreeClient(t)
	inBothTraces(t, c, func(ctx context.Context) {
		request := map[string]any{"messages": 1}
		_, _ = lookUp(ctx, request, nil, nil)
		request["messages"] = 2
		_, _ = lookUp(ctx, request, nil, nil)
	})
	counts := map[string]int{}
	for _, span := range lookUpSpans(requests()) {
		input := span["spanData"].(map[string]any)["input"].([]any)
		messages := input[0].(map[string]any)["messages"].(float64)
		counts[strconv.Itoa(int(messages))]++
	}
	if !reflect.DeepEqual(counts, map[string]int{"1": 2, "2": 2}) {
		t.Fatalf("copies per version of the request = %v", counts)
	}
}
