package bitfab

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

const funcPlaceholder = "<unserializable: func(string)>"

type placeholderRequest struct {
	Query  string       `json:"query"`
	OnStep func(string) `json:"on_step"`
}

func placeholderSentence(location string) string {
	return "Bitfab: " + location + ` was recorded as "<unserializable: func(string)>", the text the SDK stores for a value it cannot record, such as a func. A scenario run cannot pass that back in. Set it in this registry entry's input adapter (ReplayOptions.AdaptInputs).`
}

func TestFindRecordedPlaceholder(t *testing.T) {
	tests := []struct {
		name      string
		recorded  any
		wantKey   string
		wantText  string
		wantFound bool
	}{
		{name: "placeholder at the top", recorded: funcPlaceholder, wantText: funcPlaceholder, wantFound: true},
		{name: "oversize placeholder", recorded: "<unserializable: too_large_9_bytes>", wantText: "<unserializable: too_large_9_bytes>", wantFound: true},
		{name: "placeholder under a key", recorded: map[string]any{"query": "q", "on_step": funcPlaceholder}, wantKey: "on_step", wantText: funcPlaceholder, wantFound: true},
		{name: "first key in sorted order", recorded: map[string]any{"b": funcPlaceholder, "a": "<unserializable: chan int>"}, wantKey: "a", wantText: "<unserializable: chan int>", wantFound: true},
		{name: "plain string", recorded: "hello"},
		{name: "text that only starts like a placeholder", recorded: "<unserializable: func"},
		{name: "map without placeholder", recorded: map[string]any{"query": "q"}},
		{name: "placeholder two levels down", recorded: map[string]any{"outer": map[string]any{"inner": funcPlaceholder}}},
		{name: "slice", recorded: []any{funcPlaceholder}},
		{name: "nil", recorded: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			key, text, found := findRecordedPlaceholder(test.recorded)
			if key != test.wantKey || text != test.wantText || found != test.wantFound {
				t.Fatalf("findRecordedPlaceholder = (%q, %q, %v), want (%q, %q, %v)", key, text, found, test.wantKey, test.wantText, test.wantFound)
			}
		})
	}
}

func TestRecordedPlaceholderMessageNamesTheArgument(t *testing.T) {
	tests := []struct {
		name     string
		index    int
		target   reflect.Type
		recorded any
		want     string
	}{
		{
			name:     "func argument",
			index:    1,
			target:   reflect.TypeOf(func(string) {}),
			recorded: funcPlaceholder,
			want:     placeholderSentence("argument 2 (func(string))"),
		},
		{
			name:     "struct field uses the Go field name",
			index:    0,
			target:   reflect.TypeOf(placeholderRequest{}),
			recorded: map[string]any{"query": "q", "on_step": funcPlaceholder},
			want:     placeholderSentence("argument 1 (bitfab.placeholderRequest) field OnStep"),
		},
		{
			name:     "pointer to struct",
			index:    0,
			target:   reflect.TypeOf(&placeholderRequest{}),
			recorded: map[string]any{"on_step": funcPlaceholder},
			want:     placeholderSentence("argument 1 (*bitfab.placeholderRequest) field OnStep"),
		},
		{
			name:     "map key",
			index:    2,
			target:   reflect.TypeOf(map[string]any{}),
			recorded: map[string]any{"on_step": funcPlaceholder},
			want:     placeholderSentence(`argument 3 (map[string]interface {}) key "on_step"`),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, found := recordedPlaceholderMessage(test.index, test.target, test.recorded)
			if !found || got != test.want {
				t.Fatalf("message = %q (found %v), want %q", got, found, test.want)
			}
		})
	}
	if _, found := recordedPlaceholderMessage(0, reflect.TypeOf(""), "hello"); found {
		t.Fatal("plain string reported as a placeholder")
	}
}

func TestReplayDecodeErrorBlamesThePlaceholderOnlyWhenItCausesTheFailure(t *testing.T) {
	type mixed struct {
		Count  int          `json:"count"`
		Label  string       `json:"label"`
		OnStep func(string) `json:"on_step"`
	}
	target := reflect.TypeOf(mixed{})
	decodeErr := errors.New("decode failed")

	err := replayDecodeError(0, target, map[string]any{"count": float64(1), "on_step": funcPlaceholder}, decodeErr)
	var placeholderErr *recordedPlaceholderError
	if !errors.As(err, &placeholderErr) || err.Error() != placeholderSentence("argument 1 (bitfab.mixed) field OnStep") {
		t.Fatalf("placeholder decode error = %v", err)
	}

	err = replayDecodeError(0, target, map[string]any{"count": "not a number", "label": funcPlaceholder}, decodeErr)
	if errors.As(err, &placeholderErr) || err.Error() != "input 0: decode failed" {
		t.Fatalf("unrelated decode error = %v", err)
	}

	err = replayDecodeError(0, target, map[string]any{"count": "not a number"}, decodeErr)
	if err.Error() != "input 0: decode failed" {
		t.Fatalf("decode error without placeholder = %v", err)
	}
}

func TestRecordedPlaceholderNotesCoversFixedAndVariadicInputs(t *testing.T) {
	callable, err := prepareReplayCallable(func(ctx context.Context, query string, extras ...any) {})
	if err != nil {
		t.Fatalf("prepareReplayCallable: %v", err)
	}
	got := callable.recordedPlaceholderNotes([]any{"q", "ok", funcPlaceholder})
	if got != placeholderSentence("argument 3 (interface {})") {
		t.Fatalf("notes = %q", got)
	}
	if got := callable.recordedPlaceholderNotes([]any{"q", "ok"}); got != "" {
		t.Fatalf("notes without placeholder = %q", got)
	}
}

func placeholderReplayHandler(t *testing.T, state *replayTestServerState, inputs map[string]any) http.HandlerFunc {
	items := make([]map[string]any, 0, len(inputs))
	for _, spanID := range []string{"span-a", "span-b"} {
		if _, ok := inputs[spanID]; ok {
			items = append(items, map[string]any{"originalTraceId": "trace-" + spanID, "originalSpanId": spanID})
		}
	}
	fallback := replayTestHandler(t, state, items)
	return func(w http.ResponseWriter, request *http.Request) {
		spanID := strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/api/sdk/spans/"), "/raw")
		if input, ok := inputs[spanID]; ok && strings.HasSuffix(request.URL.Path, "/raw") {
			writeReplayTestJSON(t, w, map[string]any{
				"id":      spanID,
				"traceId": "source-" + spanID,
				"rawData": map[string]any{"span_data": map[string]any{"input": input, "output": "old"}},
			})
			return
		}
		fallback(w, request)
	}
}

func runPlaceholderReplay(t *testing.T, inputs map[string]any, fn any, options *ReplayOptions) ReplayResult {
	t.Helper()
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, placeholderReplayHandler(t, state, inputs))
	t.Cleanup(server.Close)
	client := newTestClient(server.URL)
	t.Cleanup(func() { client.Close(5 * time.Second) })
	if options == nil {
		options = &ReplayOptions{}
	}
	options.CodeChange = CodeChangeSkip
	options.ExperimentGroupID = "group-1"
	result, err := client.Replay(context.Background(), "placeholder-workflow", fn, options)
	if err != nil {
		t.Fatalf("Replay returned error: %v", err)
	}
	if len(result.Items) != len(inputs) {
		t.Fatalf("items = %d, want %d", len(result.Items), len(inputs))
	}
	return result
}

func itemErrorText(item ReplayItem) string {
	if item.Error == nil {
		return ""
	}
	return *item.Error
}

func TestReplayNamesAFuncArgumentRecordedAsAPlaceholder(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{
			"span-a": []any{"q", funcPlaceholder},
			"span-b": []any{"passes", nil},
		},
		func(ctx context.Context, query string, onStep func(string)) (string, error) {
			return query, nil
		},
		nil,
	)
	if got, want := itemErrorText(result.Items[0]), placeholderSentence("argument 2 (func(string))"); got != want {
		t.Fatalf("item error = %q, want %q", got, want)
	}
	if result.Items[0].TraceError == nil || result.Items[0].ReplayError != nil {
		t.Fatalf("failed item errors = trace %v, replay %v", result.Items[0].TraceError, result.Items[0].ReplayError)
	}
	if result.Items[1].Error != nil || result.Items[1].Result != "passes" {
		t.Fatalf("passing item = %#v", result.Items[1])
	}
}

func TestReplayNamesAStructFieldRecordedAsAPlaceholder(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{"span-a": map[string]any{"query": "q", "on_step": funcPlaceholder}},
		func(request placeholderRequest) (string, error) {
			return request.Query, nil
		},
		nil,
	)
	if got, want := itemErrorText(result.Items[0]), placeholderSentence("argument 1 (bitfab.placeholderRequest) field OnStep"); got != want {
		t.Fatalf("item error = %q, want %q", got, want)
	}
}

func TestReplayAppendsThePlaceholderNoteWhenAMapValueMakesTheFunctionFail(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{
			"span-a": map[string]any{"query": "q", "on_step": funcPlaceholder},
			"span-b": map[string]any{"query": "skip", "on_step": funcPlaceholder},
		},
		func(request map[string]any) (string, error) {
			if request["query"] == "skip" {
				return "skipped", nil
			}
			request["on_step"].(func(string))("step")
			return "done", nil
		},
		nil,
	)
	failed := result.Items[0]
	if failed.TraceError == nil {
		t.Fatalf("expected the function to panic: %#v", failed)
	}
	traceMessage := failed.TraceError.Error()
	if strings.Contains(traceMessage, "Bitfab:") {
		t.Fatalf("structured trace error changed: %q", traceMessage)
	}
	want := describeError(failed.TraceError) + " " + placeholderSentence(`argument 1 (map[string]interface {}) key "on_step"`)
	if got := itemErrorText(failed); got != want {
		t.Fatalf("item error = %q, want %q", got, want)
	}
	if result.Items[1].Error != nil || result.Items[1].Result != "skipped" {
		t.Fatalf("item that never used the placeholder = %#v", result.Items[1])
	}
}

func TestReplayLeavesAFailureWithoutPlaceholderUnchanged(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{
			"span-a": []any{"alpha", float64(2)},
			"span-b": []any{"beta", float64(3)},
		},
		func(name string, count int) (string, error) {
			if name == "beta" {
				return "", errors.New("beta is rejected")
			}
			return name, nil
		},
		nil,
	)
	if result.Items[0].Error != nil || result.Items[0].Result != "alpha" {
		t.Fatalf("passing item = %#v", result.Items[0])
	}
	if got := itemErrorText(result.Items[1]); got != "beta is rejected" {
		t.Fatalf("item error = %q", got)
	}
}

func TestReplayReportsNothingWhenTheInputAdapterReplacesThePlaceholder(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{"span-a": []any{"q", funcPlaceholder}},
		func(query string, onStep func(string)) (string, error) {
			onStep(query)
			return "", errors.New("downstream failed")
		},
		&ReplayOptions{
			AdaptInputs: func(inputs []any, ctx AdaptContext) ([]any, error) {
				return []any{inputs[0], func(string) {}}, nil
			},
		},
	)
	if got := itemErrorText(result.Items[0]); got != "downstream failed" {
		t.Fatalf("item error = %q", got)
	}
}

func TestReplayDryRunReportsNoPlaceholderNote(t *testing.T) {
	result := runPlaceholderReplay(t,
		map[string]any{"span-a": []any{"q", funcPlaceholder}},
		func(query string, onStep func(string)) string { return query },
		&ReplayOptions{DryRun: true},
	)
	if result.Items[0].Error != nil {
		t.Fatalf("dry run item error = %q", *result.Items[0].Error)
	}
}
