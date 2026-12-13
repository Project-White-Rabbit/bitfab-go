package baml

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	bitfab "github.com/Project-White-Rabbit/bitfab-go"
	native "github.com/boundaryml/baml/engine/language_client_go/pkg"
)

func localBAML(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if request["model"] != "local-test" {
			t.Errorf("wrong model: %#v", request)
		}
		response := "42"
		if encoded, _ := json.Marshal(request); strings.Contains(string(encoded), "answer: int") {
			response = `{"answer":42}`
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"id": "chat-test", "object": "chat.completion", "model": "local-test", "choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": response}, "finish_reason": "stop"}}, "usage": map[string]any{"prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9, "cost": 0.00042}})
	}))
	source := fmt.Sprintf(`client<llm> Local {
 provider openai
 options {
  model "local-test"
  base_url %q
  api_key "local-only"
 }
}
function Run(count: int) -> int {
 client Local
 prompt #"Return {{ count }} as an integer."#
}`, server.URL+"/v1")
	return source, server
}

func TestNativeExecute(t *testing.T) {
	source, server := localBAML(t)
	defer server.Close()
	request, err := bitfab.PrepareBAML(source, map[string]any{"count": "42"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := Execute(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(result.Result) != "42" {
		t.Fatalf("wrong parsed result: %#v", result.Result)
	}
	last, _ := result.RawCollector["last"].(map[string]any)
	calls, _ := last["calls"].([]any)
	if len(calls) != 1 {
		t.Fatalf("missing native collector: %#v", result.RawCollector)
	}
}

func TestNativeCollectorWrapper(t *testing.T) {
	source, server := localBAML(t)
	defer server.Close()
	runtime, err := native.CreateRuntime("/tmp/bitfab-test", map[string]string{"source.baml": source}, map[string]string{})
	if err != nil {
		t.Fatal(err)
	}
	var callback native.Collector
	wrapper := WrapBAML(runtime.NewCollector, func(ctx context.Context, input int, collector native.Collector) (any, error) {
		args := native.BamlFunctionArguments{Kwargs: map[string]any{"count": input}, Collectors: []native.Collector{collector}}
		encoded, err := args.Encode()
		if err != nil {
			return nil, err
		}
		result, err := runtime.CallFunction(ctx, "Run", encoded, nil)
		if err != nil {
			return nil, err
		}
		return result.Data, result.Error
	}, func(c native.Collector) { callback = c })
	result, err := wrapper.Call(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(result) != "42" || wrapper.Collector() == nil || !reflect.DeepEqual(wrapper.Collector(), callback) {
		t.Fatalf("incorrect result/collector: %#v", result)
	}
	data := collectorMap(callback)
	log, _ := data["last"].(map[string]any)
	if len(log["calls"].([]any)) != 1 {
		t.Fatal("missing wrapped invocation")
	}
	selected, _ := log["calls"].([]any)[0].(map[string]any)
	request, _ := selected["http_request"].(map[string]any)
	body, _ := request["body"].(map[string]any)
	entry := contextEntry(log, selected, request, body, data)
	if entry["costUsd"] != 0.00042 || entry["model"] != "local-test" || fmt.Sprint(entry["inputTokens"]) != "5" {
		t.Fatalf("context entry is missing the reported cost or usage: %#v", entry)
	}
}

func TestContextEntryRecordsCachedTokensAndLeavesOutAMissingCost(t *testing.T) {
	selected := map[string]any{"provider": "openai", "usage": map[string]any{"input_tokens": 100, "cached_input_tokens": 40}}
	entry := contextEntry(map[string]any{}, selected, map[string]any{}, map[string]any{"model": "gpt-4.1"}, map[string]any{})
	want := map[string]any{"provider": "openai", "model": "gpt-4.1", "inputTokens": 100, "cachedInputTokens": 40}
	if !reflect.DeepEqual(entry, want) {
		t.Fatalf("context entry = %#v, want %#v", entry, want)
	}
}

func TestContextEntryAddsGeminiThinkingTokensToOutputTokens(t *testing.T) {
	selected := map[string]any{
		"provider":      "google-ai",
		"usage":         map[string]any{"input_tokens": int64(12), "output_tokens": int64(3)},
		"http_response": map[string]any{"body": map[string]any{"modelVersion": "gemini-2.5-pro", "usageMetadata": map[string]any{"candidatesTokenCount": 3.0, "thoughtsTokenCount": 900.0}}},
	}
	entry := contextEntry(map[string]any{}, selected, map[string]any{}, map[string]any{}, map[string]any{})
	want := map[string]any{"provider": "google-ai", "model": "gemini-2.5-pro", "inputTokens": int64(12), "outputTokens": int64(903), "reasoningTokens": int64(900)}
	if !reflect.DeepEqual(entry, want) {
		t.Fatalf("context entry = %#v, want %#v", entry, want)
	}
}

func TestContextEntryDoesNotDoubleThinkingBAMLAlreadyCounts(t *testing.T) {
	selected := map[string]any{
		"usage":         map[string]any{"input_tokens": int64(12), "output_tokens": int64(903)},
		"http_response": map[string]any{"body": map[string]any{"usageMetadata": map[string]any{"promptTokenCount": 12.0, "candidatesTokenCount": 3.0, "thoughtsTokenCount": 900.0}}},
	}
	entry := contextEntry(map[string]any{}, selected, map[string]any{}, map[string]any{}, map[string]any{})
	if entry["outputTokens"] != int64(903) || entry["reasoningTokens"] != int64(900) || entry["inputTokens"] != int64(12) {
		t.Fatalf("context entry = %#v", entry)
	}
}

func TestNativeGeminiCallCountsThinkingTokens(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"candidates":    []any{map[string]any{"content": map[string]any{"role": "model", "parts": []any{map[string]any{"text": "42"}}}, "finishReason": "STOP"}},
			"modelVersion":  "gemini-2.5-pro",
			"usageMetadata": map[string]any{"promptTokenCount": 12, "candidatesTokenCount": 3, "thoughtsTokenCount": 900, "totalTokenCount": 915},
		})
	}))
	defer server.Close()
	source := fmt.Sprintf(`client<llm> Gemini {
 provider google-ai
 options {
  model "gemini-2.5-pro"
  base_url %q
  api_key "local-only"
 }
}
function Run(count: int) -> int {
 client Gemini
 prompt #"Return {{ count }}."#
}`, server.URL)
	request, err := bitfab.PrepareBAML(source, map[string]any{"count": "42"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := Execute(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	log, _ := result.RawCollector["last"].(map[string]any)
	calls, _ := log["calls"].([]any)
	if len(calls) != 1 {
		t.Fatalf("missing native collector call: %#v", result.RawCollector)
	}
	selected, _ := calls[0].(map[string]any)
	httpRequest, _ := selected["http_request"].(map[string]any)
	body, _ := httpRequest["body"].(map[string]any)
	entry := contextEntry(log, selected, httpRequest, body, result.RawCollector)
	if fmt.Sprint(entry["inputTokens"]) != "12" || fmt.Sprint(entry["outputTokens"]) != "903" || fmt.Sprint(entry["reasoningTokens"]) != "900" {
		t.Fatalf("context entry = %#v", entry)
	}
}

func geminiThinkingServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"candidates":    []any{map[string]any{"content": map[string]any{"role": "model", "parts": []any{map[string]any{"text": "42"}}}, "finishReason": "STOP"}},
			"modelVersion":  "gemini-2.5-pro",
			"usageMetadata": map[string]any{"promptTokenCount": 12, "candidatesTokenCount": 3, "thoughtsTokenCount": 900, "totalTokenCount": 915},
		})
	}))
}

type sentSpans struct {
	mu       sync.Mutex
	payloads []map[string]any
}

func (s *sentSpans) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/sdk/otel/v1/traces" {
			w.Write([]byte(`{}`))
			return
		}
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			unzipped, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			reader = unzipped
		}
		var request struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []struct {
						Attributes []struct {
							Key   string `json:"key"`
							Value struct {
								StringValue *string `json:"stringValue"`
							} `json:"value"`
						} `json:"attributes"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		if err := json.NewDecoder(reader).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, resource := range request.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, span := range scope.Spans {
					for _, attribute := range span.Attributes {
						if attribute.Key != "bitfab.payload" || attribute.Value.StringValue == nil {
							continue
						}
						payload := map[string]any{}
						if err := json.Unmarshal([]byte(*attribute.Value.StringValue), &payload); err == nil {
							s.payloads = append(s.payloads, payload)
						}
					}
				}
			}
		}
		w.Write([]byte(`{}`))
	}
}

func (s *sentSpans) contexts() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	found := []map[string]any{}
	var walk func(any)
	walk = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			if entries, ok := typed["contexts"].([]any); ok {
				for _, entry := range entries {
					if entryMap, ok := entry.(map[string]any); ok {
						found = append(found, entryMap)
					}
				}
			}
			for _, nested := range typed {
				walk(nested)
			}
		case []any:
			for _, nested := range typed {
				walk(nested)
			}
		}
	}
	for _, payload := range s.payloads {
		walk(payload)
	}
	return found
}

func TestWrapBAMLRecordsGeminiThinkingTokensOnTheTracedSpan(t *testing.T) {
	gemini := geminiThinkingServer()
	defer gemini.Close()
	sent := &sentSpans{}
	bitfabServer := httptest.NewServer(sent.handler(t))
	defer bitfabServer.Close()
	source := fmt.Sprintf(`client<llm> Gemini {
 provider google-ai
 options {
  model "gemini-2.5-pro"
  base_url %q
  api_key "local-only"
 }
}
function Run(count: int) -> int {
 client Gemini
 prompt #"Return {{ count }}."#
}`, gemini.URL)
	runtime, err := native.CreateRuntime("/tmp/bitfab-test", map[string]string{"source.baml": source}, map[string]string{})
	if err != nil {
		t.Fatal(err)
	}
	wrapper := WrapBAML(runtime.NewCollector, func(ctx context.Context, input int, collector native.Collector) (any, error) {
		args := native.BamlFunctionArguments{Kwargs: map[string]any{"count": input}, Collectors: []native.Collector{collector}}
		encoded, err := args.Encode()
		if err != nil {
			return nil, err
		}
		result, err := runtime.CallFunction(ctx, "Run", encoded, nil)
		if err != nil {
			return nil, err
		}
		return result.Data, result.Error
	}, nil)
	client := bitfab.NewClient("test", bitfab.WithServiceURL(bitfabServer.URL), bitfab.WithSimulationPlan(false))
	defer client.Close(time.Second)
	if _, err := client.Trace(context.Background(), "answer", func(ctx context.Context) (any, error) {
		return wrapper.Call(ctx, 42)
	}, bitfab.TraceOptions{}); err != nil {
		t.Fatal(err)
	}
	if !client.FlushTraces(5 * time.Second) {
		t.Fatal("flush failed")
	}
	contexts := sent.contexts()
	if len(contexts) != 1 {
		t.Fatalf("contexts = %#v", contexts)
	}
	entry := contexts[0]
	if entry["provider"] != "google-ai" || entry["model"] != "gemini-2.5-pro" || fmt.Sprint(entry["inputTokens"]) != "12" || fmt.Sprint(entry["outputTokens"]) != "903" || fmt.Sprint(entry["reasoningTokens"]) != "900" {
		t.Fatalf("context entry = %#v", entry)
	}
}

func TestGoModRequiresAReleasedBitfabVersion(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`(?m)^\s*github\.com/Project-White-Rabbit/bitfab-go (v\S+)`).FindSubmatch(data)
	if match == nil {
		t.Fatal("go.mod does not require github.com/Project-White-Rabbit/bitfab-go")
	}
	if version := string(match[1]); strings.HasPrefix(version, "v0.0.0") {
		t.Fatalf("go.mod requires bitfab-go %s, which is not a released tag; consumers ignore the replace directive, so go get fails", version)
	}
}

func TestContextEntryModelFallbacks(t *testing.T) {
	cases := []struct {
		name     string
		url      string
		body     map[string]any
		response map[string]any
		want     string
	}{
		{"gemini url", "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", map[string]any{}, nil, "gemini-2.5-flash"},
		{"bedrock url", "https://bedrock-runtime.us-east-1.amazonaws.com/model/us.anthropic.claude-sonnet-4-5-20250929-v1%3A0/converse", map[string]any{}, nil, "us.anthropic.claude-sonnet-4-5-20250929-v1:0"},
		{"response model over azure deployment url", "https://acme.openai.azure.com/openai/deployments/prod-chat/chat/completions", map[string]any{}, map[string]any{"model": "gpt-4o-2024-11-20"}, "gpt-4o-2024-11-20"},
		{"gemini response modelVersion over url", "https://generativelanguage.googleapis.com/v1beta/models/gemini-flash-latest:generateContent", map[string]any{}, map[string]any{"modelVersion": "gemini-2.5-flash"}, "gemini-2.5-flash"},
		{"request body wins", "https://proxy.example.com/models/other:generateContent", map[string]any{"model": "gpt-4o"}, map[string]any{"model": "gpt-4o-2024-11-20"}, "gpt-4o"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := map[string]any{"url": tc.url, "body": tc.body}
			selected := map[string]any{"http_request": request, "http_response": map[string]any{"body": tc.response}}
			entry := contextEntry(map[string]any{}, selected, request, tc.body, map[string]any{})
			if entry["model"] != tc.want {
				t.Fatalf("model = %#v, want %q", entry["model"], tc.want)
			}
		})
	}
}

func TestNativeStructuredOutput(t *testing.T) {
	source, server := localBAML(t)
	defer server.Close()
	source = "class Answer {\n answer int\n}\n" + strings.Replace(source, "-> int", "-> Answer", 1)
	source = strings.Replace(source, "as an integer.", "as JSON. {{ ctx.output_format }}", 1)
	request, err := bitfab.PrepareBAML(source, map[string]any{"count": 42}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := Execute(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	object, ok := result.Result.(map[string]any)
	if !ok || fmt.Sprint(object["answer"]) != "42" {
		t.Fatalf("wrong structured result: %#v", result.Result)
	}
}

func TestNativeUnionOutput(t *testing.T) {
	source, server := localBAML(t)
	defer server.Close()
	source = strings.Replace(source, "-> int", "-> int | string", 1)
	request, err := bitfab.PrepareBAML(source, map[string]any{"count": 42}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := Execute(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(result.Result) != "42" {
		t.Fatalf("wrong union result: %#v", result.Result)
	}
}
