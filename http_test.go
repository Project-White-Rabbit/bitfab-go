package bitfab

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPClient_Request_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", r.Header.Get("Content-Type"))
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("Authorization = %q, want Bearer test-key", r.Header.Get("Authorization"))
		}
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{"success": true})
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	result, err := hc.request(context.Background(), "/api/test", map[string]any{"data": "test"}, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["success"] != true {
		t.Errorf("result = %#v, want success true", result)
	}
}

func TestHTTPClient_Request_ErrorResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{"error": "Bad request"})
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	_, err := hc.request(context.Background(), "/api/test", map[string]any{}, 0)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() != "Bad request" {
		t.Errorf("error = %q, want %q", err.Error(), "Bad request")
	}
	if isRetryableStatus(err) {
		t.Error("an API error response must not be retryable")
	}
}

func TestHTTPClient_Request_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte("Internal Server Error"))
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	_, err := hc.request(context.Background(), "/api/test", map[string]any{}, 0)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var statusErr *httpStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != 500 {
		t.Fatalf("error = %#v, want httpStatusError with status 500", err)
	}
	if !isRetryableStatus(err) {
		t.Error("a 500 must be retryable")
	}
}

func TestIsRetryableStatus(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{errors.New("dial tcp: connection refused"), true},
		{&httpStatusError{StatusCode: 429}, true},
		{&httpStatusError{StatusCode: 502}, true},
		{&httpStatusError{StatusCode: 503}, true},
		{&httpStatusError{StatusCode: 504}, true},
		// Ours rather than OTLP's: Bitfab ingestion answers every unhandled
		// error with 500, so a connection blip is indistinguishable here from a
		// permanent fault.
		{&httpStatusError{StatusCode: 500}, true},
		{&httpStatusError{StatusCode: 501}, false},
		{&httpStatusError{StatusCode: 408}, false},
		{&httpStatusError{StatusCode: 425}, false},
		{&httpStatusError{StatusCode: 400}, false},
		{&httpStatusError{StatusCode: 401}, false},
		{&httpStatusError{StatusCode: 413}, false},
		{&apiResponseError{Message: "rejected"}, false},
	}
	for _, testCase := range cases {
		if got := isRetryableStatus(testCase.err); got != testCase.want {
			t.Errorf("isRetryableStatus(%v) = %v, want %v", testCase.err, got, testCase.want)
		}
	}
}

func TestHTTPClient_SendSpanPayload_GoesThroughOtel(t *testing.T) {
	sink := &carrierSink{}
	server := newCarrierCaptureServer(t, sink)
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	hc.sendSpanPayload(map[string]any{"test": true})
	if !hc.flush(5 * time.Second) {
		t.Fatal("flush reported failure")
	}

	payloads := sink.spanPayloads()
	if len(payloads) != 1 {
		t.Fatalf("span payloads = %d, want 1", len(payloads))
	}
	if payloads[0]["sdkVersion"] != Version {
		t.Errorf("sdkVersion = %v, want %v", payloads[0]["sdkVersion"], Version)
	}
	if payloads[0]["test"] != true {
		t.Errorf("payload = %#v, want test true", payloads[0])
	}
}

func TestHTTPClient_TracksCarrierAcknowledgementsAndServerTraceID(t *testing.T) {
	sink := &carrierSink{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == otelTracesEndpoint {
			body, _ := io.ReadAll(request.Body)
			sink.add(decodeOtlpCarriers(t, body))
		}
		writer.WriteHeader(http.StatusOK)
		json.NewEncoder(writer).Encode(map[string]any{
			"traceIds": map[string]string{"local-trace": "server-trace"},
		})
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	hc.trackTraceDeliveries([]string{"local-trace"})
	hc.sendSpanPayload(map[string]any{
		"traceId":       "local-trace",
		"sourceTraceId": "local-trace",
		"rawSpan":       map[string]any{"id": "span-1"},
	})
	hc.sendTracePayload(map[string]any{
		"sourceTraceId": "local-trace",
		"rawTrace":      map[string]any{"id": "local-trace"},
		"completed":     true,
	})
	if !hc.flush(5 * time.Second) {
		t.Fatal("flush reported failure")
	}
	if got := hc.peekServerTraceID("local-trace"); got != "server-trace" {
		t.Fatalf("server trace id = %q, want server-trace", got)
	}
	report := hc.takeTraceDeliveries([]string{"local-trace"})["local-trace"]
	if report.spanCount != 1 || !report.closed || !report.delivered || report.serverTraceID != "server-trace" {
		t.Fatalf("delivery report = %#v", report)
	}
	for _, carrier := range sink.all() {
		if _, leaked := carrier.payload["carrierRef"]; leaked {
			t.Fatalf("carrier bookkeeping leaked onto the wire: %#v", carrier.payload)
		}
	}
}

func TestHTTPClient_QueuedTraceIsDeliveredButNotStored(t *testing.T) {
	var requests, markedRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		if request.Header.Get("X-Bitfab-Async-Ok") == "1" {
			markedRequests.Add(1)
		}
		writer.WriteHeader(http.StatusAccepted)
		json.NewEncoder(writer).Encode(map[string]any{"accepted": true})
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	hc.trackTraceDeliveries([]string{"local-trace"})
	hc.sendSpanPayload(map[string]any{
		"traceId":       "local-trace",
		"sourceTraceId": "local-trace",
		"rawSpan":       map[string]any{"id": "span-1"},
	})
	hc.sendTracePayload(map[string]any{
		"sourceTraceId": "local-trace",
		"rawTrace":      map[string]any{"id": "local-trace"},
		"completed":     true,
	})
	if !hc.flush(5 * time.Second) {
		t.Fatal("a queued answer must still count as delivered")
	}
	if requests.Load() != 1 || markedRequests.Load() != 1 {
		t.Fatalf("requests = %d, marked = %d, want 1 and 1", requests.Load(), markedRequests.Load())
	}
	report := hc.takeTraceDeliveries([]string{"local-trace"})["local-trace"]
	want := deliveryReport{spanCount: 1, closed: true, delivered: false, queued: true}
	if report != want {
		t.Fatalf("delivery report = %#v, want %#v", report, want)
	}
}

func TestHTTPClient_LazyTransport(t *testing.T) {
	hc := newHTTPClient("test-key", "https://example.invalid")
	hc.transportMu.Lock()
	transport := hc.transport
	hc.transportMu.Unlock()
	if transport != nil {
		t.Fatal("a client that never sent a span must not build a transport")
	}

	hc.sendSpanPayload(map[string]any{"test": true})

	hc.transportMu.Lock()
	transport = hc.transport
	hc.transportMu.Unlock()
	if transport == nil {
		t.Fatal("submitting a span must build the transport")
	}
	hc.close(time.Second)
}

func TestHTTPClient_Flush_Timeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)

	hc := newHTTPClient("test-key", server.URL)
	hc.sendSpanPayload(map[string]any{"test": true})

	start := time.Now()
	flushed := hc.flush(100 * time.Millisecond)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Errorf("flush took %v, expected < 2s", elapsed)
	}
	if flushed {
		t.Error("flush must report failure when the deadline expires")
	}
}

func TestHTTPClient_Close_IsIdempotentAndStopsSubmissions(t *testing.T) {
	sink := &carrierSink{}
	server := newCarrierCaptureServer(t, sink)
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	hc.sendSpanPayload(map[string]any{"first": true})

	if !hc.close(5 * time.Second) {
		t.Fatal("close reported failure")
	}
	if !hc.close(5 * time.Second) {
		t.Fatal("close must be idempotent")
	}

	hc.sendSpanPayload(map[string]any{"second": true})
	hc.flush(time.Second)

	payloads := sink.spanPayloads()
	if len(payloads) != 1 {
		t.Fatalf("span payloads = %d, want 1 (the post-close submit must be dropped)", len(payloads))
	}
	if payloads[0]["first"] != true {
		t.Errorf("payload = %#v, want the pre-close span", payloads[0])
	}
}

func TestCarrierRefForPayloadReadsRawTraceAndLegacyExternalTrace(t *testing.T) {
	for _, field := range []string{"rawTrace", "externalTrace"} {
		ref := carrierRefForPayload(map[string]any{field: map[string]any{"id": "trace-1"}})
		if ref == nil || ref.traceID != "trace-1" {
			t.Errorf("%s: ref = %#v, want trace-1", field, ref)
		}
	}
}

func TestHTTPClient_SendPrepared_NetworkFaultNamesCause(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		conn.Close()
	}))
	defer server.Close()

	hc := newHTTPClient("test-key", server.URL)
	_, err := hc.sendPrepared(context.Background(), otelTracesEndpoint, prepareRequestBody([]byte("{}")), time.Second)
	if err == nil {
		t.Fatal("expected a network error, got nil")
	}
	if statusCode(err) != 0 {
		t.Fatalf("statusCode(%v) = %d, want 0 for a network fault", err, statusCode(err))
	}
	message := err.Error()
	if !strings.Contains(message, otelTracesEndpoint) || !strings.Contains(message, "EOF") {
		t.Errorf("error = %q, want the request URL and the underlying EOF", message)
	}
}
