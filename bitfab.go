// Package bitfab provides span tracing for Go applications.
//
// It sends trace data to the Bitfab API for visualization and analysis.
// Spans are sent asynchronously in background goroutines.
//
// Two tracing styles are supported:
//
// Closure style (wraps a function inline):
//
//	result, err := client.Span(ctx, "my-service", func(ctx context.Context) (any, error) {
//	    return doWork(ctx)
//	}, bitfab.WithName("ProcessOrder"), bitfab.WithType("function"))
//
// Start/End style (instrument an existing function):
//
//	func processOrder(ctx context.Context, orderID string) (Order, error) {
//	    ctx, span := client.Start(ctx, "order-service", "ProcessOrder", bitfab.WithType("function"))
//	    defer span.End()
//	    span.SetInput(orderID)
//	    order, err := doWork(ctx, orderID)
//	    if err != nil {
//	        span.SetError(err)
//	        return Order{}, err
//	    }
//	    span.SetOutput(order)
//	    return order, nil
//	}
package bitfab

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SpanOccurrence selects one match when multiple spans share a name.
// The zero value defaults to the last matching span.
type SpanOccurrence string

const (
	// FirstSpanOccurrence selects the earliest matching span.
	FirstSpanOccurrence SpanOccurrence = "first"
	// LastSpanOccurrence selects the latest matching span.
	LastSpanOccurrence SpanOccurrence = "last"
)

// CaptureWhen controls whether a span may become the root of a new trace.
type CaptureWhen string

const (
	// CaptureWhenAlways captures the span even when it starts a new trace.
	CaptureWhenAlways CaptureWhen = "always"
	// CaptureWhenNested captures the span only when another Bitfab span is active.
	CaptureWhenNested CaptureWhen = "nested"
)

// SpanOccurrenceAt selects a zero-based match in chronological order.
func SpanOccurrenceAt(index int) SpanOccurrence {
	return SpanOccurrence(strconv.Itoa(index))
}

// SpanLookup identifies a span by its Bitfab ID, or by its name and/or type.
// Set ID alone, or Name, Type, or both. Occurrence picks among the spans that
// match Name and Type in the order they ran, and is ignored with ID.
type SpanLookup struct {
	ID   string
	Name string
	// Type is one of llm, agent, function, guardrail, handoff, or custom.
	// Any other value is refused before a request is sent.
	Type       string
	Occurrence SpanOccurrence
}

// CapturedSpan is one persisted span returned by GetTraceSpan.
type CapturedSpan struct {
	ID           string         `json:"id"`
	TraceID      string         `json:"traceId"`
	ParentSpanID *string        `json:"parentSpanId"`
	Name         *string        `json:"name"`
	Type         string         `json:"type"`
	Input        any            `json:"input"`
	Output       any            `json:"output"`
	Contexts     []ContextEntry `json:"contexts"`
	Prompt       *string        `json:"prompt"`
	Metadata     map[string]any `json:"metadata"`
	Metrics      map[string]any `json:"metrics"`
	Errors       any            `json:"errors"`
	StartedAt    *time.Time     `json:"startedAt"`
	EndedAt      *time.Time     `json:"endedAt"`
}

var traceIDPattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

var lastTimestampMicros atomic.Int64

func nowISOTimestamp() string {
	candidate := time.Now().UTC().UnixMicro()
	for {
		previous := lastTimestampMicros.Load()
		if candidate <= previous {
			candidate = previous + 1
		}
		if lastTimestampMicros.CompareAndSwap(previous, candidate) {
			return time.UnixMicro(candidate).UTC().Format("2006-01-02T15:04:05.000000Z")
		}
	}
}

// Client is the main entry point for creating spans.
type Client struct {
	dbSnapshot             *DBSnapshotConfig
	bamlExecutor           BAMLExecutor
	bamlEnv                map[string]string
	apiKey                 string
	apiKeyFunc             func() string
	apiKeyMu               sync.Mutex
	resolvedAPIKey         string
	apiKeyWarned           bool
	captureDisabled        bool
	simulationPlanDisabled bool
	requestTimeout         time.Duration
	serviceURL             string
	enabled                bool
	strict                 bool
	httpClient             *httpClient
	mockOverridesMu        sync.RWMutex
	mockOverrides          []MockOverride
	autoMu                 sync.RWMutex
	autoNodes              map[string]NodeOptions
	includePackages        []string
	includePackagesSet     bool
	includePackagesErr     error
	autoPending            int
	autoPendingDone        chan struct{}
	closeMu                sync.Mutex
	closeDone              chan struct{}
	closeResult            bool

	// Datasets creates, reads, and modifies the organization's datasets.
	Datasets *DatasetsClient
	// Categories manages organization-scoped groupings for assertions and scenarios.
	Categories *CategoriesClient
	// Invariants lists and saves the expected behaviors of a trace function.
	Invariants *InvariantsClient
	// Properties defines the metric and classification properties a trace
	// function's traces can hold. Values are saved on Traces.
	Properties *PropertiesClient
	// OrganizationMembers reads the people in the API key's organization.
	OrganizationMembers *OrganizationMembersClient
	// Traces searches traces and reads or writes their assertions.
	Traces *TracesClient
	Spans  *SpansClient
	// Assertions reads, saves, and archives the assertions on scenarios.
	Assertions *AssertionsClient
	// Verdicts reads and writes trace and assertion verdicts.
	Verdicts *VerdictsClient
	// Labels is the same client as Verdicts.
	//
	// Deprecated: Use Verdicts instead.
	Labels *VerdictsClient
	// Graders reads the individual verdicts recorded by automated graders.
	Graders *GradersClient
	// Experiments lists and reads experiments and their rollups.
	Experiments *ExperimentsClient
}

const (
	captureEnabledEnv = "BITFAB_CAPTURE_ENABLED"
	replayAPIKeyEnv   = "BITFAB_REPLAY_BITFAB_API_KEY"
)

var trueEnvValues = map[string]bool{"1": true, "true": true, "yes": true}
var falseEnvValues = map[string]bool{"0": true, "false": true, "no": true}

func readBooleanEnv(name string) (bool, bool) {
	raw, present := os.LookupEnv(name)
	if !present {
		return false, false
	}
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return false, false
	}
	if trueEnvValues[value] {
		return true, true
	}
	if falseEnvValues[value] {
		return false, true
	}
	warnOnce(
		"unrecognized-boolean-env:"+name,
		fmt.Sprintf("%s=%q is not 0 or 1; ignoring it.", name, raw),
	)
	return false, false
}

// Option configures a Client.
type Option func(*Client)

// WithServiceURL sets a custom Bitfab API base URL.
func WithServiceURL(url string) Option {
	return func(c *Client) { c.serviceURL = url }
}

// WithEnabled is a deprecated alias for WithCaptureEnabled. Scenario runs and seed
// execution still record when ordinary capture is disabled.
func WithEnabled(enabled bool) Option {
	return func(c *Client) {
		warnOnce("enabled-deprecated", "WithEnabled is deprecated; use WithCaptureEnabled")
		c.enabled = enabled
	}
}

// WithCaptureEnabled controls ordinary tracing while preserving scenario run and seed capture.
func WithCaptureEnabled(enabled bool) Option {
	return func(c *Client) { c.captureDisabled = !enabled }
}

// WithAPIKeyFunc resolves credentials at first use, after application setup.
func WithAPIKeyFunc(resolve func() string) Option {
	return func(c *Client) { c.apiKeyFunc = resolve; c.apiKey = "" }
}

// WithSimulationPlan controls background simulation-plan content policy reads.
func WithSimulationPlan(enabled bool) Option {
	return func(c *Client) { c.simulationPlanDisabled = !enabled }
}

// WithTimeout sets the default HTTP request timeout.
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) { c.requestTimeout = timeout }
}

// WithAPIKey sets the API key. Equivalent to the apiKey argument of NewClient,
// useful when constructing purely via options; whichever is set last wins.
func WithAPIKey(apiKey string) Option {
	return func(c *Client) { c.apiKey = apiKey; c.apiKeyFunc = nil }
}

// WithStrict makes a missing API key panic at first use. Client construction
// remains lazy so environment loading can follow package initialization.
func WithStrict(strict bool) Option {
	return func(c *Client) { c.strict = strict }
}

// WithIncludePackages names dependency modules, by module path such as
// github.com/acme/payments, whose calls every Client.Trace root records beneath
// it like first-party calls. Without this option every root records every
// module that bitfab-instrument -include-packages rewrote, so naming a module
// in the build is enough. Passing it replaces that default, so
// WithIncludePackages() with no paths records a rewritten module only beneath
// the roots that name it. A root's TraceOptions.IncludePackages adds to this
// list. Only modules the build rewrote can be recorded. Naming the Bitfab SDK, a standard library package, or an empty path
// makes every Client.Trace call return that error without running its function;
// a module this program does not depend on warns once and is ignored.
func WithIncludePackages(modules ...string) Option {
	err := validateIncludedLibraries(modules)
	return func(c *Client) {
		if err != nil {
			if c.includePackagesErr == nil {
				c.includePackagesErr = err
			}
			return
		}
		c.includePackagesSet = true
		c.includePackages = append(c.includePackages, modules...)
	}
}

// NewClient creates a new Bitfab client.
//
// Credentials are resolved at first use and a successful resolution is cached.
func NewClient(apiKey string, opts ...Option) *Client {
	enabled := true
	if fromEnv, ok := readBooleanEnv(captureEnabledEnv); ok {
		enabled = fromEnv
	}
	c := &Client{
		apiKey:     apiKey,
		serviceURL: DefaultServiceURL,
		enabled:    enabled,
	}
	for _, opt := range opts {
		opt(c)
	}
	c.httpClient = newHTTPClient(c.apiKey, c.serviceURL)
	c.httpClient.apiKeyFunc = c.resolveAPIKey
	c.httpClient.simulationPlan = newSimulationPlan(c.httpClient.getSimulationPlan, !c.simulationPlanDisabled)
	c.httpClient.simulationPlan.canRead = c.canReadSimulationPlan
	if replayAPIKeyOverride() != "" || c.apiKeyFunc == nil {
		c.httpClient.simulationPlan.refreshFor(context.Background())
	}
	if c.requestTimeout > 0 {
		c.httpClient.client.Timeout = c.requestTimeout
	}
	c.Datasets = &DatasetsClient{httpClient: c.httpClient}
	c.Categories = &CategoriesClient{httpClient: c.httpClient}
	c.Invariants = &InvariantsClient{httpClient: c.httpClient}
	c.Properties = &PropertiesClient{httpClient: c.httpClient}
	c.OrganizationMembers = &OrganizationMembersClient{httpClient: c.httpClient}
	c.Traces = &TracesClient{httpClient: c.httpClient}
	c.Spans = &SpansClient{httpClient: c.httpClient}
	c.Assertions = &AssertionsClient{httpClient: c.httpClient}
	c.Verdicts = &VerdictsClient{httpClient: c.httpClient}
	c.Labels = c.Verdicts
	c.Graders = &GradersClient{httpClient: c.httpClient}
	c.Experiments = &ExperimentsClient{httpClient: c.httpClient}
	startCommitRefResolution()
	return c
}

// GetTraceSpan fetches one persisted span without loading the full trace.
// Name and type lookups default to the last matching span.
func (c *Client) GetTraceSpan(ctx context.Context, traceID string, lookup SpanLookup) (*CapturedSpan, error) {
	if !traceIDPattern.MatchString(traceID) {
		return nil, fmt.Errorf("bitfab: invalid trace ID")
	}
	byPosition := lookup.Name != "" || lookup.Type != ""
	if (lookup.ID == "") != byPosition {
		return nil, fmt.Errorf("bitfab: provide id, or name and/or type")
	}
	if lookup.Type != "" && !validSpanTypes[lookup.Type] {
		return nil, fmt.Errorf("bitfab: invalid span type %q", lookup.Type)
	}

	query := url.Values{}
	if lookup.ID != "" {
		if !traceIDPattern.MatchString(lookup.ID) {
			return nil, fmt.Errorf("bitfab: invalid span ID")
		}
		query.Set("id", lookup.ID)
	} else {
		occurrence := lookup.Occurrence
		if occurrence == "" {
			occurrence = LastSpanOccurrence
		}
		if occurrence != FirstSpanOccurrence && occurrence != LastSpanOccurrence {
			index, err := strconv.Atoi(string(occurrence))
			if err != nil || index < 0 {
				return nil, fmt.Errorf("bitfab: occurrence must be first, last, or a non-negative index")
			}
		}
		if lookup.Name != "" {
			query.Set("name", lookup.Name)
		}
		if lookup.Type != "" {
			query.Set("type", lookup.Type)
		}
		query.Set("occurrence", string(occurrence))
	}

	var response struct {
		Span *CapturedSpan `json:"span"`
	}
	endpoint := "/api/sdk/traces/" + url.PathEscape(traceID) + "/span?" + query.Encode()
	if err := c.httpClient.get(ctx, endpoint, &response); err != nil {
		return nil, err
	}
	return response.Span, nil
}

func (c *Client) GetSpan(ctx context.Context, spanID string) (*CapturedSpan, error) {
	if strings.TrimSpace(spanID) == "" {
		return nil, fmt.Errorf("bitfab: invalid span ID")
	}

	var response struct {
		Span *CapturedSpan `json:"span"`
	}
	endpoint := "/api/sdk/spans/" + url.PathEscape(spanID)
	if err := c.httpClient.get(ctx, endpoint, &response); err != nil {
		return nil, err
	}
	return response.Span, nil
}

// SpanFunc is the function signature for code executed inside a span.
type SpanFunc func(ctx context.Context) (any, error)

// SpanOption configures a single span.
type SpanOption func(*spanConfig)

type spanConfig struct {
	finalize                   SpanFinalizer
	experimentID               string
	testRunID                  string
	name                       string
	spanType                   string
	functionName               string
	input                      any
	inputArgs                  []any
	captureWhen                CaptureWhen
	mockOnReplay               bool
	replayReusable             bool
	selectiveSpanID            string
	selectiveParentID          string
	selectiveInterceptionOnly  bool
	selectiveUnsupportedOutput bool
	mockOutputType             reflect.Type
}

// WithName sets an explicit span name. Defaults to the traceFunctionKey if not set.
func WithName(name string) SpanOption {
	return func(c *spanConfig) { c.name = name }
}

// WithType sets the span type. Must be one of: llm, agent, function, guardrail, handoff, custom.
// Defaults to "custom".
func WithType(spanType string) SpanOption {
	return func(c *spanConfig) { c.spanType = spanType }
}

// WithFunctionName sets the function name recorded in span data.
func WithFunctionName(name string) SpanOption {
	return func(c *spanConfig) { c.functionName = name }
}

// WithInput sets the input data recorded in span data for the closure-style Span API.
// Pass one or more arguments. A single argument is stored directly; multiple arguments
// are stored as a slice.
func WithInput(args ...any) SpanOption {
	return func(c *spanConfig) {
		c.inputArgs = args
		if len(args) == 1 {
			c.input = args[0]
		} else {
			c.input = args
		}
	}
}

// WithFinalize records a serializable view of the returned value asynchronously.
// The original value returns unchanged. FlushTraces and Close await finalization.
func WithFinalize(finalize SpanFinalizer) SpanOption {
	return func(c *spanConfig) { c.finalize = finalize }
}

// WithExperimentID attributes a span and the trace it starts to an experiment.
// Attribution set by a scenario run takes precedence so items remain in their experiment.
func WithExperimentID(experimentID string) SpanOption {
	return func(c *spanConfig) { c.experimentID = experimentID }
}

// WithTestRunID attributes a span and the trace it starts to an experiment.
//
// Deprecated: Use WithExperimentID instead.
func WithTestRunID(testRunID string) SpanOption {
	return func(c *spanConfig) { c.testRunID = testRunID }
}

func setExperimentIDKeys(payload map[string]any, experimentID string) {
	payload["experimentId"] = experimentID
	payload["testRunId"] = experimentID
}

func resolveExperimentID(experimentID, testRunID string) (string, error) {
	if experimentID != "" && testRunID != "" && experimentID != testRunID {
		return "", fmt.Errorf("bitfab: experiment ID %q conflicts with the deprecated TestRunID %q; pass only the experiment ID", experimentID, testRunID)
	}
	if experimentID != "" {
		return experimentID, nil
	}
	return testRunID, nil
}

// WithCaptureWhen controls whether a span may start a new trace.
// CaptureWhenNested is useful for helpers that should only appear inside an
// existing Bitfab trace. The function still runs normally when no parent exists.
// Unknown values warn once and default to CaptureWhenAlways.
func WithCaptureWhen(captureWhen CaptureWhen) SpanOption {
	return func(c *spanConfig) { c.captureWhen = captureWhen }
}

// WithMockOnReplay marks a closure-style child Span for recorded-output
// substitution under the default MockMarked strategy.
func WithMockOnReplay(mock bool) SpanOption {
	return func(c *spanConfig) { c.mockOnReplay = mock }
}

// WithReplayReusable declares the whole subtree output-only and dependent only
// on JSON inputs. The declarations at capture time and at run time must both permit reuse.
func WithReplayReusable(reusable bool) SpanOption {
	return func(c *spanConfig) { c.replayReusable = reusable }
}

// WithMockOutputType decodes a recorded or overridden JSON output into T before
// returning it from a mocked closure-style Span.
func WithMockOutputType[T any]() SpanOption {
	return func(c *spanConfig) {
		c.mockOutputType = reflect.TypeOf((*T)(nil)).Elem()
	}
}

func normalizeCaptureWhen(captureWhen CaptureWhen, traceFunctionKey string) CaptureWhen {
	switch captureWhen {
	case CaptureWhenAlways, CaptureWhenNested:
		return captureWhen
	default:
		warnOnce(
			"invalid-capture-when:"+traceFunctionKey,
			fmt.Sprintf(
				"unknown captureWhen value %q; defaulting to %q. Valid values: %q, %q.",
				captureWhen,
				CaptureWhenAlways,
				CaptureWhenAlways,
				CaptureWhenNested,
			),
		)
		return CaptureWhenAlways
	}
}

// Span executes fn inside a traced span. The span is sent to the Bitfab API
// in the background after fn completes. Nested spans are automatically tracked
// through the context.
//
// The return value of fn is automatically captured as the span output.
// Use WithInput to capture input data.
// If fn returns an error, it is captured in the span data and returned to the caller.
//
// Deprecated: Use Trace, which records its root and every first-party call
// beneath it, and Node for a call that needs its own name, type, or mock
// policy. Trace discovers those calls only in code built, run, or tested
// through bitfab-instrument; under a plain go build, go run, or go test it
// records its root alone. Span keeps working and nothing warns at runtime.
// It cannot be mixed with Trace in one call stack: Span beneath a Trace root,
// or Trace beneath a Span, returns a *MixedTracingError without running fn.
func (c *Client) Span(ctx context.Context, traceFunctionKey string, fn SpanFunc, opts ...SpanOption) (any, error) {
	if !c.shouldRecord(ctx) {
		return fn(ctx)
	}

	if err := checkMixedAutoSpan(ctx); err != nil {
		return nil, err
	}
	cfg := spanConfig{
		name:        traceFunctionKey,
		spanType:    "custom",
		captureWhen: CaptureWhenAlways,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	experimentID, err := resolveExperimentID(cfg.experimentID, cfg.testRunID)
	if err != nil {
		return nil, err
	}
	cfg.experimentID = experimentID
	cfg.captureWhen = normalizeCaptureWhen(cfg.captureWhen, traceFunctionKey)
	if cfg.captureWhen == CaptureWhenNested && currentSpan(ctx) == nil {
		return fn(ctx)
	}

	// An invalid span type must not fail the user's call. Degrade to "custom"
	// (warn once) so fn still runs and the span still ships, rather than
	// returning a Bitfab error in place of the user's real result.
	if !validSpanTypes[cfg.spanType] {
		warnOnce(
			"invalid-span-type",
			fmt.Sprintf("an invalid span type was used; defaulting to %q. Valid types: llm, agent, function, guardrail, handoff, custom.", "custom"),
		)
		cfg.spanType = "custom"
	}

	// Compute span identity and register trace state. If this instrumentation
	// prologue fails for any reason, run fn untraced rather than crashing the
	// host or skipping the user's call.
	id, ok := c.beginSpan(ctx)
	if !ok {
		return fn(ctx)
	}

	replayAtStart := currentReplayContext(ctx)
	if id.isRootSpan && cfg.experimentID != "" && (replayAtStart == nil || replayAtStart.experimentID == "") {
		state := getTraceState(id.traceID)
		state.mu.Lock()
		state.ExperimentID = cfg.experimentID
		state.mu.Unlock()
	}
	prepareManagedAutoSpan(ctx, id)
	startedAt := nowISOTimestamp()

	// Execute fn with the new span pushed onto the context stack, unless replay
	// selected this child span for recorded or overridden output substitution.
	nearestCapturedAncestor := nearestCapturedAncestorSpanID(ctx)
	childCtx := withSendingSpanContext(ctx, id.traceID, id.spanID, traceFunctionKey, func() bool {
		return !managedAutoSpanDropped(ctx, c.httpClient.simulationPlan, id.spanID, traceFunctionKey, cfg.name, id.parentSpanID == "")
	})
	childCtx, enrichment := withSpanEnrichment(childCtx, id.spanID)
	cfg.selectiveSpanID, cfg.selectiveParentID = id.spanID, id.parentSpanID
	selectiveInput := ""
	if cfg.replayReusable || cfg.mockOnReplay {
		selectiveInput = selectiveFingerprint(replayMockInputs(cfg.input))
	}
	result, intercepted, mockSource, mockErr := c.resolveReplayMock(
		ctx,
		traceFunctionKey,
		cfg,
		id.isRootSpan,
	)
	mocked := intercepted && mockErr == nil
	fnErr := mockErr
	var fnPanic any
	if !intercepted {
		func() {
			symbol, _ := autoSymbol(fn)
			defer c.beginExplicitAutoScope(ctx, symbol)()
			defer func() { fnPanic = recover() }()
			result, fnErr = fn(childCtx)
		}()
	}
	if fnPanic != nil {
		fnErr = fmt.Errorf("panic: %v", fnPanic)
	}

	// Build and send span data - wrapped in a closure so a panic here
	// never crashes the host app. The user's result/error is always returned.
	c.finalizeSpanOutput(id.traceID, cfg.finalize, result, fnErr, intercepted, func(recordedResult any, recordedErr error) {
		defer c.httpClient.traceCompletion.end(id.traceID, id.spanID)
		finishManagedAutoSpan(ctx, id.spanID, func() {
			endedAt := nowISOTimestamp()
			defer func() { recover() }()

			spanData := map[string]any{
				"name": cfg.name,
				"type": cfg.spanType,
			}
			if cfg.functionName != "" {
				spanData["function_name"] = cfg.functionName
			}
			var dropped []string
			contentOff := managedAutoSpanContentOff(ctx, c.httpClient.simulationPlan, id.spanID, traceFunctionKey, cfg.name, id.parentSpanID == "")
			if contentOff {
				spanData["content_off_by_simulation_plan"] = true
			}
			if cfg.input != nil && !contentOff {
				v, d := capValueReport(cfg.input)
				spanData["input"] = v
				dropped = append(dropped, d...)
			}
			if recordedResult != nil && !contentOff {
				v, d := capValueReport(recordedResult)
				spanData["output"] = v
				dropped = append(dropped, d...)
			}
			if recordedErr != nil {
				spanData["error"] = describeError(recordedErr)
				spanData["error_source"] = "code"
			}
			if !contentOff && recordedErr == nil {
				recordSelectiveJSON(spanData, selectiveInput, recordedResult, cfg)
			}

			enrichment.apply(spanData, contentOff)
			rawSpan := map[string]any{
				"id":         id.spanID,
				"trace_id":   id.traceID,
				"started_at": startedAt,
				"ended_at":   endedAt,
				"span_data":  spanData,
			}
			if id.parentSpanID != "" {
				rawSpan["parent_id"] = id.parentSpanID
			}
			if nearestCapturedAncestor != "" && nearestCapturedAncestor != id.parentSpanID {
				rawSpan["nearest_captured_ancestor_id"] = nearestCapturedAncestor
			}
			replay := currentReplayContext(ctx)
			if replay != nil && replay.inputSourceSpanID != "" {
				rawSpan["input_source_span_id"] = replay.inputSourceSpanID
			}

			// If drop() was called on this trace, suppress the span PAYLOAD upload
			// for every span that completes after the flag was set. The trace
			// completion still rides out with dropped: true (see
			// sendTraceCompletion), so the server scrubs any sibling spans that
			// already raced out before the flag was set.
			if ts := getTraceState(id.traceID); ts == nil || !ts.isDropped() {
				payload := map[string]any{
					"id":               id.spanID,
					"traceId":          id.traceID,
					"type":             "sdk-function",
					"source":           "go-sdk-function",
					"sourceTraceId":    id.traceID,
					"traceFunctionKey": traceFunctionKey,
					"rawSpan":          rawSpan,
					spanShapeField:     spanShapeOf(cfg.inputArgs, recordedResult),
				}
				if replay != nil && replay.experimentID != "" {
					setExperimentIDKeys(payload, replay.experimentID)
				}
				if cfg.experimentID != "" && (replay == nil || replay.experimentID == "") {
					setExperimentIDKeys(payload, cfg.experimentID)
				}
				if mocked {
					payload["mocked"] = true
					payload["mockTarget"] = "output"
					payload["mockSource"] = string(mockSource)
				}
				stampManagedAutoSpan(ctx, rawSpan, payload)
				c.httpClient.sendSpanPayload(payload, dropped...)
			}

			if id.isRootSpan {
				c.sendTraceCompletion(traceFunctionKey, id.traceID, startedAt, endedAt)
			}
		})

	})

	if fnPanic != nil {
		panic(fnPanic)
	}
	return result, fnErr
}

// spanIdentity is the per-span state produced by the instrumentation prologue.
type spanIdentity struct {
	traceID      string
	spanID       string
	parentSpanID string
	isRootSpan   bool
}

// beginSpan computes the trace/span ids and registers root trace state. It runs
// on the user's synchronous call path, so it is fully guarded: a panic here
// (id generation, map writes) can never crash the host. On failure it cleans up
// any partially registered trace state, warns once, and returns ok=false so the
// caller runs the user's function untraced.
func (c *Client) beginSpan(ctx context.Context) (id spanIdentity, ok bool) {
	var registered string
	defer func() {
		if r := recover(); r != nil {
			if registered != "" {
				deleteTraceState(registered)
			}
			warnOnce(
				"span-setup",
				"span setup failed; this call runs untraced. Your function still executes and returns normally.",
			)
			id = spanIdentity{}
			ok = false
		}
	}()

	parent := currentSpan(ctx)
	traceID := randomUUID()
	if parent != nil {
		traceID = parent.traceID
	} else if seed := seedFromContext(ctx); seed != nil {
		traceID = seed.traceID
	} else if replay := currentReplayContext(ctx); replay != nil && replay.traceID != "" {
		traceID = replay.traceID
	}
	spanID := randomUUID()

	isRootSpan := parent == nil
	var parentSpanID string
	if parent != nil {
		parentSpanID = parent.spanID
	}

	if isRootSpan && getTraceState(traceID) == nil {
		state := createTraceState(traceID)
		state.DBSnapshotRef = c.buildDBSnapshotRef(state.StartedAt)
		if replay := currentReplayContext(ctx); replay != nil {
			state.ExperimentID = replay.experimentID
			state.InputSourceTraceID = replay.inputSourceTraceID
			state.replay = replay
		}
		registered = traceID
	}

	c.httpClient.traceCompletion.start(traceID, spanID)
	return spanIdentity{
		traceID:      traceID,
		spanID:       spanID,
		parentSpanID: parentSpanID,
		isRootSpan:   isRootSpan,
	}, true
}

// Start begins a new span and returns the updated context and an ActiveSpan handle.
// Use defer span.End() to complete the span. Use SetInput, SetOutput, and SetError
// to record data on the span.
//
// Deprecated: Use Trace, which records its root and every first-party call
// beneath it, and Node for a call that needs its own name, type, or mock
// policy. Trace discovers those calls only in code built, run, or tested
// through bitfab-instrument; under a plain go build, go run, or go test it
// records its root alone. Start keeps working and nothing warns at runtime.
// It cannot be mixed with Trace in one call stack: Start beneath a Trace root
// panics with a *MixedTracingError, and Trace beneath a Start span returns one.
func (c *Client) Start(ctx context.Context, traceFunctionKey string, spanName string, opts ...SpanOption) (context.Context, *ActiveSpan) {
	if err := checkMixedAutoSpan(ctx); err != nil {
		panic(err)
	}
	if !c.shouldRecord(ctx) {
		return ctx, &ActiveSpan{}
	}

	cfg := spanConfig{
		name:        spanName,
		spanType:    "custom",
		captureWhen: CaptureWhenAlways,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	experimentID, err := resolveExperimentID(cfg.experimentID, cfg.testRunID)
	if err != nil {
		panic(err)
	}
	cfg.experimentID = experimentID
	cfg.captureWhen = normalizeCaptureWhen(cfg.captureWhen, traceFunctionKey)
	if cfg.captureWhen == CaptureWhenNested && currentSpan(ctx) == nil {
		return ctx, &ActiveSpan{}
	}

	if !validSpanTypes[cfg.spanType] {
		warnOnce(
			"invalid-span-type",
			fmt.Sprintf("an invalid span type was used; defaulting to %q. Valid types: llm, agent, function, guardrail, handoff, custom.", "custom"),
		)
		cfg.spanType = "custom"
	}

	// If the instrumentation prologue fails, hand back the original context and
	// a no-op span (its methods all guard a nil client) so the caller keeps
	// running normally, untraced.
	id, ok := c.beginSpan(ctx)
	if !ok {
		return ctx, &ActiveSpan{}
	}

	nearestCapturedAncestor := nearestCapturedAncestorSpanID(ctx)
	childCtx := withSendingSpanContext(ctx, id.traceID, id.spanID, traceFunctionKey, func() bool {
		return !c.httpClient.simulationPlan.dropsSpan(traceFunctionKey, spanName, id.parentSpanID == "")
	})
	childCtx, enrichment := withSpanEnrichment(childCtx, id.spanID)

	span := &ActiveSpan{
		nearestCapturedAncestorSpanID: nearestCapturedAncestor,
		enrichment:                    enrichment,
		client:                        c,
		traceFunctionKey:              traceFunctionKey,
		traceID:                       id.traceID,
		spanID:                        id.spanID,
		parentSpanID:                  id.parentSpanID,
		startedAt:                     nowISOTimestamp(),
		cfg:                           cfg,
		isRootSpan:                    id.isRootSpan,
	}
	if replay := currentReplayContext(ctx); replay != nil {
		span.experimentID = replay.experimentID
		span.inputSourceSpanID = replay.inputSourceSpanID
	}

	replayAtStart := currentReplayContext(ctx)
	if cfg.experimentID != "" && (replayAtStart == nil || replayAtStart.experimentID == "") {
		span.experimentID = cfg.experimentID
		if id.isRootSpan {
			state := getTraceState(id.traceID)
			state.mu.Lock()
			state.ExperimentID = cfg.experimentID
			state.mu.Unlock()
		}
	}
	span.autoRestore = c.beginExplicitAutoScope(ctx, "")
	return childCtx, span
}

// FlushTraces drains this client's pending span deliveries within timeout.
// It reports false when an export failed or the deadline expired.
func (c *Client) FlushTraces(timeout time.Duration) bool {
	started := time.Now()
	settled := c.waitAutoFinalizers(timeout)
	flushed := c.httpClient.flush(max(timeout-time.Since(started), 0))
	return settled && flushed
}

// Close flushes this client's pending spans and permanently shuts down its
// OpenTelemetry worker. It is idempotent, and reports false when an export
// failed or the deadline expired. A closed client no longer records spans.
func (c *Client) Close(timeout time.Duration) bool {
	started := time.Now()
	c.closeMu.Lock()
	if c.closeDone != nil {
		done := c.closeDone
		c.closeMu.Unlock()
		timer := time.NewTimer(max(timeout, 0))
		defer timer.Stop()
		select {
		case <-done:
			c.closeMu.Lock()
			result := c.closeResult
			c.closeMu.Unlock()
			return result
		default:
		}
		select {
		case <-done:
			c.closeMu.Lock()
			result := c.closeResult
			c.closeMu.Unlock()
			return result
		case <-timer.C:
			return false
		}
	}
	c.closeDone = make(chan struct{})
	c.closeMu.Unlock()
	settled := c.waitAutoFinalizers(timeout)
	closed := c.httpClient.close(max(timeout-time.Since(started), 0))
	c.closeMu.Lock()
	c.closeResult = settled && closed
	close(c.closeDone)
	c.closeMu.Unlock()
	return settled && closed
}

// GetFunction returns a Function bound to the given traceFunctionKey, for
// running that key's scenarios with RunScenarios and BindReplay. Its Span and Start methods are
// deprecated; record new code with Trace.
func (c *Client) GetFunction(traceFunctionKey string) *Function {
	c.httpClient.simulationPlan.refreshFor(context.Background())
	return &Function{
		client:           c,
		traceFunctionKey: traceFunctionKey,
	}
}

// RegisterMockOverride appends a client-scoped mock override.
// Per-call ReplayOptions.MockOverrides take precedence over registered values.
func (c *Client) RegisterMockOverride(override MockOverride) error {
	if override.Match == nil {
		return fmt.Errorf("bitfab: mock override requires a matcher")
	}
	c.mockOverridesMu.Lock()
	defer c.mockOverridesMu.Unlock()
	c.mockOverrides = append(c.mockOverrides, override)
	return nil
}

// ClearMockOverrides removes every override registered on this client.
func (c *Client) ClearMockOverrides() {
	c.mockOverridesMu.Lock()
	defer c.mockOverridesMu.Unlock()
	c.mockOverrides = nil
}

func (c *Client) registeredMockOverrides() []MockOverride {
	c.mockOverridesMu.RLock()
	defer c.mockOverridesMu.RUnlock()
	return append([]MockOverride(nil), c.mockOverrides...)
}

// Function binds a traceFunctionKey for running scenarios and for the deprecated Span and
// Start methods.
type Function struct {
	client           *Client
	traceFunctionKey string
}

// Span executes fn inside a traced span using this Function's traceFunctionKey.
//
// Deprecated: Use Trace, which records its root and every first-party call
// beneath it, and Node for a call that needs its own name, type, or mock
// policy. Trace discovers those calls only in code built, run, or tested
// through bitfab-instrument; under a plain go build, go run, or go test it
// records its root alone. Span keeps working and nothing warns at runtime.
// It cannot be mixed with Trace in one call stack: Span beneath a Trace root,
// or Trace beneath a Span, returns a *MixedTracingError without running fn.
func (f *Function) Span(ctx context.Context, fn SpanFunc, opts ...SpanOption) (any, error) {
	return f.client.Span(ctx, f.traceFunctionKey, fn, opts...)
}

// Start begins a new span using this Function's traceFunctionKey.
//
// Deprecated: Use Trace, which records its root and every first-party call
// beneath it, and Node for a call that needs its own name, type, or mock
// policy. Trace discovers those calls only in code built, run, or tested
// through bitfab-instrument; under a plain go build, go run, or go test it
// records its root alone. Start keeps working and nothing warns at runtime.
// It cannot be mixed with Trace in one call stack: Start beneath a Trace root
// panics with a *MixedTracingError, and Trace beneath a Start span returns one.
func (f *Function) Start(ctx context.Context, spanName string, opts ...SpanOption) (context.Context, *ActiveSpan) {
	return f.client.Start(ctx, f.traceFunctionKey, spanName, opts...)
}

// ActiveSpan represents an in-progress span created by Start.
// Call End() to complete the span and send it to the API.
type ActiveSpan struct {
	enrichment                    *spanEnrichment
	autoRestore                   func()
	client                        *Client
	traceFunctionKey              string
	traceID                       string
	spanID                        string
	parentSpanID                  string
	nearestCapturedAncestorSpanID string
	startedAt                     string
	cfg                           spanConfig
	input                         any
	inputArgs                     []any
	output                        any
	spanErr                       error
	contexts                      []ContextEntry
	prompt                        string
	isRootSpan                    bool
	experimentID                  string
	inputSourceSpanID             string
	once                          sync.Once
}

// SetInput records the span's input data. Pass one or more arguments.
// A single argument is stored directly; multiple arguments are stored as a slice.
// Safe to call on nil receiver (no-op).
func (s *ActiveSpan) SetInput(args ...any) {
	defer func() { recover() }()
	if s == nil {
		return
	}
	s.inputArgs = args
	if len(args) == 1 {
		s.input = args[0]
	} else {
		s.input = args
	}
}

// SetOutput records the span's output data.
// Safe to call on nil receiver (no-op).
func (s *ActiveSpan) SetOutput(output any) {
	defer func() { recover() }()
	if s == nil {
		return
	}
	s.output = output
}

// SetError records an error on the span.
// Safe to call on nil receiver (no-op).
func (s *ActiveSpan) SetError(err error) {
	defer func() { recover() }()
	if s == nil {
		return
	}
	s.spanErr = err
}

// AddContext adds a context entry to the span.
// The entire map is pushed as a single entry in the contexts array.
// Context entries are accumulated - multiple calls add to the list.
// Safe to call on nil receiver (no-op).
func (s *ActiveSpan) AddContext(context map[string]any) {
	defer func() { recover() }()
	if s == nil || context == nil {
		return
	}
	s.contexts = append(s.contexts, context)
}

// SetPrompt sets the prompt string on the span.
// The prompt is stored in span_data.prompt. Calling multiple times
// overwrites the previous value.
// Safe to call on nil receiver (no-op).
func (s *ActiveSpan) SetPrompt(prompt string) {
	defer func() { recover() }()
	if s == nil || prompt == "" {
		return
	}
	s.prompt = prompt
}

// End completes the span and sends it to the API in the background.
// End is idempotent - calling it multiple times has no effect after the first call.
func (s *ActiveSpan) End() {
	defer func() { recover() }() // Never crash the host app (catches nil receiver)
	if s.client == nil {
		return
	}
	s.once.Do(func() {
		if s.autoRestore != nil {
			defer s.autoRestore()
		}
		defer func() { recover() }() // Never crash the host app
		s.client.finalizeSpanOutput(s.traceID, s.cfg.finalize, s.output, s.spanErr, false, func(recordedOutput any, recordedErr error) {
			defer s.client.httpClient.traceCompletion.end(s.traceID, s.spanID)
			defer func() { recover() }()
			endedAt := nowISOTimestamp()

			spanData := map[string]any{
				"name": s.cfg.name,
				"type": s.cfg.spanType,
			}
			if s.cfg.functionName != "" {
				spanData["function_name"] = s.cfg.functionName
			}
			var dropped []string
			contentOff := s.client.httpClient.simulationPlan.withholdsContent(s.traceFunctionKey, s.cfg.name, s.parentSpanID == "", "span")
			if contentOff {
				spanData["content_off_by_simulation_plan"] = true
			}
			if s.input != nil && !contentOff {
				v, d := capValueReport(s.input)
				spanData["input"] = v
				dropped = append(dropped, d...)
			}
			if recordedOutput != nil && !contentOff {
				v, d := capValueReport(recordedOutput)
				spanData["output"] = v
				dropped = append(dropped, d...)
			}
			if recordedErr != nil {
				spanData["error"] = describeError(recordedErr)
				spanData["error_source"] = "code"
			}
			if len(s.contexts) > 0 {
				spanData["contexts"] = s.contexts
			}
			if s.prompt != "" && !contentOff {
				spanData["prompt"] = s.prompt
			}

			s.enrichment.apply(spanData, contentOff)
			rawSpan := map[string]any{
				"id":         s.spanID,
				"trace_id":   s.traceID,
				"started_at": s.startedAt,
				"ended_at":   endedAt,
				"span_data":  spanData,
			}
			if s.parentSpanID != "" {
				rawSpan["parent_id"] = s.parentSpanID
			}
			if s.nearestCapturedAncestorSpanID != "" && s.nearestCapturedAncestorSpanID != s.parentSpanID {
				rawSpan["nearest_captured_ancestor_id"] = s.nearestCapturedAncestorSpanID
			}
			if s.inputSourceSpanID != "" {
				rawSpan["input_source_span_id"] = s.inputSourceSpanID
			}

			// If drop() was called on this trace, suppress the span PAYLOAD upload
			// for every span that completes after the flag was set. The trace
			// completion still rides out with dropped: true (see
			// sendTraceCompletion), so the server scrubs any sibling spans that
			// already raced out before the flag was set.
			if ts := getTraceState(s.traceID); ts == nil || !ts.isDropped() {
				payload := map[string]any{
					"id":               s.spanID,
					"traceId":          s.traceID,
					"type":             "sdk-function",
					"source":           "go-sdk-function",
					"sourceTraceId":    s.traceID,
					"traceFunctionKey": s.traceFunctionKey,
					"rawSpan":          rawSpan,
					spanShapeField:     spanShapeOf(s.inputArgs, recordedOutput),
				}
				if s.experimentID != "" {
					setExperimentIDKeys(payload, s.experimentID)
				}
				s.client.httpClient.sendSpanPayload(payload, dropped...)
			}

			if s.isRootSpan {
				s.client.sendTraceCompletion(s.traceFunctionKey, s.traceID, s.startedAt, endedAt)
			}
		})
	})
}

// sendTraceCompletion sends trace completion data to the API.
func (c *Client) sendTraceCompletion(traceFunctionKey, traceID, startedAt, endedAt string) {
	defer func() { recover() }() // Never crash the host app

	ts := getTraceState(traceID)
	if ts != nil {
		ts.mu.Lock()
		if ts.pendingFinalizers > 0 {
			ts.completion = func() { c.sendTraceCompletion(traceFunctionKey, traceID, startedAt, nowISOTimestamp()) }
			ts.mu.Unlock()
			return
		}
		ts.mu.Unlock()
	}
	traceStartedAt := startedAt
	if ts != nil && ts.StartedAt != "" {
		traceStartedAt = ts.StartedAt
	}

	rawTrace := map[string]any{
		"id":         traceID,
		"started_at": traceStartedAt,
		"ended_at":   endedAt,
	}

	if ts != nil {
		if ts.IngestionType != "" {
			rawTrace["ingestion_type"] = ts.IngestionType
		}
		if ts.Name != "" {
			rawTrace["name"] = ts.Name
		}
		if ts.Metadata != nil {
			rawTrace["metadata"] = ts.Metadata
		}
		if len(ts.Contexts) > 0 {
			rawTrace["contexts"] = ts.Contexts
		}
		if ts.replay != nil {
			rawTrace["replay_attempt"] = ts.replay.attempt
		}
		if ts.InputSourceTraceID != "" {
			rawTrace["input_source_trace_id"] = ts.InputSourceTraceID
		}
		if ts.DBSnapshotRef != nil {
			rawTrace["db_snapshot_ref"] = ts.DBSnapshotRef
		}
		if usage := dbSnapshotUsage(ts.replay); usage != nil {
			rawTrace["db_snapshot_usage"] = usage
		}
	}
	if ref := currentCommitRef(); ref != nil {
		rawTrace["commit_ref"] = ref
	}

	payload := map[string]any{
		"id":               traceID,
		"type":             "sdk-function",
		"source":           "go-sdk-function",
		"traceFunctionKey": traceFunctionKey,
		"rawTrace":         rawTrace,
		"completed":        true,
	}

	if ts != nil && ts.SessionID != "" {
		payload["sessionId"] = ts.SessionID
	}
	if ts != nil && ts.ExperimentID != "" {
		setExperimentIDKeys(payload, ts.ExperimentID)
	}

	if ts != nil && ts.isDropped() {
		payload["dropped"] = true
	}

	c.httpClient.sendTracePayload(payload)

	// Clean up trace state
	deleteTraceState(traceID)
}
