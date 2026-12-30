package bitfab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultReplayLimit       = 5
	defaultReplayConcurrency = 10
	replayPersistenceTimeout = 30 * time.Second
	queuedReplayPollTimeout  = 120 * time.Second
	maxReplayTraceIDs        = 100
	maxReplayLimit           = 5000
	maxReplayAttempts        = 100
)

// CodeChangeFile records one file changed by the code under test.
type CodeChangeFile struct {
	Path   string `json:"path"`
	Before string `json:"before"`
	After  string `json:"after"`
}

// TokenUsage is token usage captured for one trace.
type TokenUsage struct {
	Input  *int64 `json:"input"`
	Output *int64 `json:"output"`
	Cached *int64 `json:"cached"`
	Total  *int64 `json:"total"`
}

// AdaptContext identifies the historical trace whose inputs are being adapted.
type AdaptContext struct {
	Attempt         int            `json:"attempt"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	OriginalTraceID string         `json:"originalTraceId"`
	OriginalSpanID  string         `json:"originalSpanId"`
	SourceTraceID   string         `json:"sourceTraceId"`
	SourceSpanID    string         `json:"sourceSpanId"`
}

// ReplayInputAdapter reshapes recorded positional inputs for a changed function signature.
type ReplayInputAdapter func(inputs []any, ctx AdaptContext) ([]any, error)

// ReplayItem is one historical trace executed against the current function.
type ReplayItem struct {
	SelectiveReplay *SelectiveReplayReport `json:"selectiveReplay,omitempty"`
	Attempt         int                    `json:"attempt"`
	IngestionType   *string                `json:"ingestionType"`
	TraceID         *string                `json:"traceId"`
	OriginalTraceID string                 `json:"originalTraceId"`
	OriginalSpanID  string                 `json:"originalSpanId"`
	SourceTraceID   string                 `json:"sourceTraceId"`
	SourceSpanID    string                 `json:"sourceSpanId"`
	Input           []any                  `json:"input"`
	Result          any                    `json:"result"`
	OriginalOutput  any                    `json:"originalOutput"`
	Error           *string                `json:"error"`
	TraceError      error                  `json:"-"`
	// RunnerError is the error from the scenario runner's own setup for this
	// item, such as resolving its database branch or preparing its inputs.
	RunnerError error `json:"-"`
	// Deprecated: Use RunnerError instead. It always holds the same value.
	ReplayError        error            `json:"-"`
	DurationMS         *int64           `json:"durationMs"`
	OriginalDurationMS *int64           `json:"originalDurationMs"`
	OriginalTokens     *TokenUsage      `json:"originalTokens"`
	OriginalModel      *string          `json:"originalModel"`
	Tokens             *TokenUsage      `json:"tokens"`
	Model              *string          `json:"model"`
	DBSnapshotRef      *DBSnapshotRef   `json:"dbSnapshotRef"`
	DBBranchTimings    *DBBranchTimings `json:"dbBranchTimings"`
	localTraceID       string
}

// MarshalJSON preserves structured Go errors without losing the compatible Error message.
func (item ReplayItem) MarshalJSON() ([]byte, error) {
	type alias ReplayItem
	return json.Marshal(struct {
		alias
		TraceError  any `json:"traceError"`
		RunnerError any `json:"runnerError"`
		ReplayError any `json:"replayError"`
	}{
		alias:       alias(item),
		TraceError:  replayErrorJSON(item.TraceError),
		RunnerError: replayErrorJSON(item.RunnerError),
		ReplayError: replayErrorJSON(item.ReplayError),
	})
}

func replayErrorJSON(err error) any {
	return replayErrorJSONAtDepth(err, 1)
}

func replayErrorJSONAtDepth(err error, depth int) any {
	if err == nil {
		return nil
	}
	result := map[string]any{
		"type":    errorTypeName(err),
		"message": err.Error(),
	}
	if code := errorCode(err); code != "" {
		result["code"] = code
	}
	if branchErr := asDBBranchRunnerError(err); branchErr != nil {
		result["code"] = branchErr.Code
		result["originalTraceId"] = branchErr.OriginalTraceID
	}
	if cause := errors.Unwrap(err); cause != nil && depth < maxErrorCauseDepth {
		result["cause"] = replayErrorJSONAtDepth(cause, depth+1)
	}
	return result
}

func errorTypeName(err error) string {
	switch err.(type) {
	case *DBBranchRunnerError:
		return "*bitfab.DBBranchReplayError"
	case *ScenarioRunError:
		return "*bitfab.ReplayError"
	}
	return reflect.TypeOf(err).String()
}

// ReplayResult contains every item that ran and the experiment it created.
type ReplayResult struct {
	Attempts int          `json:"attempts"`
	Items    []ReplayItem `json:"items"`
	// ExperimentID and ExperimentURL are empty for a dry run, which executes
	// nothing and so creates no experiment.
	ExperimentID  string `json:"experimentId"`
	ExperimentURL string `json:"experimentUrl"`
	// Deprecated: Use ExperimentID instead.
	TestRunID string `json:"testRunId"`
	// Deprecated: Use ExperimentURL instead.
	TestRunURL string `json:"testRunUrl"`
}

// ScenarioRunError is a whole-run failure that retains all items collected
// before it failed.
type ScenarioRunError struct {
	Message       string
	Items         []ReplayItem
	ExperimentID  string
	ExperimentURL string
	// Deprecated: Use ExperimentID instead.
	TestRunID string
	// Deprecated: Use ExperimentURL instead.
	TestRunURL string
	Cause      error
}

// ReplayError is the deprecated name of ScenarioRunError. It is the same type,
// so errors.As matches under either name.
//
// Deprecated: Use ScenarioRunError instead.
type ReplayError = ScenarioRunError

func (err *ScenarioRunError) Error() string {
	return err.Message
}

// Unwrap returns the underlying persistence or finalization error.
func (err *ScenarioRunError) Unwrap() error {
	return err.Cause
}

// ReplayItemStartProgress is emitted when a worker starts an item.
type ReplayItemStartProgress struct {
	Type         string `json:"type"`
	ExperimentID string `json:"experimentId"`
	// Deprecated: Use ExperimentID instead.
	TestRunID string       `json:"testRunId"`
	Started   int          `json:"started"`
	Completed int          `json:"completed"`
	Total     int          `json:"total"`
	Succeeded int          `json:"succeeded"`
	Errored   int          `json:"errored"`
	Item      AdaptContext `json:"item"`
}

// ReplayItemFinishProgress is emitted exactly once after each item settles.
type ReplayItemFinishProgress struct {
	ExperimentID string `json:"experimentId"`
	// Deprecated: Use ExperimentID instead.
	TestRunID string     `json:"testRunId"`
	Completed int        `json:"completed"`
	Total     int        `json:"total"`
	Succeeded int        `json:"succeeded"`
	Errored   int        `json:"errored"`
	Item      ReplayItem `json:"item"`
}

// ReplayExperimentStart is passed to ReplayOptions.OnExperimentStart once,
// right after the server creates the experiment and before any item runs.
type ReplayExperimentStart struct {
	ExperimentID  string `json:"experimentId"`
	ExperimentURL string `json:"experimentUrl"`
}

// ReplayOptions configures Client.RunScenarios.
type ReplayOptions struct {
	// ExperimentalSelectiveReplay protects MustRun subtrees and assertion evidence.
	ExperimentalSelectiveReplay *SelectiveReplayOptions
	Concurrency                 *ReplayConcurrency
	processCommand              *replayProcessCommand
	// Attempts repeats each selected trace 1–100 times. Zero defaults to one.
	Attempts           int
	OnlyWithAssertions bool
	// OnlyDrafts runs only the selected traces that carry at least one draft
	// assertion, one nobody has confirmed or rejected yet and that is not
	// archived. It narrows whatever Limit, TraceIDs, DatasetID or DatasetIDs
	// selected, the way OnlyWithAssertions does. With DatasetIDs it runs the
	// part of the dataset that carries draft assertions, and the
	// experiment shows as a subset of that dataset. A selection that narrows to
	// nothing runs nothing.
	OnlyDrafts           bool
	SkipAssertionJudging bool
	JudgeAssertions      bool
	DryRun               bool
	Limit                int
	TraceIDs             []string
	// What this run changes, in a few words, such as 'baseline' or
	// 'shorter system prompt'. Bitfab records the commit, branch, tree state,
	// datasets, and who ran it with every experiment, so do not repeat them
	// here.
	Name string
	// Run conditions Bitfab cannot see on its own, such as an environment
	// override or a forced feature flag. Kept on the experiment next to its
	// name.
	Notes string
	// Metadata is a set of string labels stored on the experiment, such as
	// {"schedule": "eod"}, that Experiments.List can filter on. Keys match
	// ^[A-Za-z0-9_.:-]{1,40}$, values are at most 500 characters, and a run
	// carries at most 50 keys.
	Metadata       map[string]string
	MaxConcurrency int
	// CodeChange is required: which code change this run tests, stored on
	// the resulting experiment so it can be reviewed alongside the results. A
	// run without it is refused before any request is sent.
	//   - CodeChangeWorkingTree: the uncommitted changes in the git working
	//     tree, vs HEAD
	//   - CodeChangeLastBranch: the diff against the branch this one was cut
	//     from, such as the branch below it in a stack, else the default branch
	//   - CodeChangeDefaultBranch: the diff against where HEAD split from the
	//     default branch (origin/HEAD, else origin/main, origin/master, main,
	//     master)
	//   - CodeChangeRef: the diff against where HEAD split from the branch or
	//     commit in CodeChangeBase
	//   - CodeChangeSkip: no code change, such as for a baseline run
	//   - CodeChangeManual: the files passed in CodeChangeFiles
	//
	// The four git choices include uncommitted edits and untracked files, and
	// warn and attach nothing when they find no changed files.
	CodeChange CodeChangeType
	// CodeChangeDescription describes the code change being tested. Defaults
	// to one generated from the captured files. Not accepted with
	// CodeChangeSkip.
	CodeChangeDescription string
	// CodeChangeFiles holds the edited files when CodeChange is
	// CodeChangeManual, and only then. Each entry holds the file path and the
	// full Before/After contents. Use "" for newly created files (Before) or
	// deleted files (After).
	CodeChangeFiles []CodeChangeFile
	// CodeChangeBase is the branch or commit to diff against when CodeChange
	// is CodeChangeRef, and only then, such as "dev", "release/2.3", or a
	// commit SHA. A branch that exists only on the remote is read as
	// origin/<name>. A name git cannot resolve is refused.
	CodeChangeBase string
	Mock           MockStrategy
	MockOverrides  []MockOverride
	DBBranch       *DBBranchOptions
	// ExperimentGroupID is required unless DryRun is set. An experiment group
	// is one series of experiments testing one thing. Reuse the id of the
	// group whose runs test the same thing, or pass a new UUID with an
	// ExperimentGroupName, named after what this run tests, to start a group.
	// A run without it is refused before any request is sent.
	ExperimentGroupID string
	// ExperimentGroupName names the experiment group when this run creates
	// it, or when the group exists but has no name yet. A group that already
	// has a name keeps it. Requires ExperimentGroupID; setting it without one
	// is refused before any request is sent.
	ExperimentGroupName string
	// BaselineExperimentID is the earlier experiment this run is compared
	// against. The server refuses an experiment outside the caller's
	// organization. When unset, the run is compared against the last matching
	// experiment on the trace function's baseline branch, or against the
	// original traces when there is none. Set it to "original-traces" to
	// always compare against the original traces.
	BaselineExperimentID string
	// SkipExperimentGroup runs without an experiment group, for
	// scripts and schedules whose runs should not be grouped. It cannot be
	// combined with ExperimentGroupID or ExperimentGroupName; setting either
	// with it is refused before any request is sent.
	SkipExperimentGroup bool
	// AgentSessionID is the id of the coding agent session that launched this
	// run, stored on the experiment so the run can be traced back to that
	// session. When empty, the first non-empty of the CLAUDE_CODE_SESSION_ID,
	// CODEX_THREAD_ID, and AGENT_SESSION_ID environment variables is used.
	// At most 255 characters.
	AgentSessionID string
	DatasetID      string
	DatasetIDs     []string
	GraderIDs      []string
	// CategoryIDs runs only the selected traces that carry a confirmed
	// assertion in one of these categories. It narrows a TraceIDs, DatasetID
	// or DatasetIDs selection the way OnlyWithAssertions does, but counts only
	// assertions filed under a named category. It changes which traces
	// run, not which assertions are judged on each run. Setting it without a trace ID or dataset selection, or to an
	// empty slice, returns an error before any request is sent. A selection
	// that narrows to nothing runs nothing.
	CategoryIDs       []string
	AdaptInputs       ReplayInputAdapter
	OnItemStart       func(ReplayItemStartProgress)
	OnItemFinish      func(ReplayItemFinishProgress)
	OnExperimentStart func(ReplayExperimentStart)
	dbBranchSettings  map[string]any
	cliFlags          map[string]any
	invocation        map[string]any
}

// ReportReplayProgress writes a run lifecycle event using the Bitfab plugin wire protocol.
func ReportReplayProgress(progress any) {
	defer func() { recover() }()
	encoded, err := json.Marshal(progress)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(os.Stderr, "@@bitfab:progress %s\n", encoded)
}

// SerializeReplayResult returns the complete run result as JSON.
func SerializeReplayResult(result ReplayResult) (string, error) {
	encoded, err := json.Marshal(result)
	if err != nil {
		return "", fmt.Errorf("bitfab: serialize run result: %w", err)
	}
	return string(encoded), nil
}

type replayServerItem struct {
	SelectiveReplayPlan *selectivePlan `json:"selectiveReplayPlan"`
	attempt             int
	OriginalMetadata    map[string]any          `json:"originalMetadata"`
	IngestionType       *string                 `json:"ingestionType"`
	OriginalTraceID     string                  `json:"originalTraceId"`
	OriginalSpanID      string                  `json:"originalSpanId"`
	SourceTraceID       string                  `json:"sourceTraceId"`
	SourceSpanID        string                  `json:"sourceSpanId"`
	OriginalDurationMS  *int64                  `json:"originalDurationMs"`
	DurationMS          *int64                  `json:"durationMs"`
	OriginalTokens      *TokenUsage             `json:"originalTokens"`
	Tokens              *TokenUsage             `json:"tokens"`
	OriginalModel       *string                 `json:"originalModel"`
	Model               *string                 `json:"model"`
	DBSnapshotRef       *DBSnapshotRef          `json:"dbSnapshotRef"`
	DBBranchLease       *dbBranchLeaseWire      `json:"dbBranchLease"`
	DBBranchLeaseError  *dbBranchLeaseErrorWire `json:"dbBranchLeaseError"`
	DBBranchTimings     *DBBranchTimings        `json:"dbBranchTimings"`
}

func (item replayServerItem) originalTraceID() string {
	if item.OriginalTraceID != "" {
		return item.OriginalTraceID
	}
	return item.SourceTraceID
}

func (item replayServerItem) originalSpanID() string {
	if item.OriginalSpanID != "" {
		return item.OriginalSpanID
	}
	return item.SourceSpanID
}

type startReplayResponse struct {
	ExperimentID        string             `json:"experimentId"`
	ExperimentURL       string             `json:"experimentUrl"`
	LegacyExperimentID  string             `json:"testRunId"`
	LegacyExperimentURL string             `json:"testRunUrl"`
	Items               []replayServerItem `json:"items"`
}

type replaySpan struct {
	ID            string `json:"id"`
	TraceID       string `json:"traceId"`
	LegacyTraceID string `json:"externalTraceId"`
	RawData       struct {
		SpanData struct {
			Input  any `json:"input"`
			Output any `json:"output"`
		} `json:"span_data"`
	} `json:"rawData"`
}

func (s replaySpan) sourceTraceID() string {
	if s.TraceID != "" {
		return s.TraceID
	}
	return s.LegacyTraceID
}

type replayStatusResponse struct {
	TraceIDs map[string]string `json:"traceIds"`
}

type completeReplayResponse struct {
	TraceIDs   map[string]string      `json:"traceIds"`
	Tokens     map[string]*TokenUsage `json:"tokens"`
	TraceCount *int                   `json:"traceCount"`
}

// ReplayFunction binds a callable to the trace function key it was designed to record.
// Create one with BindReplayFunction or Function.BindReplay.
type ReplayFunction struct {
	traceFunctionKey string
	fn               any
}

// BindReplayFunction declares the trace function key associated with fn.
// Client.RunScenarios rejects the value when its declared key differs from the key
// selected for historical inputs.
func BindReplayFunction(traceFunctionKey string, fn any) ReplayFunction {
	return ReplayFunction{traceFunctionKey: traceFunctionKey, fn: fn}
}

// BindReplay declares that fn uses this Function's trace function key.
func (f *Function) BindReplay(fn any) ReplayFunction {
	if f == nil {
		return ReplayFunction{fn: fn}
	}
	return BindReplayFunction(f.traceFunctionKey, fn)
}

// Replay runs this Function's historical inputs through fn.
//
// Deprecated: Use Function.RunScenarios, which takes the same arguments and
// returns the same result and errors.
func (f *Function) Replay(ctx context.Context, fn any, options *ReplayOptions) (ReplayResult, error) {
	if f == nil || f.client == nil {
		return ReplayResult{}, fmt.Errorf("bitfab: RunScenarios requires a bound function client")
	}
	return f.client.Replay(ctx, f.traceFunctionKey, f.BindReplay(fn), options)
}

func resolveReplayFunction(traceFunctionKey string, fn any) (any, error) {
	bound, ok := fn.(ReplayFunction)
	if !ok {
		if pointer, pointerOK := fn.(*ReplayFunction); pointerOK && pointer != nil {
			bound = *pointer
			ok = true
		}
	}
	if !ok {
		return fn, nil
	}
	if bound.traceFunctionKey != traceFunctionKey {
		return nil, fmt.Errorf(
			"bitfab: function is bound to trace function key %q but the run was started with %q; pass matching keys or the unbound function",
			bound.traceFunctionKey,
			traceFunctionKey,
		)
	}
	return bound.fn, nil
}

type replayCallable struct {
	value      reflect.Value
	params     []reflect.Type
	hasContext bool
	variadic   bool
}

var (
	contextType = reflect.TypeOf((*context.Context)(nil)).Elem()
	errorType   = reflect.TypeOf((*error)(nil)).Elem()
)

func prepareReplayCallable(fn any) (*replayCallable, error) {
	if fn == nil {
		return nil, fmt.Errorf("bitfab: function is required")
	}
	value := reflect.ValueOf(fn)
	if value.Kind() != reflect.Func || value.IsNil() {
		return nil, fmt.Errorf("bitfab: function must be a non-nil function")
	}
	typeOfFn := value.Type()
	callable := &replayCallable{value: value, variadic: typeOfFn.IsVariadic()}
	start := 0
	if typeOfFn.NumIn() > 0 && typeOfFn.In(0) == contextType {
		callable.hasContext = true
		start = 1
	}
	for index := start; index < typeOfFn.NumIn(); index++ {
		callable.params = append(callable.params, typeOfFn.In(index))
	}
	if typeOfFn.NumOut() > 0 {
		for index := 0; index < typeOfFn.NumOut()-1; index++ {
			if typeOfFn.Out(index).Implements(errorType) {
				return nil, fmt.Errorf("bitfab: function error must be its final return value")
			}
		}
	}
	return callable, nil
}

func (callable *replayCallable) inputs(raw any) ([]any, error) {
	paramCount := len(callable.params)
	if paramCount == 0 {
		if raw == nil {
			return []any{}, nil
		}
		if values, ok := raw.([]any); ok && len(values) == 0 {
			return []any{}, nil
		}
		return nil, fmt.Errorf("recorded input is present; function now expects no inputs")
	}
	if paramCount == 1 && !callable.variadic {
		return []any{raw}, nil
	}
	values, ok := raw.([]any)
	if !ok {
		if callable.variadic {
			values = []any{raw}
		} else {
			return nil, fmt.Errorf("recorded input is %T; function now expects %d positional inputs", raw, paramCount)
		}
	}
	if !callable.variadic && len(values) != paramCount {
		return nil, fmt.Errorf("recorded input has %d values; function now expects %d", len(values), paramCount)
	}
	if callable.variadic && len(values) < paramCount-1 {
		return nil, fmt.Errorf("recorded input has %d values; variadic function requires at least %d", len(values), paramCount-1)
	}
	return values, nil
}

func (callable *replayCallable) validateInputs(inputs []any) error {
	paramCount := len(callable.params)
	if !callable.variadic && len(inputs) != paramCount {
		return fmt.Errorf("adapted input has %d values; function expects %d", len(inputs), paramCount)
	}
	if callable.variadic && len(inputs) < paramCount-1 {
		return fmt.Errorf("adapted input has %d values; variadic function requires at least %d", len(inputs), paramCount-1)
	}
	return nil
}

func decodeReplayValue(input any, target reflect.Type) (reflect.Value, error) {
	if input == nil {
		switch target.Kind() {
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
			return reflect.Zero(target), nil
		default:
			return reflect.Value{}, fmt.Errorf("null cannot be passed to %s", target)
		}
	}
	value := reflect.ValueOf(input)
	if value.Type().AssignableTo(target) {
		return value, nil
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("encode recorded input for %s: %w", target, err)
	}
	decoded := reflect.New(target)
	if err := json.Unmarshal(encoded, decoded.Interface()); err != nil {
		return reflect.Value{}, fmt.Errorf("decode recorded input into %s: %w", target, err)
	}
	return decoded.Elem(), nil
}

func (callable *replayCallable) invoke(ctx context.Context, inputs []any) (result any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic in function: %v", recovered)
		}
	}()

	args := make([]reflect.Value, 0, len(inputs)+1)
	if callable.hasContext {
		args = append(args, reflect.ValueOf(ctx))
	}
	fixed := len(callable.params)
	if callable.variadic {
		fixed--
	}
	for index := 0; index < fixed; index++ {
		decoded, decodeErr := decodeReplayValue(inputs[index], callable.params[index])
		if decodeErr != nil {
			return nil, replayDecodeError(index, callable.params[index], inputs[index], decodeErr)
		}
		args = append(args, decoded)
	}
	if callable.variadic {
		elementType := callable.params[len(callable.params)-1].Elem()
		for index := fixed; index < len(inputs); index++ {
			decoded, decodeErr := decodeReplayValue(inputs[index], elementType)
			if decodeErr != nil {
				return nil, replayDecodeError(index, elementType, inputs[index], decodeErr)
			}
			args = append(args, decoded)
		}
	}

	outputs := callable.value.Call(args)
	if len(outputs) > 0 && outputs[len(outputs)-1].Type().Implements(errorType) {
		errorValue := outputs[len(outputs)-1]
		outputs = outputs[:len(outputs)-1]
		nilError := false
		switch errorValue.Kind() {
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
			nilError = errorValue.IsNil()
		}
		if !nilError {
			err = errorValue.Interface().(error)
		}
	}
	values := make([]any, len(outputs))
	for index, output := range outputs {
		values[index] = output.Interface()
	}
	switch len(values) {
	case 0:
		return nil, err
	case 1:
		return values[0], err
	default:
		return values, err
	}
}

// Replay fetches historical traces, runs their inputs through fn, and creates an experiment.
//
// fn may optionally take context.Context as its first parameter. Its remaining
// parameters and return values stay fully typed; recorded JSON is decoded
// into those parameter types. A final error return is treated as the item's
// trace error. Each invocation is wrapped in a root Bitfab span under
// traceFunctionKey, so plain functions and functions that create nested spans
// are both runnable.
//
// Deprecated: Use Client.RunScenarios, which takes the same arguments and
// returns the same result and errors.
func (c *Client) Replay(
	ctx context.Context,
	traceFunctionKey string,
	fn any,
	options *ReplayOptions,
) (ReplayResult, error) {
	if err := validateCodeChange(options); err != nil {
		return ReplayResult{}, err
	}
	resolvedFn, err := resolveReplayFunction(traceFunctionKey, fn)
	if err != nil {
		return ReplayResult{}, err
	}
	callable, err := prepareReplayCallable(resolvedFn)
	if err != nil {
		return ReplayResult{}, err
	}
	if strings.TrimSpace(c.resolveAPIKey()) == "" {
		return ReplayResult{}, fmt.Errorf("bitfab: running scenarios requires an API key")
	}
	if strings.TrimSpace(traceFunctionKey) == "" {
		return ReplayResult{}, fmt.Errorf("bitfab: trace function key is required")
	}

	resolved, err := normalizeReplayOptions(options)
	if err != nil {
		return ReplayResult{}, err
	}
	if err := validateExperimentGroup(&resolved); err != nil {
		return ReplayResult{}, err
	}
	resolved.invocation = safeReplayInvocation(options)
	if resolved.JudgeAssertions {
		warnOnce("judge-assertions-deprecated", judgeAssertionsDeprecation)
	}
	resolved.CodeChangeDescription, resolved.CodeChangeFiles, err = resolveCodeChange(ctx, resolved)
	if err != nil {
		return ReplayResult{}, err
	}
	resolved.MockOverrides = append(resolved.MockOverrides, c.registeredMockOverrides()...)
	if resolved.ExperimentalSelectiveReplay != nil {
		if err := validateSelectiveOptions(resolved.ExperimentalSelectiveReplay); err != nil {
			return ReplayResult{}, err
		}
		if resolved.Mock != MockMarked || len(resolved.MockOverrides) > 0 || resolved.processCommand != nil || (resolved.Concurrency != nil && resolved.Concurrency.Primitive == "process") {
			return ReplayResult{}, fmt.Errorf("bitfab: ExperimentalSelectiveReplay requires marked mocks, no overrides, and in-process execution")
		}
	}
	start, err := c.startReplay(ctx, traceFunctionKey, resolved)
	if err != nil {
		return ReplayResult{}, err
	}
	sources := start.Items
	start.Items = make([]replayServerItem, 0, len(sources)*resolved.Attempts)
	for attempt := range resolved.Attempts {
		for _, source := range sources {
			source.attempt = attempt
			if attempt > 0 {
				source.DBBranchLease = nil
				source.DBBranchLeaseError = nil
			}
			start.Items = append(start.Items, source)
		}
	}
	experimentURL := ""
	if start.ExperimentID != "" {
		experimentURL = c.replayURL(start.ExperimentURL)
		recordAgentSessionExperiment(start.ExperimentID, experimentURL, resolved.Name, c.serviceURL, resolved.AgentSessionID)
	}
	result := ReplayResult{
		Attempts:      resolved.Attempts,
		Items:         make([]ReplayItem, len(start.Items)),
		ExperimentID:  start.ExperimentID,
		ExperimentURL: experimentURL,
		TestRunID:     start.ExperimentID,
		TestRunURL:    experimentURL,
	}
	if resolved.OnExperimentStart != nil && result.ExperimentID != "" {
		safelyCall(func() {
			resolved.OnExperimentStart(ReplayExperimentStart{ExperimentID: result.ExperimentID, ExperimentURL: result.ExperimentURL})
		})
	}

	localTraceIDs := make([]string, len(start.Items))
	for index := range localTraceIDs {
		localTraceIDs[index] = randomUUID()
	}
	if !resolved.DryRun && (resolved.Concurrency == nil || resolved.Concurrency.Primitive != "process") {
		c.httpClient.trackTraceDeliveries(localTraceIDs)
	}

	if resolved.Concurrency != nil && resolved.Concurrency.Primitive == "process" && !resolved.DryRun {
		c.runReplayProcesses(ctx, resolved, start, localTraceIDs, &result)
	} else {
		c.runReplayItems(ctx, traceFunctionKey, callable, resolved, start, localTraceIDs, &result)
	}
	if resolved.DryRun {
		// Current servers create no experiment for a dry run. An older one still
		// does, and that experiment is finalized so it does not sit unfinished.
		if start.ExperimentID != "" {
			_, _ = c.completeReplay(ctx, start.ExperimentID)
		}
		if err := writeReplayResultFile(result); err != nil {
			log.Printf("Bitfab: %v", err)
		}
		return result, nil
	}
	executedTraceIDs := make([]string, 0, len(result.Items))
	for _, item := range result.Items {
		if item.localTraceID != "" {
			executedTraceIDs = append(executedTraceIDs, item.localTraceID)
		}
	}

	persisted, err := c.waitForReplayPersistence(ctx, start.ExperimentID, executedTraceIDs, replayPersistenceTimeout, replayLabels(result.Items))
	if err != nil {
		return ReplayResult{}, newReplayRunError(err, result)
	}
	for index := range result.Items {
		if traceID := persisted[result.Items[index].localTraceID]; traceID != "" {
			result.Items[index].TraceID = &traceID
		}
	}

	complete, err := c.completeReplay(ctx, start.ExperimentID)
	if err != nil {
		return ReplayResult{}, newReplayRunError(err, result)
	}
	c.enrichReplayItems(&result, complete)
	if err := writeReplayResultFile(result); err != nil {
		log.Printf("Bitfab: %v", err)
	}
	return result, nil
}

const experimentGroupRequiredMessage = "experiment group id is required. An experiment group is one series of experiments testing one thing. Reuse the id of the group whose runs test the same thing, or pass a new UUID with an experiment group name, named after what this run tests, to start a group. To run without a group, set SkipExperimentGroup."

func validateExperimentGroup(options *ReplayOptions) error {
	if options != nil && (options.DryRun || options.SkipExperimentGroup || strings.TrimSpace(options.ExperimentGroupID) != "") {
		return nil
	}
	return fmt.Errorf("bitfab: %s", experimentGroupRequiredMessage)
}

const judgeAssertionsDeprecation = "JudgeAssertions is deprecated. Assertion judging is on by default; set SkipAssertionJudging to turn it off."

func normalizeReplayOptions(options *ReplayOptions) (ReplayOptions, error) {
	resolved := ReplayOptions{
		Attempts:       1,
		Limit:          defaultReplayLimit,
		MaxConcurrency: defaultReplayConcurrency,
		Mock:           MockMarked,
	}
	if options != nil {
		resolved = *options
		var concurrencyErr error
		resolved, concurrencyErr = normalizeReplayConcurrency(resolved)
		if concurrencyErr != nil {
			return ReplayOptions{}, concurrencyErr
		}
		if resolved.Attempts == 0 {
			resolved.Attempts = 1
		}
		if resolved.Limit == 0 {
			resolved.Limit = defaultReplayLimit
		}
		if resolved.MaxConcurrency == 0 {
			resolved.MaxConcurrency = defaultReplayConcurrency
		}
	}
	if resolved.Attempts < 1 || resolved.Attempts > maxReplayAttempts {
		return ReplayOptions{}, fmt.Errorf("bitfab: attempts must be between 1 and %d", maxReplayAttempts)
	}
	if resolved.Limit < 1 || resolved.Limit > maxReplayLimit {
		return ReplayOptions{}, fmt.Errorf("bitfab: limit must be between 1 and %d", maxReplayLimit)
	}
	if resolved.MaxConcurrency < 1 {
		return ReplayOptions{}, fmt.Errorf("bitfab: max concurrency must be at least 1")
	}
	if resolved.SkipExperimentGroup && (resolved.ExperimentGroupID != "" || resolved.ExperimentGroupName != "") {
		return ReplayOptions{}, fmt.Errorf("bitfab: SkipExperimentGroup cannot be combined with ExperimentGroupID or ExperimentGroupName")
	}
	if resolved.ExperimentGroupName != "" && resolved.ExperimentGroupID == "" {
		return ReplayOptions{}, fmt.Errorf("bitfab: ExperimentGroupName requires ExperimentGroupID")
	}
	resolved.AgentSessionID = strings.TrimSpace(resolved.AgentSessionID)
	if len(resolved.AgentSessionID) > maxAgentSessionIDLength {
		return ReplayOptions{}, fmt.Errorf("bitfab: AgentSessionID must be at most %d characters", maxAgentSessionIDLength)
	}
	mockStrategy, err := normalizeMockStrategy(resolved.Mock)
	if err != nil {
		return ReplayOptions{}, err
	}
	resolved.Mock = mockStrategy
	for index, override := range resolved.MockOverrides {
		if override.Match == nil {
			return ReplayOptions{}, fmt.Errorf("bitfab: mock override %d requires a matcher", index)
		}
	}
	resolved.dbBranchSettings, err = normalizeDBBranchOptions(resolved.DBBranch)
	if err != nil {
		return ReplayOptions{}, err
	}
	resolved.DatasetIDs, err = resolveDatasetIDs(resolved.DatasetID, resolved.DatasetIDs)
	if err != nil {
		return ReplayOptions{}, err
	}
	resolved.DatasetID = ""
	if resolved.CategoryIDs != nil {
		if len(resolved.CategoryIDs) == 0 {
			return ReplayOptions{}, fmt.Errorf("bitfab: CategoryIDs must contain at least one category ID")
		}
		if resolved.TraceIDs == nil && resolved.DatasetIDs == nil {
			return ReplayOptions{}, fmt.Errorf("bitfab: CategoryIDs narrows a trace ID or dataset selection. Pass it with TraceIDs, DatasetID or DatasetIDs.")
		}
	}
	if resolved.TraceIDs != nil {
		if len(resolved.TraceIDs) == 0 {
			return ReplayOptions{}, fmt.Errorf("bitfab: trace IDs must contain at least one ID")
		}
		if len(resolved.TraceIDs) > maxReplayTraceIDs {
			return ReplayOptions{}, fmt.Errorf("bitfab: TraceIDs supports at most %d trace IDs per run", maxReplayTraceIDs)
		}
		if options != nil && options.Limit != 0 {
			log.Printf("Bitfab: limit is ignored when trace IDs are provided")
		}
	}
	return resolved, nil
}

func resolveDatasetIDs(datasetID string, datasetIDs []string) ([]string, error) {
	if datasetID != "" && len(datasetIDs) > 0 {
		return nil, fmt.Errorf("bitfab: DatasetID and DatasetIDs are the same selector: set one dataset on DatasetID, or several on DatasetIDs")
	}
	if datasetID != "" {
		return []string{datasetID}, nil
	}
	if datasetIDs == nil {
		return nil, nil
	}
	if len(datasetIDs) == 0 {
		return nil, fmt.Errorf("bitfab: dataset IDs must contain at least one ID")
	}
	seen := make(map[string]struct{}, len(datasetIDs))
	unique := make([]string, 0, len(datasetIDs))
	for _, id := range datasetIDs {
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique, nil
}

func (c *Client) replayURL(path string) string {
	parsed, err := url.Parse(path)
	if err == nil && parsed.IsAbs() {
		return path
	}
	return strings.TrimRight(c.serviceURL, "/") + "/" + strings.TrimLeft(path, "/")
}

func newReplayRunError(cause error, result ReplayResult) *ScenarioRunError {
	return &ScenarioRunError{
		Message:       cause.Error(),
		Items:         result.Items,
		ExperimentID:  result.ExperimentID,
		ExperimentURL: result.ExperimentURL,
		TestRunID:     result.ExperimentID,
		TestRunURL:    result.ExperimentURL,
		Cause:         cause,
	}
}

func (c *Client) startReplay(ctx context.Context, traceFunctionKey string, options ReplayOptions) (startReplayResponse, error) {
	payload := map[string]any{"traceFunctionKey": traceFunctionKey}
	if options.Attempts > 1 {
		payload["attempts"] = options.Attempts
	}
	if options.OnlyWithAssertions {
		payload["onlyWithAssertions"] = true
	}
	if options.OnlyDrafts {
		payload["onlyDrafts"] = true
	}
	if options.CategoryIDs != nil {
		payload["categoryIds"] = options.CategoryIDs
	}
	if !options.SkipAssertionJudging {
		payload["judgeAssertions"] = true
	}
	if options.AdaptInputs != nil {
		payload["includeOriginalMetadata"] = true
	}
	if options.ExperimentalSelectiveReplay != nil {
		payload["experimentalSelectiveReplay"] = options.ExperimentalSelectiveReplay
	}
	if options.TraceIDs == nil {
		payload["limit"] = options.Limit
	} else {
		payload["traceIds"] = options.TraceIDs
	}
	if options.Name != "" {
		payload["name"] = options.Name
	}
	if options.Notes != "" {
		payload["notes"] = options.Notes
	}
	if len(options.Metadata) > 0 {
		payload["metadata"] = options.Metadata
	}
	if options.CodeChange != "" {
		payload["codeChangeType"] = string(options.CodeChange)
	}
	if options.CodeChangeDescription != "" {
		payload["codeChangeDescription"] = options.CodeChangeDescription
	}
	if options.CodeChangeFiles != nil {
		payload["codeChangeFiles"] = options.CodeChangeFiles
	}
	if options.DBBranch != nil && !options.DryRun {
		payload["includeDbBranchLease"] = true
		payload["lazyDbBranchLease"] = true
		if len(options.dbBranchSettings) > 0 {
			payload["dbBranchSettings"] = options.dbBranchSettings
		}
	}
	if options.ExperimentGroupID != "" {
		payload["experimentGroupId"] = options.ExperimentGroupID
	}
	if options.ExperimentGroupName != "" {
		payload["experimentGroupName"] = options.ExperimentGroupName
	}
	if options.BaselineExperimentID != "" {
		payload["baselineExperimentId"] = options.BaselineExperimentID
	}
	if len(options.DatasetIDs) == 1 {
		payload["datasetId"] = options.DatasetIDs[0]
	} else if len(options.DatasetIDs) > 1 {
		payload["datasetIds"] = options.DatasetIDs
	}
	if options.GraderIDs != nil {
		payload["graderIds"] = options.GraderIDs
	}
	if gitState := resolvedGitState(ctx); gitState != nil {
		payload["git"] = gitState
	}
	if !options.SkipExperimentGroup {
		payload["requireExperimentGroup"] = true
	}
	if agentSessionID := resolvedAgentSessionID(options.AgentSessionID); agentSessionID != "" {
		payload["agentSessionId"] = agentSessionID
	}
	if options.DryRun {
		payload["dryRun"] = true
	}
	if options.invocation != nil {
		payload["invocation"] = options.invocation
	}

	timeout := 30 * time.Second
	if options.DBBranch != nil && !options.DryRun {
		timeout = replayDBBranchRequestTimeout
	}
	response, err := c.httpClient.request(ctx, "/api/sdk/replay/start", payload, timeout)
	if err != nil {
		return startReplayResponse{}, fmt.Errorf("bitfab: start scenario run: %w", err)
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return startReplayResponse{}, fmt.Errorf("bitfab: decode start scenario run response: %w", err)
	}
	var start startReplayResponse
	if err := json.Unmarshal(encoded, &start); err != nil {
		return startReplayResponse{}, fmt.Errorf("bitfab: decode start scenario run response: %w", err)
	}
	if start.ExperimentID == "" {
		start.ExperimentID = start.LegacyExperimentID
	}
	if start.ExperimentURL == "" {
		start.ExperimentURL = start.LegacyExperimentURL
	}
	// A dry run is the one start the server answers without an experiment.
	if start.ExperimentID == "" && !options.DryRun {
		return startReplayResponse{}, fmt.Errorf("bitfab: start scenario run response omitted the experiment ID")
	}
	return start, nil
}

func (c *Client) getReplaySpan(ctx context.Context, spanID string) (replaySpan, error) {
	endpoint := "/api/sdk/spans/" + url.PathEscape(spanID) + "/raw?view=replay"
	span, err := retryReplayRequest(ctx, c.httpClient.replayRetry, func() (replaySpan, error) {
		var span replaySpan
		err := c.httpClient.get(ctx, endpoint, &span)
		return span, err
	})
	if err != nil {
		return replaySpan{}, fmt.Errorf("bitfab: fetch recorded span %s: %w", spanID, err)
	}
	return span, nil
}

func (c *Client) runReplayItems(
	ctx context.Context,
	traceFunctionKey string,
	callable *replayCallable,
	options ReplayOptions,
	start startReplayResponse,
	localTraceIDs []string,
	result *ReplayResult,
) {
	if len(start.Items) == 0 {
		return
	}
	workerCount := min(options.MaxConcurrency, len(start.Items))
	jobs := make(chan int)
	var workers sync.WaitGroup
	var flushMu sync.Mutex
	progress := &replayProgressState{total: len(start.Items)}

	for range workerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				serverItem := start.Items[index]
				progress.reportStart(options.OnItemStart, start.ExperimentID, serverItem)
				item := c.runReplayItem(
					ctx,
					traceFunctionKey,
					callable,
					options,
					start.ExperimentID,
					serverItem,
					localTraceIDs[index],
				)
				c.fillFinishedReplayTraceID(&item, &flushMu)
				result.Items[index] = item
				progress.reportFinish(options.OnItemFinish, start.ExperimentID, item)
			}
		}()
	}
	for index := range start.Items {
		jobs <- index
	}
	close(jobs)
	workers.Wait()
}

func (c *Client) fillFinishedReplayTraceID(item *ReplayItem, flushMu *sync.Mutex) {
	if item.localTraceID == "" {
		return
	}
	flushMu.Lock()
	defer flushMu.Unlock()
	if !c.FlushTraces(replayPersistenceTimeout) {
		return
	}
	if traceID := c.httpClient.peekServerTraceID(item.localTraceID); traceID != "" {
		item.TraceID = &traceID
	}
}

type replayProgressState struct {
	mu        sync.Mutex
	started   int
	completed int
	succeeded int
	errored   int
	total     int
}

func (state *replayProgressState) reportStart(callback func(ReplayItemStartProgress), experimentID string, item replayServerItem) {
	state.mu.Lock()
	defer state.mu.Unlock()
	state.started++
	if callback == nil {
		return
	}
	originalTraceID := item.originalTraceID()
	originalSpanID := item.originalSpanID()
	safelyCall(func() {
		callback(ReplayItemStartProgress{
			Type:         "started",
			ExperimentID: experimentID,
			TestRunID:    experimentID,
			Started:      state.started,
			Completed:    state.completed,
			Total:        state.total,
			Succeeded:    state.succeeded,
			Errored:      state.errored,
			Item: AdaptContext{
				OriginalTraceID: originalTraceID,
				Attempt:         item.attempt,
				OriginalSpanID:  originalSpanID,
				SourceTraceID:   originalTraceID,
				SourceSpanID:    originalSpanID,
			},
		})
	})
}

func (state *replayProgressState) reportFinish(callback func(ReplayItemFinishProgress), experimentID string, item ReplayItem) {
	state.mu.Lock()
	defer state.mu.Unlock()
	state.completed++
	if item.Error == nil {
		state.succeeded++
	} else {
		state.errored++
	}
	if callback == nil {
		return
	}
	safelyCall(func() {
		callback(ReplayItemFinishProgress{
			ExperimentID: experimentID,
			TestRunID:    experimentID,
			Completed:    state.completed,
			Total:        state.total,
			Succeeded:    state.succeeded,
			Errored:      state.errored,
			Item:         item,
		})
	})
}

func safelyCall(fn func()) {
	defer func() { recover() }()
	fn()
}

func replayMetrics(serverItem replayServerItem) (*int64, *TokenUsage, *string) {
	duration := serverItem.OriginalDurationMS
	if duration == nil {
		duration = serverItem.DurationMS
	}
	tokens := serverItem.OriginalTokens
	if tokens == nil {
		tokens = serverItem.Tokens
	}
	model := serverItem.OriginalModel
	if model == nil {
		model = serverItem.Model
	}
	return duration, tokens, model
}

func baseReplayItem(serverItem replayServerItem) ReplayItem {
	originalTraceID := serverItem.originalTraceID()
	originalSpanID := serverItem.originalSpanID()
	duration, tokens, model := replayMetrics(serverItem)
	return ReplayItem{
		Attempt:            serverItem.attempt,
		IngestionType:      serverItem.IngestionType,
		OriginalTraceID:    originalTraceID,
		OriginalSpanID:     originalSpanID,
		SourceTraceID:      originalTraceID,
		SourceSpanID:       originalSpanID,
		Input:              []any{},
		OriginalDurationMS: duration,
		OriginalTokens:     tokens,
		OriginalModel:      model,
		Model:              model,
		DBSnapshotRef:      serverItem.DBSnapshotRef,
		DBBranchTimings:    serverItem.DBBranchTimings,
	}
}

func (c *Client) runReplayItem(
	ctx context.Context,
	traceFunctionKey string,
	callable *replayCallable,
	options ReplayOptions,
	experimentID string,
	serverItem replayServerItem,
	localTraceID string,
) ReplayItem {
	item := baseReplayItem(serverItem)
	lease := serverItem.DBBranchLease
	leaseError := serverItem.DBBranchLeaseError
	if options.DBBranch == nil || options.DryRun {
		lease = nil
		leaseError = nil
		item.DBBranchTimings = nil
	}
	defer func() {
		if lease != nil {
			c.releaseReplayDBBranch(context.WithoutCancel(ctx), lease.NeonBranchID)
		}
	}()
	var selective *selectiveRuntime
	if options.ExperimentalSelectiveReplay != nil {
		var err error
		selective, err = newSelectiveRuntime(serverItem.SelectiveReplayPlan, options.ExperimentalSelectiveReplay)
		if err != nil {
			setReplaySetupError(&item, err)
			return item
		}
	}
	if options.DBBranch != nil && !options.DryRun && lease == nil && leaseError == nil {
		resolved, err := c.resolveReplayDBBranch(ctx, experimentID, item.OriginalTraceID, options.dbBranchSettings, serverItem.attempt)
		if err != nil {
			setReplaySetupError(&item, err)
			return item
		}
		lease = resolved.Lease
		leaseError = resolved.LeaseError
		if resolved.DBSnapshotRef != nil {
			item.DBSnapshotRef = resolved.DBSnapshotRef
		}
		if resolved.Timings != nil {
			item.DBBranchTimings = resolved.Timings
		}
	}
	if err := replayDBBranchError(leaseError, item.OriginalTraceID); err != nil {
		setReplaySetupError(&item, err)
		return item
	}
	span, err := c.getReplaySpan(ctx, serverItem.originalSpanID())
	if err != nil {
		setReplaySetupError(&item, err)
		return item
	}
	item.OriginalOutput = span.RawData.SpanData.Output
	metadata := maps.Clone(serverItem.OriginalMetadata)
	if metadata == nil {
		metadata = map[string]any{}
	}
	adaptContext := AdaptContext{
		Attempt:         serverItem.attempt,
		Metadata:        metadata,
		OriginalTraceID: item.OriginalTraceID,
		OriginalSpanID:  item.OriginalSpanID,
		SourceTraceID:   item.OriginalTraceID,
		SourceSpanID:    item.OriginalSpanID,
	}
	var inputs []any
	if options.AdaptInputs != nil {
		recorded, ok := span.RawData.SpanData.Input.([]any)
		if !ok {
			recorded = []any{span.RawData.SpanData.Input}
		}
		inputs, err = invokeReplayInputAdapter(options.AdaptInputs, recorded, adaptContext)
		if err != nil {
			setReplaySetupError(&item, err)
			return item
		}
		if err := callable.validateInputs(inputs); err != nil {
			setReplaySetupError(&item, err)
			return item
		}
		item.Input = inputs
	} else {
		inputs, err = callable.inputs(span.RawData.SpanData.Input)
		if err != nil {
			setReplaySetupError(&item, err)
			return item
		}
		item.Input = inputs
	}
	if options.DryRun {
		return item
	}
	var mockTree *mockTree
	if selective == nil {
		mockTree, err = c.prepareReplayMockTree(ctx, serverItem.originalSpanID(), options.Mock, options.MockOverrides)
	}
	if err != nil {
		setReplaySetupError(&item, err)
		return item
	}
	replayCtx := withReplayContext(ctx, &replayContext{
		selective:          selective,
		attempt:            serverItem.attempt,
		experimentID:       experimentID,
		traceID:            localTraceID,
		inputSourceSpanID:  span.ID,
		inputSourceTraceID: span.sourceTraceID(),
		sourceTraceID:      item.OriginalTraceID,
		mockStrategy:       options.Mock,
		mockTree:           mockTree,
		mockOverrides:      options.MockOverrides,
		dbBranchLease:      lease,
		dbBranchTimings:    item.DBBranchTimings,
		callCounters:       map[string]int{},
		outputCache:        map[string]*mockOutputCacheEntry{},
	})

	started := time.Now()
	rootName := traceFunctionKey
	if selective != nil {
		rootName = selective.nodes[selective.plan.RootID].SpanName
	}
	result, traceErr := c.Span(
		withManagedTraceRoot(replayCtx),
		traceFunctionKey,
		func(spanCtx context.Context) (any, error) {
			return callable.invoke(spanCtx, inputs)
		},
		WithName(rootName),
		WithType("function"),
		WithInput(inputs...),
	)
	duration := time.Since(started).Milliseconds()
	item.DurationMS = &duration
	item.Result = result
	if selective != nil {
		item.SelectiveReplay = selective.report()
		selective.mu.Lock()
		if selective.failure != nil {
			traceErr = selective.failure
		}
		selective.mu.Unlock()
	}
	item.localTraceID = localTraceID
	if traceErr != nil {
		message := describeError(traceErr)
		var placeholderErr *recordedPlaceholderError
		if !errors.As(traceErr, &placeholderErr) {
			if notes := callable.recordedPlaceholderNotes(inputs); notes != "" {
				message += " " + notes
			}
		}
		item.Error = &message
		item.TraceError = traceErr
	}
	return item
}

func invokeReplayInputAdapter(adapter ReplayInputAdapter, inputs []any, ctx AdaptContext) (adapted []any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("bitfab: input adapter panicked: %v", recovered)
		}
	}()
	return adapter(inputs, ctx)
}

func setReplaySetupError(item *ReplayItem, err error) {
	message := describeError(err)
	if branchErr := asDBBranchRunnerError(err); branchErr != nil {
		message = branchErr.itemMessage()
	}
	item.Error = &message
	item.RunnerError = err
	item.ReplayError = err
}

func replayLabels(items []ReplayItem) map[string]string {
	labels := make(map[string]string, len(items))
	for _, item := range items {
		if item.localTraceID != "" {
			labels[item.localTraceID] = fmt.Sprintf("%s#%d", item.OriginalTraceID, item.Attempt)
		}
	}
	return labels
}

func unconfirmedReplayWarning(label string, timeout time.Duration, flushed bool) string {
	message := fmt.Sprintf("[bitfab] scenario run %s could not confirm all spans reached Bitfab within %gs. The run continues; Bitfab will show this run as capture incomplete.", label, timeout.Seconds())
	if !flushed {
		message += " Some spans likely never left this process."
	}
	return message
}

var replayClock = time.Now

func (c *Client) waitForReplayPersistence(ctx context.Context, experimentID string, traceIDs []string, timeout time.Duration, labels map[string]string) (map[string]string, error) {
	if len(traceIDs) == 0 {
		return map[string]string{}, nil
	}
	if !c.httpClient.hasClosedDeliveries(traceIDs) {
		c.httpClient.takeTraceDeliveries(traceIDs)
		return map[string]string{}, nil
	}
	flushed := c.FlushTraces(timeout)
	deliveries := c.httpClient.takeTraceDeliveries(traceIDs)
	expected := make(map[string]int, len(deliveries))
	readBackTraceIDs := make(map[string]string, len(deliveries))
	allDelivered := true
	anyQueued := false
	for traceID, delivery := range deliveries {
		anyQueued = anyQueued || delivery.queued
		if delivery.serverTraceID != "" {
			readBackTraceIDs[traceID] = delivery.serverTraceID
		}
		if !delivery.closed {
			continue
		}
		expected[traceID] = delivery.spanCount
		allDelivered = allDelivered && delivery.delivered
	}
	if allDelivered {
		return readBackTraceIDs, nil
	}

	pollBudget := timeout
	if anyQueued {
		pollBudget = max(timeout, queuedReplayPollTimeout)
	}
	deadline := replayClock().Add(pollBudget)
	for {
		status, err := c.getReplayStatus(ctx, experimentID, expected)
		var missing []string
		if err == nil {
			for traceID, serverID := range status.TraceIDs {
				if serverID != "" {
					readBackTraceIDs[traceID] = serverID
				}
			}
			for traceID := range expected {
				if status.TraceIDs[traceID] == "" {
					missing = append(missing, traceID)
				}
			}
			if len(missing) == 0 {
				return readBackTraceIDs, nil
			}
		}
		if replayClock().After(deadline) {
			if err != nil {
				return nil, fmt.Errorf("bitfab: the run's traces were not fully persisted before the deadline: %w", err)
			}
			sort.Strings(missing)
			for _, traceID := range missing {
				label := labels[traceID]
				if label == "" {
					label = traceID
				}
				message := unconfirmedReplayWarning(label, pollBudget, flushed)
				log.Print(message)
				recordReplayDeliveryProblem(message)
			}
			return readBackTraceIDs, nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) getReplayStatus(ctx context.Context, experimentID string, expected map[string]int) (replayStatusResponse, error) {
	response, err := c.httpClient.request(ctx, "/api/sdk/replay/status", map[string]any{
		"experimentId":       experimentID,
		"testRunId":          experimentID,
		"expectedSpanCounts": expected,
	}, 30*time.Second)
	if err != nil {
		return replayStatusResponse{}, err
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return replayStatusResponse{}, err
	}
	var status replayStatusResponse
	if err := json.Unmarshal(encoded, &status); err != nil {
		return replayStatusResponse{}, err
	}
	if status.TraceIDs == nil {
		status.TraceIDs = map[string]string{}
	}
	return status, nil
}

func (c *Client) completeReplay(ctx context.Context, experimentID string) (completeReplayResponse, error) {
	response, err := retryReplayRequest(ctx, c.httpClient.replayRetry, func() (map[string]any, error) {
		return c.httpClient.request(ctx, "/api/sdk/replay/complete", map[string]any{
			"experimentId": experimentID,
			"testRunId":    experimentID,
		}, 30*time.Second)
	})
	if err != nil {
		return completeReplayResponse{}, fmt.Errorf("bitfab: complete scenario run: %w", err)
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return completeReplayResponse{}, fmt.Errorf("bitfab: decode complete scenario run response: %w", err)
	}
	var complete completeReplayResponse
	if err := json.Unmarshal(encoded, &complete); err != nil {
		return completeReplayResponse{}, fmt.Errorf("bitfab: decode complete scenario run response: %w", err)
	}
	return complete, nil
}

func (c *Client) enrichReplayItems(result *ReplayResult, complete completeReplayResponse) {
	missing := 0
	executed := 0
	for index := range result.Items {
		item := &result.Items[index]
		if item.localTraceID == "" {
			continue
		}
		executed++
		if mapped := complete.TraceIDs[item.localTraceID]; mapped != "" {
			if item.TraceID == nil {
				item.TraceID = &mapped
			}
			item.Tokens = complete.Tokens[mapped]
		} else if item.TraceID == nil {
			missing++
		}
	}
	if missing > 0 {
		log.Printf("Bitfab: server omitted trace IDs for %d of %d executed items", missing, executed)
	}
}

func writeReplayResultFile(result ReplayResult) error {
	path := os.Getenv("BITFAB_REPLAY_RESULT_PATH")
	if path == "" {
		return nil
	}
	serialized, err := SerializeReplayResult(result)
	if err != nil {
		return err
	}
	if parent := filepath.Dir(path); parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("create run result directory: %w", err)
		}
	}
	if err := os.WriteFile(path, []byte(serialized+"\n"), 0o644); err != nil {
		return fmt.Errorf("write run result file: %w", err)
	}
	return nil
}
