package bitfab

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
)

// TraceTargetKind selects the output or a named span on the evaluated trace.
type TraceTargetKind string

const (
	TraceTargetOutput TraceTargetKind = "output"
	TraceTargetSpan   TraceTargetKind = "span"
)

// TraceTarget identifies what an assertion checks on the evaluated trace.
// A span target requires Name. Occurrence is first, last, or SpanOccurrenceAt(n).
// An omitted occurrence leaves the server's default in effect.
type TraceTarget struct {
	Kind       TraceTargetKind `json:"kind"`
	Name       string          `json:"name,omitempty"`
	Occurrence SpanOccurrence  `json:"-"`
}

func (target TraceTarget) payload() (map[string]any, error) {
	payload := map[string]any{"kind": target.Kind}
	switch target.Kind {
	case TraceTargetOutput:
		if target.Name != "" || target.Occurrence != "" {
			return nil, fmt.Errorf("bitfab: an output assertion target cannot name a span or occurrence")
		}
	case TraceTargetSpan:
		if target.Name == "" {
			return nil, fmt.Errorf("bitfab: a span assertion target requires a name")
		}
		payload["name"] = target.Name
		if target.Occurrence == FirstSpanOccurrence || target.Occurrence == LastSpanOccurrence {
			payload["occurrence"] = target.Occurrence
		} else if target.Occurrence != "" {
			index, err := strconv.Atoi(string(target.Occurrence))
			if err != nil || index < 0 {
				return nil, fmt.Errorf("bitfab: assertion target occurrence must be first, last, or a non-negative index")
			}
			payload["occurrence"] = index
		}
	default:
		return nil, fmt.Errorf("bitfab: assertion target kind must be output or span")
	}
	return payload, nil
}

// MarshalJSON encodes numeric occurrences as JSON numbers, including zero.
func (target TraceTarget) MarshalJSON() ([]byte, error) {
	payload, err := target.payload()
	if err != nil {
		return nil, err
	}
	return json.Marshal(payload)
}

// UnmarshalJSON reads first/last and zero-based numeric occurrences.
func (target *TraceTarget) UnmarshalJSON(data []byte) error {
	var wire struct {
		Kind       TraceTargetKind `json:"kind"`
		Name       string          `json:"name"`
		Occurrence json.RawMessage `json:"occurrence"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*target = TraceTarget{Kind: wire.Kind, Name: wire.Name}
	if len(wire.Occurrence) != 0 && string(wire.Occurrence) != "null" {
		var named string
		if err := json.Unmarshal(wire.Occurrence, &named); err == nil {
			target.Occurrence = SpanOccurrence(named)
		} else {
			var index int
			if err := json.Unmarshal(wire.Occurrence, &index); err != nil {
				return err
			}
			target.Occurrence = SpanOccurrenceAt(index)
		}
	}
	_, err := target.payload()
	return err
}

// TraceAssertionSource identifies who authored an assertion.
type TraceAssertionSource string

const (
	TraceAssertionAgent TraceAssertionSource = "agent"
	TraceAssertionHuman TraceAssertionSource = "human"
)

// AssertionKind says who decides an assertion.
type AssertionKind string

const (
	// AssertionKindBitfab, the default, means Bitfab decides the assertion on
	// every replay, with its code where it has some and the LLM judge otherwise.
	AssertionKindBitfab AssertionKind = "bitfab"
	// AssertionKindExternal means Bitfab never judges it: your own system
	// posts each verdict with VerdictsClient.SaveExternal. It takes no code,
	// and an assertion's kind is set when it is created and never changes.
	AssertionKindExternal AssertionKind = "external"
)

// AssertionCode is code that decides an assertion's verdict from a run's
// spans before the LLM judge is asked. Source is the body of an async
// JavaScript function called with spans (each {name, index, hasData}, in start
// order, without its data), input, and output. It reads span data with await named("span name"), which returns
// {name, index, input, output, metadata} for each span with that name, or
// await span.data(). It returns "pass" or "fail" to decide the verdict with no
// judge call, or "defer" to hand the run to the LLM judge, either bare or as
// {result, reason}. A defer may also carry data, {result: "defer", reason,
// data}, holding what the code found that the judge needs to decide (such as
// a sent email's subject and body); the judge reads the reason and data
// alongside the run. A thrown error counts as "defer" with no data. It gets
// one second of compute and may load the data of at most 50 spans within ten
// seconds. SpanNames lists every span name the code expects a correct run to
// produce; a name missing from a replay and from the function's other sampled
// replays marks the code broken instead of failing the replay.
type AssertionCode struct {
	Source    string   `json:"source"`
	SpanNames []string `json:"spanNames"`
}

// TraceAssertion describes what should happen when a trace is replayed.
type TraceAssertion struct {
	StatusFields
	ID      string `json:"id"`
	TraceID string `json:"traceId"`
	// ScenarioID is the scenario the assertion is saved on, or nil when the
	// server reports none.
	ScenarioID *string `json:"scenarioId"`
	Assertion  string  `json:"assertion"`
	// Deprecated: Write the assertion specific enough to need no criteria,
	// and put where to look in CodeHints. Still returned, and the LLM judge
	// still reads it on an assertion that has it.
	PassCriteria *string `json:"passCriteria"`
	// Deprecated: Write the assertion specific enough to need no criteria,
	// and put where to look in CodeHints. Still returned, and the LLM judge
	// still reads it on an assertion that has it.
	FailCriteria *string `json:"failCriteria"`
	// CodeHints holds pointers for whoever writes code to check the
	// assertion: span names, field paths, which span holds the answer. The
	// LLM judge never reads them. It is nil when there are none.
	CodeHints              *string      `json:"codeHints"`
	TargetOnEvaluatedTrace *TraceTarget `json:"targetOnEvaluatedTrace"`
	// Kind says who decides the assertion: Bitfab, or your own system for an
	// external assertion.
	Kind AssertionKind `json:"kind"`
	// Code decides the verdict before the LLM judge is asked, or is nil when
	// the judge decides every replay. Bitfab may write code for an assertion in
	// the background after it is saved, so a later GetAssertions read can carry
	// Code that the save did not.
	Code *AssertionCode `json:"code"`
	// CodeBrokenReason says why Code could not run on a replay, or is nil while it runs.
	CodeBrokenReason *string `json:"codeBrokenReason"`
	// CodeOff is true when Code is kept but turned off, so the LLM judge
	// decides every replay.
	CodeOff               bool                 `json:"codeOff"`
	Source                TraceAssertionSource `json:"source"`
	HumanNote             *string              `json:"humanNote"`
	CategoryID            *string              `json:"category_id"`
	Category              *CategorySummary     `json:"category"`
	Justification         Justification        `json:"justification"`
	CategoryJustification Justification        `json:"categoryJustification"`
	Assignee              *Assignee            `json:"assignee"`
	CreatedAt             string               `json:"createdAt"`
	UpdatedAt             string               `json:"updatedAt"`
	// Rewrite reports Bitfab's latest check of the text sent for this
	// assertion, on saves and on GetAssertions reads alike. It is nil when no
	// check ever ran on it.
	Rewrite *AssertionRewrite `json:"rewrite,omitempty"`
	// Deprecated: Use CategoryID instead.
	CategoryAssertionID *string `json:"category_assertion_id"`
}

// AssertionRewriteStatus says where Bitfab's check of an assertion's sent text stands.
type AssertionRewriteStatus string

const (
	// AssertionRewritePending means the check is still running. Bitfab rewrites
	// the assertion in place when it finishes, usually within a minute, and
	// GetAssertions then reports the result.
	AssertionRewritePending AssertionRewriteStatus = "pending"
	// AssertionRewriteRewritten means the sent text broke the writing rules and
	// the rewritten text was saved in its place.
	AssertionRewriteRewritten AssertionRewriteStatus = "rewritten"
	// AssertionRewriteUnchanged means the sent text was checked and saved as sent.
	AssertionRewriteUnchanged AssertionRewriteStatus = "unchanged"
	// AssertionRewriteNotChecked means the check was skipped, because
	// SkipGuidedRewrite was set or the entry sent no assertion text.
	AssertionRewriteNotChecked AssertionRewriteStatus = "not_checked"
	// AssertionRewriteCheckFailed means the check could not run, or had not
	// finished 15 minutes after the save, so the text stays as sent. Error says why.
	AssertionRewriteCheckFailed AssertionRewriteStatus = "check_failed"
)

// AssertionRewrite reports how Bitfab checked one saved assertion's text
// against the writing rules and what it changed. The check runs in the background
// after the save, so a save returns it as pending, and GetAssertions reads the
// finished report.
type AssertionRewrite struct {
	// Status says whether the text was rewritten, kept, not checked, or could not be checked.
	Status AssertionRewriteStatus `json:"status"`
	// SentAssertion is the text the caller sent, or nil when the entry sent no text.
	SentAssertion *string `json:"sentAssertion"`
	// Changes holds one sentence per change, saying what changed and why.
	Changes []string `json:"changes"`
	// SeparateAssertions are other claims the sent text bundled together. The
	// server did not save them. Save each one as its own assertion.
	SeparateAssertions []string `json:"separateAssertions"`
	// Unresolved lists problems rewording could not fix, and what to do about each.
	Unresolved []string `json:"unresolved"`
	// Error says why the check could not run. It is set only when Status is check_failed.
	Error *string `json:"error"`
}

// UnmarshalJSON fills CategoryID and CategoryAssertionID from whichever key the
// server sent, and the deprecated approval fields from the status fields.
func (assertion *TraceAssertion) UnmarshalJSON(data []byte) error {
	type traceAssertionFields TraceAssertion
	var decoded traceAssertionFields
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded.CategoryID == nil {
		decoded.CategoryID = decoded.CategoryAssertionID
	}
	decoded.CategoryAssertionID = decoded.CategoryID
	decoded.fillLegacy()
	*assertion = TraceAssertion(decoded)
	return nil
}

// AssertionEvidenceParameter describes one argument by name and runtime type,
// without including its captured value.
type AssertionEvidenceParameter struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// AssertionLabelEvidence is suggested assertion evidence with its span context.
//
// Deprecated: Use AssertionVerdictEvidence instead.
type AssertionLabelEvidence = AssertionVerdictEvidence

// AssertionVerdictEvidence is suggested assertion evidence enriched with the
// span context a judge needs to interpret it.
type AssertionVerdictEvidence struct {
	SpanID      string                       `json:"spanId"`
	Text        string                       `json:"text"`
	SourceField string                       `json:"sourceField"`
	SpanName    *string                      `json:"spanName"`
	Parameters  []AssertionEvidenceParameter `json:"parameters"`
	SpanType    string                       `json:"spanType"`
	IsMocked    bool                         `json:"isMocked"`
}

// SaveAssertion creates an assertion or updates ID in place. Nil optional fields
// preserve existing values. Set the corresponding Clear field to send null for
// the human note, code hints, criteria, targets, categories, and assignees. Point a justification to a nil slice to clear it.
// Set Code to give the assertion code, set ClearCode to remove its code, and
// leave both unset to keep the current code. Code is run on the trace before
// saving and refused when it throws, runs past its time limit, or returns
// anything other than a result.
// Point CodeOff to true to keep the code but have the LLM judge decide every
// replay, for code that turns out to be wrong, and to false to use the code
// again. Bitfab writes no code for an assertion whose code is off, and new
// code leaves the setting as it is. Removing the code turns it back on.
// Leave it nil to keep the current setting.
// Set Kind to AssertionKindExternal only on the save that creates the
// assertion, for one Bitfab never judges; a different kind on an edit is
// refused, so leave it empty there.
type SaveAssertion struct {
	ID string
	// InvariantID names the invariant this assertion checks. Pass it on every
	// new assertion: some organizations already refuse one without it. Leave it empty when
	// editing an assertion by its ID to keep the invariant it has.
	InvariantID string
	Assertion   string
	HumanNote   *string
	// Deprecated: Write the assertion specific enough to need no criteria,
	// and put where to look in CodeHints. Still accepted, and the LLM judge
	// still reads it on an assertion that has it.
	PassCriteria *string
	// Deprecated: Write the assertion specific enough to need no criteria,
	// and put where to look in CodeHints. Still accepted, and the LLM judge
	// still reads it on an assertion that has it.
	FailCriteria *string
	// CodeHints holds pointers for whoever writes code to check the
	// assertion: span names, field paths, which span holds the answer. The
	// LLM judge never reads them, so never put a requirement here: it belongs
	// in Assertion. Leave it nil to keep the current hints, point it to an
	// empty string or set ClearCodeHints to clear them. Changing only the
	// hints does not return the assertion to draft.
	CodeHints              *string
	TargetOnEvaluatedTrace *TraceTarget
	Kind                   AssertionKind
	Code                   *AssertionCode
	CodeOff                *bool
	CategoryID             *string
	Justification          *Justification
	CategoryJustification  *Justification
	AssigneeEmail          *string
	ClearHumanNote         bool
	// ClearCodeHints sends null to remove the assertion's code hints.
	ClearCodeHints bool
	// Deprecated: Pass and fail criteria are deprecated; see PassCriteria.
	ClearPassCriteria bool
	// Deprecated: Pass and fail criteria are deprecated; see FailCriteria.
	ClearFailCriteria           bool
	ClearTargetOnEvaluatedTrace bool
	ClearCategoryID             bool
	ClearAssigneeEmail          bool
	ClearCode                   bool
	// Deprecated: Use CategoryID instead. CategoryID and ClearCategoryID take precedence when either is set.
	CategoryAssertionID *string
	// Deprecated: Use ClearCategoryID instead. CategoryID and ClearCategoryID take precedence when either is set.
	ClearCategoryAssertionID bool
}

func (assertion SaveAssertion) category() (*string, bool) {
	if assertion.CategoryID != nil || assertion.ClearCategoryID {
		return assertion.CategoryID, assertion.ClearCategoryID
	}
	return assertion.CategoryAssertionID, assertion.ClearCategoryAssertionID
}

func (assertion SaveAssertion) payload() (map[string]any, error) {
	payload := map[string]any{"assertion": assertion.Assertion}
	if assertion.ID != "" {
		payload["id"] = assertion.ID
	}
	if assertion.InvariantID != "" {
		payload["invariantId"] = assertion.InvariantID
	}
	if assertion.ClearHumanNote {
		if assertion.HumanNote != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear an assertion human note together")
		}
		payload["humanNote"] = nil
	} else if assertion.HumanNote != nil {
		payload["humanNote"] = *assertion.HumanNote
	}
	if assertion.ClearCodeHints {
		if assertion.CodeHints != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear assertion code hints together")
		}
		payload["codeHints"] = nil
	} else if assertion.CodeHints != nil {
		payload["codeHints"] = *assertion.CodeHints
	}
	if assertion.ClearPassCriteria {
		if assertion.PassCriteria != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear assertion pass criteria together")
		}
		payload["passCriteria"] = nil
	} else if assertion.PassCriteria != nil {
		payload["passCriteria"] = *assertion.PassCriteria
	}
	if assertion.ClearFailCriteria {
		if assertion.FailCriteria != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear assertion fail criteria together")
		}
		payload["failCriteria"] = nil
	} else if assertion.FailCriteria != nil {
		payload["failCriteria"] = *assertion.FailCriteria
	}
	if assertion.ClearTargetOnEvaluatedTrace {
		if assertion.TargetOnEvaluatedTrace != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear an assertion target together")
		}
		payload["targetOnEvaluatedTrace"] = nil
	} else if assertion.TargetOnEvaluatedTrace != nil {
		target, err := assertion.TargetOnEvaluatedTrace.payload()
		if err != nil {
			return nil, err
		}
		payload["targetOnEvaluatedTrace"] = target
	}
	if assertion.Kind != "" {
		payload["kind"] = assertion.Kind
	}
	if assertion.ClearCode {
		if assertion.Code != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear assertion code together")
		}
		payload["code"] = nil
	} else if assertion.Code != nil {
		code := *assertion.Code
		if code.SpanNames == nil {
			code.SpanNames = []string{}
		}
		payload["code"] = code
	}
	if assertion.CodeOff != nil {
		payload["codeOff"] = *assertion.CodeOff
	}
	if categoryID, clearCategory := assertion.category(); clearCategory {
		if categoryID != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear a category together")
		}
		payload["category_id"] = nil
	} else if categoryID != nil {
		payload["category_id"] = *categoryID
	}
	if assertion.ClearAssigneeEmail {
		if assertion.AssigneeEmail != nil {
			return nil, fmt.Errorf("bitfab: cannot set and clear an assertion assignee together")
		}
		payload["assigneeEmail"] = nil
	} else if assertion.AssigneeEmail != nil {
		payload["assigneeEmail"] = *assertion.AssigneeEmail
	}
	if assertion.Justification != nil {
		payload["justification"] = *assertion.Justification
	}
	if assertion.CategoryJustification != nil {
		payload["categoryJustification"] = *assertion.CategoryJustification
	}
	return payload, nil
}

// AssertionGenerationStatus is where a trace's assertion generation stands.
type AssertionGenerationStatus string

const (
	AssertionGenerationRunning   AssertionGenerationStatus = "running"
	AssertionGenerationCompleted AssertionGenerationStatus = "completed"
	AssertionGenerationFailed    AssertionGenerationStatus = "failed"
)

// AssertionGeneration reports the latest assertion generation on a trace.
// AssertionIDs name the drafts a completed generation saved.
type AssertionGeneration struct {
	Status       AssertionGenerationStatus `json:"status"`
	Error        *string                   `json:"error"`
	AssertionIDs []string                  `json:"assertionIds"`
	StartedAt    string                    `json:"startedAt"`
	FinishedAt   *string                   `json:"finishedAt"`
}

// TraceAssertionsResult includes the ancestor supplying inherited assertions
// and the trace's assertion generation, nil when none ran.
type TraceAssertionsResult struct {
	Assertions    []TraceAssertion     `json:"assertions"`
	InheritedFrom *string              `json:"inheritedFrom"`
	Generation    *AssertionGeneration `json:"generation"`
}

// TraceAssertionsUpdate is one trace's assertions in a batch save.
type TraceAssertionsUpdate struct {
	TraceID    string
	Assertions []SaveAssertion
}

// SaveAssertionsParams saves assertions on one original trace. Source defaults to agent.
type SaveAssertionsParams struct {
	TraceID    string
	Assertions []SaveAssertion
	Source     TraceAssertionSource
	// SkipGuidedRewrite saves each assertion's text exactly as sent, with no
	// check. By default Bitfab checks the text against the writing rules
	// in the background after the save and, when it bundles two claims, hides a
	// condition, points at a value instead of stating it, names an id from the
	// recorded run, or cannot be measured, rewrites it in place.
	SkipGuidedRewrite bool
}

// SaveAssertionsAllParams saves an atomic batch of assertions. Source defaults to agent.
type SaveAssertionsAllParams struct {
	Updates []TraceAssertionsUpdate
	Source  TraceAssertionSource
	// SkipGuidedRewrite saves each assertion's text exactly as sent, with no
	// check. By default Bitfab checks the text against the writing rules
	// in the background after the save and, when it bundles two claims, hides a
	// condition, points at a value instead of stating it, names an id from the
	// recorded run, or cannot be measured, rewrites it in place.
	SkipGuidedRewrite bool
}

// ArchiveAssertionsParams retires assertions by ID without deleting them.
type ArchiveAssertionsParams struct {
	TraceID      string
	AssertionIDs []string
}

func traceAssertionsPath(traceID, suffix string) string {
	return "/api/sdk/traces/" + url.PathEscape(traceID) + "/assertions" + suffix
}

// GetAssertions reads the trace's assertions, inheriting from replay ancestors when needed.
//
// Deprecated: Use Client.Assertions.Get with the scenario's ID instead. A
// trace ID keeps working for now.
func (t *TracesClient) GetAssertions(ctx context.Context, traceID string) (*TraceAssertionsResult, error) {
	var result TraceAssertionsResult
	if err := t.httpClient.get(ctx, traceAssertionsPath(traceID, ""), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// SaveAssertions upserts one original trace's assertions through the atomic
// batch endpoint, as SaveAssertionsAll describes. Saving assertions yourself
// will be deprecated soon: Bitfab will create them from your invariants and
// scenarios.
//
// Deprecated: Use Client.Assertions.Save with the scenario's ID instead. A
// trace ID keeps working for now and saves on the trace's scenario.
// Organizations that require a scenario refuse a new assertion sent with a
// trace ID.
func (t *TracesClient) SaveAssertions(ctx context.Context, params SaveAssertionsParams) ([]TraceAssertion, error) {
	return t.SaveAssertionsAll(ctx, SaveAssertionsAllParams{
		Updates:           []TraceAssertionsUpdate{{TraceID: params.TraceID, Assertions: params.Assertions}},
		Source:            params.Source,
		SkipGuidedRewrite: params.SkipGuidedRewrite,
	})
}

// SaveAssertionsAll upserts at most 500 traces, 50 assertions per trace, and 1000
// assertions in total. The server validates and saves the whole batch
// atomically, with the text as sent, and the call returns once it is saved.
// Unless SkipGuidedRewrite is set, each assertion that carries text comes back
// with Rewrite.Status AssertionRewritePending, and Bitfab checks it against the
// writing rules in the background and rewrites it in place when it breaks one,
// usually within a minute.
// Read the result later with GetAssertions, whose rows carry Rewrite, and save
// each of its SeparateAssertions as its own assertion. The assertions come
// back in the order sent. An empty update list returns an empty slice without a
// request.
//
// Pass the InvariantID each new assertion checks. Saving assertions
// yourself will be deprecated soon: Bitfab will create them from your
// invariants and scenarios.
//
// Deprecated: Use Client.Assertions.SaveAll with the scenario's ID instead. A
// trace ID keeps working for now and saves on the trace's scenario.
// Organizations that require a scenario refuse a new assertion sent with a
// trace ID.
func (t *TracesClient) SaveAssertionsAll(ctx context.Context, params SaveAssertionsAllParams) ([]TraceAssertion, error) {
	if len(params.Updates) == 0 {
		return []TraceAssertion{}, nil
	}
	updates := make([]map[string]any, 0, len(params.Updates))
	for _, update := range params.Updates {
		assertions, err := assertionPayloads(update.Assertions)
		if err != nil {
			return nil, err
		}
		updates = append(updates, map[string]any{"traceId": update.TraceID, "assertions": assertions})
	}
	return postAssertionUpdates(ctx, t.httpClient, "/api/sdk/traces/assertions", updates, params.Source, params.SkipGuidedRewrite)
}

func assertionPayloads(entries []SaveAssertion) ([]map[string]any, error) {
	payloads := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		payload, err := entry.payload()
		if err != nil {
			return nil, err
		}
		payloads = append(payloads, payload)
	}
	return payloads, nil
}

func postAssertionUpdates(ctx context.Context, client *httpClient, path string, updates []map[string]any, source TraceAssertionSource, skipGuidedRewrite bool) ([]TraceAssertion, error) {
	if source == "" {
		source = TraceAssertionAgent
	}
	var response struct {
		Assertions []TraceAssertion `json:"assertions"`
	}
	if err := client.requestInto(ctx, path, map[string]any{
		"updates": updates, "source": source, "guidedRewrite": !skipGuidedRewrite,
	}, &response); err != nil {
		return nil, err
	}
	return response.Assertions, nil
}

// ArchiveAssertions hides the specified assertions from subsequent reads.
//
// Deprecated: Use Client.Assertions.Archive with the scenario's ID instead. A
// trace ID keeps working for now.
func (t *TracesClient) ArchiveAssertions(ctx context.Context, params ArchiveAssertionsParams) ([]string, error) {
	return postAssertionArchive(ctx, t.httpClient, traceAssertionsPath(params.TraceID, "/archive"), params.AssertionIDs)
}

func postAssertionArchive(ctx context.Context, client *httpClient, path string, ids []string) ([]string, error) {
	var response struct {
		Archived []string `json:"archived"`
	}
	if ids == nil {
		ids = []string{}
	}
	if err := client.requestInto(ctx, path,
		map[string]any{"assertionIds": ids}, &response); err != nil {
		return nil, err
	}
	return response.Archived, nil
}
