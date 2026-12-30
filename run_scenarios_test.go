package bitfab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func runScenariosTestFunction(_ context.Context, name string, count int) (string, error) {
	return fmt.Sprintf("%s:%d", name, count), nil
}

func TestClientRunScenariosRunsTheSameReplay(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.RunScenarios(
		context.Background(),
		"typed-workflow",
		runScenariosTestFunction,
		&ReplayOptions{CodeChange: CodeChangeSkip, ExperimentGroupID: "group-1", Limit: 2},
	)
	if err != nil {
		t.Fatalf("RunScenarios returned error: %v", err)
	}
	if got, want := []any{result.Items[0].Result, result.Items[1].Result}, []any{"alpha:2", "beta:3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("results = %#v, want %#v", got, want)
	}
	if result.ExperimentID != "run-1" {
		t.Fatalf("experiment ID = %q, want run-1", result.ExperimentID)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.startBody["traceFunctionKey"] != "typed-workflow" || state.startBody["limit"] != float64(2) {
		t.Fatalf("start body = %#v", state.startBody)
	}
}

func TestFunctionRunScenariosRunsTheSameReplay(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.GetFunction("typed-workflow").RunScenarios(
		context.Background(),
		runScenariosTestFunction,
		&ReplayOptions{CodeChange: CodeChangeSkip, ExperimentGroupID: "group-1", Limit: 2},
	)
	if err != nil {
		t.Fatalf("RunScenarios returned error: %v", err)
	}
	if len(result.Items) != 2 || result.ExperimentID != "run-1" {
		t.Fatalf("result = %#v", result)
	}
}

func TestRunScenariosRefusesWhatReplayRefuses(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1")
	defer client.Close(time.Second)

	_, replayErr := client.Replay(context.Background(), "typed-workflow", runScenariosTestFunction, &ReplayOptions{})
	_, scenarioErr := client.RunScenarios(context.Background(), "typed-workflow", runScenariosTestFunction, &ReplayOptions{})
	if replayErr == nil || scenarioErr == nil || replayErr.Error() != scenarioErr.Error() {
		t.Fatalf("replay error = %v, run scenario error = %v", replayErr, scenarioErr)
	}
}

func TestScenarioRegistryIsTheReplayRegistry(t *testing.T) {
	registry := NewScenarioRegistry()
	if err := registry.Register("checkout", ReplayRegistration{
		Client:           newTestClient("http://127.0.0.1:1"),
		Function:         runScenariosTestFunction,
		TraceFunctionKey: "typed-workflow",
	}); err != nil {
		t.Fatalf("Register returned error: %v", err)
	}
	var replayRegistry *ReplayRegistry = registry
	if got := replayRegistry.Names(); !reflect.DeepEqual(got, []string{"checkout"}) {
		t.Fatalf("names = %#v", got)
	}

	args := []string{"missing", "--code-change", "skip"}
	var replayOut, replayErrOut, scenarioOut, scenarioErrOut bytes.Buffer
	_, replayErr := RunReplayCLI(context.Background(), registry, args, &replayOut, &replayErrOut)
	_, scenarioErr := RunScenariosCLI(context.Background(), registry, args, &scenarioOut, &scenarioErrOut)
	if replayErr == nil || scenarioErr == nil || replayErr.Error() != scenarioErr.Error() {
		t.Fatalf("replay CLI error = %v, run scenario CLI error = %v", replayErr, scenarioErr)
	}
	if replayOut.String() != scenarioOut.String() || replayErrOut.String() != scenarioErrOut.String() {
		t.Fatalf("outputs differ: replay %q %q, run scenario %q %q", replayOut.String(), replayErrOut.String(), scenarioOut.String(), scenarioErrOut.String())
	}
}

func TestRenamedErrorTypesAreTheDeprecatedTypes(t *testing.T) {
	if reflect.TypeOf(&ScenarioRunError{}) != reflect.TypeOf(&ReplayError{}) {
		t.Fatal("ScenarioRunError and ReplayError are different types")
	}
	if reflect.TypeOf(&DBBranchRunnerError{}) != reflect.TypeOf(&DBBranchReplayError{}) {
		t.Fatal("DBBranchRunnerError and DBBranchReplayError are different types")
	}
	var wrapped error = fmt.Errorf("wrapped: %w", &ScenarioRunError{Message: "run failed"})
	var runErr *ScenarioRunError
	var replayErr *ReplayError
	if !errors.As(wrapped, &runErr) || !errors.As(wrapped, &replayErr) || runErr != replayErr {
		t.Fatalf("errors.As matched %v and %v", runErr, replayErr)
	}
	wrapped = fmt.Errorf("wrapped: %w", &DBBranchReplayError{Code: "branch_create_failed", Message: "no branch"})
	var branchRunnerErr *DBBranchRunnerError
	var branchReplayErr *DBBranchReplayError
	if !errors.As(wrapped, &branchRunnerErr) || !errors.As(wrapped, &branchReplayErr) || branchRunnerErr != branchReplayErr {
		t.Fatalf("errors.As matched %v and %v", branchRunnerErr, branchReplayErr)
	}
}

func TestReplayItemJSONCarriesRunnerErrorBesideReplayError(t *testing.T) {
	item := ReplayItem{OriginalTraceID: "trace-1", Attempt: 1}
	setReplaySetupError(&item, &DBBranchRunnerError{Code: "branch_create_failed", Message: "no branch", OriginalTraceID: "trace-1"})
	if item.RunnerError == nil || item.RunnerError != item.ReplayError {
		t.Fatalf("runner error = %v, replay error = %v", item.RunnerError, item.ReplayError)
	}
	raw, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal item: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode item: %v", err)
	}
	runner, ok := decoded["runnerError"].(map[string]any)
	if !ok || !reflect.DeepEqual(decoded["runnerError"], decoded["replayError"]) {
		t.Fatalf("runnerError = %#v, replayError = %#v", decoded["runnerError"], decoded["replayError"])
	}
	if runner["type"] != "*bitfab.DBBranchReplayError" || runner["code"] != "branch_create_failed" {
		t.Fatalf("runnerError = %#v", runner)
	}
}

func TestReplayProgressLineCarriesRunnerErrorBesideReplayError(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	original := os.Stderr
	os.Stderr = writer
	t.Cleanup(func() { os.Stderr = original })

	item := ReplayItem{OriginalTraceID: "trace-1", Attempt: 1}
	setReplaySetupError(&item, errors.New("inputs could not be prepared"))
	ReportReplayProgress(ReplayItemFinishProgress{ExperimentID: "run-1", Completed: 1, Total: 1, Errored: 1, Item: item})
	if err := writer.Close(); err != nil {
		t.Fatalf("close stderr pipe: %v", err)
	}
	os.Stderr = original
	wire, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read progress: %v", err)
	}
	var decoded struct {
		Item map[string]any `json:"item"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(string(wire), "@@bitfab:progress "))), &decoded); err != nil {
		t.Fatalf("decode progress %q: %v", wire, err)
	}
	runner, ok := decoded.Item["runnerError"].(map[string]any)
	if !ok || runner["message"] != "inputs could not be prepared" || !reflect.DeepEqual(decoded.Item["runnerError"], decoded.Item["replayError"]) {
		t.Fatalf("progress item = %#v", decoded.Item)
	}
}

func TestCloudItemErrorsReadRunnerErrorBeforeReplayError(t *testing.T) {
	parsed, err := parseCloudJSON(`{"originalTraceId":"trace-1","runnerError":{"message":"runner failed"},"replayError":{"message":"replay failed"}}`)
	if err != nil {
		t.Fatalf("parse item: %v", err)
	}
	item, ok := parsed.(*cloudObject)
	if !ok {
		t.Fatalf("parsed = %T", parsed)
	}
	found := cloudItemErrors([]*cloudObject{item})
	if len(found) != 1 || found[0].(*cloudObject).get("error") != "runner failed" {
		t.Fatalf("errors = %#v", found)
	}
	onlyRunner, err := parseCloudJSON(`{"originalTraceId":"trace-2","runner_error":{"message":"runner failed"}}`)
	if err != nil {
		t.Fatalf("parse item: %v", err)
	}
	if !cloudItemErrored(onlyRunner.(*cloudObject)) {
		t.Fatal("an item with only runner_error was not counted as errored")
	}
}
