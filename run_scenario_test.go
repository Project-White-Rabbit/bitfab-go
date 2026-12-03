package bitfab

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func runScenarioTestFunction(_ context.Context, name string, count int) (string, error) {
	return fmt.Sprintf("%s:%d", name, count), nil
}

func TestClientRunScenarioRunsTheSameReplay(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.RunScenario(
		context.Background(),
		"typed-workflow",
		runScenarioTestFunction,
		&ReplayOptions{CodeChange: CodeChangeSkip, ExperimentGroupID: "group-1", Limit: 2},
	)
	if err != nil {
		t.Fatalf("RunScenario returned error: %v", err)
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

func TestFunctionRunScenarioRunsTheSameReplay(t *testing.T) {
	state := &replayTestServerState{}
	server := newLegacyCarrierServer(t, replayTestHandler(t, state, replayItems()))
	defer server.Close()
	client := newTestClient(server.URL)
	defer client.Close(5 * time.Second)

	result, err := client.GetFunction("typed-workflow").RunScenario(
		context.Background(),
		runScenarioTestFunction,
		&ReplayOptions{CodeChange: CodeChangeSkip, ExperimentGroupID: "group-1", Limit: 2},
	)
	if err != nil {
		t.Fatalf("RunScenario returned error: %v", err)
	}
	if len(result.Items) != 2 || result.ExperimentID != "run-1" {
		t.Fatalf("result = %#v", result)
	}
}

func TestRunScenarioRefusesWhatReplayRefuses(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1")
	defer client.Close(time.Second)

	_, replayErr := client.Replay(context.Background(), "typed-workflow", runScenarioTestFunction, &ReplayOptions{})
	_, scenarioErr := client.RunScenario(context.Background(), "typed-workflow", runScenarioTestFunction, &ReplayOptions{})
	if replayErr == nil || scenarioErr == nil || replayErr.Error() != scenarioErr.Error() {
		t.Fatalf("replay error = %v, run scenario error = %v", replayErr, scenarioErr)
	}
}

func TestScenarioRegistryIsTheReplayRegistry(t *testing.T) {
	registry := NewScenarioRegistry()
	if err := registry.Register("checkout", ReplayRegistration{
		Client:           newTestClient("http://127.0.0.1:1"),
		Function:         runScenarioTestFunction,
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
	_, scenarioErr := RunScenarioCLI(context.Background(), registry, args, &scenarioOut, &scenarioErrOut)
	if replayErr == nil || scenarioErr == nil || replayErr.Error() != scenarioErr.Error() {
		t.Fatalf("replay CLI error = %v, run scenario CLI error = %v", replayErr, scenarioErr)
	}
	if replayOut.String() != scenarioOut.String() || replayErrOut.String() != scenarioErrOut.String() {
		t.Fatalf("outputs differ: replay %q %q, run scenario %q %q", replayOut.String(), replayErrOut.String(), scenarioOut.String(), scenarioErrOut.String())
	}
}
