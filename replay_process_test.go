package bitfab

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

var processRegistryDirectory string

var buildProcessRegistry = sync.OnceValues(func() (string, error) {
	directory, err := os.MkdirTemp("", "bitfab-go-process-registry-")
	if err != nil {
		return "", err
	}
	processRegistryDirectory = directory
	binary := filepath.Join(directory, "registry")
	output, err := exec.Command("go", "build", "-o", binary, "./testdata/process_registry").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("build: %w %s", err, output)
	}
	return binary, nil
})

func processRegistryBinary(t *testing.T) string {
	t.Helper()
	binary, err := buildProcessRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return binary
}

func TestReplayProcessesRunFreshWorkersWithOneExperiment(t *testing.T) {
	binary := processRegistryBinary(t)
	for _, mode := range []string{"success", "function-error", "timeout", "hook-error", "dry-run"} {
		t.Run(mode, func(t *testing.T) {
			state := &replayTestServerState{}
			base := replayTestHandler(t, state, replayItems())
			var mu sync.Mutex
			starts, completes, resolves, releases := 0, 0, 0, 0
			server := newLegacyCarrierServer(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				switch r.URL.Path {
				case "/api/sdk/replay/start":
					starts++
				case "/api/sdk/replay/complete":
					completes++
				}
				mu.Unlock()
				switch r.URL.Path {
				case "/api/sdk/replay/resolveDbBranchLease":
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					mu.Lock()
					resolves++
					mu.Unlock()
					branch := fmt.Sprintf("%s-%v", body["traceId"], body["attempt"])
					writeReplayTestJSON(t, w, map[string]any{"lease": map[string]any{"neonBranchId": branch, "databaseUrl": "postgres://" + branch, "envKey": "DATABASE_URL"}})
				case "/api/sdk/replay/releaseDbBranchLease":
					mu.Lock()
					releases++
					mu.Unlock()
					writeReplayTestJSON(t, w, map[string]any{})
				default:
					base(w, r)
				}
			})
			defer server.Close()
			hookFile := filepath.Join(t.TempDir(), "hooks.txt")
			args := []string{"pipeline", "--code-change", "skip", "--experiment-group-id", "group-1", "--db-branch"}
			if mode == "dry-run" {
				args = append(args, "--dry-run")
			}
			command := exec.Command(binary, args...)
			command.Env = append(os.Environ(), "BITFAB_TEST_SERVICE_URL="+server.URL, "BITFAB_TEST_HOOK_FILE="+hookFile)
			switch mode {
			case "function-error":
				command.Env = append(command.Env, "BITFAB_TEST_FAIL=1")
			case "timeout":
				command.Env = append(command.Env, "BITFAB_TEST_SLEEP=1", "BITFAB_TEST_CHILD_TIMEOUT_MS=200")
			case "hook-error":
				command.Env = append(command.Env, "BITFAB_TEST_HOOK_PANIC=1")
			}
			var stdout, stderr bytes.Buffer
			command.Stdout = &stdout
			command.Stderr = &stderr
			if err := command.Run(); err != nil {
				t.Fatalf("run: %v\n%s\n%s", err, stdout.String(), stderr.String())
			}
			var result ReplayResult
			if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
				t.Fatalf("decode: %v %s", err, stdout.String())
			}
			if strings.Count(stderr.String(), "@@bitfab:progress") != 8 {
				t.Fatalf("expected exactly one start/finish per item: %s", stderr.String())
			}
			if len(result.Items) != 4 {
				t.Fatalf("items: %+v", result.Items)
			}
			mu.Lock()
			defer mu.Unlock()
			if starts != 1 || completes != 1 {
				t.Fatalf("experiment lifecycle start=%d complete=%d", starts, completes)
			}
			pids := map[float64]bool{}
			traceIDs := map[string]bool{}
			for index, item := range result.Items {
				if item.Attempt != index/2 {
					t.Fatalf("attempt-major order lost: %+v", result.Items)
				}
				if mode == "timeout" || mode == "function-error" {
					if item.Error == nil {
						t.Fatal("missing item error")
					}
					continue
				}
				if mode == "dry-run" {
					if item.TraceID != nil {
						t.Fatal("dry run persisted")
					}
					continue
				}
				if item.Error != nil || item.TraceID == nil {
					t.Fatalf("item: %+v stderr:%s", item, stderr.String())
				}
				traceIDs[*item.TraceID] = true
				value := item.Result.(map[string]any)
				if value["calls"] != float64(1) {
					t.Fatalf("worker reused: %+v", value)
				}
				pids[value["pid"].(float64)] = true
				if !strings.Contains(value["branch"].(string), item.OriginalTraceID) {
					t.Fatalf("wrong branch: %+v", value)
				}
			}
			if mode == "success" || mode == "hook-error" {
				if len(pids) != 4 || len(traceIDs) != 4 || resolves != 4 || releases != 4 {
					t.Fatalf("isolation pids=%v ids=%v resolves=%d releases=%d", pids, traceIDs, resolves, releases)
				}
				raw, err := os.ReadFile(hookFile)
				if err != nil || len(strings.Fields(string(raw))) != 4 {
					t.Fatalf("hooks: %s %v", raw, err)
				}
			}
			if mode == "hook-error" && !strings.Contains(stderr.String(), "intentional hook error") {
				t.Fatal("child hook error not surfaced")
			}
			if mode == "dry-run" && (resolves != 0 || releases != 0) {
				t.Fatal("dry run acquired database")
			}
		})
	}
}

func TestReplayProcessConcurrencyValidation(t *testing.T) {
	enabled := true
	for _, options := range []ReplayOptions{
		{Concurrency: &ReplayConcurrency{Primitive: "process"}},
		{Concurrency: &ReplayConcurrency{Primitive: "unknown"}},
		{Concurrency: &ReplayConcurrency{Primitive: "goroutine", MemoryThrottle: &enabled}},
		{Concurrency: &ReplayConcurrency{Primitive: "goroutine", OnItemFinishInChildProcess: func(ReplayItemFinishEvent) {}}},
		{Concurrency: &ReplayConcurrency{}, Attempts: 2},
		{Concurrency: &ReplayConcurrency{MaxConcurrency: -1}},
		{Concurrency: &ReplayConcurrency{Primitive: "goroutine", ChildDeliveryTimeout: time.Minute}},
		{Concurrency: &ReplayConcurrency{Primitive: "process", ChildDeliveryTimeout: -time.Second}, processCommand: &replayProcessCommand{}},
	} {
		if _, err := normalizeReplayOptions(&options); err == nil {
			t.Fatalf("accepted invalid concurrency: %+v", options)
		}
	}
}

func TestReplayChildDeliveryTimeoutDefaults(t *testing.T) {
	command := &replayProcessCommand{}
	for _, testCase := range []struct {
		concurrency ReplayConcurrency
		want        time.Duration
	}{
		{ReplayConcurrency{Primitive: "process"}, 30 * time.Second},
		{ReplayConcurrency{Primitive: "process", ChildDeliveryTimeout: 3 * time.Minute}, 3 * time.Minute},
		{ReplayConcurrency{Primitive: "goroutine"}, 0},
	} {
		concurrency := testCase.concurrency
		normalized, err := normalizeReplayConcurrency(ReplayOptions{Concurrency: &concurrency, processCommand: command})
		if err != nil {
			t.Fatalf("normalize %+v: %v", testCase.concurrency, err)
		}
		if got := normalized.Concurrency.ChildDeliveryTimeout; got != testCase.want {
			t.Fatalf("ChildDeliveryTimeout = %s, want %s", got, testCase.want)
		}
	}
}

func TestReplayChildDeliveryFailureReachesTheParent(t *testing.T) {
	binary := processRegistryBinary(t)
	state := &replayTestServerState{}
	base := replayTestHandler(t, state, replayItems())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == otelTracesEndpoint {
			http.Error(w, "rejected", http.StatusBadRequest)
			return
		}
		base(w, r)
	}))
	defer server.Close()
	command := exec.Command(binary, "pipeline", "--code-change", "skip", "--experiment-group-id", "group-1")
	command.Env = append(os.Environ(), "BITFAB_TEST_SERVICE_URL="+server.URL, "BITFAB_TEST_CHILD_DELIVERY_TIMEOUT_MS=200", "BITFAB_TEST_HOOK_SPAN=1")
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	started := time.Now()
	_ = command.Run()
	if elapsed := time.Since(started); elapsed > 25*time.Second {
		t.Fatalf("children ignored ChildDeliveryTimeout: took %s", elapsed)
	}
	output := stderr.String()
	if !strings.Contains(output, "[replay] span delivery problem for original-trace-1#0: failed to export a span batch: bitfab: HTTP 400: rejected") {
		t.Fatalf("export failure not surfaced to the parent:\n%s", output)
	}
	if !strings.Contains(output, "delivery was not confirmed within ChildDeliveryTimeout (200ms)") {
		t.Fatalf("post-hook flush result not surfaced to the parent:\n%s", output)
	}
}

func TestReplayChildUnconfirmedDeliveryWarnsWithoutFailingTheRun(t *testing.T) {
	binary := processRegistryBinary(t)
	state := &replayTestServerState{}
	base := replayTestHandler(t, state, replayItems())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == otelTracesEndpoint {
			http.Error(w, "rejected", http.StatusBadRequest)
			return
		}
		base(w, r)
	}))
	defer server.Close()
	command := exec.Command(binary, "pipeline", "--code-change", "skip", "--experiment-group-id", "group-1", "--fail-on-error")
	command.Env = append(os.Environ(), "BITFAB_TEST_SERVICE_URL="+server.URL, "BITFAB_TEST_CHILD_DELIVERY_TIMEOUT_MS=200")
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	if err := command.Run(); err != nil {
		t.Fatalf("run exited with %v, want 0:\n%s", err, stderr.String())
	}
	output := stderr.String()
	for _, label := range []string{"original-trace-1#0", "original-trace-1#1", "original-trace-2#0", "original-trace-2#1"} {
		want := "[replay] span delivery problem for " + label + ": [bitfab] scenario run " + label + " could not confirm all spans reached Bitfab within 0.2s. The run continues; Bitfab will show this run as capture incomplete."
		if !strings.Contains(output, want) {
			t.Fatalf("missing %q on the parent stderr:\n%s", want, output)
		}
	}
	state.mu.Lock()
	completed := state.completeBody != nil
	state.mu.Unlock()
	if !completed {
		t.Fatal("the run never called complete_replay")
	}
}

const (
	replayStallCalm     = "some avg10=35.00 avg60=20.00 avg300=5.00 total=100\nfull avg10=0.40 avg60=0.10 avg300=0.00 total=10\n"
	replayStallCritical = "some avg10=80.00 avg60=60.00 avg300=20.00 total=100\nfull avg10=12.50 avg60=4.00 avg300=1.00 total=10\n"
)

func TestReplayMemoryAdmissionWeighsPressureBeforeSwap(t *testing.T) {
	cases := []struct {
		name                  string
		critical, known       bool
		swap                  float64
		wantSecondChildAdmits bool
	}{
		{"calm pressure ignores full swap", false, true, .99, true},
		{"critical pressure blocks despite free memory", true, true, 0, false},
		{"unreadable pressure falls back to the swap limit", false, false, .9, false},
		{"unreadable pressure admits below the swap limit", false, false, .5, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			throttle := newReplayMemoryThrottle()
			throttle.budget = 100
			throttle.floor = 50
			throttle.poll = time.Millisecond
			throttle.available = func() (int64, bool) { return 1000, true }
			throttle.pressure = func() (bool, bool) { return c.critical, c.known }
			throttle.swap = func() (float64, bool) { return c.swap, true }
			if err := throttle.admit(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			err := throttle.admit(ctx, 1)
			if admitted := err == nil; admitted != c.wantSecondChildAdmits {
				t.Fatalf("second child admitted = %v, want %v", admitted, c.wantSecondChildAdmits)
			}
		})
	}
}

func TestReplayPressureCriticalFromLevel(t *testing.T) {
	cases := []struct {
		raw             string
		critical, known bool
	}{{"1", false, true}, {"2", false, true}, {"4\n", true, true}, {"0", false, false}, {"warn", false, false}, {"", false, false}}
	for _, c := range cases {
		critical, known := replayPressureCriticalFromLevel(c.raw)
		if critical != c.critical || known != c.known {
			t.Errorf("level %q = (%v, %v), want (%v, %v)", c.raw, critical, known, c.critical, c.known)
		}
	}
}

func TestReplayPressureCriticalFromStall(t *testing.T) {
	cases := []struct {
		raw             string
		critical, known bool
	}{
		{replayStallCalm, false, true},
		{replayStallCritical, true, true},
		{"some avg10=90.00 avg60=0.00 avg300=0.00 total=1\n", false, false},
		{"full avg10=abc avg60=0.00 avg300=0.00 total=1\n", false, false},
		{"", false, false},
	}
	for _, c := range cases {
		critical, known := replayPressureCriticalFromStall(c.raw)
		if critical != c.critical || known != c.known {
			t.Errorf("stall %q = (%v, %v), want (%v, %v)", c.raw, critical, known, c.critical, c.known)
		}
	}
}

func TestReplayPressurePrefersTheContainerStallFile(t *testing.T) {
	dir := t.TempDir()
	container := filepath.Join(dir, "memory.pressure")
	host := filepath.Join(dir, "pressure-memory")
	if err := os.WriteFile(host, []byte(replayStallCritical), 0o600); err != nil {
		t.Fatal(err)
	}
	if critical, known := replayPressureCriticalFromStallFiles([]string{filepath.Join(dir, "missing"), host}); !known || !critical {
		t.Fatalf("host fallback = (%v, %v), want (true, true)", critical, known)
	}
	if err := os.WriteFile(container, []byte(replayStallCalm), 0o600); err != nil {
		t.Fatal(err)
	}
	if critical, known := replayPressureCriticalFromStallFiles([]string{container, host}); !known || critical {
		t.Fatalf("container file = (%v, %v), want (false, true)", critical, known)
	}
	if _, known := replayPressureCriticalFromStallFiles([]string{filepath.Join(dir, "missing")}); known {
		t.Fatal("missing stall files reported a reading")
	}
}

func TestReplayMemoryAdmissionReservesBudgetAndCancels(t *testing.T) {
	throttle := newReplayMemoryThrottle()
	throttle.budget = 100
	throttle.floor = 50
	throttle.poll = time.Millisecond
	throttle.available = func() (int64, bool) { return 200, true }
	throttle.swap = func() (float64, bool) { return 0, true }
	throttle.pressure = func() (bool, bool) { return false, true }
	if err := throttle.admit(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := throttle.admit(ctx, 1); err == nil {
		t.Fatal("overcommitted reserved memory")
	}
	throttle.observe(0, 40)
	throttle.release(0)
	if throttle.childBudget() != 40 {
		t.Fatal("observed worker peak not retained")
	}
	if err := throttle.admit(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	throttle.pressure = func() (bool, bool) { return true, true }
	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel2()
	if err := throttle.admit(ctx2, 2); err == nil {
		t.Fatal("critical memory pressure ignored")
	}
	throttle.release(1)
	if err := throttle.admit(context.Background(), 2); err != nil {
		t.Fatal("first worker must make progress")
	}
}
