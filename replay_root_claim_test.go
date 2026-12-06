package bitfab

import (
	"context"
	"testing"
	"time"
)

func replayRootContext(replay bool) context.Context {
	ctx := context.Background()
	if replay {
		ctx = withReplayContext(ctx, &replayContext{
			experimentID: "run",
			traceID:      randomUUID(),
			callCounters: map[string]int{},
			outputCache:  map[string]*mockOutputCacheEntry{},
		})
	}
	return withManagedTraceRoot(ctx)
}

func replayRootInstrumentation(t *testing.T, replay bool, body func(c *Client, ctx context.Context)) string {
	t.Helper()
	c, requests := subtreeClient(t)
	_, err := c.Span(replayRootContext(replay), "root-claim", func(ctx context.Context) (any, error) {
		body(c, ctx)
		return "done", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !c.FlushTraces(time.Second) {
		t.Fatal("flush")
	}
	for _, request := range requests() {
		raw, ok := request["rawSpan"].(map[string]any)
		if !ok || raw["parent_id"] != nil {
			continue
		}
		origin := raw["span_origin"].(map[string]any)
		return origin["instrumentation"].(map[string]any)["name"].(string)
	}
	t.Fatal("no root span sent")
	return ""
}

func TestReplayRootClaim_IntegrationDirectlyUnderRootClaimsIt(t *testing.T) {
	got := replayRootInstrumentation(t, true, func(_ *Client, ctx context.Context) {
		claimReplayRoot(ctx, "langgraph")
		claimReplayRoot(ctx, "openai-agents")
	})
	if got != "langgraph" {
		t.Fatalf("instrumentation = %q", got)
	}
}

func TestReplayRootClaim_UnclaimedRootStaysSpan(t *testing.T) {
	got := replayRootInstrumentation(t, true, func(*Client, context.Context) {})
	if got != "span" {
		t.Fatalf("instrumentation = %q", got)
	}
}

func TestReplayRootClaim_IgnoresNonFrameworkInstrumentation(t *testing.T) {
	got := replayRootInstrumentation(t, true, func(_ *Client, ctx context.Context) {
		claimReplayRoot(ctx, "span")
	})
	if got != "span" {
		t.Fatalf("instrumentation = %q", got)
	}
}

func TestReplayRootClaim_OutsideReplayLeavesRootAlone(t *testing.T) {
	got := replayRootInstrumentation(t, false, func(_ *Client, ctx context.Context) {
		claimReplayRoot(ctx, "langgraph")
	})
	if got != "span" {
		t.Fatalf("instrumentation = %q", got)
	}
}

func TestReplayRootClaim_IntegrationUnderCustomerSpanLeavesRootAlone(t *testing.T) {
	got := replayRootInstrumentation(t, true, func(c *Client, ctx context.Context) {
		_, _ = c.Span(ctx, "root-claim", func(inner context.Context) (any, error) {
			claimReplayRoot(inner, "langgraph")
			return nil, nil
		})
	})
	if got != "span" {
		t.Fatalf("instrumentation = %q", got)
	}
}

func TestReplayRootClaim_TracedFunctionKeepsTrace(t *testing.T) {
	got := replayRootInstrumentation(t, true, func(c *Client, ctx context.Context) {
		_, _ = c.Trace(ctx, "root-claim", func(inner context.Context) (any, error) {
			claimReplayRoot(inner, "langgraph")
			return nil, nil
		}, TraceOptions{})
	})
	if got != "trace" {
		t.Fatalf("instrumentation = %q", got)
	}
}
