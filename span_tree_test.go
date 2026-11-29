package bitfab

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

type Ticket struct{}

func treeSpan(spanID, name, parentID string, err bool) recordedSpan {
	return recordedSpan{traceID: "t", spanID: spanID, name: name, parentID: parentID, err: err}
}

func TestValueTypeName_NamesPrimitivesCollectionsAndStructs(t *testing.T) {
	var nilTicket *Ticket
	var nilAny any
	cases := []struct {
		value any
		want  string
	}{
		{"a", "string"},
		{1, "number"},
		{1.5, "number"},
		{uint8(1), "number"},
		{true, "boolean"},
		{nil, "null"},
		{nilAny, "null"},
		{nilTicket, "null"},
		{[]int{1}, "array"},
		{[2]int{1, 2}, "array"},
		{map[string]any{"a": 1}, "object"},
		{struct{ A int }{1}, "object"},
		{Ticket{}, "Ticket"},
		{&Ticket{}, "Ticket"},
	}
	for _, tc := range cases {
		if got := valueTypeName(tc.value); got != tc.want {
			t.Errorf("valueTypeName(%#v) = %q, want %q", tc.value, got, tc.want)
		}
	}
}

func TestSpanShapeOf_RecordsNoOutputTypeWhenNothingReturned(t *testing.T) {
	shape := spanShapeOf([]any{"a", 1}, nil)
	if !reflect.DeepEqual(shape.parameterTypes, []string{"string", "number"}) || shape.outputType != nil {
		t.Fatalf("shape = %#v", shape)
	}
}

func TestSpanShapeOf_KeepsAtMostTheParameterTypeLimit(t *testing.T) {
	inputs := make([]any, 40)
	for index := range inputs {
		inputs[index] = 1
	}
	if got := len(spanShapeOf(inputs, 1).parameterTypes); got != spanTreeMaxParameterTypes {
		t.Fatalf("parameter types = %d, want %d", got, spanTreeMaxParameterTypes)
	}
}

func TestWithInput_RecordsOneParameterTypePerArgument(t *testing.T) {
	cases := []struct {
		args []any
		want []string
	}{
		{nil, []string{}},
		{[]any{"a", 1}, []string{"string", "number"}},
		{[]any{[]any{"a", 1}}, []string{"array"}},
		{[]any{[]int{1, 2}}, []string{"array"}},
	}
	for _, tc := range cases {
		var cfg spanConfig
		WithInput(tc.args...)(&cfg)
		got := spanShapeOf(cfg.inputArgs, nil).parameterTypes
		if len(got) != len(tc.want) {
			t.Fatalf("WithInput(%#v) parameter types = %#v, want %#v", tc.args, got, tc.want)
		}
		for index := range got {
			if got[index] != tc.want[index] {
				t.Fatalf("WithInput(%#v) parameter types = %#v, want %#v", tc.args, got, tc.want)
			}
		}
	}
}

func TestSetInput_KeepsASingleSliceArgumentAsOneParameter(t *testing.T) {
	span := &ActiveSpan{}
	span.SetInput([]any{"a", 1})
	got := spanShapeOf(span.inputArgs, nil).parameterTypes
	if len(got) != 1 || got[0] != "array" {
		t.Fatalf("parameter types = %#v, want [array]", got)
	}
}

func TestRecordedSpanOf_ReadsNameParentErrorAndShape(t *testing.T) {
	shape := &spanShape{parameterTypes: []string{"string"}}
	got, ok := recordedSpanOf(map[string]any{
		spanShapeField: shape,
		"rawSpan": map[string]any{
			"parent_id": "p",
			"span_data": map[string]any{"name": "lookup", "error": "boom"},
		},
	}, "t", "s")
	want := recordedSpan{traceID: "t", spanID: "s", name: "lookup", parentID: "p", err: true, shape: shape}
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("recorded = %#v, %v", got, ok)
	}
}

func TestRecordedSpanOf_SkipsSpanWithNoName(t *testing.T) {
	if _, ok := recordedSpanOf(map[string]any{"rawSpan": map[string]any{"span_data": map[string]any{}}}, "t", "s"); ok {
		t.Fatal("recorded a span with no name")
	}
}

func TestSpanTreeRecorder_ResolvesParentNamesAfterChildrenArriveFirst(t *testing.T) {
	var recorder spanTreeRecorder
	recorder.record(treeSpan("c1", "step", "r", false))
	recorder.record(treeSpan("c2", "step", "r", true))
	recorder.record(treeSpan("r", "root", "", false))
	recorder.drop("t", "c1")

	want := &spanTree{
		SpanCount: 3,
		Nodes: []spanTreeSummaryNode{
			{Name: "step", ParentNames: []string{"root"}, Calls: 2, SentCalls: 1, ErrorCalls: 1, ParameterTypes: []string{}},
			{Name: "root", ParentNames: []string{}, Calls: 1, SentCalls: 1, ParameterTypes: []string{}},
		},
	}
	if got := recorder.take("t"); !reflect.DeepEqual(got, want) {
		t.Fatalf("tree = %#v", got)
	}
	if got := recorder.take("t"); got != nil {
		t.Fatalf("second take = %#v", got)
	}
}

func TestSpanTreeRecorder_CountsSpanRecordedTwiceOnce(t *testing.T) {
	var recorder spanTreeRecorder
	recorder.record(treeSpan("r", "root", "", false))
	recorder.record(treeSpan("r", "root", "", false))
	if got := recorder.take("t").Nodes[0].Calls; got != 1 {
		t.Fatalf("calls = %d", got)
	}
}

func TestSpanTreeRecorder_KeepsMostCalledNamesAndCountsTheRestOmitted(t *testing.T) {
	var recorder spanTreeRecorder
	recorder.record(treeSpan("r", "root", "", false))
	recorder.record(treeSpan("r2", "root", "r", false))
	for index := 0; index < spanTreeMaxNames; index++ {
		recorder.record(treeSpan(fmt.Sprintf("s%d", index), fmt.Sprintf("name-%d", index), "r", false))
	}
	recorder.record(treeSpan("long", strings.Repeat("x", spanTreeMaxNameLength+1), "", false))

	tree := recorder.take("t")
	if len(tree.Nodes) != spanTreeMaxNames || tree.Nodes[0].Name != "root" {
		t.Fatalf("nodes = %d, first = %q", len(tree.Nodes), tree.Nodes[0].Name)
	}
	if tree.OmittedNameCount != 2 || tree.SpanCount != spanTreeMaxNames+3 {
		t.Fatalf("omitted = %d, span count = %d", tree.OmittedNameCount, tree.SpanCount)
	}
}

func TestSpanTreeRecorder_EvictsOldestTraceBeyondOpenLimit(t *testing.T) {
	var recorder spanTreeRecorder
	for index := 0; index <= spanTreeMaxOpenTraces; index++ {
		recorder.record(recordedSpan{traceID: fmt.Sprintf("t%d", index), spanID: "s", name: "root"})
	}
	if recorder.take("t0") != nil {
		t.Fatal("oldest trace was kept")
	}
	if recorder.take(fmt.Sprintf("t%d", spanTreeMaxOpenTraces)) == nil {
		t.Fatal("newest trace was evicted")
	}
}

func TestSpanTree_SerializesEmptyListsAndNullOutput(t *testing.T) {
	var recorder spanTreeRecorder
	recorder.record(treeSpan("r", "root", "", false))
	encoded, err := json.Marshal(recorder.take("t"))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"spanCount":1,"omittedNameCount":0,"nodes":[{"name":"root","parentNames":[],"calls":1,"sentCalls":1,"errorCalls":0,"parameterTypes":[],"outputType":null}]}`
	if string(encoded) != want {
		t.Fatalf("encoded = %s", encoded)
	}
}

func TestSpanTreeRecorder_KeepsTreeUnderByteLimitDroppingLeastCalledNames(t *testing.T) {
	var recorder spanTreeRecorder
	wideType := strings.Repeat("T", 100)
	parameterTypes := make([]string, 32)
	for index := range parameterTypes {
		parameterTypes[index] = wideType
	}
	wide := &spanShape{parameterTypes: parameterTypes, outputType: &wideType}
	withShape := func(span recordedSpan) recordedSpan {
		span.shape = wide
		return span
	}
	recorder.record(withShape(treeSpan("r", "root", "", false)))
	recorder.record(withShape(treeSpan("r2", "root", "r", false)))
	for index := 0; index < 60; index++ {
		recorder.record(withShape(treeSpan(fmt.Sprintf("s%d", index), fmt.Sprintf("%s%d", strings.Repeat("n", 190), index), "r", false)))
	}

	tree := recorder.take("t")
	encoded, err := json.Marshal(tree.Nodes)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > spanTreeMaxBytes {
		t.Fatalf("nodes = %d bytes, limit %d", len(encoded), spanTreeMaxBytes)
	}
	if tree.Nodes[0].Name != "root" {
		t.Fatalf("first node = %q", tree.Nodes[0].Name)
	}
	if len(tree.Nodes)+tree.OmittedNameCount != 61 || tree.OmittedNameCount == 0 {
		t.Fatalf("nodes = %d, omitted = %d", len(tree.Nodes), tree.OmittedNameCount)
	}
}

func TestSpanTreeRecorder_KeepsAtMostTheParentNameLimit(t *testing.T) {
	var recorder spanTreeRecorder
	for index := 0; index < 8; index++ {
		recorder.record(treeSpan(fmt.Sprintf("p%d", index), fmt.Sprintf("parent-%d", index), "", false))
		recorder.record(treeSpan(fmt.Sprintf("c%d", index), "child", fmt.Sprintf("p%d", index), false))
	}
	for _, node := range recorder.take("t").Nodes {
		if node.Name == "child" {
			if len(node.ParentNames) != spanTreeMaxParentNames {
				t.Fatalf("parent names = %d, want %d", len(node.ParentNames), spanTreeMaxParentNames)
			}
			return
		}
	}
	t.Fatal("no child node")
}

func traceWithDrop(recorder *spanTreeRecorder, traceID, outputType string) {
	recorder.record(recordedSpan{traceID: traceID, spanID: "r", name: "root"})
	recorder.record(recordedSpan{traceID: traceID, spanID: "c", name: "lookup", parentID: "r", shape: &spanShape{parameterTypes: []string{"number"}, outputType: &outputType}})
	recorder.drop(traceID, "c")
}

func TestSpanTreeRecorder_TakeToSendSendsNothingWhenNoSpanWasDropped(t *testing.T) {
	var recorder spanTreeRecorder
	recorder.record(treeSpan("r", "root", "", false))
	if tree := recorder.takeToSend("t", "fn", time.Unix(0, 0)); tree != nil {
		t.Fatalf("tree = %#v", tree)
	}
}

func TestSpanTreeRecorder_TakeToSendSendsSameShapeAgainOnlyAfterResendInterval(t *testing.T) {
	var recorder spanTreeRecorder
	traceWithDrop(&recorder, "t1", "string")
	traceWithDrop(&recorder, "t2", "string")
	traceWithDrop(&recorder, "t3", "string")
	start := time.Unix(0, 0)

	if recorder.takeToSend("t1", "fn", start) == nil {
		t.Fatal("first tree was not sent")
	}
	if recorder.takeToSend("t2", "fn", start.Add(spanTreeResendInterval-time.Millisecond)) != nil {
		t.Fatal("same shape was sent again within the resend interval")
	}
	if recorder.takeToSend("t3", "fn", start.Add(spanTreeResendInterval)) == nil {
		t.Fatal("same shape was not sent after the resend interval")
	}
}

func TestSpanTreeRecorder_TakeToSendSendsChangedShapeRightAwayAndKeepsFunctionsApart(t *testing.T) {
	var recorder spanTreeRecorder
	traceWithDrop(&recorder, "t1", "string")
	traceWithDrop(&recorder, "t2", "object")
	traceWithDrop(&recorder, "t3", "object")
	start := time.Unix(0, 0)

	if recorder.takeToSend("t1", "fn", start) == nil {
		t.Fatal("first tree was not sent")
	}
	if recorder.takeToSend("t2", "fn", start.Add(time.Millisecond)) == nil {
		t.Fatal("changed shape was not sent")
	}
	if recorder.takeToSend("t3", "other-fn", start.Add(2*time.Millisecond)) == nil {
		t.Fatal("other function's tree was not sent")
	}
}
