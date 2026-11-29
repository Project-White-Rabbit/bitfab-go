package bitfab

import (
	"container/list"
	"encoding/json"
	"reflect"
	"sort"
	"sync"
	"time"
	"unicode/utf16"
)

const (
	spanShapeField            = "spanShape"
	spanTreeMaxNames          = 500
	spanTreeMaxNameLength     = 200
	spanTreeMaxParentNames    = 5
	spanTreeMaxParameterTypes = 32
	spanTreeMaxTypeLength     = 100
	spanTreeMaxOpenTraces     = 10_000
	spanTreeMaxBytes          = 128 * 1024
	spanTreeResendInterval    = 10 * time.Minute
	spanTreeMaxFunctions      = 1_000
)

type spanShape struct {
	parameterTypes []string
	outputType     *string
}

type spanTreeSummaryNode struct {
	Name           string   `json:"name"`
	ParentNames    []string `json:"parentNames"`
	Calls          int      `json:"calls"`
	SentCalls      int      `json:"sentCalls"`
	ErrorCalls     int      `json:"errorCalls"`
	ParameterTypes []string `json:"parameterTypes"`
	OutputType     *string  `json:"outputType"`
}

type spanTree struct {
	SpanCount        int                   `json:"spanCount"`
	OmittedNameCount int                   `json:"omittedNameCount"`
	Nodes            []spanTreeSummaryNode `json:"nodes"`
}

type recordedSpan struct {
	traceID  string
	spanID   string
	name     string
	parentID string
	err      bool
	shape    *spanShape
}

type spanNameStats struct {
	calls      int
	dropped    int
	errorCalls int
	parentIDs  []string
	parentSeen map[string]struct{}
	shape      *spanShape
}

type traceSpans struct {
	nameByID      map[string]string
	names         []string
	statsByName   map[string]*spanNameStats
	orderPosition *list.Element
}

type spanTreeSend struct {
	traceFunctionKey string
	sentAt           time.Time
	signature        string
}

type spanTreeRecorder struct {
	mu            sync.Mutex
	traces        map[string]*traceSpans
	order         *list.List
	lastSent      map[string]*list.Element
	lastSentOrder *list.List
}

func utf16Length(value string) int {
	length := 0
	for _, r := range value {
		length += utf16.RuneLen(r)
	}
	return length
}

func truncatedTypeName(name string) string {
	length := 0
	for index, r := range name {
		size := utf16.RuneLen(r)
		if length+size > spanTreeMaxTypeLength {
			return name[:index]
		}
		length += size
	}
	return name
}

func valueTypeName(value any) string {
	if value == nil {
		return "null"
	}
	return reflectedTypeName(reflect.ValueOf(value))
}

func reflectedTypeName(value reflect.Value) string {
	switch value.Kind() {
	case reflect.Invalid:
		return "null"
	case reflect.Pointer, reflect.Interface:
		if value.IsNil() {
			return "null"
		}
		return reflectedTypeName(value.Elem())
	case reflect.String:
		return "string"
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Slice, reflect.Map:
		if value.IsNil() {
			return "null"
		}
		if value.Kind() == reflect.Map {
			return "object"
		}
		return "array"
	case reflect.Array:
		return "array"
	case reflect.Func:
		if value.IsNil() {
			return "null"
		}
		return "function"
	case reflect.Struct:
		if name := value.Type().Name(); name != "" {
			return truncatedTypeName(name)
		}
		return "object"
	default:
		return "object"
	}
}

func spanShapeOf(inputs []any, result any) *spanShape {
	if len(inputs) > spanTreeMaxParameterTypes {
		inputs = inputs[:spanTreeMaxParameterTypes]
	}
	parameterTypes := make([]string, len(inputs))
	for index, input := range inputs {
		parameterTypes[index] = valueTypeName(input)
	}
	shape := &spanShape{parameterTypes: parameterTypes}
	if result != nil {
		outputType := valueTypeName(result)
		shape.outputType = &outputType
	}
	return shape
}

func (r *spanTreeRecorder) spansOf(traceID string) *traceSpans {
	if r.traces == nil {
		r.traces = make(map[string]*traceSpans)
		r.order = list.New()
	}
	spans := r.traces[traceID]
	if spans == nil {
		spans = &traceSpans{nameByID: make(map[string]string), statsByName: make(map[string]*spanNameStats)}
		spans.orderPosition = r.order.PushBack(traceID)
		r.traces[traceID] = spans
		if len(r.traces) > spanTreeMaxOpenTraces {
			r.remove(r.order.Front().Value.(string))
		}
	}
	return spans
}

func (r *spanTreeRecorder) remove(traceID string) {
	if spans := r.traces[traceID]; spans != nil {
		r.order.Remove(spans.orderPosition)
		delete(r.traces, traceID)
	}
}

func (r *spanTreeRecorder) record(span recordedSpan) {
	r.mu.Lock()
	defer r.mu.Unlock()
	spans := r.spansOf(span.traceID)
	if _, seen := spans.nameByID[span.spanID]; seen {
		return
	}
	spans.nameByID[span.spanID] = span.name
	stats := spans.statsByName[span.name]
	if stats == nil {
		stats = &spanNameStats{parentSeen: make(map[string]struct{})}
		spans.statsByName[span.name] = stats
		spans.names = append(spans.names, span.name)
	}
	stats.calls++
	if span.err {
		stats.errorCalls++
	}
	if span.parentID != "" {
		if _, seen := stats.parentSeen[span.parentID]; !seen {
			stats.parentSeen[span.parentID] = struct{}{}
			stats.parentIDs = append(stats.parentIDs, span.parentID)
		}
	}
	if stats.shape == nil {
		stats.shape = span.shape
	}
}

func (r *spanTreeRecorder) drop(traceID, spanID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	spans := r.traces[traceID]
	if spans == nil {
		return
	}
	name, ok := spans.nameByID[spanID]
	if !ok {
		return
	}
	if stats := spans.statsByName[name]; stats != nil && stats.dropped < stats.calls {
		stats.dropped++
	}
}

func (r *spanTreeRecorder) forget(traceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.remove(traceID)
}

func (r *spanTreeRecorder) take(traceID string) *spanTree {
	r.mu.Lock()
	spans := r.traces[traceID]
	if spans == nil {
		r.mu.Unlock()
		return nil
	}
	r.remove(traceID)
	r.mu.Unlock()
	nodes := make([]spanTreeSummaryNode, 0, len(spans.names))
	omittedNameCount := 0
	for _, name := range spans.names {
		if utf16Length(name) > spanTreeMaxNameLength {
			omittedNameCount++
			continue
		}
		stats := spans.statsByName[name]
		node := spanTreeSummaryNode{
			Name:           name,
			ParentNames:    parentNamesOf(stats, spans.nameByID),
			Calls:          stats.calls,
			SentCalls:      stats.calls - stats.dropped,
			ErrorCalls:     stats.errorCalls,
			ParameterTypes: []string{},
		}
		if stats.shape != nil {
			node.ParameterTypes = append(node.ParameterTypes, stats.shape.parameterTypes...)
			node.OutputType = stats.shape.outputType
		}
		nodes = append(nodes, node)
	}
	indexes := make([]int, len(nodes))
	for index := range indexes {
		indexes[index] = index
	}
	sort.SliceStable(indexes, func(a, b int) bool { return nodes[indexes[a]].Calls > nodes[indexes[b]].Calls })
	if len(indexes) > spanTreeMaxNames {
		indexes = indexes[:spanTreeMaxNames]
	}
	indexes = fittingIndexes(nodes, indexes)
	sort.Ints(indexes)
	kept := make([]spanTreeSummaryNode, len(indexes))
	for position, index := range indexes {
		kept[position] = nodes[index]
	}
	return &spanTree{
		SpanCount:        len(spans.nameByID),
		OmittedNameCount: omittedNameCount + len(nodes) - len(kept),
		Nodes:            kept,
	}
}

func fittingIndexes(nodes []spanTreeSummaryNode, ranked []int) []int {
	kept := make([]int, 0, len(ranked))
	bytes := 2
	for _, index := range ranked {
		encoded, err := json.Marshal(nodes[index])
		if err != nil {
			continue
		}
		nodeBytes := len(encoded)
		if len(kept) > 0 {
			nodeBytes++
		}
		if bytes+nodeBytes > spanTreeMaxBytes {
			continue
		}
		bytes += nodeBytes
		kept = append(kept, index)
	}
	return kept
}

func spanTreeShapeSignature(tree *spanTree) string {
	shapes := make([][]any, len(tree.Nodes))
	for index, node := range tree.Nodes {
		shapes[index] = []any{node.Name, node.ParentNames, node.ParameterTypes, node.OutputType}
	}
	encoded, _ := json.Marshal(shapes)
	return string(encoded)
}

func (r *spanTreeRecorder) takeToSend(traceID, traceFunctionKey string, now time.Time) *spanTree {
	tree := r.take(traceID)
	if tree == nil || !droppedAnySpan(tree) {
		return nil
	}
	signature := spanTreeShapeSignature(tree)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lastSent == nil {
		r.lastSent = make(map[string]*list.Element)
		r.lastSentOrder = list.New()
	}
	if element := r.lastSent[traceFunctionKey]; element != nil {
		last := element.Value.(spanTreeSend)
		if last.signature == signature && now.Sub(last.sentAt) < spanTreeResendInterval {
			return nil
		}
		r.lastSentOrder.Remove(element)
		delete(r.lastSent, traceFunctionKey)
	}
	r.lastSent[traceFunctionKey] = r.lastSentOrder.PushBack(spanTreeSend{traceFunctionKey: traceFunctionKey, sentAt: now, signature: signature})
	if len(r.lastSent) > spanTreeMaxFunctions {
		oldest := r.lastSentOrder.Front()
		r.lastSentOrder.Remove(oldest)
		delete(r.lastSent, oldest.Value.(spanTreeSend).traceFunctionKey)
	}
	return tree
}

func droppedAnySpan(tree *spanTree) bool {
	for _, node := range tree.Nodes {
		if node.SentCalls < node.Calls {
			return true
		}
	}
	return false
}

func parentNamesOf(stats *spanNameStats, nameByID map[string]string) []string {
	names := []string{}
	seen := make(map[string]struct{})
	for _, parentID := range stats.parentIDs {
		name, ok := nameByID[parentID]
		if ok && utf16Length(name) <= spanTreeMaxNameLength {
			if _, duplicate := seen[name]; !duplicate {
				seen[name] = struct{}{}
				names = append(names, name)
			}
		}
		if len(names) >= spanTreeMaxParentNames {
			break
		}
	}
	return names
}

func recordedSpanOf(payload map[string]any, traceID, spanID string) (recordedSpan, bool) {
	rawSpan, _ := payload["rawSpan"].(map[string]any)
	spanData, _ := rawSpan["span_data"].(map[string]any)
	name, _ := spanData["name"].(string)
	if name == "" {
		return recordedSpan{}, false
	}
	parentID, _ := rawSpan["parent_id"].(string)
	shape, _ := payload[spanShapeField].(*spanShape)
	return recordedSpan{
		traceID:  traceID,
		spanID:   spanID,
		name:     name,
		parentID: parentID,
		err:      spanData["error"] != nil,
		shape:    shape,
	}, true
}
