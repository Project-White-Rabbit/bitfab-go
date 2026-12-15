package bitfab

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func propertyDefinitionsResponse() map[string]any {
	return map[string]any{"properties": []any{metricPropertyJSON(), classificationPropertyJSON()}}
}

func metricPropertyJSON() map[string]any {
	return map[string]any{"id": "prop-1", "traceFunctionKey": "support-agent", "name": "score", "kind": "metric",
		"options": []any{}, "source": "external", "createdAt": "2026-12-01T00:00:00.000Z", "updatedAt": "2026-12-08T00:00:00.000Z"}
}

func classificationPropertyJSON() map[string]any {
	return map[string]any{"id": "prop-2", "traceFunctionKey": "support-agent", "name": "intent", "kind": "classification",
		"options": []any{"refund", "billing"}, "source": "external", "createdAt": "2026-12-01T00:00:00.000Z", "updatedAt": "2026-12-08T00:00:00.000Z"}
}

func wantMetricProperty() TraceProperty {
	return TraceProperty{ID: "prop-1", TraceFunctionKey: "support-agent", Name: "score", Kind: PropertyKindMetric, Options: []string{},
		Source: PropertySourceExternal, CreatedAt: "2026-12-01T00:00:00.000Z", UpdatedAt: "2026-12-08T00:00:00.000Z"}
}

func wantClassificationProperty() TraceProperty {
	return TraceProperty{ID: "prop-2", TraceFunctionKey: "support-agent", Name: "intent", Kind: PropertyKindClassification, Options: []string{"refund", "billing"},
		Source: PropertySourceExternal, CreatedAt: "2026-12-01T00:00:00.000Z", UpdatedAt: "2026-12-08T00:00:00.000Z"}
}

func assertDecodedDefinitions(t *testing.T, properties []TraceProperty) {
	t.Helper()
	want := []TraceProperty{wantMetricProperty(), wantClassificationProperty()}
	if !reflect.DeepEqual(properties, want) {
		t.Fatalf("properties = %+v, want %+v", properties, want)
	}
}

func propertyValuesResponse() map[string]any {
	return map[string]any{"values": []any{
		map[string]any{"traceId": "trace-1", "propertyId": "prop-1", "traceFunctionKey": "support-agent", "name": "score", "kind": "metric",
			"value": 0.82, "options": []any{}, "source": "external", "updatedAt": "2026-12-08T00:00:00.000Z"},
		map[string]any{"traceId": "trace-1", "propertyId": "prop-2", "traceFunctionKey": "support-agent", "name": "intent", "kind": "classification",
			"value": "refund", "options": []any{"refund", "billing"}, "source": "external", "updatedAt": "2026-12-08T00:00:00.000Z"},
	}}
}

func assertDecodedValues(t *testing.T, values []TracePropertyValue) {
	t.Helper()
	if len(values) != 2 {
		t.Fatalf("values = %+v", values)
	}
	score, intent := values[0], values[1]
	if score.TraceID != "trace-1" || score.PropertyID != "prop-1" || score.TraceFunctionKey != "support-agent" ||
		score.Name != "score" || score.Kind != PropertyKindMetric ||
		score.MetricValue == nil || *score.MetricValue != 0.82 || score.ClassificationValue != nil ||
		score.Source != PropertySourceExternal || score.UpdatedAt != "2026-12-08T00:00:00.000Z" ||
		score.Options == nil || len(score.Options) != 0 {
		t.Fatalf("metric = %+v", score)
	}
	if intent.PropertyID != "prop-2" || intent.Kind != PropertyKindClassification || intent.ClassificationValue == nil ||
		*intent.ClassificationValue != "refund" || intent.MetricValue != nil ||
		!reflect.DeepEqual(intent.Options, []string{"refund", "billing"}) {
		t.Fatalf("classification = %+v", intent)
	}
}

func TestProperties_ClientIsAttached(t *testing.T) {
	client := NewClient("test-key")
	if client.Properties == nil {
		t.Fatal("client.Properties is nil")
	}
}

func TestProperties_SaveSendsOnlyTheFieldsSet(t *testing.T) {
	cases := []struct {
		name     string
		params   SavePropertyParams
		response map[string]any
		wantBody map[string]any
		want     TraceProperty
	}{
		{
			name: "create classification",
			params: SavePropertyParams{TraceFunctionKey: "support-agent", Name: "intent", Kind: PropertyKindClassification,
				Options: []string{"refund", "billing"}},
			response: classificationPropertyJSON(),
			wantBody: map[string]any{"traceFunctionKey": "support-agent", "name": "intent", "kind": "classification",
				"options": []any{"refund", "billing"}},
			want: wantClassificationProperty(),
		},
		{
			name:     "create metric",
			params:   SavePropertyParams{TraceFunctionKey: "support-agent", Name: "score", Kind: PropertyKindMetric},
			response: metricPropertyJSON(),
			wantBody: map[string]any{"traceFunctionKey": "support-agent", "name": "score", "kind": "metric"},
			want:     wantMetricProperty(),
		},
		{
			name:     "rename",
			params:   SavePropertyParams{ID: "prop-1", Name: "score"},
			response: metricPropertyJSON(),
			wantBody: map[string]any{"id": "prop-1", "name": "score"},
			want:     wantMetricProperty(),
		},
		{
			name:     "replace options",
			params:   SavePropertyParams{ID: "prop-2", Options: []string{"refund", "billing"}},
			response: classificationPropertyJSON(),
			wantBody: map[string]any{"id": "prop-2", "options": []any{"refund", "billing"}},
			want:     wantClassificationProperty(),
		},
		{
			name:     "empty options are sent",
			params:   SavePropertyParams{ID: "prop-2", Options: []string{}},
			response: classificationPropertyJSON(),
			wantBody: map[string]any{"id": "prop-2", "options": []any{}},
			want:     wantClassificationProperty(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newDatasetsServer(t, func(datasetRequest) any { return map[string]any{"property": tc.response} })
			client := NewClient("test-key", WithServiceURL(server.URL))
			result, err := client.Properties.Save(context.Background(), tc.params)
			if err != nil {
				t.Fatalf("Save: %v", err)
			}
			if result == nil || !reflect.DeepEqual(*result, tc.want) {
				t.Fatalf("property = %+v, want %+v", result, tc.want)
			}
			requests := server.recorded()
			if len(requests) != 1 || requests[0].method != http.MethodPost || requests[0].path != "/api/sdk/properties" {
				t.Fatalf("requests = %+v", requests)
			}
			if !reflect.DeepEqual(requests[0].body, tc.wantBody) {
				t.Fatalf("body = %#v, want %#v", requests[0].body, tc.wantBody)
			}
		})
	}
}

func TestProperties_SaveRefusesInvalidParamsBeforeRequest(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return map[string]any{"property": metricPropertyJSON()} })
	client := NewClient("test-key", WithServiceURL(server.URL))
	cases := map[string]SavePropertyParams{
		"metric with options":  {TraceFunctionKey: "support-agent", Name: "score", Kind: PropertyKindMetric, Options: []string{"a"}},
		"metric empty opts":    {TraceFunctionKey: "support-agent", Name: "score", Kind: PropertyKindMetric, Options: []string{}},
		"edit metric options":  {ID: "prop-1", Kind: PropertyKindMetric, Options: []string{"a"}},
		"unknown kind":         {TraceFunctionKey: "support-agent", Name: "score", Kind: "score"},
		"unknown kind on edit": {ID: "prop-1", Kind: "score"},
		"create without kind":  {TraceFunctionKey: "support-agent", Name: "score"},
		"create without name":  {TraceFunctionKey: "support-agent", Kind: PropertyKindMetric},
		"create without key":   {Name: "score", Kind: PropertyKindMetric},
		"id with key":          {ID: "prop-1", TraceFunctionKey: "support-agent", Name: "score"},
	}
	for name, params := range cases {
		result, err := client.Properties.Save(context.Background(), params)
		if err == nil || result != nil || !strings.HasPrefix(err.Error(), "bitfab: ") {
			t.Errorf("%s: result = %+v, err = %v", name, result, err)
		}
	}
	if len(server.recorded()) != 0 {
		t.Fatalf("requests = %+v", server.recorded())
	}
}

func TestProperties_GetAndDeleteEscapeID(t *testing.T) {
	type request struct{ method, escapedPath string }
	var requests []request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, request{r.Method, r.URL.EscapedPath()})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"property": classificationPropertyJSON()})
	}))
	t.Cleanup(server.Close)
	client := NewClient("test-key", WithServiceURL(server.URL))
	got, err := client.Properties.Get(context.Background(), "prop/2 x")
	if err != nil || got == nil || !reflect.DeepEqual(*got, wantClassificationProperty()) {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	deleted, err := client.Properties.Delete(context.Background(), "prop/2 x")
	if err != nil || deleted == nil || !reflect.DeepEqual(*deleted, wantClassificationProperty()) {
		t.Fatalf("Delete = %+v, %v", deleted, err)
	}
	want := []request{
		{http.MethodGet, "/api/sdk/properties/prop%2F2%20x"},
		{http.MethodDelete, "/api/sdk/properties/prop%2F2%20x"},
	}
	if !reflect.DeepEqual(requests, want) {
		t.Fatalf("requests = %+v, want %+v", requests, want)
	}
}

func TestProperties_ListEscapesTraceFunctionKey(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return propertyDefinitionsResponse() })
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Properties.List(context.Background(), "support agent&x=1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	assertDecodedDefinitions(t, result)
	request := server.recorded()[0]
	if request.method != http.MethodGet || request.path != "/api/sdk/properties" ||
		request.query != "traceFunctionKey=support+agent%26x%3D1" {
		t.Fatalf("request = %+v", request)
	}
}

func TestPropertyValues_SaveAllSendsValuesAndRemoval(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return propertyValuesResponse() })
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Traces.SavePropertyValuesAll(context.Background(), []TracePropertyValuesUpdate{
		{TraceID: "trace-1", Values: []PropertyValueInput{
			MetricPropertyValue("score", 0.82),
			ClassificationPropertyValue("intent", "refund"),
		}},
		{TraceID: "trace-2", Values: []PropertyValueInput{
			RemovePropertyValue("old"),
		}},
	})
	if err != nil {
		t.Fatalf("SavePropertyValuesAll: %v", err)
	}
	assertDecodedValues(t, result)
	requests := server.recorded()
	if len(requests) != 1 || requests[0].method != http.MethodPost || requests[0].path != "/api/sdk/traces/propertyValues" {
		t.Fatalf("requests = %+v", requests)
	}
	want := map[string]any{"updates": []any{
		map[string]any{"traceId": "trace-1", "values": []any{
			map[string]any{"name": "score", "value": 0.82},
			map[string]any{"name": "intent", "value": "refund"},
		}},
		map[string]any{"traceId": "trace-2", "values": []any{
			map[string]any{"name": "old", "value": nil},
		}},
	}}
	if !reflect.DeepEqual(requests[0].body, want) {
		t.Fatalf("body = %#v, want %#v", requests[0].body, want)
	}
}

func TestPropertyValues_SingularUsesBatchAndEmptySendsNothing(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return propertyValuesResponse() })
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Traces.SavePropertyValues(context.Background(), "trace-1", []PropertyValueInput{MetricPropertyValue("score", 0.82)})
	if err != nil {
		t.Fatal(err)
	}
	assertDecodedValues(t, result)
	want := map[string]any{"updates": []any{
		map[string]any{"traceId": "trace-1", "values": []any{
			map[string]any{"name": "score", "value": 0.82},
		}},
	}}
	request := server.recorded()[0]
	if request.path != "/api/sdk/traces/propertyValues" || !reflect.DeepEqual(request.body, want) {
		t.Fatalf("request = %+v", request)
	}
	empty, err := client.Traces.SavePropertyValuesAll(context.Background(), nil)
	if err != nil || empty == nil || len(empty) != 0 || len(server.recorded()) != 1 {
		t.Fatalf("empty batch = %+v, %v", empty, err)
	}
}

func TestPropertyValues_RefusesInvalidInputBeforeRequest(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any { return propertyValuesResponse() })
	client := NewClient("test-key", WithServiceURL(server.URL))
	number := 1.0
	option := "refund"
	cases := map[string]PropertyValueInput{
		"no value":          {Name: "score"},
		"metric and clear":  {Name: "score", MetricValue: &number, ClearValue: true},
		"option and clear":  {Name: "intent", ClassificationValue: &option, ClearValue: true},
		"metric and option": {Name: "score", MetricValue: &number, ClassificationValue: &option},
		"positive infinity": MetricPropertyValue("score", math.Inf(1)),
		"negative infinity": MetricPropertyValue("score", math.Inf(-1)),
		"not a number":      MetricPropertyValue("score", math.NaN()),
	}
	for name, input := range cases {
		_, err := client.Traces.SavePropertyValues(context.Background(), "trace-1", []PropertyValueInput{MetricPropertyValue("ok", 1), input})
		if err == nil || !strings.HasPrefix(err.Error(), "bitfab: ") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if len(server.recorded()) != 0 {
		t.Fatalf("requests = %+v", server.recorded())
	}
}

func TestPropertyValues_GetEscapesTraceID(t *testing.T) {
	var method, escapedPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, escapedPath = r.Method, r.URL.EscapedPath()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(propertyValuesResponse())
	}))
	t.Cleanup(server.Close)
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Traces.GetPropertyValues(context.Background(), "trace/1")
	if err != nil {
		t.Fatalf("GetPropertyValues: %v", err)
	}
	assertDecodedValues(t, result)
	if method != http.MethodGet || escapedPath != "/api/sdk/traces/trace%2F1/propertyValues" {
		t.Fatalf("request = %s %s", method, escapedPath)
	}
}

func TestPropertyValues_SearchDecodesPropertiesByName(t *testing.T) {
	server := newDatasetsServer(t, func(datasetRequest) any {
		return map[string]any{
			"traces": []any{map[string]any{
				"id": "trace-1", "status": "completed", "createdAt": "2026-12-08T00:00:00.000Z",
				"callerMetadata": map[string]any{},
				"properties":     map[string]any{"score": 0.82, "intent": "refund"},
			}},
			"nextCursor": nil,
			"hasMore":    false,
		}
	})
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Traces.Search(context.Background(), TraceSearchParams{TraceFunctionKey: "support-agent"})
	if err != nil || len(result.Traces) != 1 {
		t.Fatalf("Search = %+v, %v", result, err)
	}
	properties := result.Traces[0].Properties
	score, intent := properties["score"], properties["intent"]
	if len(properties) != 2 || score.MetricValue == nil || *score.MetricValue != 0.82 || score.ClassificationValue != nil ||
		intent.ClassificationValue == nil || *intent.ClassificationValue != "refund" || intent.MetricValue != nil {
		t.Fatalf("properties = %+v", properties)
	}
}

func TestProperties_SaveReturnsServerRefusal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "Property score already exists (prop-1)"})
	}))
	t.Cleanup(server.Close)
	client := NewClient("test-key", WithServiceURL(server.URL))
	result, err := client.Properties.Save(context.Background(),
		SavePropertyParams{TraceFunctionKey: "support-agent", Name: "score", Kind: PropertyKindMetric})
	if err == nil || result != nil || !strings.Contains(err.Error(), "Property score already exists (prop-1)") {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
}
