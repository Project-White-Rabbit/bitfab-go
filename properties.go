package bitfab

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
)

const (
	propertiesPath         = "/api/sdk/properties"
	savePropertyValuesPath = "/api/sdk/traces/propertyValues"
)

// PropertyKind is what a property holds. It is set when the property is
// created and never changes.
type PropertyKind string

const (
	// PropertyKindMetric holds a finite number, such as a score or a cost.
	PropertyKindMetric PropertyKind = "metric"
	// PropertyKindClassification holds one of a fixed list of options, such
	// as an intent or a category.
	PropertyKindClassification PropertyKind = "classification"
)

// PropertySource says where a property comes from.
type PropertySource string

// PropertySourceExternal is a property sent in from outside Bitfab.
const PropertySourceExternal PropertySource = "external"

// SavePropertyParams creates a property on a trace function, or edits the
// property ID. Fields left empty are not sent, so an edit changes only what
// is set.
type SavePropertyParams struct {
	// ID edits that property. Leave it empty to create one.
	ID string
	// TraceFunctionKey is the trace function a new property belongs to. It
	// is required to create and refused with ID: a property never moves.
	TraceFunctionKey string
	// Name is the property's name, 1 to 100 characters, required to create.
	// A name the trace function already has is refused on create; with ID it
	// renames the property and its values keep pointing at it.
	Name string
	// Kind is required to create and cannot change on an edit.
	Kind PropertyKind
	// Options are the values a classification may take, each 1 to 200
	// characters. A new classification must list at least one, and a metric
	// takes none. With ID they replace the classification's whole list, and
	// dropping an option a trace still holds is refused. Nil sends nothing.
	Options []string
}

func (params SavePropertyParams) payload() (map[string]any, error) {
	label := params.Name
	if label == "" {
		label = params.ID
	}
	switch params.Kind {
	case "", PropertyKindMetric, PropertyKindClassification:
	default:
		return nil, fmt.Errorf("bitfab: property %q has kind %q, want %q or %q",
			label, params.Kind, PropertyKindMetric, PropertyKindClassification)
	}
	if params.ID == "" {
		if params.TraceFunctionKey == "" || params.Name == "" || params.Kind == "" {
			return nil, fmt.Errorf("bitfab: creating a property needs TraceFunctionKey, Name, and Kind")
		}
	} else if params.TraceFunctionKey != "" {
		return nil, fmt.Errorf("bitfab: property %q cannot move to another trace function, leave TraceFunctionKey empty with ID", params.ID)
	}
	if params.Kind == PropertyKindMetric && params.Options != nil {
		return nil, fmt.Errorf("bitfab: property %q is a metric and cannot take options", label)
	}
	payload := map[string]any{}
	for key, value := range map[string]string{
		"id": params.ID, "traceFunctionKey": params.TraceFunctionKey, "name": params.Name, "kind": string(params.Kind),
	} {
		if value != "" {
			payload[key] = value
		}
	}
	if params.Options != nil {
		payload["options"] = params.Options
	}
	return payload, nil
}

// TraceProperty is a property defined on a trace function.
type TraceProperty struct {
	ID               string       `json:"id"`
	TraceFunctionKey string       `json:"traceFunctionKey"`
	Name             string       `json:"name"`
	Kind             PropertyKind `json:"kind"`
	// Options are every option a classification allows, empty for a metric.
	Options   []string       `json:"options"`
	Source    PropertySource `json:"source"`
	CreatedAt string         `json:"createdAt"`
	UpdatedAt string         `json:"updatedAt"`
}

// PropertiesClient defines the properties a trace function's traces can hold.
type PropertiesClient struct {
	httpClient *httpClient
}

func propertyPath(id string) string {
	return propertiesPath + "/" + url.PathEscape(id)
}

// Save creates a property or edits one, and returns it as stored.
//
// Without ID it creates: TraceFunctionKey, Name, and Kind are required, a new
// classification must list Options, a metric takes none, and a name the
// trace function already has is refused (the error names that property's
// id). The same name on another trace function is a separate property.
//
// With ID it edits: Name renames the property and its values keep pointing at
// it, Options replace a classification's whole list (dropping an option a
// trace still holds is refused), and Kind cannot change.
//
// An unknown Kind, a create missing TraceFunctionKey, Name, or Kind, ID
// together with TraceFunctionKey, or a metric with Options is refused before
// any request is sent.
func (p *PropertiesClient) Save(ctx context.Context, params SavePropertyParams) (*TraceProperty, error) {
	body, err := params.payload()
	if err != nil {
		return nil, err
	}
	var response struct {
		Property TraceProperty `json:"property"`
	}
	if err := p.httpClient.requestInto(ctx, propertiesPath, body, &response); err != nil {
		return nil, err
	}
	return &response.Property, nil
}

// Get reads one property by its id. An unknown id is refused.
func (p *PropertiesClient) Get(ctx context.Context, id string) (*TraceProperty, error) {
	var response struct {
		Property TraceProperty `json:"property"`
	}
	if err := p.httpClient.get(ctx, propertyPath(id), &response); err != nil {
		return nil, err
	}
	return &response.Property, nil
}

// Delete removes one property and every trace's value of it, and returns the
// deleted property. An unknown id is refused.
func (p *PropertiesClient) Delete(ctx context.Context, id string) (*TraceProperty, error) {
	var response struct {
		Property TraceProperty `json:"property"`
	}
	if err := p.httpClient.requestMethodInto(ctx, http.MethodDelete, propertyPath(id), map[string]any{}, &response); err != nil {
		return nil, err
	}
	return &response.Property, nil
}

// List returns every property defined on the trace function traceFunctionKey.
func (p *PropertiesClient) List(ctx context.Context, traceFunctionKey string) ([]TraceProperty, error) {
	query := url.Values{"traceFunctionKey": {traceFunctionKey}}
	var response struct {
		Properties []TraceProperty `json:"properties"`
	}
	if err := p.httpClient.get(ctx, propertiesPath+"?"+query.Encode(), &response); err != nil {
		return nil, err
	}
	return response.Properties, nil
}

// PropertyValueInput is one property value to save on a trace. Name must be a
// property the trace's trace function already has. Set exactly one of
// MetricValue for a metric, ClassificationValue for a classification (one of
// its options), or ClearValue to remove the trace's value.
// MetricPropertyValue, ClassificationPropertyValue, and RemovePropertyValue
// build one.
type PropertyValueInput struct {
	Name string
	// MetricValue is a metric's value, a finite number.
	MetricValue *float64
	// ClassificationValue is a classification's value, one of its options.
	ClassificationValue *string
	// ClearValue removes the trace's value of this property.
	ClearValue bool
}

// MetricPropertyValue saves value as the trace's value of the metric name.
func MetricPropertyValue(name string, value float64) PropertyValueInput {
	return PropertyValueInput{Name: name, MetricValue: &value}
}

// ClassificationPropertyValue saves value, one of the classification's
// options, as the trace's value of the classification name.
func ClassificationPropertyValue(name, value string) PropertyValueInput {
	return PropertyValueInput{Name: name, ClassificationValue: &value}
}

// RemovePropertyValue removes the trace's value of the property name and
// keeps the property itself.
func RemovePropertyValue(name string) PropertyValueInput {
	return PropertyValueInput{Name: name, ClearValue: true}
}

func (input PropertyValueInput) payload() (map[string]any, error) {
	set := 0
	for _, isSet := range []bool{input.MetricValue != nil, input.ClassificationValue != nil, input.ClearValue} {
		if isSet {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("bitfab: property value %q needs exactly one of MetricValue, ClassificationValue, or ClearValue", input.Name)
	}
	payload := map[string]any{"name": input.Name}
	switch {
	case input.MetricValue != nil:
		if math.IsNaN(*input.MetricValue) || math.IsInf(*input.MetricValue, 0) {
			return nil, fmt.Errorf("bitfab: metric property value %q must be a finite number", input.Name)
		}
		payload["value"] = *input.MetricValue
	case input.ClassificationValue != nil:
		payload["value"] = *input.ClassificationValue
	default:
		payload["value"] = nil
	}
	return payload, nil
}

// TracePropertyValuesUpdate is one trace's property values in a batch save:
// at most 50, each name at most once.
type TracePropertyValuesUpdate struct {
	TraceID string
	Values  []PropertyValueInput
}

// TracePropertyValue is a property's value on one trace. It belongs to that
// trace only: a scenario run of the trace does not carry it. MetricValue is set for
// a metric and ClassificationValue for a classification.
type TracePropertyValue struct {
	TraceID    string
	PropertyID string
	// TraceFunctionKey is the trace function that defines the property.
	TraceFunctionKey    string
	Name                string
	Kind                PropertyKind
	MetricValue         *float64
	ClassificationValue *string
	// Options are every option a classification allows, empty for a metric.
	Options   []string
	Source    PropertySource
	UpdatedAt string
}

// PropertyValueByName is one entry of a trace's Properties: MetricValue is
// set for a metric and ClassificationValue, the chosen option, for a
// classification.
type PropertyValueByName struct {
	MetricValue         *float64
	ClassificationValue *string
}

// UnmarshalJSON reads a number into MetricValue and a string into
// ClassificationValue.
func (value *PropertyValueByName) UnmarshalJSON(data []byte) error {
	*value = PropertyValueByName{}
	if string(data) == "null" {
		return nil
	}
	var option string
	if err := json.Unmarshal(data, &option); err == nil {
		value.ClassificationValue = &option
		return nil
	}
	var number float64
	if err := json.Unmarshal(data, &number); err != nil {
		return fmt.Errorf("bitfab: decode property value: want a number or a string, got %s", data)
	}
	value.MetricValue = &number
	return nil
}

// UnmarshalJSON reads the wire value by kind, a number for a metric and a
// string for a classification, into MetricValue or ClassificationValue.
func (value *TracePropertyValue) UnmarshalJSON(data []byte) error {
	var wire struct {
		TraceID          string          `json:"traceId"`
		PropertyID       string          `json:"propertyId"`
		TraceFunctionKey string          `json:"traceFunctionKey"`
		Name             string          `json:"name"`
		Kind             PropertyKind    `json:"kind"`
		Value            json.RawMessage `json:"value"`
		Options          []string        `json:"options"`
		Source           PropertySource  `json:"source"`
		UpdatedAt        string          `json:"updatedAt"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*value = TracePropertyValue{
		TraceID: wire.TraceID, PropertyID: wire.PropertyID, TraceFunctionKey: wire.TraceFunctionKey,
		Name: wire.Name, Kind: wire.Kind, Options: wire.Options, Source: wire.Source, UpdatedAt: wire.UpdatedAt,
	}
	if value.Options == nil {
		value.Options = []string{}
	}
	if len(wire.Value) == 0 || string(wire.Value) == "null" {
		return nil
	}
	switch wire.Kind {
	case PropertyKindMetric:
		var number float64
		if err := json.Unmarshal(wire.Value, &number); err != nil {
			return fmt.Errorf("bitfab: decode metric property value %q: %w", wire.Name, err)
		}
		value.MetricValue = &number
	case PropertyKindClassification:
		var option string
		if err := json.Unmarshal(wire.Value, &option); err != nil {
			return fmt.Errorf("bitfab: decode classification property value %q: %w", wire.Name, err)
		}
		value.ClassificationValue = &option
	}
	return nil
}

func tracePropertyValuesPath(traceID string) string {
	return "/api/sdk/traces/" + url.PathEscape(traceID) + "/propertyValues"
}

// GetPropertyValues reads every property value saved on one trace.
func (t *TracesClient) GetPropertyValues(ctx context.Context, traceID string) ([]TracePropertyValue, error) {
	var response struct {
		Values []TracePropertyValue `json:"values"`
	}
	if err := t.httpClient.get(ctx, tracePropertyValuesPath(traceID), &response); err != nil {
		return nil, err
	}
	return response.Values, nil
}

// SavePropertyValues saves property values on one trace, as
// SavePropertyValuesAll describes, and returns every value now on the trace.
func (t *TracesClient) SavePropertyValues(ctx context.Context, traceID string, values []PropertyValueInput) ([]TracePropertyValue, error) {
	return t.SavePropertyValuesAll(ctx, []TracePropertyValuesUpdate{{TraceID: traceID, Values: values}})
}

// SavePropertyValuesAll saves property values on at most 500 traces, 50 per
// trace and 1000 in total, and nothing is saved when any entry is refused.
// Each name must be a property the trace's trace function already has (create
// it with client.Properties.Save), and a classification's value must be one of
// its options. ClearValue removes that trace's value. An input with no value,
// more than one, or a metric that is not finite is refused before any request
// is sent. It returns every value now on the traces in the request. An empty
// update list returns an empty slice without a request.
func (t *TracesClient) SavePropertyValuesAll(ctx context.Context, updates []TracePropertyValuesUpdate) ([]TracePropertyValue, error) {
	if len(updates) == 0 {
		return []TracePropertyValue{}, nil
	}
	body := make([]map[string]any, 0, len(updates))
	for _, update := range updates {
		values := make([]map[string]any, 0, len(update.Values))
		for _, input := range update.Values {
			payload, err := input.payload()
			if err != nil {
				return nil, err
			}
			values = append(values, payload)
		}
		body = append(body, map[string]any{"traceId": update.TraceID, "values": values})
	}
	var response struct {
		Values []TracePropertyValue `json:"values"`
	}
	if err := t.httpClient.requestInto(ctx, savePropertyValuesPath, map[string]any{"updates": body}, &response); err != nil {
		return nil, err
	}
	return response.Values, nil
}
