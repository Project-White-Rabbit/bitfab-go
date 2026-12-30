package bitfab

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
)

type recordedPlaceholderError struct {
	message string
}

func (e *recordedPlaceholderError) Error() string {
	return e.message
}

func isRecordedPlaceholder(value any) (string, bool) {
	text, ok := value.(string)
	if !ok || !strings.HasPrefix(text, "<unserializable:") || !strings.HasSuffix(text, ">") {
		return "", false
	}
	return text, true
}

func findRecordedPlaceholder(recorded any) (key string, text string, found bool) {
	if text, ok := isRecordedPlaceholder(recorded); ok {
		return "", text, true
	}
	fields, ok := recorded.(map[string]any)
	if !ok {
		return "", "", false
	}
	keys := make([]string, 0, len(fields))
	for name := range fields {
		keys = append(keys, name)
	}
	sort.Strings(keys)
	for _, name := range keys {
		if text, ok := isRecordedPlaceholder(fields[name]); ok {
			return name, text, true
		}
	}
	return "", "", false
}

func recordedPlaceholderMessage(index int, target reflect.Type, recorded any) (string, bool) {
	key, text, found := findRecordedPlaceholder(recorded)
	if !found {
		return "", false
	}
	location := fmt.Sprintf("argument %d (%s)", index+1, target)
	if key != "" {
		location += " " + placeholderKeyLabel(target, key)
	}
	return fmt.Sprintf(
		"Bitfab: %s was recorded as %q, the text the SDK stores for a value it cannot record, such as a func. A scenario run cannot pass that back in. Set it in this registry entry's input adapter (ReplayOptions.AdaptInputs).",
		location,
		text,
	), true
}

func placeholderKeyLabel(target reflect.Type, key string) string {
	structType := target
	for structType.Kind() == reflect.Pointer {
		structType = structType.Elem()
	}
	if structType.Kind() != reflect.Struct {
		return fmt.Sprintf("key %q", key)
	}
	for i := 0; i < structType.NumField(); i++ {
		field := structType.Field(i)
		if field.PkgPath != "" {
			continue
		}
		if name, skip := jsonFieldName(field); !skip && name == key {
			return "field " + field.Name
		}
	}
	return "field " + key
}

func (callable *replayCallable) inputType(index int) reflect.Type {
	fixed := len(callable.params)
	if callable.variadic {
		fixed--
		if index >= fixed {
			return callable.params[len(callable.params)-1].Elem()
		}
	}
	return callable.params[index]
}

func (callable *replayCallable) recordedPlaceholderNotes(inputs []any) string {
	var notes []string
	for index, input := range inputs {
		if index >= len(callable.params) && !callable.variadic {
			break
		}
		if message, found := recordedPlaceholderMessage(index, callable.inputType(index), input); found {
			notes = append(notes, message)
		}
	}
	return strings.Join(notes, " ")
}

func replayDecodeError(index int, target reflect.Type, recorded any, decodeErr error) error {
	if placeholderCausesDecodeFailure(target, recorded) {
		if message, found := recordedPlaceholderMessage(index, target, recorded); found {
			return &recordedPlaceholderError{message: message}
		}
	}
	return fmt.Errorf("input %d: %w", index, decodeErr)
}

func placeholderCausesDecodeFailure(target reflect.Type, recorded any) bool {
	key, _, found := findRecordedPlaceholder(recorded)
	if !found {
		return false
	}
	if key == "" {
		return true
	}
	fields := recorded.(map[string]any)
	withoutPlaceholders := make(map[string]any, len(fields))
	for name, value := range fields {
		if _, isPlaceholder := isRecordedPlaceholder(value); !isPlaceholder {
			withoutPlaceholders[name] = value
		}
	}
	_, err := decodeReplayValue(withoutPlaceholders, target)
	return err == nil
}
