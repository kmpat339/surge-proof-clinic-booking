package main

import (
	"reflect"
	"testing"
)

// parseTypes trims spaces, allows a trailing comma, and rejects empty lists
// and repeated types.
func TestParseTypes(t *testing.T) {
	got, err := parseTypes(" covid-vaccine, flu-shot ,checkup,")
	if err != nil || !reflect.DeepEqual(got, []string{"covid-vaccine", "flu-shot", "checkup"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range []string{"", " , ", "flu-shot,flu-shot"} {
		if _, err := parseTypes(bad); err == nil {
			t.Errorf("parseTypes(%q): expected an error", bad)
		}
	}
}
