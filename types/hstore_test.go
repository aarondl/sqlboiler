package types

import (
	"database/sql/driver"
	"reflect"
	"testing"

	"github.com/aarondl/null/v8"
)

func TestHStoreValue(t *testing.T) {
	testCases := []struct {
		name string
		h    HStore
		want driver.Value
	}{
		{
			name: "nil hstore",
			h:    nil,
			want: nil,
		},
		{
			name: "empty hstore",
			h:    HStore{},
			want: "",
		},
		{
			name: "single pair",
			h:    HStore{"key": null.StringFrom("value")},
			want: `"key"=>"value"`,
		},
		{
			name: "null value",
			h:    HStore{"key": null.String{}},
			want: `"key"=>NULL`,
		},
		{
			name: "quotes and backslashes",
			h:    HStore{`k"ey\`: null.StringFrom(`v"al\ue`)},
			want: `"k\"ey\\"=>"v\"al\\ue"`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.h.Value()
			if err != nil {
				t.Fatalf("Unexpected error from Value(): %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Expected Value() to return %#v, instead found %#v", tc.want, got)
			}
		})
	}
}

func TestHStoreValueRoundTrip(t *testing.T) {
	h := HStore{
		"a": null.StringFrom("1"),
		"b": null.String{},
		"c": null.StringFrom(`quote " and backslash \`),
	}
	v, err := h.Value()
	if err != nil {
		t.Fatalf("Unexpected error from Value(): %v", err)
	}
	var scanned HStore
	if err := scanned.Scan(v); err != nil {
		t.Fatalf("Unexpected error from Scan(): %v", err)
	}
	if !reflect.DeepEqual(scanned, h) {
		t.Errorf("Expected round-trip to yield %#v, instead found %#v", h, scanned)
	}
}

func TestHStoreScan(t *testing.T) {
	testCases := []struct {
		name  string
		input any
		want  HStore
	}{
		{
			name:  "nil",
			input: nil,
			want:  nil,
		},
		{
			name:  "byte slice input",
			input: []byte(`"feature1"=>"value1", "feature2"=>"value2"`),
			want: HStore{
				"feature1": null.StringFrom("value1"),
				"feature2": null.StringFrom("value2"),
			},
		},
		{
			name:  "string input",
			input: `"feature1"=>"value1", "feature2"=>"value2"`,
			want: HStore{
				"feature1": null.StringFrom("value1"),
				"feature2": null.StringFrom("value2"),
			},
		},
		{
			name:  "null value",
			input: []byte(`"key"=>NULL`),
			want:  HStore{"key": null.String{}},
		},
		{
			name:  "quoted NULL string",
			input: []byte(`"key"=>"NULL"`),
			want:  HStore{"key": null.StringFrom("NULL")},
		},
		{
			name:  "escaped quotes and backslashes",
			input: []byte(`"k\"ey\\"=>"v\"al\\ue"`),
			want:  HStore{`k"ey\`: null.StringFrom(`v"al\ue`)},
		},
		{
			name:  "unquoted pairs",
			input: []byte(`a=>b, c=>NULL`),
			want: HStore{
				"a": null.StringFrom("b"),
				"c": null.String{},
			},
		},
		{
			name:  "empty hstore",
			input: []byte(``),
			want:  HStore{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Pre-populate h to verify that Scan replaces existing values
			h := HStore{"stale": null.StringFrom("value")}
			if err := h.Scan(tc.input); err != nil {
				t.Fatalf("Unexpected error from Scan(): %v", err)
			}
			if !reflect.DeepEqual(h, tc.want) {
				t.Errorf("Expected Scan() to yield %#v, instead found %#v", tc.want, h)
			}
		})
	}
}

func TestHStoreScanIncompatibleType(t *testing.T) {
	var h HStore
	if err := h.Scan(123); err == nil {
		t.Error("Expected Scan() to return an error for an incompatible type, but err was nil")
	}
}
