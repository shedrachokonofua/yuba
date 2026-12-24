package config

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// The schema rejects unknown keys, so each setting the loader reads needs one.
func TestSchemaKnowsEveryStackSetting(t *testing.T) {
	raw, err := os.ReadFile("../../schemas/yuba.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	type node struct {
		Properties           map[string]json.RawMessage
		AdditionalProperties json.RawMessage
	}
	parse := func(raw json.RawMessage) (n node) {
		t.Helper()
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	var schema struct {
		Defs map[string]json.RawMessage `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	stack := parse(schema.Defs["stack"])
	for _, tc := range []struct {
		settings any
		schema   node
	}{
		{StackConfig{}, stack},
		{Host{}, parse(parse(stack.Properties["hosts"]).AdditionalProperties)},
		{GooseConfig{}, parse(stack.Properties["goose"])},
		{VyOS{}, parse(stack.Properties["vyos"])},
	} {
		typ := reflect.TypeOf(tc.settings)
		for i := range typ.NumField() {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("yaml"), ",")
			if _, ok := tc.schema.Properties[name]; !ok && name != "-" {
				t.Errorf("%s.%s is missing from the schema", typ.Name(), name)
			}
		}
	}
}

func TestExampleLoads(t *testing.T) {
	for _, name := range []string{"YUBA_LEDGER_BUCKET", "YUBA_LEDGER_KMS_KEY", "CI_AWS_PLAN_ROLE", "CI_AWS_APPLY_ROLE"} {
		t.Setenv(name, "example")
	}
	c, err := Load("../../examples/acme/yuba.yml", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Stacks) != 3 {
		t.Fatalf("stacks %v", c.StackNames())
	}
}
