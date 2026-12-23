package engine

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestPlanNamesWhatChangesWithoutItsValues(t *testing.T) {
	sum, err := ParseTofuPlanJSON([]byte(`{"resource_changes":[
	  {"address":"kubernetes_deployment_v1.api","type":"kubernetes_deployment_v1","change":{"actions":["update"],
	    "before":{"id":"x","spec":[{"replicas":"1","image":"old-hunter2"}]},
	    "after":{"id":"x","spec":[{"replicas":"1","image":"new-hunter2"}]}}},
	  {"address":"kubernetes_secret_v1.db","type":"kubernetes_secret_v1","change":{"actions":["update"],
	    "before":{"data":{"inner-hunter2":"a"}},"after":{"data":{"inner-hunter2":"b"}},
	    "before_sensitive":{"data":true},"after_sensitive":{"data":true}}},
	  {"address":"kubectl_manifest.pg","type":"kubectl_manifest","change":{"actions":["create"],
	    "before":null,"after":{"yaml_body":"apiVersion: v1\nkind: Cluster\n---\nkind: \"Secret\"\ndata: hunter2\n"}}},
	  {"address":"kubernetes_manifest.opaque","type":"kubernetes_manifest","change":{"actions":["create"],
	    "before":null,"after":{},"after_unknown":{"manifest":true}}},
	  {"address":"kubectl_manifest.odd","type":"kubectl_manifest","change":{"actions":["create"],
	    "before":null,"after":{"yaml_body":"{\"kind\":\"my hunter2\"}"}}},
	  {"address":"test_number.n","type":"test_number","change":{"actions":["update"],
	    "before":{"id":9007199254740992,"max":1e999},"after":{"id":9007199254740993,"max":1e999}}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ kinds, attributes []string }{
		{nil, []string{"spec.image"}},
		{nil, []string{"data"}},
		{[]string{"Cluster", "Secret"}, []string{"yaml_body"}},
		{[]string{"unknown"}, []string{"manifest"}},
		{[]string{"unknown"}, []string{"yaml_body"}},
		{nil, []string{"id"}},
	}
	for i, w := range want {
		got := sum.Changes[i]
		if !reflect.DeepEqual(got.Kinds, w.kinds) || !reflect.DeepEqual(got.Attributes, w.attributes) {
			t.Errorf("%s: kinds %v attributes %v, want %v", got.Address, got.Kinds, got.Attributes, w)
		}
	}
	raw, _ := json.Marshal(sum)
	if strings.Contains(string(raw), "hunter2") {
		t.Fatalf("a value left the plan: %s", raw)
	}
}
