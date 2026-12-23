package engine

import (
	"encoding/json"
	"reflect"
	"regexp"
	"sort"
)

// changeValues holds the values of one planned change only while the plan is parsed.
type changeValues struct {
	Before          any `json:"before"`
	After           any `json:"after"`
	AfterUnknown    any `json:"after_unknown"`
	BeforeSensitive any `json:"before_sensitive"`
	AfterSensitive  any `json:"after_sensitive"`
}

var yamlKindRe = regexp.MustCompile(`(?m)^(?:-\s+)?kind:\s*["']?([A-Za-z][A-Za-z0-9]*)`)

// kindRe keeps anything that is no kind name, and so might be a value, out of the plan.
var kindRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)

// manifestKinds names the Kubernetes objects inside a resource whose type hides
// them. A manifest without a readable kind yields "unknown".
func manifestKinds(resourceType string, c changeValues) []string {
	var attribute string
	switch resourceType {
	case "kubernetes_manifest":
		attribute = "manifest"
	case "kubectl_manifest":
		attribute = "yaml_body"
	default:
		return nil
	}
	seen := map[string]bool{}
	for _, side := range []any{c.Before, c.After} {
		values, ok := side.(map[string]any)
		if !ok {
			continue // Created or deleted: this side does not exist.
		}
		found := false
		switch manifest := values[attribute].(type) {
		case map[string]any:
			if kind, ok := manifest["kind"].(string); ok && kindRe.MatchString(kind) {
				seen[kind], found = true, true
			}
		case string:
			for _, m := range yamlKindRe.FindAllStringSubmatch(manifest, -1) {
				seen[m[1]], found = true, true
			}
			var object struct {
				Kind string `json:"kind"`
			}
			if json.Unmarshal([]byte(manifest), &object) == nil && kindRe.MatchString(object.Kind) {
				seen[object.Kind], found = true, true
			}
		}
		if !found {
			seen["unknown"] = true
		}
	}
	return sortedKeys(seen)
}

// changedAttributes names the attributes that differ. It does not look inside a
// value marked sensitive.
func changedAttributes(c changeValues) []string {
	seen := map[string]bool{}
	var walk func(path string, before, after, unknown, sensitiveB, sensitiveA any)
	walk = func(path string, before, after, unknown, sensitiveB, sensitiveA any) {
		if sensitiveB == true || sensitiveA == true || unknown == true {
			if unknown == true || !reflect.DeepEqual(before, after) {
				seen[path] = true
			}
			return
		}
		b, bMap := before.(map[string]any)
		a, aMap := after.(map[string]any)
		u, _ := unknown.(map[string]any)
		if (bMap || before == nil) && (aMap || after == nil) && (bMap || aMap || len(u) > 0) {
			keys := map[string]bool{}
			for _, m := range []map[string]any{b, a, u} {
				for k := range m {
					keys[k] = true
				}
			}
			for k := range keys {
				name := k
				if path != "" {
					name = path + "." + k
				}
				walk(name, b[k], a[k], u[k], child(sensitiveB, k), child(sensitiveA, k))
			}
			return
		}
		bl, bList := before.([]any)
		al, aList := after.([]any)
		if bList && aList && len(bl) == len(al) {
			for i := range bl {
				walk(path, bl[i], al[i], item(unknown, i), item(sensitiveB, i), item(sensitiveA, i))
			}
			return
		}
		if !reflect.DeepEqual(before, after) {
			seen[path] = true
		}
	}
	walk("", c.Before, c.After, c.AfterUnknown, c.BeforeSensitive, c.AfterSensitive)
	delete(seen, "")
	return sortedKeys(seen)
}

func child(v any, key string) any {
	m, _ := v.(map[string]any)
	return m[key]
}

func item(v any, i int) any {
	l, _ := v.([]any)
	if i < len(l) {
		return l[i]
	}
	return nil
}

func sortedKeys(set map[string]bool) []string {
	if len(set) == 0 {
		return nil
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
