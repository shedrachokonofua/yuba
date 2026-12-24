package orchestrator

import (
	"bytes"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestSummaryShowsBootTargetAndRouterPaths(t *testing.T) {
	var out bytes.Buffer
	printSummary(&out, &engine.PlanSummary{
		Changes: []ledger.RedactedChange{{Address: "vyos.config", Type: "vyos_config", Actions: []string{"update"},
			Attributes: []string{"delete service ssh port", "set system login user a authentication encrypted-password"}}},
		Hosts: []engine.HostPlan{{Name: "db", Status: engine.HostChanged, Running: "/run", Profile: "/profile", Boot: "/boot"}},
	}, nil)
	for _, want := range []string{
		"    delete service ssh port\n", "    set system login user a authentication encrypted-password\n",
		"profile:      /profile\n", "boot default: /boot\n", "does not select the system profile", "a reboot would change it",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in:\n%s", want, out.String())
		}
	}
}

func TestEveryConfiguredEngineIsRegistered(t *testing.T) {
	for _, name := range []string{"tofu", "nixos", "goose", "vyos"} {
		if a, err := engine.New(name); err != nil || a.Name() != name {
			t.Errorf("%s: %v", name, err)
		}
	}
}
