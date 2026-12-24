package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPinnedSSHIsolation(t *testing.T) {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte(`#!/bin/sh
echo "$*"
for arg do
    case "$arg" in
        UserKnownHostsFile=*) cat "${arg#*=}" ;;
    esac
done
cat
`), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	h := oneHost.Hosts["web"]
	h.Port = 2345
	out, err := pinnedSSH(context.Background(), h, os.Environ(), "sh -s", "private stdin")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"-F /dev/null", "Port=2345", "ControlMaster=no", "ControlPath=none", "ForwardAgent=no", "StrictHostKeyChecking=yes", "VerifyHostKeyDNS=no", "GlobalKnownHostsFile=/dev/null", "-- " + h.Address + " sh -s", "yuba-host " + h.HostKey + "\nprivate stdin"} {
		if !strings.Contains(string(out), s) {
			t.Errorf("missing %s in %s", s, out)
		}
	}
	for _, s := range strings.Fields(string(out)) {
		if known, ok := strings.CutPrefix(s, "UserKnownHostsFile="); ok {
			if _, err := os.Stat(known); !os.IsNotExist(err) {
				t.Error("known hosts file left behind")
			}
		}
	}
	h.HostKey += "\n* ssh-ed25519 AAAAbad"
	if _, err := pinnedSSH(context.Background(), h, nil, "true", ""); err == nil {
		t.Error("accepted extra host key")
	}
}

func TestPinnedSSHRedactsErrors(t *testing.T) {
	bin := fakeHost(t, "", nil, "", "", nil)
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte("#!/bin/sh\necho private\necho credential >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	out, err := pinnedSSH(context.Background(), oneHost.Hosts["web"], nil, "yes", "")
	if out != nil || err == nil || strings.Contains(err.Error(), "credential") {
		t.Fatalf("%s %v", out, err)
	}
}
