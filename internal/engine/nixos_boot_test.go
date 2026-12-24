package engine

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestNixOSBootSelection(t *testing.T) {
	path := sp('a', "nixos-system-web")
	grub := "set default=0\nmenuentry 'NixOS' {\n linux /vmlinuz init=" + path + "/init root=fstab\n}\n"
	for _, tc := range []struct {
		name  string
		files map[string]string
		ok    bool
	}{
		{"systemd-boot", map[string]string{"boot/loader/loader.conf": "default nixos-1.conf\n", "boot/loader/entries/nixos-1.conf": "options ro init=" + path + "/init\n"}, true},
		{"one shot", map[string]string{"boot/loader/loader.conf": "default nixos-1.conf\n", "boot/loader/entries/nixos-1.conf": "options init=" + path + "/init\n", "sys/firmware/efi/efivars/LoaderEntryOneShot-x": "override"}, false},
		{"persistent override", map[string]string{"boot/loader/loader.conf": "default nixos-1.conf\n", "boot/loader/entries/nixos-1.conf": "options init=" + path + "/init\n", "sys/firmware/efi/efivars/LoaderEntryDefault-x": "override"}, false},
		{"GRUB", map[string]string{"boot/grub/grub.cfg": grub}, true},
		{"GRUB saved", map[string]string{"boot/grub/grub.cfg": strings.Replace(grub, "default=0", "default=saved", 1)}, false},
		{"GRUB next", map[string]string{"boot/grub/grub.cfg": grub, "boot/grub/grubenv": "next_entry=1\n"}, false},
		{"LXC", map[string]string{"sbin/init": "#!/bin/sh\nexec " + path + "/init\n"}, true},
		{"LXC unknown", map[string]string{"sbin/init": "#!/bin/sh\nexec /unverified\n"}, false},
		{"unknown", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			write := func(name, body string) {
				file := filepath.Join(root, name)
				if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, []byte(body), 0700); err != nil {
					t.Fatal(err)
				}
			}
			write(path+"/init", "system init")
			for name, body := range tc.files {
				write(name, body)
			}
			cmd := exec.Command("bash", "-c", nixosBoot+"\nboot_target \"$1\"", "bash", root)
			out, err := cmd.CombinedOutput()
			if tc.ok != (err == nil) || tc.ok && strings.TrimSpace(string(out)) != path {
				t.Fatalf("boot target %q %v", out, err)
			}
		})
	}
}
