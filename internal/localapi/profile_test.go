package localapi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestProfileRequiresExplicitPortsAndKey(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "service")
	if err := Create(dir, "plant", "temp", "float", 18443, 18444); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "client.json")
	p, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, p.KeyName())); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"Port", "AdminPort", "KeyID", "Token", "trailing"} {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(b, &fields); err != nil {
			t.Fatal(err)
		}
		if field == "Token" {
			fields[field] = json.RawMessage(`"secret"`)
		} else {
			delete(fields, field)
		}
		b, err = json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		if field == "trailing" {
			b = append(b, []byte("{}")...)
		}
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = Load(path); err == nil {
			t.Fatalf("accepted invalid profile case %s", field)
		}
	}
}
