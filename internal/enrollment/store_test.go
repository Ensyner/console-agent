package enrollment

import (
	"os"
	"testing"
)

func TestSaveRestrictsPermissions(t *testing.T) {
	dir := t.TempDir()
	identity := Identity{AgentID: "agent-1", Credential: "segredo"}
	if err := Save(dir, identity); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(IdentityPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("identidade legível por outros: %o", info.Mode().Perm())
	}
	loaded, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if loaded != identity {
		t.Fatalf("lida: %+v", loaded)
	}
}

func TestSaveRejectsEmptyCredential(t *testing.T) {
	if err := Save(t.TempDir(), Identity{AgentID: "agent-1"}); err == nil {
		t.Fatal("esperava recusa")
	}
}
