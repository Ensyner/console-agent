package enrollment

import (
	"os"
	"path/filepath"
	"testing"
)

func TestHasIdentity(t *testing.T) {
	dir := t.TempDir()
	if HasIdentity(dir) {
		t.Fatal("diretório vazio não tem identidade")
	}

	if err := os.WriteFile(filepath.Join(dir, identityFileName), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !HasIdentity(dir) {
		t.Fatal("arquivo de identidade não foi reconhecido")
	}
}
