package enrollment

import (
	"os"
	"path/filepath"
)

const identityFileName = "identity.json"

func IdentityPath(dataDir string) string {
	return filepath.Join(dataDir, identityFileName)
}

func HasIdentity(dataDir string) bool {
	info, err := os.Stat(IdentityPath(dataDir))
	return err == nil && !info.IsDir()
}
