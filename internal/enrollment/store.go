package enrollment

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type Identity struct {
	AgentID    string `json:"agentId"`
	Credential string `json:"credential"`
}

func Load(dataDir string) (Identity, error) {
	raw, err := os.ReadFile(IdentityPath(dataDir))
	if err != nil {
		return Identity{}, err
	}
	var identity Identity
	if err := json.Unmarshal(raw, &identity); err != nil {
		return Identity{}, fmt.Errorf("identity.json inválido")
	}
	if identity.AgentID == "" || identity.Credential == "" {
		return Identity{}, fmt.Errorf("identity.json incompleto")
	}
	return identity, nil
}

func Save(dataDir string, identity Identity) error {
	if identity.AgentID == "" || identity.Credential == "" {
		return fmt.Errorf("identidade incompleta")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		return err
	}
	path := IdentityPath(dataDir)
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return os.Chmod(filepath.Clean(path), 0o600)
}
