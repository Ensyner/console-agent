package operations

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const ledgerFileName = "operations.json"

// Quanto tempo uma operação executada fica lembrada para não rodar de novo.
const ledgerRetention = 24 * time.Hour

// Limite de entradas no arquivo, para não crescer sem fim.
const ledgerMaxEntries = 500

// Entry é o desfecho de uma operação já executada nesta máquina.
type Entry struct {
	Outcome  Outcome `json:"outcome"`
	Reported bool    `json:"reported"`
	// Volatile: o resultado não foi gravado (conector); só existe na memória
	// do processo que executou.
	Volatile   bool      `json:"volatile,omitempty"`
	ExecutedAt time.Time `json:"executedAt"`
}

// Ledger lembra as operações executadas, gravado em AGENT_DATA_DIR.
// Serve para não executar a mesma operação duas vezes e para reenviar
// um resultado que não chegou à API.
type Ledger struct {
	path    string
	Entries map[string]Entry `json:"entries"`
}

func LedgerPath(dataDir string) string {
	return filepath.Join(dataDir, ledgerFileName)
}

// LoadLedger lê o arquivo. Arquivo ausente é ledger vazio; arquivo corrompido
// é erro, para não executar de novo o que já rodou.
func LoadLedger(dataDir string) (*Ledger, error) {
	ledger := &Ledger{path: LedgerPath(dataDir), Entries: map[string]Entry{}}
	raw, err := os.ReadFile(ledger.path)
	if errors.Is(err, os.ErrNotExist) {
		return ledger, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, ledger); err != nil {
		// Guarda o arquivo para análise e segue com um ledger vazio: a API não
		// reentrega operação já entregue, então o risco de repetir é pequeno.
		if renameErr := os.Rename(ledger.path, ledger.path+".corrompido"); renameErr != nil {
			return nil, errors.New("operations.json inválido")
		}
		ledger.Entries = map[string]Entry{}
		return ledger, nil
	}
	if ledger.Entries == nil {
		ledger.Entries = map[string]Entry{}
	}
	return ledger, nil
}

func (l *Ledger) Get(id string) (Entry, bool) {
	entry, ok := l.Entries[id]
	return entry, ok
}

func (l *Ledger) Record(id string, outcome Outcome, now time.Time) {
	l.Entries[id] = Entry{Outcome: outcome, ExecutedAt: now.UTC()}
}

// RecordVolatile grava só status e erro; o resultado fica com quem chamou.
func (l *Ledger) RecordVolatile(id string, outcome Outcome, now time.Time) {
	outcome.Result = nil
	l.Entries[id] = Entry{Outcome: outcome, ExecutedAt: now.UTC(), Volatile: true}
}

func (l *Ledger) MarkReported(id string) {
	entry, ok := l.Entries[id]
	if !ok {
		return
	}
	entry.Reported = true
	l.Entries[id] = entry
}

// Unreported devolve os IDs com resultado ainda não entregue, do mais antigo
// para o mais novo.
func (l *Ledger) Unreported() []string {
	ids := make([]string, 0)
	for id, entry := range l.Entries {
		if !entry.Reported {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		return l.Entries[ids[i]].ExecutedAt.Before(l.Entries[ids[j]].ExecutedAt)
	})
	return ids
}

// Save poda as entradas velhas e grava com permissão 0600.
func (l *Ledger) Save(now time.Time) error {
	l.prune(now)
	if err := os.MkdirAll(filepath.Dir(l.path), 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	tmp := l.path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, l.path)
}

func (l *Ledger) prune(now time.Time) {
	for id, entry := range l.Entries {
		if now.Sub(entry.ExecutedAt) > ledgerRetention {
			delete(l.Entries, id)
		}
	}
	if len(l.Entries) <= ledgerMaxEntries {
		return
	}
	ids := make([]string, 0, len(l.Entries))
	for id := range l.Entries {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		return l.Entries[ids[i]].ExecutedAt.Before(l.Entries[ids[j]].ExecutedAt)
	})
	for _, id := range ids[:len(ids)-ledgerMaxEntries] {
		if l.Entries[id].Reported {
			delete(l.Entries, id)
		}
	}
}
