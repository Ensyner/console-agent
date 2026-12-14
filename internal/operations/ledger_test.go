package operations

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestLedgerRoundTripAndPermissions(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	ledger, err := LoadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	ledger.Record("op-2", Outcome{Status: "completed"}, now.Add(time.Second))
	ledger.Record("op-1", Outcome{Status: "failed", Error: "x"}, now)
	ledger.MarkReported("op-2")
	if err := ledger.Save(now); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(LedgerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("permissão: %v", info.Mode().Perm())
	}

	loaded, err := LoadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	if entry, ok := loaded.Get("op-1"); !ok || entry.Outcome.Error != "x" || entry.Reported {
		t.Fatalf("op-1: %+v", entry)
	}
	if got := loaded.Unreported(); len(got) != 1 || got[0] != "op-1" {
		t.Fatalf("pendentes de envio: %v", got)
	}
}

func TestLedgerForgetsOldEntries(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	ledger, _ := LoadLedger(dir)
	ledger.Record("velha", Outcome{Status: "completed"}, now.Add(-25*time.Hour))
	ledger.Record("nova", Outcome{Status: "completed"}, now)
	if err := ledger.Save(now); err != nil {
		t.Fatal(err)
	}
	if _, ok := ledger.Get("velha"); ok {
		t.Fatal("entrada com mais de 24 h deveria sair")
	}
	if _, ok := ledger.Get("nova"); !ok {
		t.Fatal("entrada recente sumiu")
	}
}

func TestLedgerSetsAsideCorruptedFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(LedgerPath(dir), []byte("{quebrado"), 0o600); err != nil {
		t.Fatal(err)
	}
	ledger, err := LoadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger.Entries) != 0 {
		t.Fatal("ledger corrompido deveria começar vazio")
	}
	if _, err := os.Stat(LedgerPath(dir) + ".corrompido"); err != nil {
		t.Fatal("arquivo corrompido deveria ser guardado")
	}
}

func TestOverdue(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	if Overdue(time.Time{}, now) {
		t.Fatal("prazo zero não vence")
	}
	if !Overdue(now, now) || !Overdue(now.Add(-time.Second), now) {
		t.Fatal("prazo passado deveria vencer")
	}
	if Overdue(now.Add(time.Second), now) {
		t.Fatal("prazo futuro não vence")
	}
	if outcome := Expired(); outcome.Status != "failed" || outcome.Error != ExpiredMessage {
		t.Fatalf("desfecho: %+v", outcome)
	}
}

func TestVolatileEntryKeepsResultOffDisk(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	ledger, err := LoadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	ledger.RecordVolatile("op-1", Outcome{Status: "completed", Result: map[string]any{"linha": "dado-do-cliente"}}, now)
	if err := ledger.Save(now); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(LedgerPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "dado-do-cliente") {
		t.Fatal("resultado de conector não pode ir para o disco")
	}
	reloaded, _ := LoadLedger(dir)
	entry, ok := reloaded.Get("op-1")
	if !ok || !entry.Volatile || entry.Outcome.Status != "completed" {
		t.Fatalf("entrada: %+v", entry)
	}
}
