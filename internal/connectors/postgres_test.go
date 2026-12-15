package connectors

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestParseQuery(t *testing.T) {
	request, err := ParseQuery(map[string]any{"sql": "  SELECT 1 ;; ", "limit": float64(9999), "explain": true})
	if err != nil {
		t.Fatal(err)
	}
	if request.SQL != "SELECT 1" || request.Limit != MaxQueryRows || !request.Explain {
		t.Fatalf("pedido errado: %+v", request)
	}
	if request, _ := ParseQuery(map[string]any{"sql": "SELECT 1"}); request.Limit != DefaultQueryRows {
		t.Fatalf("limite padrão errado: %d", request.Limit)
	}
	for _, sql := range []string{"", " ; ", strings.Repeat("x", MaxSQLLength+1), "SELECT '\x00'"} {
		if _, err := ParseQuery(map[string]any{"sql": sql}); !errors.Is(err, ErrBadQuery) {
			t.Fatalf("consulta inválida aceita: %q", sql)
		}
	}
}

func TestCellCutsOnRuneBoundary(t *testing.T) {
	text, cut := cell([]byte(strings.Repeat("é", MaxCellBytes)))
	if !cut || !strings.HasSuffix(text, "…") || len(text) > MaxCellBytes+len("…") {
		t.Fatalf("célula não cortada: %d", len(text))
	}
	if _, cut := cell([]byte("curto")); cut {
		t.Fatal("célula curta cortada")
	}
}

// pgTarget lê CONNECTOR_TEST_POSTGRES=host:port:user:senha:banco. Sem ela, pula.
func pgTarget(t *testing.T) Target {
	t.Helper()
	raw := os.Getenv("CONNECTOR_TEST_POSTGRES")
	if raw == "" {
		t.Skip("CONNECTOR_TEST_POSTGRES não definido")
	}
	parts := strings.SplitN(raw, ":", 5)
	if len(parts) != 5 {
		t.Fatal("CONNECTOR_TEST_POSTGRES=host:port:user:senha:banco")
	}
	port, _ := strconv.Atoi(parts[1])
	return Target{Kind: "postgres", Host: parts[0], Port: port, Username: parts[2], Secret: parts[3], Database: parts[4]}
}

func setupTable(t *testing.T, target Target) {
	t.Helper()
	ctx := context.Background()
	conn, err := connectPostgres(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, sql := range []string{
		"DROP TABLE IF EXISTS connector_probe",
		"CREATE TABLE connector_probe (id int PRIMARY KEY, note text)",
		"INSERT INTO connector_probe SELECT g, 'linha ' || g FROM generate_series(1, 10000) g",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		cleanup, err := connectPostgres(context.Background(), target)
		if err == nil {
			_, _ = cleanup.Exec(context.Background(), "DROP TABLE IF EXISTS connector_probe")
			cleanup.Close(context.Background())
		}
	})
}

func probeCount(t *testing.T, target Target) int {
	t.Helper()
	result, err := QueryPostgres(context.Background(), target, QueryRequest{SQL: "SELECT count(*) FROM connector_probe", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	count, _ := strconv.Atoi(*result.Rows[0][0])
	return count
}

func TestQueryPostgresIsReadOnlyAndLimited(t *testing.T) {
	target := pgTarget(t)
	setupTable(t, target)
	ctx := context.Background()

	result, err := QueryPostgres(ctx, target, QueryRequest{SQL: "SELECT id, note, NULL::text AS empty FROM connector_probe ORDER BY id", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowCount != 100 || !result.Truncated || len(result.Columns) != 3 || result.Columns[0].Type != "int4" {
		t.Fatalf("resultado errado: rows=%d truncated=%v columns=%+v", result.RowCount, result.Truncated, result.Columns)
	}
	if *result.Rows[0][1] != "linha 1" || result.Rows[0][2] != nil {
		t.Fatalf("valores errados: %v", result.Rows[0])
	}

	for _, sql := range []string{
		"DELETE FROM connector_probe",
		"DROP TABLE connector_probe",
		"UPDATE connector_probe SET note = 'x'",
		"SELECT 1; DROP TABLE connector_probe",
		"COMMIT; DELETE FROM connector_probe",
		"WITH gone AS (DELETE FROM connector_probe RETURNING id) SELECT * FROM gone",
	} {
		if _, err := QueryPostgres(ctx, target, QueryRequest{SQL: sql, Limit: 10}); err == nil {
			t.Fatalf("escrita aceita: %q", sql)
		}
	}
	if count := probeCount(t, target); count != 10000 {
		t.Fatalf("tabela mudou: %d linhas", count)
	}

	explain, err := QueryPostgres(ctx, target, QueryRequest{SQL: "DELETE FROM connector_probe", Explain: true})
	if err != nil || explain.RowCount == 0 || explain.Columns[0].Name != "QUERY PLAN" {
		t.Fatalf("EXPLAIN falhou: %v %+v", err, explain)
	}
	if count := probeCount(t, target); count != 10000 {
		t.Fatalf("EXPLAIN executou: %d linhas", count)
	}
}

func TestQueryPostgresTimesOut(t *testing.T) {
	target := pgTarget(t)
	if testing.Short() {
		t.Skip("lento")
	}
	started := time.Now()
	_, err := QueryPostgres(context.Background(), target, QueryRequest{SQL: "SELECT pg_sleep(30)", Limit: 1})
	if err == nil || !strings.Contains(err.Error(), "statement timeout") {
		t.Fatalf("pg_sleep não foi cortado: %v", err)
	}
	if elapsed := time.Since(started); elapsed > StatementTimeout+5*time.Second {
		t.Fatalf("demorou %s", elapsed)
	}
}

func TestSchemaPostgres(t *testing.T) {
	target := pgTarget(t)
	setupTable(t, target)
	ctx := context.Background()
	conn, err := connectPostgres(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"DROP TABLE IF EXISTS connector_probe_child",
		`CREATE TABLE connector_probe_child (tenant int, id int, probe_id int REFERENCES connector_probe(id),
		   PRIMARY KEY (tenant, id))`,
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	conn.Close(ctx)
	t.Cleanup(func() {
		cleanup, err := connectPostgres(context.Background(), target)
		if err == nil {
			_, _ = cleanup.Exec(context.Background(), "DROP TABLE IF EXISTS connector_probe_child")
			cleanup.Close(context.Background())
		}
	})
	result, err := SchemaPostgres(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if result.Database != target.Database || len(result.Databases) == 0 {
		t.Fatalf("banco errado: %+v", result.Database)
	}
	found := map[string]Table{}
	for _, schema := range result.Schemas {
		for _, table := range schema.Tables {
			found[table.Name] = table
		}
	}
	probe, ok := found["connector_probe"]
	if !ok {
		t.Fatal("connector_probe não apareceu")
	}
	if probe.Kind != "table" || len(probe.Columns) != 2 || probe.Columns[1].Type != "text" {
		t.Fatalf("tabela errada: %+v", probe)
	}
	if strings.Join(probe.PrimaryKey, ",") != "id" || len(probe.ForeignKeys) != 0 {
		t.Fatalf("chaves erradas: %+v %+v", probe.PrimaryKey, probe.ForeignKeys)
	}
	child := found["connector_probe_child"]
	if strings.Join(child.PrimaryKey, ",") != "tenant,id" {
		t.Fatalf("PK composta na ordem errada: %v", child.PrimaryKey)
	}
	if len(child.ForeignKeys) != 1 {
		t.Fatalf("FK: %+v", child.ForeignKeys)
	}
	fk := child.ForeignKeys[0]
	if fk.RefTable != "connector_probe" || fk.RefSchema != "public" ||
		strings.Join(fk.Columns, ",") != "probe_id" || strings.Join(fk.RefColumns, ",") != "id" {
		t.Fatalf("FK errada: %+v", fk)
	}
}

func TestQueryPostgresCancelSendsCancelRequest(t *testing.T) {
	target := pgTarget(t)
	ctx, cancel := context.WithCancel(context.Background())
	started := time.Now()
	go func() {
		time.Sleep(time.Second)
		cancel()
	}()
	_, err := QueryPostgres(ctx, target, QueryRequest{SQL: "SELECT pg_sleep(30)", Limit: 1})
	elapsed := time.Since(started)
	if err == nil {
		t.Fatal("consulta cancelada terminou sem erro")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("cancelamento demorou %s", elapsed)
	}
	// O servidor parou a instrução: nada de pg_sleep ainda rodando.
	conn, err := connectPostgres(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	deadline := time.Now().Add(3 * time.Second)
	for {
		var running int
		if err := conn.QueryRow(context.Background(),
			"SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%pg_sleep(30)%' AND state = 'active' AND pid <> pg_backend_pid()").Scan(&running); err != nil {
			t.Fatal(err)
		}
		if running == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pg_sleep segue rodando no servidor (%d)", running)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("cancelada em %s", elapsed)
}
