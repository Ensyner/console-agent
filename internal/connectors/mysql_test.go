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

func TestCheckMySQLRead(t *testing.T) {
	for _, sql := range []string{
		"SELECT 1",
		"  select * from t",
		"WITH x AS (SELECT 1) SELECT * FROM x",
		"SHOW TABLES",
		"DESCRIBE t",
		"desc t",
		"EXPLAIN SELECT 1",
		"/* comentário */ SELECT 1",
		"-- linha\nSELECT 1",
		"# linha\nSELECT 'it''s; DROP TABLE t'",
	} {
		if err := CheckMySQLRead(sql); err != nil {
			t.Fatalf("leitura recusada: %q: %v", sql, err)
		}
	}
	cases := map[string]error{
		"DROP TABLE t":            ErrMySQLNotRead,
		"CREATE TABLE t (id int)": ErrMySQLNotRead,
		"DELETE FROM t":           ErrMySQLNotRead,
		"SET autocommit = 1":      ErrMySQLNotRead,
		"CALL proc()":             ErrMySQLNotRead,
		"LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE t": ErrMySQLNotRead,
		"(SELECT 1)":                                ErrMySQLNotRead,
		"--\nDROP TABLE t":                          ErrMySQLNotRead,
		"/* ' */ DROP TABLE t /* ' */ SELECT 1":     ErrMySQLNotRead,
		"-- '\nDROP TABLE t -- ' SELECT":            ErrMySQLNotRead,
		"/*!50000 DROP TABLE t*/":                   ErrMySQLExecutableComment,
		"SELECT 1 /*M! , SLEEP(1) */":               ErrMySQLExecutableComment,
		"SELECT * FROM t INTO OUTFILE '/tmp/x'":     ErrMySQLIntoFile,
		"SELECT 'a\\' INTO  DUMPFILE '/tmp/x' -- '": ErrMySQLIntoFile,
	}
	for sql, want := range cases {
		if err := CheckMySQLRead(sql); !errors.Is(err, want) {
			t.Fatalf("%q: queria %v, veio %v", sql, want, err)
		}
	}
}

func TestMySQLVersionLabel(t *testing.T) {
	if got := mysqlVersionLabel("8.0.36"); got != "MySQL 8.0.36" {
		t.Fatal(got)
	}
	if got := mysqlVersionLabel("11.4.2-MariaDB-ubu2404"); got != "MariaDB 11.4.2" {
		t.Fatal(got)
	}
}

// mysqlTargets lê CONNECTOR_TEST_MYSQL e CONNECTOR_TEST_MARIADB
// (host:port:user:senha:banco). Sem nenhuma, pula.
func mysqlTargets(t *testing.T) map[string]Target {
	t.Helper()
	targets := map[string]Target{}
	for _, name := range []string{"CONNECTOR_TEST_MYSQL", "CONNECTOR_TEST_MARIADB"} {
		raw := os.Getenv(name)
		if raw == "" {
			continue
		}
		parts := strings.SplitN(raw, ":", 5)
		if len(parts) != 5 {
			t.Fatalf("%s=host:port:user:senha:banco", name)
		}
		port, _ := strconv.Atoi(parts[1])
		targets[name] = Target{Kind: "mysql", Host: parts[0], Port: port, Username: parts[2], Secret: parts[3], Database: parts[4]}
	}
	if len(targets) == 0 {
		t.Skip("CONNECTOR_TEST_MYSQL e CONNECTOR_TEST_MARIADB não definidos")
	}
	return targets
}

// adminExec roda DDL de preparo fora do caminho só leitura.
func adminExec(t *testing.T, target Target, statements ...string) {
	t.Helper()
	ctx := context.Background()
	session, err := openMySQL(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer session.close()
	for _, statement := range statements {
		if _, err := session.conn.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func setupMySQL(t *testing.T, target Target) {
	t.Helper()
	recursion := "SET SESSION cte_max_recursion_depth = 20000"
	if session, err := openMySQL(context.Background(), target); err == nil {
		if session.mariaDB {
			recursion = "SET SESSION max_recursive_iterations = 20000"
		}
		session.close()
	}
	adminExec(t, target,
		"DROP TABLE IF EXISTS connector_probe_child",
		"DROP TABLE IF EXISTS connector_probe",
		"CREATE TABLE connector_probe (id int PRIMARY KEY, note varchar(40))",
		recursion,
		`INSERT INTO connector_probe (id, note)
		 WITH RECURSIVE seq AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM seq WHERE n < 10000)
		 SELECT n, CONCAT('linha ', n) FROM seq`,
		`CREATE TABLE connector_probe_child (tenant int, id int, probe_id int,
		   PRIMARY KEY (tenant, id), CONSTRAINT fk_probe FOREIGN KEY (probe_id) REFERENCES connector_probe (id))`,
	)
	t.Cleanup(func() {
		adminExec(t, target, "DROP TABLE IF EXISTS connector_probe_child", "DROP TABLE IF EXISTS connector_probe")
	})
}

func mysqlProbeCount(t *testing.T, target Target) int {
	t.Helper()
	result, err := QueryMySQL(context.Background(), target, QueryRequest{SQL: "SELECT count(*) FROM connector_probe", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	count, _ := strconv.Atoi(*result.Rows[0][0])
	return count
}

func TestQueryMySQLIsReadOnlyAndLimited(t *testing.T) {
	for name, target := range mysqlTargets(t) {
		t.Run(name, func(t *testing.T) {
			setupMySQL(t, target)
			ctx := context.Background()
			result, err := QueryMySQL(ctx, target, QueryRequest{SQL: "SELECT id, note, NULL AS nothing FROM connector_probe ORDER BY id", Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			if result.RowCount != 100 || !result.Truncated || len(result.Columns) != 3 || result.Columns[0].Type != "int" {
				t.Fatalf("resultado errado: rows=%d truncated=%v columns=%+v", result.RowCount, result.Truncated, result.Columns)
			}
			if *result.Rows[0][1] != "linha 1" || result.Rows[0][2] != nil {
				t.Fatalf("valores errados: %v", result.Rows[0])
			}
			for _, sql := range []string{
				"DROP TABLE connector_probe",
				"CREATE TABLE connector_probe_x (id int)",
				"DELETE FROM connector_probe",
				"SELECT 1; DROP TABLE connector_probe",
				"SELECT 1; DELETE FROM connector_probe",
				"WITH x AS (SELECT 1 AS n) DELETE FROM connector_probe WHERE id IN (SELECT n FROM x)",
				"/*!50000 DROP TABLE connector_probe*/",
			} {
				if _, err := QueryMySQL(ctx, target, QueryRequest{SQL: sql, Limit: 10}); err == nil {
					t.Fatalf("escrita aceita: %q", sql)
				}
			}
			if count := mysqlProbeCount(t, target); count != 10000 {
				t.Fatalf("tabela mudou: %d linhas", count)
			}
			tables, err := QueryMySQL(ctx, target, QueryRequest{SQL: "SHOW TABLES LIKE 'connector_probe%'", Limit: 10})
			if err != nil || tables.RowCount != 2 {
				t.Fatalf("schema mudou: %v %+v", err, tables.Rows)
			}
			explain, err := QueryMySQL(ctx, target, QueryRequest{SQL: "SELECT * FROM connector_probe WHERE id = 1", Explain: true})
			if err != nil || explain.RowCount == 0 {
				t.Fatalf("EXPLAIN falhou: %v %+v", err, explain)
			}
		})
	}
}

func TestQueryMySQLTimesOut(t *testing.T) {
	if testing.Short() {
		t.Skip("lento")
	}
	for name, target := range mysqlTargets(t) {
		t.Run(name, func(t *testing.T) {
			started := time.Now()
			result, err := QueryMySQL(context.Background(), target, QueryRequest{SQL: "SELECT SLEEP(30)", Limit: 1})
			elapsed := time.Since(started)
			if elapsed > StatementTimeout+5*time.Second {
				t.Fatalf("SLEEP não foi cortado: %s", elapsed)
			}
			// MySQL interrompe o SLEEP e devolve 1; MariaDB devolve erro de prazo.
			if err == nil && (result.RowCount != 1 || result.Rows[0][0] == nil || *result.Rows[0][0] != "1") {
				t.Fatalf("SLEEP terminou inteiro: %+v", result.Rows)
			}
			t.Logf("cortado em %s (%v)", elapsed, err)
		})
	}
}

func TestQueryMySQLCancelKillsQuery(t *testing.T) {
	for name, target := range mysqlTargets(t) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(time.Second)
				cancel()
			}()
			started := time.Now()
			if _, err := QueryMySQL(ctx, target, QueryRequest{SQL: "SELECT SLEEP(29)", Limit: 1}); !errors.Is(err, context.Canceled) {
				t.Fatalf("queria cancelada, veio %v", err)
			}
			if elapsed := time.Since(started); elapsed > 5*time.Second {
				t.Fatalf("cancelamento demorou %s", elapsed)
			}
			deadline := time.Now().Add(3 * time.Second)
			for {
				result, err := QueryMySQL(context.Background(), target, QueryRequest{
					SQL: "SELECT count(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE 'SELECT SLEEP(29)%'", Limit: 1})
				if err != nil {
					t.Fatal(err)
				}
				if *result.Rows[0][0] == "0" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("SLEEP segue rodando no servidor")
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
}

func TestSchemaMySQL(t *testing.T) {
	for name, target := range mysqlTargets(t) {
		t.Run(name, func(t *testing.T) {
			setupMySQL(t, target)
			result, err := SchemaMySQL(context.Background(), target)
			if err != nil {
				t.Fatal(err)
			}
			if result.Database != target.Database || len(result.Databases) == 0 {
				t.Fatalf("banco errado: %q %v", result.Database, result.Databases)
			}
			found := map[string]Table{}
			for _, schema := range result.Schemas {
				if schema.Name == "mysql" || schema.Name == "information_schema" {
					t.Fatalf("banco do sistema na árvore: %s", schema.Name)
				}
				for _, table := range schema.Tables {
					found[table.Name] = table
				}
			}
			probe := found["connector_probe"]
			if probe.Kind != "table" || len(probe.Columns) != 2 || probe.Columns[1].Type != "varchar(40)" || strings.Join(probe.PrimaryKey, ",") != "id" {
				t.Fatalf("tabela errada: %+v", probe)
			}
			child := found["connector_probe_child"]
			if strings.Join(child.PrimaryKey, ",") != "tenant,id" || len(child.ForeignKeys) != 1 {
				t.Fatalf("chaves erradas: %+v", child)
			}
			fk := child.ForeignKeys[0]
			if fk.Name != "fk_probe" || fk.RefSchema != target.Database || fk.RefTable != "connector_probe" ||
				strings.Join(fk.Columns, ",") != "probe_id" || strings.Join(fk.RefColumns, ",") != "id" {
				t.Fatalf("FK errada: %+v", fk)
			}
		})
	}
}
