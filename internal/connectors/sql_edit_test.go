package connectors

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func strp(value string) *string { return &value }

func editInput(schema, table string, edits ...map[string]any) map[string]any {
	list := make([]any, len(edits))
	for i, edit := range edits {
		list[i] = edit
	}
	return map[string]any{"schema": schema, "table": table, "edits": list}
}

func pair(column string, value any) map[string]any {
	return map[string]any{"column": column, "value": value}
}

func row(key []any, set []any) map[string]any {
	return map[string]any{"key": key, "set": set}
}

func TestParseEdits(t *testing.T) {
	ok := editInput("public", "t", row([]any{pair("id", "1")}, []any{pair("note", nil), pair("n", "2")}))
	req, err := ParseEdits(ok)
	if err != nil || len(req.Rows) != 1 || req.Rows[0].Set[0].Value != nil || *req.Rows[0].Set[1].Value != "2" {
		t.Fatalf("lote válido recusado: %+v %v", req, err)
	}
	for name, input := range map[string]map[string]any{
		"sem tabela":        editInput("public", "", row([]any{pair("id", "1")}, []any{pair("n", "2")})),
		"sem edições":       editInput("public", "t"),
		"chave nula":        editInput("", "t", row([]any{pair("id", nil)}, []any{pair("n", "2")})),
		"sem chave":         editInput("", "t", row([]any{}, []any{pair("n", "2")})),
		"sem set":           editInput("", "t", row([]any{pair("id", "1")}, []any{})),
		"pk editada":        editInput("", "t", row([]any{pair("id", "1")}, []any{pair("id", "2")})),
		"coluna repetida":   editInput("", "t", row([]any{pair("id", "1")}, []any{pair("n", "2"), pair("n", "3")})),
		"valor não texto":   editInput("", "t", row([]any{pair("id", "1")}, []any{pair("n", 2.0)})),
		"NUL no nome":       editInput("", "t\x00", row([]any{pair("id", "1")}, []any{pair("n", "2")})),
		"NUL no valor":      editInput("", "t", row([]any{pair("id", "1")}, []any{pair("n", "a\x00b")})),
		"nome longo demais": editInput("", strings.Repeat("x", MaxIdentifierLen+1), row([]any{pair("id", "1")}, []any{pair("n", "2")})),
	} {
		if _, err := ParseEdits(input); err == nil {
			t.Fatalf("%s: lote inválido aceito", name)
		}
	}
}

func TestBuildUpdateQuotesIdentifiers(t *testing.T) {
	req := EditRequest{Schema: `a"b`, Table: "t`; DROP TABLE x; --"}
	edit := RowEdit{Key: []Cell{{Column: "id", Value: strp("1")}}, Set: []Cell{{Column: `n"; DROP TABLE x; --`, Value: nil}}}
	text, args := buildUpdate(req, edit, quotePostgres, func(n int) string { return "$" + string(rune('0'+n)) })
	want := `UPDATE "a""b"."t` + "`" + `; DROP TABLE x; --" SET "n""; DROP TABLE x; --" = $1 WHERE "id" = $2`
	if text != want || len(args) != 2 || args[0] != nil || *args[1] != "1" {
		t.Fatalf("postgres:\n%s\n%s", text, want)
	}
	text, _ = buildUpdate(req, edit, quoteMySQL, func(int) string { return "?" })
	want = "UPDATE `a\"b`.`t``; DROP TABLE x; --` SET `n\"; DROP TABLE x; --` = ? WHERE `id` = ?"
	if text != want {
		t.Fatalf("mysql:\n%s\n%s", text, want)
	}
}

// editCase roda o mesmo roteiro no Postgres e no MySQL/MariaDB.
type editCase struct {
	name   string
	schema string
	run    func(context.Context, EditRequest) (EditResult, error)
	exec   func(t *testing.T, statements ...string)
	value  func(t *testing.T, sql string) *string
}

func TestEditPostgres(t *testing.T) {
	target := pgTarget(t)
	exec := func(t *testing.T, statements ...string) {
		t.Helper()
		conn, err := connectPostgres(context.Background(), target)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background())
		for _, statement := range statements {
			if _, err := conn.Exec(context.Background(), statement); err != nil {
				t.Fatal(statement, err)
			}
		}
	}
	exec(t, `DROP TABLE IF EXISTS "edit probe"`,
		`CREATE TABLE "edit probe" (id int PRIMARY KEY, grp int, n numeric, note text, doc jsonb, day date, "we""ird" text)`,
		`INSERT INTO "edit probe" VALUES (1, 1, 1.5, 'um', '{"a":1}', '2026-01-01', 'x'), (2, 1, 2, 'dois', null, null, 'y'), (3, 2, 3, 'três', null, null, 'z')`)
	t.Cleanup(func() { exec(t, `DROP TABLE IF EXISTS "edit probe"`) })
	runEditCase(t, editCase{
		name: "postgres", schema: "public", exec: exec,
		run: func(ctx context.Context, req EditRequest) (EditResult, error) { return EditPostgres(ctx, target, req) },
		value: func(t *testing.T, sql string) *string {
			result, err := QueryPostgres(context.Background(), target, QueryRequest{SQL: sql, Limit: 1})
			if err != nil {
				t.Fatal(err)
			}
			return result.Rows[0][0]
		},
	}, `"edit probe"`, `"we""ird"`, "doc::text")
}

func TestEditMySQL(t *testing.T) {
	for envName, target := range mysqlTargets(t) {
		t.Run(envName, func(t *testing.T) {
			exec := func(t *testing.T, statements ...string) { adminExec(t, target, statements...) }
			exec(t, "DROP TABLE IF EXISTS `edit probe`",
				"CREATE TABLE `edit probe` (id int PRIMARY KEY, grp int, n decimal(10,2), note text, doc json, day date, `we\"ird` text)",
				"INSERT INTO `edit probe` VALUES (1, 1, 1.5, 'um', '{\"a\": 1}', '2026-01-01', 'x'), (2, 1, 2, 'dois', null, null, 'y'), (3, 2, 3, 'três', null, null, 'z')")
			t.Cleanup(func() { exec(t, "DROP TABLE IF EXISTS `edit probe`") })
			runEditCase(t, editCase{
				name: envName, schema: target.Database, exec: exec,
				run: func(ctx context.Context, req EditRequest) (EditResult, error) { return EditMySQL(ctx, target, req) },
				value: func(t *testing.T, sql string) *string {
					result, err := QueryMySQL(context.Background(), target, QueryRequest{SQL: sql, Limit: 1})
					if err != nil {
						t.Fatal(err)
					}
					return result.Rows[0][0]
				},
			}, "`edit probe`", "`we\"ird`", "doc")
		})
	}
}

func runEditCase(t *testing.T, c editCase, quotedTable, quotedWeird, docExpr string) {
	ctx := context.Background()
	table := "edit probe"
	get := func(column string, id string) *string {
		return c.value(t, "SELECT "+column+" FROM "+quotedTable+" WHERE id = "+id)
	}
	// Tipos: número, texto, NULL, json, data e nome de coluna com aspas.
	result, err := c.run(ctx, EditRequest{Schema: c.schema, Table: table, Rows: []RowEdit{
		{Key: []Cell{{Column: "id", Value: strp("1")}}, Set: []Cell{
			{Column: "n", Value: strp("42.25")}, {Column: "note", Value: strp("it's; DROP TABLE x")},
			{Column: "doc", Value: strp(`{"b": [1, 2]}`)}, {Column: "day", Value: strp("2026-12-15")},
			{Column: `we"ird`, Value: nil},
		}},
		// Valor igual ao atual ainda conta 1 linha (CLIENT_FOUND_ROWS no MySQL).
		{Key: []Cell{{Column: "id", Value: strp("2")}}, Set: []Cell{{Column: "note", Value: strp("dois")}}},
	}})
	if err != nil || result.RowsAffected != 2 {
		t.Fatalf("%s: lote válido falhou: %+v %v", c.name, result, err)
	}
	if v := get("n", "1"); v == nil || !strings.HasPrefix(*v, "42.25") {
		t.Fatalf("%s: número: %v", c.name, v)
	}
	if v := get("note", "1"); v == nil || *v != "it's; DROP TABLE x" {
		t.Fatalf("%s: texto: %v", c.name, v)
	}
	if v := get(docExpr, "1"); v == nil || !strings.Contains(strings.ReplaceAll(*v, " ", ""), `"b":[1,2]`) {
		t.Fatalf("%s: json: %v", c.name, v)
	}
	if v := get("day", "1"); v == nil || !strings.HasPrefix(*v, "2026-12-15") {
		t.Fatalf("%s: data: %v", c.name, v)
	}
	if v := get(quotedWeird, "1"); v != nil {
		t.Fatalf("%s: null: %v", c.name, *v)
	}

	// Lote com uma linha que não existe (0) depois de uma boa: rollback de tudo.
	_, err = c.run(ctx, EditRequest{Schema: c.schema, Table: table, Rows: []RowEdit{
		{Key: []Cell{{Column: "id", Value: strp("3")}}, Set: []Cell{{Column: "note", Value: strp("mudou")}}},
		{Key: []Cell{{Column: "id", Value: strp("99")}}, Set: []Cell{{Column: "note", Value: strp("nada")}}},
	}})
	var rowErr RowError
	if !errors.As(err, &rowErr) || rowErr.Row != 2 || rowErr.Affected != 0 {
		t.Fatalf("%s: queria erro na linha 2 com 0 afetadas, veio %v", c.name, err)
	}
	if v := get("note", "3"); v == nil || *v != "três" {
		t.Fatalf("%s: linha 3 não voltou: %v", c.name, v)
	}

	// "Chave" que acha 2 linhas: rollback de tudo.
	_, err = c.run(ctx, EditRequest{Schema: c.schema, Table: table, Rows: []RowEdit{
		{Key: []Cell{{Column: "grp", Value: strp("1")}}, Set: []Cell{{Column: "note", Value: strp("as duas")}}},
	}})
	if !errors.As(err, &rowErr) || rowErr.Row != 1 || rowErr.Affected != 2 {
		t.Fatalf("%s: queria erro com 2 afetadas, veio %v", c.name, err)
	}
	if v := get("note", "2"); v == nil || *v != "dois" {
		t.Fatalf("%s: linha 2 não voltou: %v", c.name, v)
	}

	// Injeção por identificador vira nome citado: coluna inexistente, nada roda.
	_, err = c.run(ctx, EditRequest{Schema: c.schema, Table: table, Rows: []RowEdit{
		{Key: []Cell{{Column: "id", Value: strp("1")}}, Set: []Cell{{Column: "note = 'x' WHERE 1=1; --", Value: strp("y")}}},
	}})
	if err == nil {
		t.Fatalf("%s: coluna com injeção foi aceita", c.name)
	}
	if v := get("note", "2"); v == nil || *v != "dois" {
		t.Fatalf("%s: injeção mudou dados: %v", c.name, v)
	}
	// Valor com cara de SQL é só valor: no máximo a linha 1 (o MySQL converte
	// '1 OR 1=1' em 1), nunca as outras.
	_, _ = c.run(ctx, EditRequest{Schema: c.schema, Table: table, Rows: []RowEdit{
		{Key: []Cell{{Column: "id", Value: strp("1 OR 1=1")}}, Set: []Cell{{Column: "note", Value: strp("x")}}},
	}})
	if v := get("note", "2"); v == nil || *v != "dois" {
		t.Fatalf("%s: valor com SQL mudou dados: %v", c.name, v)
	}
}
