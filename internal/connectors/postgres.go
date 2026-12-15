package connectors

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Limites do plano 10.
const (
	StatementTimeout = 15 * time.Second
	DefaultQueryRows = 100
	MaxQueryRows     = 500
	MaxSQLLength     = 20000
	MaxCellBytes     = 4096
	MaxResultBytes   = 2 << 20
	MaxExplainRows   = 2000
	MaxSchemaTables  = 2000
	MaxDatabases     = 200
)

// ErrBadQuery é o pedido de consulta sem texto válido.
var ErrBadQuery = errors.New("consulta vazia ou longa demais")

// QueryRequest é o que a API pede: uma instrução, o limite e se é EXPLAIN.
type QueryRequest struct {
	SQL     string
	Limit   int
	Explain bool
}

// ParseQuery lê `sql`, `limit` e `explain` do input. O `;` final é tirado:
// a instrução vai dentro de um cursor ou de um EXPLAIN.
func ParseQuery(input map[string]any) (QueryRequest, error) {
	sql, _ := input["sql"].(string)
	sql = strings.TrimSpace(sql)
	for strings.HasSuffix(sql, ";") {
		sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
	}
	if sql == "" || len(sql) > MaxSQLLength || strings.ContainsRune(sql, 0) || !utf8.ValidString(sql) {
		return QueryRequest{}, ErrBadQuery
	}
	limit := intOf(input["limit"])
	if limit < 1 {
		limit = DefaultQueryRows
	}
	if limit > MaxQueryRows {
		limit = MaxQueryRows
	}
	return QueryRequest{SQL: sql, Limit: limit, Explain: input["explain"] == true}, nil
}

// Column é o nome e o tipo de uma coluna devolvida.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// QueryResult volta em texto, como o psql mostra. Null fica null.
type QueryResult struct {
	Columns    []Column    `json:"columns"`
	Rows       [][]*string `json:"rows"`
	RowCount   int         `json:"rowCount"`
	Truncated  bool        `json:"truncated"`
	CellsCut   bool        `json:"cellsCut"`
	DurationMs int64       `json:"durationMs"`
}

// QueryPostgres roda uma instrução de leitura. A garantia é do banco, não de
// regex: transação READ ONLY, prazo por instrução, ROLLBACK sempre, protocolo
// estendido (várias instruções num pedido falham no Parse) e cursor que
// entrega no máximo o limite.
func QueryPostgres(ctx context.Context, t Target, req QueryRequest) (QueryResult, error) {
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	conn, err := connectPostgres(ctx, t)
	if err != nil {
		return QueryResult{}, err
	}
	defer conn.Close(context.Background())
	tx, err := beginReadOnly(ctx, conn)
	if err != nil {
		return QueryResult{}, err
	}
	defer tx.Rollback(context.Background())

	started := time.Now()
	var result *pgconn.Result
	maxRows := req.Limit
	if req.Explain {
		maxRows = MaxExplainRows
		result, err = execOne(ctx, conn, "EXPLAIN "+req.SQL)
	} else {
		if _, err = execOne(ctx, conn, "DECLARE console_query NO SCROLL CURSOR FOR "+req.SQL); err == nil {
			result, err = execOne(ctx, conn, fmt.Sprintf("FETCH FORWARD %d FROM console_query", req.Limit+1))
		}
	}
	if err != nil {
		return QueryResult{}, err
	}
	out := toQueryResult(conn, result, maxRows)
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// beginReadOnly abre a transação só leitura com os prazos do plano.
func beginReadOnly(ctx context.Context, conn *pgx.Conn) (pgx.Tx, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	for _, statement := range []string{
		fmt.Sprintf("SET LOCAL statement_timeout = '%ds'", int(StatementTimeout.Seconds())),
		"SET LOCAL lock_timeout = '5s'",
		"SET LOCAL idle_in_transaction_session_timeout = '30s'",
	} {
		if _, err := execOne(ctx, conn, statement); err != nil {
			_ = tx.Rollback(context.Background())
			return nil, err
		}
	}
	return tx, nil
}

// execOne usa o protocolo estendido (Parse/Bind/Execute): o Postgres recusa
// mais de uma instrução no mesmo texto. Nunca o protocolo simples.
func execOne(ctx context.Context, conn *pgx.Conn, sql string) (*pgconn.Result, error) {
	result := conn.PgConn().ExecParams(ctx, sql, nil, nil, nil, nil).Read()
	return result, result.Err
}

func toQueryResult(conn *pgx.Conn, result *pgconn.Result, maxRows int) QueryResult {
	out := QueryResult{Columns: make([]Column, 0, len(result.FieldDescriptions)), Rows: [][]*string{}}
	for _, field := range result.FieldDescriptions {
		out.Columns = append(out.Columns, Column{Name: field.Name, Type: typeName(conn, field.DataTypeOID)})
	}
	size := 0
	for index, raw := range result.Rows {
		if index >= maxRows || size > MaxResultBytes {
			out.Truncated = true
			break
		}
		row := make([]*string, len(raw))
		for column, value := range raw {
			if value == nil {
				continue
			}
			text, cut := cell(value)
			out.CellsCut = out.CellsCut || cut
			size += len(text)
			row[column] = &text
		}
		out.Rows = append(out.Rows, row)
	}
	out.RowCount = len(out.Rows)
	return out
}

func cell(value []byte) (string, bool) {
	if len(value) <= MaxCellBytes {
		return string(value), false
	}
	cut := value[:MaxCellBytes]
	for len(cut) > 0 && !utf8.Valid(cut) {
		cut = cut[:len(cut)-1]
	}
	return string(cut) + "…", true
}

func typeName(conn *pgx.Conn, oid uint32) string {
	if known, ok := conn.TypeMap().TypeForOID(oid); ok {
		return known.Name
	}
	return fmt.Sprintf("oid %d", oid)
}

// Table é uma tabela, visão ou visão materializada com as colunas, a chave
// primária e as chaves estrangeiras.
type Table struct {
	Name          string       `json:"name"`
	Kind          string       `json:"kind"`
	EstimatedRows int64        `json:"estimatedRows"`
	Columns       []Column     `json:"columns"`
	PrimaryKey    []string     `json:"primaryKey"`
	ForeignKeys   []ForeignKey `json:"foreignKeys"`
}

// ForeignKey liga colunas desta tabela a colunas de outra.
type ForeignKey struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefSchema  string   `json:"refSchema"`
	RefTable   string   `json:"refTable"`
	RefColumns []string `json:"refColumns"`
}

// Teto de restrições lidas (PK e FK) no schema.
const MaxSchemaConstraints = 20000

// Schema agrupa as tabelas visíveis ao usuário da conexão.
type Schema struct {
	Name   string  `json:"name"`
	Tables []Table `json:"tables"`
}

// SchemaResult é a árvore do console: bancos, schemas, tabelas e colunas.
type SchemaResult struct {
	Database   string   `json:"database"`
	Databases  []string `json:"databases"`
	Schemas    []Schema `json:"schemas"`
	Truncated  bool     `json:"truncated"`
	DurationMs int64    `json:"durationMs"`
}

const schemaSQL = `
SELECT n.nspname, c.relname, c.relkind::text, c.reltuples::bigint,
       coalesce(array_agg(a.attname::text ORDER BY a.attnum) FILTER (WHERE a.attnum IS NOT NULL), '{}'),
       coalesce(array_agg(format_type(a.atttypid, a.atttypmod) ORDER BY a.attnum) FILTER (WHERE a.attnum IS NOT NULL), '{}')
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
 WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
   AND n.nspname NOT IN ('pg_catalog', 'information_schema')
   AND n.nspname NOT LIKE 'pg\_toast%' AND n.nspname NOT LIKE 'pg\_temp%'
   AND has_schema_privilege(n.oid, 'USAGE')
 GROUP BY n.nspname, c.relname, c.relkind, c.reltuples
 ORDER BY n.nspname, c.relname
 LIMIT $1`

// keysSQL lê PK e FK com as colunas na ordem da restrição.
const keysSQL = `
SELECT n.nspname, c.relname, con.contype::text, con.conname::text,
       array(SELECT a.attname::text FROM unnest(con.conkey) WITH ORDINALITY k(attnum, ord)
               JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum ORDER BY k.ord),
       coalesce(rn.nspname, ''), coalesce(rc.relname, ''),
       array(SELECT a.attname::text FROM unnest(coalesce(con.confkey, '{}')) WITH ORDINALITY k(attnum, ord)
               JOIN pg_catalog.pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum ORDER BY k.ord)
  FROM pg_catalog.pg_constraint con
  JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_class rc ON rc.oid = con.confrelid
  LEFT JOIN pg_catalog.pg_namespace rn ON rn.oid = rc.relnamespace
 WHERE con.contype IN ('p', 'f')
   AND n.nspname NOT IN ('pg_catalog', 'information_schema')
   AND n.nspname NOT LIKE 'pg\_toast%' AND n.nspname NOT LIKE 'pg\_temp%'
   AND has_schema_privilege(n.oid, 'USAGE')
 ORDER BY n.nspname, c.relname, con.conname
 LIMIT $1`

var relationKinds = map[string]string{"r": "table", "p": "table", "v": "view", "m": "materialized", "f": "foreign"}

// SchemaPostgres lê o catálogo dentro da mesma transação só leitura.
func SchemaPostgres(ctx context.Context, t Target) (SchemaResult, error) {
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	conn, err := connectPostgres(ctx, t)
	if err != nil {
		return SchemaResult{}, err
	}
	defer conn.Close(context.Background())
	tx, err := beginReadOnly(ctx, conn)
	if err != nil {
		return SchemaResult{}, err
	}
	defer tx.Rollback(context.Background())

	started := time.Now()
	out := SchemaResult{Databases: []string{}, Schemas: []Schema{}}
	if err := tx.QueryRow(ctx, "SELECT current_database()").Scan(&out.Database); err != nil {
		return SchemaResult{}, err
	}
	out.Databases, err = collectStrings(ctx, tx,
		"SELECT datname::text FROM pg_catalog.pg_database WHERE datallowconn AND NOT datistemplate ORDER BY 1 LIMIT $1", MaxDatabases)
	if err != nil {
		return SchemaResult{}, err
	}
	rows, err := tx.Query(ctx, schemaSQL, MaxSchemaTables+1)
	if err != nil {
		return SchemaResult{}, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var schema, name, kind string
		var estimated int64
		var names, types []string
		if err := rows.Scan(&schema, &name, &kind, &estimated, &names, &types); err != nil {
			return SchemaResult{}, err
		}
		count++
		if count > MaxSchemaTables {
			out.Truncated = true
			break
		}
		table := Table{Name: name, Kind: relationKinds[kind], EstimatedRows: estimated, Columns: make([]Column, 0, len(names)),
			PrimaryKey: []string{}, ForeignKeys: []ForeignKey{}}
		for index, column := range names {
			columnType := ""
			if index < len(types) {
				columnType = types[index]
			}
			table.Columns = append(table.Columns, Column{Name: column, Type: columnType})
		}
		if last := len(out.Schemas) - 1; last >= 0 && out.Schemas[last].Name == schema {
			out.Schemas[last].Tables = append(out.Schemas[last].Tables, table)
		} else {
			out.Schemas = append(out.Schemas, Schema{Name: schema, Tables: []Table{table}})
		}
	}
	if err := rows.Err(); err != nil {
		return SchemaResult{}, err
	}
	rows.Close()
	if err := attachKeys(ctx, tx, &out); err != nil {
		return SchemaResult{}, err
	}
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// attachKeys pendura PK e FK nas tabelas já lidas.
func attachKeys(ctx context.Context, tx pgx.Tx, out *SchemaResult) error {
	index := map[[2]string]*Table{}
	for s := range out.Schemas {
		for t := range out.Schemas[s].Tables {
			table := &out.Schemas[s].Tables[t]
			index[[2]string{out.Schemas[s].Name, table.Name}] = table
		}
	}
	rows, err := tx.Query(ctx, keysSQL, MaxSchemaConstraints)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, kind, constraint, refSchema, refTable string
		var columns, refColumns []string
		if err := rows.Scan(&schema, &name, &kind, &constraint, &columns, &refSchema, &refTable, &refColumns); err != nil {
			return err
		}
		table, ok := index[[2]string{schema, name}]
		if !ok {
			continue
		}
		if kind == "p" {
			table.PrimaryKey = columns
			continue
		}
		table.ForeignKeys = append(table.ForeignKeys, ForeignKey{
			Name: constraint, Columns: columns, RefSchema: refSchema, RefTable: refTable, RefColumns: refColumns,
		})
	}
	return rows.Err()
}

func collectStrings(ctx context.Context, tx pgx.Tx, sql string, limit int) ([]string, error) {
	rows, err := tx.Query(ctx, sql, limit)
	if err != nil {
		return nil, err
	}
	values, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if values == nil {
		values = []string{}
	}
	return values, err
}
