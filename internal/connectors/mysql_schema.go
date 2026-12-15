package connectors

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Bancos do próprio servidor, fora da árvore.
const mysqlSystemSchemas = `'mysql', 'information_schema', 'performance_schema', 'sys'`

var mysqlTablesSQL = fmt.Sprintf(`
SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, COALESCE(TABLE_ROWS, -1)
  FROM information_schema.TABLES
 WHERE TABLE_SCHEMA NOT IN (%s) AND TABLE_TYPE IN ('BASE TABLE', 'VIEW')
 ORDER BY TABLE_SCHEMA, TABLE_NAME
 LIMIT %d`, mysqlSystemSchemas, MaxSchemaTables+1)

var mysqlColumnsSQL = fmt.Sprintf(`
SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_TYPE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA NOT IN (%s)
 ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION
 LIMIT %d`, mysqlSystemSchemas, MaxSchemaTables*200)

// mysqlKeysSQL: PK e FK coluna a coluna, na ordem da restrição.
var mysqlKeysSQL = fmt.Sprintf(`
SELECT k.TABLE_SCHEMA, k.TABLE_NAME, c.CONSTRAINT_TYPE, k.CONSTRAINT_NAME, k.COLUMN_NAME,
       COALESCE(k.REFERENCED_TABLE_SCHEMA, ''), COALESCE(k.REFERENCED_TABLE_NAME, ''), COALESCE(k.REFERENCED_COLUMN_NAME, '')
  FROM information_schema.KEY_COLUMN_USAGE k
  JOIN information_schema.TABLE_CONSTRAINTS c
    ON c.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND c.TABLE_SCHEMA = k.TABLE_SCHEMA
   AND c.TABLE_NAME = k.TABLE_NAME AND c.CONSTRAINT_NAME = k.CONSTRAINT_NAME
 WHERE c.CONSTRAINT_TYPE IN ('PRIMARY KEY', 'FOREIGN KEY') AND k.TABLE_SCHEMA NOT IN (%s)
 ORDER BY k.TABLE_SCHEMA, k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION
 LIMIT %d`, mysqlSystemSchemas, MaxSchemaConstraints)

var mysqlTableKinds = map[string]string{"BASE TABLE": "table", "VIEW": "view"}

// SchemaMySQL lê o information_schema numa transação só leitura. No MySQL,
// "schema" é o banco: a árvore agrupa as tabelas por banco visível.
func SchemaMySQL(ctx context.Context, t Target) (SchemaResult, error) {
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	session, err := openMySQL(ctx, t)
	if err != nil {
		return SchemaResult{}, err
	}
	defer session.close()
	if err := session.beginReadOnly(ctx); err != nil {
		return SchemaResult{}, err
	}
	defer session.rollback()

	started := time.Now()
	out := SchemaResult{Databases: []string{}, Schemas: []Schema{}}
	var current sql.NullString
	if err := session.conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&current); err != nil {
		return SchemaResult{}, err
	}
	out.Database = current.String
	if out.Databases, err = mysqlStrings(ctx, session.conn, fmt.Sprintf(
		"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME NOT IN (%s) ORDER BY 1 LIMIT %d",
		mysqlSystemSchemas, MaxDatabases)); err != nil {
		return SchemaResult{}, err
	}
	index, err := readMySQLTables(ctx, session.conn, &out)
	if err != nil {
		return SchemaResult{}, err
	}
	if err := attachMySQLColumns(ctx, session.conn, index); err != nil {
		return SchemaResult{}, err
	}
	if err := attachMySQLKeys(ctx, session.conn, index); err != nil {
		return SchemaResult{}, err
	}
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

type tableIndex map[[2]string]*Table

func readMySQLTables(ctx context.Context, conn *sql.Conn, out *SchemaResult) (tableIndex, error) {
	rows, err := conn.QueryContext(ctx, mysqlTablesSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var schema, name, kind string
		var estimated int64
		if err := rows.Scan(&schema, &name, &kind, &estimated); err != nil {
			return nil, err
		}
		if count++; count > MaxSchemaTables {
			out.Truncated = true
			break
		}
		table := Table{Name: name, Kind: mysqlTableKinds[kind], EstimatedRows: estimated, Columns: []Column{}, PrimaryKey: []string{}, ForeignKeys: []ForeignKey{}}
		if kind == "VIEW" {
			table.EstimatedRows = -1
		}
		if last := len(out.Schemas) - 1; last >= 0 && out.Schemas[last].Name == schema {
			out.Schemas[last].Tables = append(out.Schemas[last].Tables, table)
		} else {
			out.Schemas = append(out.Schemas, Schema{Name: schema, Tables: []Table{table}})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Índice depois de montar: o append pode ter movido as tabelas.
	index := tableIndex{}
	for s := range out.Schemas {
		for t := range out.Schemas[s].Tables {
			index[[2]string{out.Schemas[s].Name, out.Schemas[s].Tables[t].Name}] = &out.Schemas[s].Tables[t]
		}
	}
	return index, nil
}

func attachMySQLColumns(ctx context.Context, conn *sql.Conn, index tableIndex) error {
	rows, err := conn.QueryContext(ctx, mysqlColumnsSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, table, name, columnType string
		if err := rows.Scan(&schema, &table, &name, &columnType); err != nil {
			return err
		}
		if found, ok := index[[2]string{schema, table}]; ok {
			found.Columns = append(found.Columns, Column{Name: name, Type: columnType})
		}
	}
	return rows.Err()
}

func attachMySQLKeys(ctx context.Context, conn *sql.Conn, index tableIndex) error {
	rows, err := conn.QueryContext(ctx, mysqlKeysSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, kind, constraint, column, refSchema, refTable, refColumn string
		if err := rows.Scan(&schema, &name, &kind, &constraint, &column, &refSchema, &refTable, &refColumn); err != nil {
			return err
		}
		table, ok := index[[2]string{schema, name}]
		if !ok {
			continue
		}
		if kind == "PRIMARY KEY" {
			table.PrimaryKey = append(table.PrimaryKey, column)
			continue
		}
		// As linhas de uma FK chegam juntas, na ordem: a última FK é a desta linha.
		last := len(table.ForeignKeys) - 1
		if last < 0 || table.ForeignKeys[last].Name != constraint {
			table.ForeignKeys = append(table.ForeignKeys, ForeignKey{Name: constraint, Columns: []string{}, RefSchema: refSchema, RefTable: refTable, RefColumns: []string{}})
			last++
		}
		table.ForeignKeys[last].Columns = append(table.ForeignKeys[last].Columns, column)
		table.ForeignKeys[last].RefColumns = append(table.ForeignKeys[last].RefColumns, refColumn)
	}
	return rows.Err()
}

func mysqlStrings(ctx context.Context, conn *sql.Conn, query string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []string{}
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}
