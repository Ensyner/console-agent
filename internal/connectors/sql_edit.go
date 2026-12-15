package connectors

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Limites da edição de células (escrita por edição no grid).
const (
	MaxEditRows       = 200
	MaxEditColumns    = 64
	MaxIdentifierLen  = 128
	MaxEditValueBytes = 1 << 20
	MaxEditBytes      = 4 << 20
	EditTimeout       = 5 * time.Second
	EditLockTimeout   = 3 * time.Second
)

var (
	ErrBadEdit       = errors.New("edição inválida")
	ErrBadIdentifier = errors.New("nome de tabela ou coluna inválido")
)

// Cell é uma coluna e o valor em texto. Nil é NULL.
type Cell struct {
	Column string
	Value  *string
}

// RowEdit troca colunas de uma linha achada pela chave primária original.
type RowEdit struct {
	Key []Cell
	Set []Cell
}

// EditRequest é o lote: uma tabela, várias linhas, uma transação.
type EditRequest struct {
	Schema string
	Table  string
	Rows   []RowEdit
}

// EditResult diz quantas linhas mudaram. Nunca devolve valores.
type EditResult struct {
	RowsAffected int   `json:"rowsAffected"`
	DurationMs   int64 `json:"durationMs"`
}

// RowError diz qual linha do lote não bateu: nada foi gravado.
type RowError struct {
	Row      int
	Affected int64
}

func (e RowError) Error() string {
	return fmt.Sprintf("linha %d do lote afetou %d linhas em vez de 1; nada foi gravado", e.Row, e.Affected)
}

// ParseEdits lê `schema`, `table` e `edits` ([{key: [{column, value}], set: [...]}])
// do input. Os valores chegam só na entrega ao agente (abertos do envelope).
func ParseEdits(input map[string]any) (EditRequest, error) {
	schema, _ := input["schema"].(string)
	table, _ := input["table"].(string)
	if schema != "" && !validIdentifier(schema) || !validIdentifier(table) {
		return EditRequest{}, ErrBadIdentifier
	}
	raw, ok := input["edits"].([]any)
	if !ok || len(raw) == 0 || len(raw) > MaxEditRows {
		return EditRequest{}, ErrBadEdit
	}
	out := EditRequest{Schema: schema, Table: table, Rows: make([]RowEdit, 0, len(raw))}
	size := 0
	for _, item := range raw {
		entry, ok := item.(map[string]any)
		if !ok {
			return EditRequest{}, ErrBadEdit
		}
		key, keySize, err := parseCells(entry["key"], false)
		if err != nil {
			return EditRequest{}, err
		}
		set, setSize, err := parseCells(entry["set"], true)
		if err != nil {
			return EditRequest{}, err
		}
		for _, cell := range set {
			if hasColumn(key, cell.Column) {
				return EditRequest{}, fmt.Errorf("%w: a chave primária não é editável", ErrBadEdit)
			}
		}
		size += keySize + setSize
		if size > MaxEditBytes {
			return EditRequest{}, ErrBadEdit
		}
		out.Rows = append(out.Rows, RowEdit{Key: key, Set: set})
	}
	return out, nil
}

func parseCells(value any, nullable bool) ([]Cell, int, error) {
	list, ok := value.([]any)
	if !ok || len(list) == 0 || len(list) > MaxEditColumns {
		return nil, 0, ErrBadEdit
	}
	cells := make([]Cell, 0, len(list))
	size := 0
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			return nil, 0, ErrBadEdit
		}
		column, _ := entry["column"].(string)
		if !validIdentifier(column) || hasColumn(cells, column) {
			return nil, 0, ErrBadIdentifier
		}
		cell := Cell{Column: column}
		switch v := entry["value"].(type) {
		case nil:
			if !nullable {
				return nil, 0, fmt.Errorf("%w: chave primária sem valor", ErrBadEdit)
			}
		case string:
			if len(v) > MaxEditValueBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
				return nil, 0, ErrBadEdit
			}
			text := v
			cell.Value = &text
			size += len(v)
		default:
			return nil, 0, ErrBadEdit
		}
		cells = append(cells, cell)
	}
	return cells, size, nil
}

func hasColumn(cells []Cell, column string) bool {
	for _, cell := range cells {
		if cell.Column == column {
			return true
		}
	}
	return false
}

// validIdentifier aceita qualquer nome que o banco aceite, menos NUL e texto
// inválido. A proteção contra injeção é a citação, não esta checagem.
func validIdentifier(name string) bool {
	return name != "" && len(name) <= MaxIdentifierLen && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// quotePostgres cita com aspas duplas, dobrando as internas.
func quotePostgres(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quoteMySQL cita com crase, dobrando as internas.
func quoteMySQL(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// buildUpdate monta `UPDATE alvo SET c = p1 ... WHERE k = pN AND ...`. Só os
// nomes entram no texto, citados; todo valor vai como parâmetro.
func buildUpdate(req EditRequest, row RowEdit, quote func(string) string, placeholder func(int) string) (string, []*string) {
	target := quote(req.Table)
	if req.Schema != "" {
		target = quote(req.Schema) + "." + target
	}
	args := make([]*string, 0, len(row.Set)+len(row.Key))
	sets := make([]string, 0, len(row.Set))
	for _, cell := range row.Set {
		args = append(args, cell.Value)
		sets = append(sets, quote(cell.Column)+" = "+placeholder(len(args)))
	}
	where := make([]string, 0, len(row.Key))
	for _, cell := range row.Key {
		args = append(args, cell.Value)
		where = append(where, quote(cell.Column)+" = "+placeholder(len(args)))
	}
	return "UPDATE " + target + " SET " + strings.Join(sets, ", ") + " WHERE " + strings.Join(where, " AND "), args
}
