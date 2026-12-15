package connectors

import (
	"errors"
	"regexp"
	"strings"
)

// ErrMySQLNotRead é a instrução recusada antes de ir ao banco.
var ErrMySQLNotRead = errors.New("só leitura: a instrução precisa começar com SELECT, WITH, SHOW, DESCRIBE, DESC ou EXPLAIN")

// ErrMySQLExecutableComment recusa comentário executável (`/*! ... */`), que o
// MySQL roda como código e esconderia a instrução real do filtro.
var ErrMySQLExecutableComment = errors.New("comentário executável (/*! */) não é aceito")

// ErrMySQLIntoFile recusa SELECT ... INTO OUTFILE/DUMPFILE, que grava no disco
// do servidor do banco mesmo numa transação só leitura.
var ErrMySQLIntoFile = errors.New("SELECT ... INTO OUTFILE/DUMPFILE não é aceito")

var mysqlReadStarts = map[string]bool{
	"SELECT": true, "WITH": true, "SHOW": true, "DESCRIBE": true, "DESC": true, "EXPLAIN": true,
}

var (
	mysqlExecutableComment = regexp.MustCompile(`/\*[mM]?!`)
	mysqlIntoFile          = regexp.MustCompile(`(?i)\binto\s+(outfile|dumpfile)\b`)
	// Strings e comentários numa varredura só, da esquerda para a direita, como
	// o servidor lê: o que começa primeiro ganha.
	mysqlLexemes = regexp.MustCompile(`'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|` + "`(?:[^`]|``)*`" + `|/\*[\s\S]*?\*/|(?:--[ \t]|#)[^\n]*`)
)

// CheckMySQLRead é o cinto além do suspensório (plano 12): DDL faz commit
// implícito no MySQL mesmo dentro de transação READ ONLY, então o agente só
// envia instrução cujo primeiro token seja de leitura. A garantia principal
// continua sendo a transação só leitura e um usuário só com SELECT.
func CheckMySQLRead(sql string) error {
	if mysqlExecutableComment.MatchString(sql) {
		return ErrMySQLExecutableComment
	}
	// No texto cru: uma string com escape diferente (NO_BACKSLASH_ESCAPES) não
	// esconde o INTO OUTFILE. Falso positivo só com a frase dentro de literal.
	if mysqlIntoFile.MatchString(sql) {
		return ErrMySQLIntoFile
	}
	bare := mysqlLexemes.ReplaceAllStringFunc(sql, func(lexeme string) string {
		switch lexeme[0] {
		case '\'', '"', '`':
			return "''"
		default:
			return " "
		}
	})
	if !mysqlReadStarts[strings.ToUpper(firstWord(bare))] {
		return ErrMySQLNotRead
	}
	return nil
}

// firstWord é a primeira palavra (letras) do texto, sem espaços à esquerda.
func firstWord(text string) string {
	text = strings.TrimLeft(text, " \t\r\n\f\v")
	end := 0
	for end < len(text) {
		c := text[end]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			break
		}
		end++
	}
	return text[:end]
}
