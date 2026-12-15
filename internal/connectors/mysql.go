package connectors

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// mysqlSession é uma conexão só, com o id do servidor para o KILL QUERY.
type mysqlSession struct {
	config  *mysql.Config
	db      *sql.DB
	conn    *sql.Conn
	id      int64
	mariaDB bool
	version string
}

// mysqlConfig monta o DSN só com o alvo fixo. multiStatements fica desligado
// (padrão): mais de uma instrução no mesmo texto é erro de sintaxe no servidor.
func mysqlConfig(t Target) *mysql.Config {
	config := mysql.NewConfig()
	config.Net = "tcp"
	config.Addr = t.Address()
	config.User = t.Username
	config.Passwd = t.Secret
	config.DBName = t.Database
	config.Timeout = ConnectTimeout
	config.MultiStatements = false
	config.AllowAllFiles = false
	config.AllowCleartextPasswords = false
	config.InterpolateParams = false
	config.ConnectionAttributes = "program_name:console-agent"
	if t.TLS {
		config.TLS = &tls.Config{ServerName: t.Host, MinVersion: tls.VersionTLS12}
	}
	return config
}

func openMySQL(ctx context.Context, t Target) (*mysqlSession, error) {
	config := mysqlConfig(t)
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	session := &mysqlSession{config: config, db: db, conn: conn}
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID(), VERSION()").Scan(&session.id, &session.version); err != nil {
		session.close()
		return nil, err
	}
	session.mariaDB = strings.Contains(strings.ToLower(session.version), "mariadb")
	return session, nil
}

func (s *mysqlSession) close() {
	_ = s.conn.Close()
	_ = s.db.Close()
}

// beginReadOnly: sessão e transação só leitura, prazo por instrução e espera
// de lock curta. O ROLLBACK fica com quem chamou.
func (s *mysqlSession) beginReadOnly(ctx context.Context) error {
	limit := fmt.Sprintf("SET SESSION max_execution_time = %d", StatementTimeout.Milliseconds())
	if s.mariaDB {
		limit = fmt.Sprintf("SET SESSION max_statement_time = %d", int(StatementTimeout.Seconds()))
	}
	for _, statement := range []string{
		limit,
		"SET SESSION innodb_lock_wait_timeout = 5",
		"SET SESSION TRANSACTION READ ONLY",
		"START TRANSACTION READ ONLY",
	} {
		if _, err := s.conn.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func (s *mysqlSession) rollback() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.conn.ExecContext(ctx, "ROLLBACK")
}

// killOnCancel: se quem pediu cancelar (não o prazo), abre outra conexão e
// manda KILL QUERY. Fechar o socket não para a instrução no servidor.
func (s *mysqlSession) killOnCancel(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	go func() {
		select {
		case <-done:
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				s.kill()
			}
		}
	}()
	return func() { close(done) }
}

func (s *mysqlSession) kill() {
	ctx, cancel := context.WithTimeout(context.Background(), ConnectTimeout)
	defer cancel()
	connector, err := mysql.NewConnector(s.config)
	if err != nil {
		return
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	_, _ = db.ExecContext(ctx, fmt.Sprintf("KILL QUERY %d", s.id))
}

// PingMySQL conecta e lê a versão.
func PingMySQL(ctx context.Context, t Target) (PingResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	session, err := openMySQL(ctx, t)
	if err != nil {
		return PingResult{}, err
	}
	defer session.close()
	return PingResult{Version: mysqlVersionLabel(session.version), LatencyMs: time.Since(started).Milliseconds()}, nil
}

// "8.0.36" vira "MySQL 8.0.36"; "11.4.2-MariaDB-ubu2404" vira "MariaDB 11.4.2".
func mysqlVersionLabel(version string) string {
	number, _, _ := strings.Cut(version, "-")
	if strings.Contains(strings.ToLower(version), "mariadb") {
		return "MariaDB " + number
	}
	return "MySQL " + number
}

// QueryMySQL roda uma instrução de leitura (plano 12): filtro do primeiro
// token, transação READ ONLY, prazo do servidor, ROLLBACK sempre e leitura em
// fluxo até o limite.
func QueryMySQL(ctx context.Context, t Target, req QueryRequest) (QueryResult, error) {
	if err := CheckMySQLRead(req.SQL); err != nil {
		return QueryResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, StatementTimeout+ConnectTimeout+5*time.Second)
	defer cancel()
	session, err := openMySQL(ctx, t)
	if err != nil {
		return QueryResult{}, err
	}
	defer session.close()
	if err := session.beginReadOnly(ctx); err != nil {
		return QueryResult{}, err
	}
	defer session.rollback()
	stop := session.killOnCancel(ctx)
	defer stop()

	text, maxRows := req.SQL, req.Limit
	if req.Explain {
		text, maxRows = "EXPLAIN "+req.SQL, MaxExplainRows
	}
	started := time.Now()
	out, err := readMySQLRows(ctx, session.conn, text, maxRows)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return QueryResult{}, context.Canceled
		}
		return QueryResult{}, err
	}
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// readMySQLRows lê no máximo maxRows (+1 para saber se cortou). Ao passar do
// limite, cancela a leitura: o driver fecha o socket em vez de drenar o resto.
func readMySQLRows(ctx context.Context, conn *sql.Conn, text string, maxRows int) (QueryResult, error) {
	readCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	rows, err := conn.QueryContext(readCtx, text)
	if err != nil {
		return QueryResult{}, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return QueryResult{}, err
	}
	out := QueryResult{Columns: make([]Column, 0, len(types)), Rows: [][]*string{}}
	for _, column := range types {
		out.Columns = append(out.Columns, Column{Name: column.Name(), Type: strings.ToLower(column.DatabaseTypeName())})
	}
	raw := make([]sql.RawBytes, len(types))
	targets := make([]any, len(types))
	for index := range raw {
		targets[index] = &raw[index]
	}
	size := 0
	for rows.Next() {
		if len(out.Rows) >= maxRows || size > MaxResultBytes {
			out.Truncated = true
			stopReading()
			break
		}
		if err := rows.Scan(targets...); err != nil {
			return QueryResult{}, err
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
	if err := rows.Err(); err != nil && !out.Truncated {
		return QueryResult{}, err
	}
	out.RowCount = len(out.Rows)
	return out, nil
}
