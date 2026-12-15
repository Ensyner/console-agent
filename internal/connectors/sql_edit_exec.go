package connectors

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
)

// EditPostgres aplica o lote numa transação só. Cada UPDATE precisa afetar
// exatamente 1 linha; senão ROLLBACK de tudo. Valores vão em texto sem tipo
// declarado: o Postgres infere o tipo pela coluna (número, json, data...).
func EditPostgres(ctx context.Context, t Target, req EditRequest) (EditResult, error) {
	ctx, cancel := context.WithTimeout(ctx, EditTimeout*time.Duration(len(req.Rows)+1)+ConnectTimeout)
	defer cancel()
	conn, err := connectPostgres(ctx, t)
	if err != nil {
		return EditResult{}, err
	}
	defer conn.Close(context.Background())
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadWrite})
	if err != nil {
		return EditResult{}, err
	}
	defer tx.Rollback(context.Background())
	for _, statement := range []string{
		fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", EditTimeout.Milliseconds()),
		fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", EditLockTimeout.Milliseconds()),
		"SET LOCAL idle_in_transaction_session_timeout = '30s'",
	} {
		if _, err := execOne(ctx, conn, statement); err != nil {
			return EditResult{}, err
		}
	}
	started := time.Now()
	placeholder := func(n int) string { return fmt.Sprintf("$%d", n) }
	for index, row := range req.Rows {
		text, args := buildUpdate(req, row, quotePostgres, placeholder)
		values := make([][]byte, len(args))
		for i, arg := range args {
			if arg != nil {
				values[i] = []byte(*arg)
			}
		}
		result := conn.PgConn().ExecParams(ctx, text, values, nil, nil, nil).Read()
		if result.Err != nil {
			return EditResult{}, fmt.Errorf("linha %d do lote: %w", index+1, result.Err)
		}
		if affected := result.CommandTag.RowsAffected(); affected != 1 {
			return EditResult{}, RowError{Row: index + 1, Affected: affected}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return EditResult{}, err
	}
	return EditResult{RowsAffected: len(req.Rows), DurationMs: time.Since(started).Milliseconds()}, nil
}

// EditMySQL faz o mesmo no MySQL/MariaDB. CLIENT_FOUND_ROWS faz o servidor
// contar linhas achadas, não só as que mudaram: valor igual ainda conta 1.
func EditMySQL(ctx context.Context, t Target, req EditRequest) (EditResult, error) {
	ctx, cancel := context.WithTimeout(ctx, EditTimeout*time.Duration(len(req.Rows)+1)+ConnectTimeout)
	defer cancel()
	config := mysqlConfig(t)
	config.ClientFoundRows = true
	session, err := openMySQLWith(ctx, config)
	if err != nil {
		return EditResult{}, err
	}
	defer session.close()
	limit := fmt.Sprintf("SET SESSION max_execution_time = %d", EditTimeout.Milliseconds())
	if session.mariaDB {
		limit = fmt.Sprintf("SET SESSION max_statement_time = %d", int(EditTimeout.Seconds()))
	}
	for _, statement := range []string{
		limit,
		fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", int(EditLockTimeout.Seconds())),
		"START TRANSACTION READ WRITE",
	} {
		if _, err := session.conn.ExecContext(ctx, statement); err != nil {
			return EditResult{}, err
		}
	}
	committed := false
	defer func() {
		if !committed {
			session.rollback()
		}
	}()
	// O max_execution_time do MySQL só vale para SELECT: no prazo ou no
	// cancelamento, o KILL QUERY para o UPDATE no servidor.
	stop := session.killOnDone(ctx)
	defer stop()
	started := time.Now()
	placeholder := func(int) string { return "?" }
	for index, row := range req.Rows {
		text, args := buildUpdate(req, row, quoteMySQL, placeholder)
		values := make([]any, len(args))
		for i, arg := range args {
			if arg != nil {
				values[i] = *arg
			}
		}
		result, err := session.conn.ExecContext(ctx, text+" LIMIT 2", values...)
		if err != nil {
			return EditResult{}, fmt.Errorf("linha %d do lote: %w", index+1, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return EditResult{}, err
		}
		if affected != 1 {
			return EditResult{}, RowError{Row: index + 1, Affected: affected}
		}
	}
	if _, err := session.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return EditResult{}, err
	}
	committed = true
	return EditResult{RowsAffected: len(req.Rows), DurationMs: time.Since(started).Milliseconds()}, nil
}

// openMySQLWith abre a sessão com uma configuração já ajustada.
func openMySQLWith(ctx context.Context, config *mysql.Config) (*mysqlSession, error) {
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

// killOnDone manda KILL QUERY no cancelamento e também no prazo.
func (s *mysqlSession) killOnDone(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	go func() {
		select {
		case <-done:
		case <-ctx.Done():
			s.kill()
		}
	}()
	return func() { close(done) }
}
