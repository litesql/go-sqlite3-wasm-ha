package sqliteha

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"

	"github.com/litesql/go-ha"
	sqlite3 "github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

type execQuerier interface {
	ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error)
	PrepareContext(ctx context.Context, query string) (driver.Stmt, error)
}

type SQLiteConn interface {
	Raw() *sqlite3.Conn
	execQuerier
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
}

type wasmConn struct {
	SQLiteConn
}

func (c wasmConn) Close() error {
	var err error
	for stmt := range c.Raw().Stmts() {
		err = errors.Join(err, stmt.Close())
	}
	return errors.Join(err, c.SQLiteConn.Close())
}

func (c wasmConn) Deserialize(b []byte, _ string) error {
	return fmt.Errorf("Not implemented")
}

func (c wasmConn) UnwrapSQLiteConn() driver.Conn {
	return c.SQLiteConn
}

type noHooksConnector struct {
	dsn string
	drv *sqlite3driver.SQLite
}

func (c *noHooksConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.drv.Open(c.dsn)
}

func (c *noHooksConnector) Driver() driver.Driver {
	return c.drv
}

type hooksAdapter struct {
	drv *sqlite3driver.SQLite
}

func (a *hooksAdapter) NoHooksConnector(dsn string) (driver.Connector, error) {
	return &noHooksConnector{dsn: dsn, drv: a.drv}, nil
}

func (a *hooksAdapter) WrapConn(c driver.Conn, _ *ha.Connector) (ha.SQLiteConn, error) {
	sqliteConn, ok := c.(SQLiteConn)
	if !ok {
		return nil, fmt.Errorf("connection does not implement SQLiteConn: %T", c)
	}
	return wasmConn{SQLiteConn: sqliteConn}, nil
}

func (a *hooksAdapter) EnableHooks(conn ha.SQLiteConn, cb ha.HookCallbacks) {
	sconn := conn.(wasmConn).SQLiteConn
	sconn.Raw().PreUpdateHook(func(d sqlite3.PreUpdateData) {
		if d.Table == ha.TwoPhaseCommitDecisionTable || d.Table == ha.OutboxTable || d.Table == ha.DefaultLWWTableName {
			return
		}
		if change, ok := getChange(&d); ok {
			cb.OnPreUpdate(change)
		}
	})
	sconn.Raw().CommitHook(func() bool {
		return cb.OnCommit() == nil
	})
	sconn.Raw().RollbackHook(cb.OnRollback)
}

func (a *hooksAdapter) DisableHooks(conn ha.SQLiteConn) {
	sconn := conn.(wasmConn).SQLiteConn
	sconn.Raw().PreUpdateHook(nil)
	sconn.Raw().CommitHook(nil)
	sconn.Raw().RollbackHook(nil)
}

func extractValue(v sqlite3.Value) any {
	switch v.Type() {
	case sqlite3.INTEGER:
		return v.Int64()
	case sqlite3.FLOAT:
		return v.Float()
	case sqlite3.TEXT:
		return v.Text()
	case sqlite3.BLOB:
		return v.Blob([]byte{})
	case sqlite3.NULL:
		return nil
	default:
		return v.Text()
	}
}

func getChange(d *sqlite3.PreUpdateData) (c ha.Change, ok bool) {
	ok = true
	c = ha.Change{
		Database: d.Schema,
		Table:    d.Table,
		OldRowID: d.OldRowID,
		NewRowID: d.NewRowID,
	}
	count := d.Count()
	switch d.Op {
	case sqlite3.AUTH_UPDATE:
		c.Operation = "UPDATE"
		c.OldValues = make([]any, count)
		c.NewValues = make([]any, count)
		for i := range count {
			oldValue, err := d.Old(i)
			if err != nil {
				slog.Error("failed to get preUpdateChange old value", "table", d.Table, "index", i, "error", err)
				continue
			}
			c.OldValues[i] = extractValue(oldValue)
			newValue, err := d.New(i)
			if err != nil {
				slog.Error("failed to get preUpdateChange new value", "table", d.Table, "index", i, "error", err)
				continue
			}
			c.NewValues[i] = extractValue(newValue)
		}
	case sqlite3.AUTH_INSERT:
		c.Operation = "INSERT"
		c.NewValues = make([]any, count)
		for i := range count {
			v, err := d.New(i)
			if err != nil {
				slog.Error("failed to get preUpdateChange new value", "table", d.Table, "index", i, "error", err)
				continue
			}
			c.NewValues[i] = extractValue(v)
		}
	case sqlite3.AUTH_DELETE:
		c.Operation = "DELETE"
		c.OldValues = make([]any, count)
		for i := range count {
			v, err := d.Old(i)
			if err != nil {
				slog.Error("failed to get preUpdateChange old value", "table", d.Table, "index", i, "error", err)
				continue
			}
			c.OldValues[i] = extractValue(v)
		}
	default:
		c.Operation = fmt.Sprintf("UNKNOWN - %d", d.Op)
	}

	return
}
