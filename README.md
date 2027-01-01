# go-sql-utils

A collection of Go utilities for working with SQL databases, providing utilities for SQLite connections, migrations, transactions, scheduled cleanup operations, and instrumentation.

```bash
go get github.com/italypaleale/go-sql-utils
```

## Packages

- **[migrations](#migrations)**: Database schema versioning for Postgres and SQLite, with concurrency support
- **[cleanup](#cleanup)**: Scheduled garbage collection for expired database records, optimized for concurrency in distributed systems
- **[sqlite](#sqlite)**: Helpers to open and configure SQLite connections safely using the `modernc.org/sqlite` driver
- **[transactions](#transactions)**: Transaction helpers with automatic rollback
- **[instrument](#instrument)**: OpenTelemetry tracing and optional query logging for SQL statements
- **adapter** (utility): Unified database interface for `database/sql` (`adapter/sql`) and `pgx` (`adapter/postgres`) drivers

---

## migrations

The migrations package manages database schema versioning with support for resumable migrations and concurrency safety. It is safe to run multiple instances of apps performing migrations concurrently.

Each migration is defined in a function written in Go. It can execute SQL statements and/or perform any other task related to database migrations.

### PostgreSQL

Supports Postgres using the [pgx v5](https://pkg.go.dev/github.com/jackc/pgx/v5) driver.

```go
import (
    "github.com/italypaleale/go-sql-utils/migrations"
    postgresmigrations "github.com/italypaleale/go-sql-utils/migrations/postgres"
)

m := postgresmigrations.Migrations{
    DB:                pool, // *pgxpool.Pool
    MetadataTableName: "schema_migrations",
    MetadataKey:       "version",
}

migrationFns := []migrations.MigrationFn{
    // Migration 1: Create users table
    func(ctx context.Context) error {
        _, err := pool.Exec(ctx, `
            CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                email TEXT NOT NULL UNIQUE,
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        `)
        return err
    },
    // Migration 2: Add name column
    func(ctx context.Context) error {
        _, err := pool.Exec(ctx, `ALTER TABLE users ADD COLUMN name TEXT`)
        return err
    },
}

err := m.Perform(ctx, migrationFns, logger)
```

### SQLite

Supports SQLite using the [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite) driver (does not require CGo)

```go
import (
    "github.com/italypaleale/go-sql-utils/migrations"
    sqlitemigrations "github.com/italypaleale/go-sql-utils/migrations/sqlite"
)

m := &sqlitemigrations.Migrations{
    Pool:              db, // *sql.DB
    MetadataTableName: "migrations",
    MetadataKey:       "version",
}

migrationFns := []migrations.MigrationFn{
    // Migration 1: Create users table
    func(ctx context.Context) error {
        _, err := m.GetConn().ExecContext(ctx, `
            CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE
            )
        `)
        return err
    },
}

err := m.Perform(ctx, migrationFns, logger)
```

All pending migrations run in a single exclusive transaction, so they must use the connection returned by `m.GetConn()`. Queries executed on `db` run outside of that transaction: writes fail because the database is locked, and with in-memory databases all queries block.

### Migration Workflow

1. Creates a metadata table (if not exists) to track the current migration level
2. Queries the current migration level from the database
3. Executes only pending migrations in order (if at level 2, starts from migration 3)
4. Updates the migration level after each successful migration
5. If a migration fails, on PostgreSQL the level remains at the last successful migration. On SQLite, all migrations performed in the same run are rolled back
6. On PostgreSQL, if the lock that prevents concurrent migrations is lost (for example, because its connection dropped), the process stops with an error before the next step

---

## cleanup

The cleanup package provides automated garbage collection for expired data in database tables, with support for distributed locking to coordinate between multiple processes.

### Usage

```go
import (
    "github.com/italypaleale/go-sql-utils/cleanup"
    sqladapter "github.com/italypaleale/go-sql-utils/adapter/sql"
)

gc, err := cleanup.ScheduleGarbageCollector(cleanup.GCOptions{
    Logger: slog.Default(),
    DB:     sqladapter.AdaptDatabaseSQLConn(db),

    // Run cleanup every hour
    CleanupInterval: 1 * time.Hour,

    // Optional: timeout for each cleanup query (default: 5 minutes)
    CleanupQueryTimeout: 5 * time.Minute,

    // Atomic update to track last cleanup time (for distributed coordination)
    // The argument is the minimum time that must have passed since the last cleanup, in milliseconds
    UpdateLastCleanupQuery: func(minElapsed any) (string, []any) {
        now := time.Now().UnixMilli()
        return `UPDATE metadata
                SET value = ?
                WHERE key = 'last_cleanup'
                AND ? - CAST(value AS INTEGER) > ?`,
            []any{now, now, minElapsed}
    },

    // Define cleanup queries for each table
    DeleteExpiredValuesQueries: map[string]cleanup.DeleteExpiredValuesQueryFn{
        "sessions": func() (string, func() []any) {
            return "DELETE FROM sessions WHERE expires_at < ?",
                func() []any { return []any{time.Now().Unix()} }
        },
        "tokens": func() (string, func() []any) {
            return "DELETE FROM tokens WHERE expires_at < ?",
                func() []any { return []any{time.Now().Unix()} }
        },
    },
})
if err != nil {
    return err
}
defer gc.Close()
```

Note: with the query above, the `last_cleanup` row must exist before the first cleanup, or the cleanup never runs. For example, create it in a migration:

```sql
INSERT INTO metadata (key, value) VALUES ('last_cleanup', '0') ON CONFLICT (key) DO NOTHING
```

### Cleanup Workflow

1. When `CleanupInterval > 0`, a background goroutine runs on a ticker
2. On each tick, it attempts to update the last cleanup time atomically
3. If the update succeeds (another process hasn't cleaned up recently), it executes all delete queries
4. The `UpdateLastCleanupQuery` provides distributed coordination - only one process will perform cleanup

### Manual Cleanup

You can trigger cleanup manually for testing:

```go
err := gc.CleanupExpired()
```

---

## sqlite

The sqlite package provides a small wrapper around the [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite) driver to open SQLite databases with sensible defaults.

### Connecting

```go
import (
    "log/slog"

    sqliteutils "github.com/italypaleale/go-sql-utils/sqlite"
)

db, err := sqliteutils.Connect(sqliteutils.ConnectOpts{
    ConnString: "data.db",
})
if err != nil {
    return err
}
defer db.Close()
```

The connection string can be a filesystem path such as `./data.db`, a `file:` URL, or an in-memory database such as `:memory:`.

### Default Behavior

- Normalizes the connection string for the `modernc.org/sqlite` driver
- Ensures the parent directory for file-backed databases exists
- Adds recommended SQLite parameters such as `_txlock=immediate`, a 2.5s busy timeout, `foreign_keys(1)`, and an appropriate journal mode
- Limits in-memory databases to one open connection so all operations share the same database state
- Tries to ensure SQLite has a writable temp directory, which is useful in containers with read-only root filesystems
- Logs a warning when the database appears to be stored on a networked filesystem (Linux only)

### Limiting the connection pool size

The connection string supports a custom `_maxconn` query parameter (not a native SQLite option) that sets the maximum number of open connections in the pool, e.g. `data.db?_maxconn=10`. A value that's zero or negative means the default (no limit) is used.  
This parameter is ignored for in-memory databases, which are always limited to 1 open connection.

---

## transactions

The transactions package provides helpers for executing database operations within transactions, with automatic rollback on error.

### With database/sql

```go
import sqltransactions "github.com/italypaleale/go-sql-utils/transactions/sql"

result, err := sqltransactions.ExecuteInTransaction(ctx, logger, db,
    func(ctx context.Context, tx *sql.Tx) (int64, error) {
        res, err := tx.ExecContext(ctx,
            "INSERT INTO users (name, email) VALUES (?, ?)",
            "Alice", "alice@example.com")
        if err != nil {
            return 0, err // Transaction will be rolled back
        }
        return res.LastInsertId()
    })
```

`ExecuteInReadOnlyTransaction` accepts the same arguments and begins a read-only transaction. With SQLite, it doesn't block writers, but the driver doesn't prevent the function from writing to the database.

### With pgx

The pgx package accepts an additional "timeout" parameter that is used to control the timeout for starting, committing and/or rolling back a transaction.

```go
import postgrestransactions "github.com/italypaleale/go-sql-utils/transactions/postgres"

user, err := postgrestransactions.ExecuteInTransaction(ctx, logger, pool, 30*time.Second,
    func(ctx context.Context, tx pgx.Tx) (*User, error) {
        var user User
        err := tx.QueryRow(ctx,
            "INSERT INTO users (name) VALUES ($1) RETURNING id, name",
            "Bob",
        ).Scan(&user.ID, &user.Name)
        if err != nil {
            return nil, err // Transaction will be rolled back
        }
        return &user, nil
    })
```

### With an adapter

The `transactions/adapter` package offers the same helper for connections adapted with `adapter/sql` or `adapter/postgres`. It accepts a "timeout" parameter too, which for `database/sql` applies to the entire transaction.

### Features

- **Generic return type**: Return any type from your transaction function
- **Automatic rollback**: If your function returns an error, the transaction is rolled back
- **Timeout support** (pgx): The timeout parameter applies to starting, committing, and rolling back the transaction, and not to the queries in it
- **Error logging**: Rollback errors are logged but don't override the original error

---

## instrument

The instrument packages provide [OpenTelemetry](https://opentelemetry.io) tracing and optional query logging for SQLite (via the modernc driver) and pgx PostgreSQL connections.

Spans are always emitted and are no-ops until the application configures an OpenTelemetry provider. Exact SQL text is attached to spans, while SQL text in logs is normalized to one line with consecutive whitespace condensed. Debug logs include SQL text when `QueryLog` is enabled and the configured logger accepts Debug records. Every SQL log also includes the source file and line of the query call as `code.file.path` and `code.line.number`.

Query parameters are excluded by default because they may contain sensitive values. Error messages can quote those values, so errors from queries, batches, and `COPY` are recorded with their type and code only, for example `*pgconn.PgError (SQLSTATE 23505)`. The error returned to the application is not changed. Set `IncludeParameters` to include parameters as `db.query.parameter.<name-or-position>` attributes in traces and in SQL logs that already include query text, and to record the full text of errors. Slow-query Warn logs omit both SQL text and parameters unless Debug query logging is active.

### SQLite (`instrument/sqlite`)

To open a SQLite database whose statements are traced:

```go
import (
    "github.com/italypaleale/go-sql-utils/instrument"
    sqliteinstrument "github.com/italypaleale/go-sql-utils/instrument/sqlite"
    sqliteutils "github.com/italypaleale/go-sql-utils/sqlite"
)

connector, err := sqliteutils.NewConnector(sqliteutils.ConnectOpts{
    ConnString: "data.db",
    Logger:     logger,
})
if err != nil {
    return err
}

db, err := sqliteinstrument.Open(connector, &instrument.Options{
	Log:               logger,                  // Logger for query logs (nil disables them)
	QueryLog:          true,                    // Log every statement with its duration as a debug log
	IncludeParameters: false,                   // Include bound values in traces and SQL text logs (default false)
	SlowThreshold:     250 * time.Millisecond,  // Log statements slower than this threshold as a warn
})
if err != nil {
    return err
}
defer db.Close()
```

### Postgres (`instrument/postgres`)

To attach a tracer to a `pgx` connection pool, covering queries, batches, `COPY`, prepares, connects, and pool acquisitions:

```go
import postgresinstrument "github.com/italypaleale/go-sql-utils/instrument/postgres"

cfg, err := pgxpool.ParseConfig(connString)
if err != nil {
    return err
}
// nil selects all instrumentation defaults
// Any existing tracer may be chained
cfg.ConnConfig.Tracer = postgresinstrument.NewTracer(nil, cfg.ConnConfig.Tracer)
pool, err := pgxpool.NewWithConfig(ctx, cfg)
```
