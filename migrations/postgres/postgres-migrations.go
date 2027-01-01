// This code was adapted from https://github.com/dapr/components-contrib/blob/v1.14.6/
// Copyright (C) 2023 The Dapr Authors
// License: Apache2

package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	postgresadapter "github.com/italypaleale/go-sql-utils/adapter/postgres"
	"github.com/italypaleale/go-sql-utils/migrations"
)

// Migrations performs migrations for the database schema
type Migrations struct {
	DB                postgresadapter.PGXPoolConn
	MetadataTableName string
	MetadataKey       string
}

// Perform the required migrations
func (m Migrations) Perform(ctx context.Context, migrationFns []migrations.MigrationFn, logger *slog.Logger) (err error) {
	// Ensure the metadata table exists
	// This query uses an "IF NOT EXISTS" so it's safe to be created concurrently
	err = m.EnsureMetadataTable(ctx, logger)
	if err != nil {
		return fmt.Errorf("failed to ensure metadata table exists: %w", err)
	}

	// Normally, the way to acquire an exclusive lock in Postgres (commonly used for migrations by other frameworks too) is to use advisory locks
	// However, advisory locks aren't supported in all Postgres-compatible databases, for example CockroachDB
	// So, we're going to write a row in there (not using a transaction, as that causes a table-level lock to be created), ignoring duplicates
	const lockKey = "lock"
	logger.DebugContext(ctx, "Ensuring lock row exists in metadata table", slog.String("lockKey", lockKey))
	queryCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	_, err = m.DB.Exec(queryCtx, fmt.Sprintf("INSERT INTO %s (key, value) VALUES ($1, 'lock') ON CONFLICT (key) DO NOTHING", m.MetadataTableName), lockKey)
	cancel()
	if err != nil {
		return fmt.Errorf("failed to ensure lock row '%s' exists: %w", lockKey, err)
	}

	// Now, let's use a transaction on a row in the metadata table as a lock
	logger.DebugContext(ctx, "Starting transaction pre-migration")
	queryCtx, cancel = context.WithTimeout(ctx, 15*time.Second)
	tx, err := m.DB.Begin(queryCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	// Always rollback the transaction at the end to release the lock, since the value doesn't really matter
	// The rollback doesn't inherit ctx's cancellation, since migrations can fail precisely because ctx is done
	defer func() {
		logger.DebugContext(ctx, "Releasing migration lock")
		rollbackCtx, rollbackCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		rollbackErr := tx.Rollback(rollbackCtx)
		rollbackCancel()
		if rollbackErr != nil {
			// pgx closes a connection whose rollback failed, which ends the session and releases the lock with it
			err = errors.Join(err, fmt.Errorf("failed to release migration lock: %w", rollbackErr))
		}
	}()

	// The transaction that holds the lock is idle while migrations run on other connections, so the server must not end it because of a timeout
	// If this fails, migrations can still be performed, because the lock is verified before each step
	err = disableTransactionTimeouts(ctx, tx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to disable timeouts for the transaction that holds the migration lock", slog.Any("error", err))
	}

	// Now, perform a SELECT with FOR UPDATE to lock the row used for locking, and only that row
	// We use a long timeout here as this query may block
	logger.DebugContext(ctx, "Acquiring migration lock")
	queryCtx, cancel = context.WithTimeout(ctx, time.Minute)
	var lock string
	err = tx.QueryRow(queryCtx, fmt.Sprintf("SELECT value FROM %s WHERE key = $1 FOR UPDATE", m.MetadataTableName), lockKey).Scan(&lock)
	cancel()
	if err != nil {
		return fmt.Errorf("failed to acquire migration lock (row-level lock on key '%s'): %w", lockKey, err)
	}
	logger.DebugContext(ctx, "Migration lock acquired")

	return migrations.Migrate(ctx, postgresadapter.AdaptPgxConn(m.DB), migrations.MigrationOptions{
		// Yes, we are using fmt.Sprintf for adding a value in a query.
		// This comes from a constant hardcoded at development-time, and cannot be influenced by users. So, no risk of SQL injections here.
		GetVersionQuery: fmt.Sprintf(`SELECT value FROM %s WHERE key = '%s'`, m.MetadataTableName, m.MetadataKey),
		UpdateVersionQuery: func(version string) (string, any) {
			return fmt.Sprintf(`INSERT INTO %s (key, value) VALUES ('%s', $1) ON CONFLICT (key) DO UPDATE SET value = $1`, m.MetadataTableName, m.MetadataKey),
				version
		},
		VerifyLock: func(ctx context.Context) error {
			// The lock is held for as long as the transaction is open, so it's enough to check that the transaction can still execute queries
			verifyCtx, verifyCancel := context.WithTimeout(ctx, 15*time.Second)
			defer verifyCancel()
			_, rErr := tx.Exec(verifyCtx, "SELECT 1")
			return rErr
		},
		Migrations: migrationFns,
	}, logger)
}

// disableTransactionTimeouts disables the timeouts that make the server end a transaction that is idle or open for a long time
// The change applies to the current transaction only
func disableTransactionTimeouts(parentCtx context.Context, tx pgx.Tx) error {
	ctx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
	defer cancel()

	// An error would abort the whole transaction, so use a nested one (a savepoint) in case this isn't supported by a Postgres-compatible database
	return pgx.BeginFunc(ctx, tx, func(nested pgx.Tx) error {
		// Selecting from pg_settings skips the settings that the server doesn't have, such as transaction_timeout before Postgres 17
		_, err := nested.Exec(ctx, `SELECT set_config(name, '0', true) FROM pg_settings WHERE name IN ('idle_in_transaction_session_timeout', 'transaction_timeout')`)
		return err
	})
}

func (m Migrations) EnsureMetadataTable(ctx context.Context, logger *slog.Logger) (err error) {
	logger.InfoContext(ctx, "Creating metadata table", slog.String("table", m.MetadataTableName))
	// Add an "IF NOT EXISTS" in case another process is creating the same table at the same time
	// In the next step we'll acquire a lock so there won't be issues with concurrency
	// Note that this query can still fail when ran in parallel, with either error `23505` (UniqueViolation, e.g. on constraint `pg_type_typname_nsp_index`) or `42710` (DuplicateObject, "type already exists"), so we will just retry those up to 3 times
	for range 3 {
		_, err = m.DB.Exec(ctx, fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s (
				key text NOT NULL PRIMARY KEY,
				value text NOT NULL
			)`,
			m.MetadataTableName,
		))
		if err == nil {
			break
		}

		// If the error is not one that can occur from concurrent creation (23505 or 42710), abort
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		if !ok || (pgErr.Code != pgerrcode.UniqueViolation && pgErr.Code != pgerrcode.DuplicateObject) {
			return fmt.Errorf("failed to create metadata table: %w", err)
		}

		// Retry after a delay
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return fmt.Errorf("failed to create metadata table: %w", err)
	}
	return nil
}
