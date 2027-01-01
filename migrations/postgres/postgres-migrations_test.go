package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	postgresadapter "github.com/italypaleale/go-sql-utils/adapter/postgres"
	"github.com/italypaleale/go-sql-utils/migrations"
)

func getTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()

	connStr := os.Getenv("POSTGRES_TEST_DB")
	if connStr == "" {
		t.Skip("POSTGRES_TEST_DB environment variable not set")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(t, err)

	// Some tests (e.g. TestMigrations_Perform_ConcurrentSafety) run several migrations concurrently on a single pool
	// Each concurrent migration holds one connection for the lock-holding transaction while also using a second connection to read/write the migration level, so the pool must be large enough to satisfy all of them at once
	// pgxpool's default MaxConns is max(4, NumCPU), which can be too small on CI runners and lead to a connection-starvation deadlock, so we ensure the pool has a comfortable number of connections here
	if cfg.MaxConns < 20 {
		cfg.MaxConns = 20
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)

	// Verify connection
	err = pool.Ping(ctx)
	require.NoError(t, err)

	return pool
}

func cleanupTestTable(t *testing.T, pool *pgxpool.Pool, tableName string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, _ = pool.Exec(ctx, "DROP TABLE IF EXISTS "+tableName)
}

func TestMigrations_Perform(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_perform"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	var migrationRan bool
	migrationFns := []migrations.MigrationFn{
		func(ctx context.Context) error {
			migrationRan = true
			return nil
		},
	}

	err := m.Perform(t.Context(), migrationFns, logger)
	require.NoError(t, err)
	assert.True(t, migrationRan, "migration function should have been called")

	// Verify migration level was updated
	var level string
	err = pool.
		QueryRow(t.Context(), fmt.Sprintf("SELECT value FROM %s WHERE key = $1", tableName), "migration_level").
		Scan(&level)
	require.NoError(t, err)
	assert.Equal(t, "1", level)
}

func TestMigrations_Perform_MultipleMigrations(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_multi"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	executionOrder := []int{}
	migrationFns := []migrations.MigrationFn{
		func(ctx context.Context) error {
			executionOrder = append(executionOrder, 1)
			return nil
		},
		func(ctx context.Context) error {
			executionOrder = append(executionOrder, 2)
			return nil
		},
		func(ctx context.Context) error {
			executionOrder = append(executionOrder, 3)
			return nil
		},
	}

	err := m.Perform(t.Context(), migrationFns, logger)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2, 3}, executionOrder)

	// Verify final migration level
	var level string
	err = pool.QueryRow(t.Context(), fmt.Sprintf("SELECT value FROM %s WHERE key = $1", tableName), "migration_level").Scan(&level)
	require.NoError(t, err)
	assert.Equal(t, "3", level)
}

func TestMigrations_Perform_ResumesFromLevel(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_resume"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	// Run first migration
	var firstMigrationRan bool
	err := m.Perform(t.Context(), []migrations.MigrationFn{
		func(ctx context.Context) error {
			firstMigrationRan = true
			return nil
		},
	}, logger)
	require.NoError(t, err)
	require.True(t, firstMigrationRan)

	// Now run with more migrations - only new ones should run
	var secondMigrationRan, thirdMigrationRan bool
	err = m.Perform(t.Context(), []migrations.MigrationFn{
		func(ctx context.Context) error {
			t.Error("first migration should not run again")
			return nil
		},
		func(ctx context.Context) error {
			secondMigrationRan = true
			return nil
		},
		func(ctx context.Context) error {
			thirdMigrationRan = true
			return nil
		},
	}, logger)
	require.NoError(t, err)
	require.True(t, secondMigrationRan)
	require.True(t, thirdMigrationRan)

	// Verify final migration level
	var level string
	err = pool.
		QueryRow(t.Context(), fmt.Sprintf("SELECT value FROM %s WHERE key = $1", tableName), "migration_level").
		Scan(&level)
	require.NoError(t, err)
	assert.Equal(t, "3", level)
}

func TestMigrations_Perform_MigrationError(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_error"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	expectedErr := errors.New("migration failed")
	migrationFns := []migrations.MigrationFn{
		func(ctx context.Context) error {
			return expectedErr
		},
	}

	err := m.Perform(t.Context(), migrationFns, logger)
	require.Error(t, err)
	require.ErrorIs(t, err, expectedErr)
}

func TestMigrations_Perform_CanceledContext(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_canceled"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	// The migration cancels the context, so updating the migration level fails and the lock has to be released with a canceled context
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := m.Perform(ctx, []migrations.MigrationFn{
		func(ctx context.Context) error {
			cancel()
			return nil
		},
	}, logger)
	require.ErrorIs(t, err, context.Canceled)

	// The lock was released, so the migrations can run again without waiting for it
	runCtx, runCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer runCancel()
	var ran bool
	err = m.Perform(runCtx, []migrations.MigrationFn{
		func(ctx context.Context) error {
			ran = true
			return nil
		},
	}, logger)
	require.NoError(t, err)
	assert.True(t, ran)
}

func TestMigrations_Perform_NoMigrations(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_empty"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	err := m.Perform(t.Context(), []migrations.MigrationFn{}, logger)
	require.NoError(t, err)
}

func TestMigrations_EnsureMetadataTable(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_ensure_metadata"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	err := m.EnsureMetadataTable(t.Context(), logger)
	require.NoError(t, err)

	// Verify table was created by inserting a row
	_, err = pool.Exec(t.Context(), fmt.Sprintf("INSERT INTO %s (key, value) VALUES ($1, $2)", tableName), "test_key", "test_value")
	require.NoError(t, err)

	var value string
	err = pool.QueryRow(t.Context(), fmt.Sprintf("SELECT value FROM %s WHERE key = $1", tableName), "test_key").Scan(&value)
	require.NoError(t, err)
	assert.Equal(t, "test_value", value)
}

func TestMigrations_EnsureMetadataTable_Idempotent(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_ensure_metadata_idempotent"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	// Call EnsureMetadataTable multiple times in parallel - should not error
	var wg sync.WaitGroup
	errs := make([]error, 5)

	for i := range 5 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = m.EnsureMetadataTable(t.Context(), logger)
		}(i)
	}

	wg.Wait()

	for i, err := range errs {
		require.NoError(t, err, "goroutine %d should not error", i)
	}
}

func TestMigrations_Perform_CreatesTables(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_creates_tables"
	const testTableName = "test_user_table"
	cleanupTestTable(t, pool, tableName)
	cleanupTestTable(t, pool, testTableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })
	t.Cleanup(func() { cleanupTestTable(t, pool, testTableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	m := Migrations{
		DB:                pool,
		MetadataTableName: tableName,
		MetadataKey:       "migration_level",
	}

	migrationFns := []migrations.MigrationFn{
		func(ctx context.Context) error {
			_, err := pool.Exec(ctx, fmt.Sprintf(`
				CREATE TABLE IF NOT EXISTS %s (
					id SERIAL PRIMARY KEY,
					name TEXT NOT NULL
				)
			`, testTableName))
			return err
		},
	}

	err := m.Perform(t.Context(), migrationFns, logger)
	require.NoError(t, err)

	// Verify the table was created
	_, err = pool.Exec(t.Context(), fmt.Sprintf("INSERT INTO %s (name) VALUES ($1)", testTableName), "test_name")
	require.NoError(t, err)
}

func TestMigrations_Perform_ConcurrentSafety(t *testing.T) {
	pool := getTestDB(t)
	t.Cleanup(func() { pool.Close() })

	const tableName = "test_metadata_concurrent"
	cleanupTestTable(t, pool, tableName)
	t.Cleanup(func() { cleanupTestTable(t, pool, tableName) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	const numGoroutines = 5
	executionCount := &atomic.Int32{}
	var wg sync.WaitGroup

	migrationFns := []migrations.MigrationFn{
		func(ctx context.Context) error {
			// Atomically increment the counter to track how many times the migration actually ran
			executionCount.Add(1)
			return nil
		},
	}

	// Launch multiple goroutines to perform migrations concurrently
	wg.Add(numGoroutines)
	errs := make([]error, numGoroutines)

	for i := range numGoroutines {
		go func(idx int) {
			defer wg.Done()

			m := Migrations{
				DB:                pool,
				MetadataTableName: tableName,
				MetadataKey:       "migration_level",
			}

			errs[idx] = m.Perform(t.Context(), migrationFns, logger)
		}(i)
	}

	wg.Wait()

	// All goroutines should complete without error
	for i, err := range errs {
		require.NoError(t, err, "goroutine %d should not error", i)
	}

	// The migration should have been executed exactly once due to the row-level lock
	assert.Equal(t, int32(1), executionCount.Load(), "migration should execute exactly once")

	// Verify the migration level is correct
	var level string
	err := pool.
		QueryRow(t.Context(), fmt.Sprintf("SELECT value FROM %s WHERE key = $1", tableName), "migration_level").
		Scan(&level)
	require.NoError(t, err)
	assert.Equal(t, "1", level)
}

type fakeRow struct {
	value string
	err   error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}

	value, ok := dest[0].(*string)
	if !ok {
		return fmt.Errorf("unsupported destination %T", dest[0])
	}
	*value = r.value
	return nil
}

// fakePool is a pool whose metadata table has no migration level
type fakePool struct {
	postgresadapter.PGXPoolConn

	lockTx *fakeLockTx
	execs  []string
}

func (p *fakePool) Begin(context.Context) (pgx.Tx, error) {
	return p.lockTx, nil
}

func (p *fakePool) Exec(_ context.Context, query string, _ ...any) (pgconn.CommandTag, error) {
	p.execs = append(p.execs, query)
	return pgconn.CommandTag{}, nil
}

func (p *fakePool) QueryRow(context.Context, string, ...any) pgx.Row {
	return fakeRow{err: pgx.ErrNoRows}
}

// fakeLockTx is the transaction that holds the lock, and records what is executed in it
type fakeLockTx struct {
	pgx.Tx

	events []string
	// Returns the error for a query, if any
	onExec func(query string) error
}

func (tx *fakeLockTx) Exec(_ context.Context, query string, _ ...any) (pgconn.CommandTag, error) {
	tx.events = append(tx.events, query)
	if tx.onExec == nil {
		return pgconn.CommandTag{}, nil
	}
	return pgconn.CommandTag{}, tx.onExec(query)
}

func (tx *fakeLockTx) QueryRow(_ context.Context, query string, _ ...any) pgx.Row {
	tx.events = append(tx.events, query)
	return fakeRow{value: "lock"}
}

func (tx *fakeLockTx) Begin(context.Context) (pgx.Tx, error) {
	tx.events = append(tx.events, "savepoint")
	return &fakeSavepoint{fakeLockTx: tx}, nil
}

func (tx *fakeLockTx) Rollback(context.Context) error {
	tx.events = append(tx.events, "rollback")
	return nil
}

type fakeSavepoint struct {
	*fakeLockTx

	closed bool
}

func (sp *fakeSavepoint) Commit(context.Context) error {
	sp.closed = true
	sp.events = append(sp.events, "release savepoint")
	return nil
}

func (sp *fakeSavepoint) Rollback(context.Context) error {
	if sp.closed {
		return pgx.ErrTxClosed
	}
	sp.closed = true
	sp.events = append(sp.events, "rollback to savepoint")
	return nil
}

func TestMigrations_Perform_DisablesLockTimeouts(t *testing.T) {
	// Returns the position of the first event that contains the given text
	indexOf := func(t *testing.T, events []string, text string) int {
		t.Helper()
		for i, event := range events {
			if strings.Contains(event, text) {
				return i
			}
		}
		require.Failf(t, "event not found", "%q in %v", text, events)
		return -1
	}

	perform := func(t *testing.T, tx *fakeLockTx) {
		t.Helper()
		ran := false
		err := Migrations{DB: &fakePool{lockTx: tx}, MetadataTableName: "metadata", MetadataKey: "level"}.
			Perform(t.Context(), []migrations.MigrationFn{
				func(ctx context.Context) error {
					ran = true
					return nil
				},
			}, slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		assert.True(t, ran)
	}

	t.Run("before acquiring the lock", func(t *testing.T) {
		tx := &fakeLockTx{}
		perform(t, tx)

		assert.Less(t, indexOf(t, tx.events, "idle_in_transaction_session_timeout"), indexOf(t, tx.events, "FOR UPDATE"))
		assert.Less(t, indexOf(t, tx.events, "release savepoint"), indexOf(t, tx.events, "FOR UPDATE"))
		assert.NotContains(t, tx.events, "rollback to savepoint")
	})

	t.Run("failures do not abort the migration", func(t *testing.T) {
		tx := &fakeLockTx{
			onExec: func(query string) error {
				if strings.Contains(query, "set_config") {
					return errors.New("not supported")
				}
				return nil
			},
		}
		perform(t, tx)

		// Without this, all other queries in the transaction would fail
		assert.Less(t, indexOf(t, tx.events, "rollback to savepoint"), indexOf(t, tx.events, "FOR UPDATE"))
	})
}

func TestMigrations_Perform_StopsWhenLockIsLost(t *testing.T) {
	errConnClosed := errors.New("conn closed")
	lockLost := false
	tx := &fakeLockTx{
		onExec: func(string) error {
			if lockLost {
				return errConnClosed
			}
			return nil
		},
	}
	pool := &fakePool{lockTx: tx}

	err := Migrations{DB: pool, MetadataTableName: "metadata", MetadataKey: "level"}.
		Perform(t.Context(), []migrations.MigrationFn{
			func(ctx context.Context) error {
				lockLost = true
				return nil
			},
			func(ctx context.Context) error {
				t.Error("second migration must not run without the lock")
				return nil
			},
		}, slog.New(slog.DiscardHandler))
	require.ErrorIs(t, err, errConnClosed)
	require.ErrorContains(t, err, "migration lock")

	// The migration level must not be updated, as another process could have changed it
	for _, query := range pool.execs {
		assert.NotContains(t, query, "DO UPDATE SET value")
	}
}

// getTestDBWithParams returns a pool whose connections are created with the given parameters
func getTestDBWithParams(t *testing.T, params map[string]string) *pgxpool.Pool {
	t.Helper()

	base := getTestDB(t)
	cfg := base.Config()
	base.Close()

	maps.Copy(cfg.ConnConfig.RuntimeParams, params)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

func TestMigrations_Perform_LongerThanIdleTimeout(t *testing.T) {
	pool := getTestDBWithParams(t, map[string]string{"idle_in_transaction_session_timeout": "500ms"})

	const tableName = "test_metadata_idle_timeout"
	cleanupTestTable(t, pool, tableName)

	err := Migrations{DB: pool, MetadataTableName: tableName, MetadataKey: "migration_level"}.
		Perform(t.Context(), []migrations.MigrationFn{
			func(ctx context.Context) error {
				// Without disabling the timeout, the server closes the connection that holds the lock
				time.Sleep(1500 * time.Millisecond)
				return nil
			},
		}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)

	_, err = pool.Exec(t.Context(), "DROP TABLE "+tableName)
	require.NoError(t, err)
}

func TestMigrations_Perform_LockConnectionTerminated(t *testing.T) {
	// The application name is unique to this test, so that connections from other tests are not terminated
	const appName = "test_migrations_lock_terminated"
	pool := getTestDBWithParams(t, map[string]string{"application_name": appName})

	const tableName = "test_metadata_lock_terminated"
	cleanupTestTable(t, pool, tableName)

	err := Migrations{DB: pool, MetadataTableName: tableName, MetadataKey: "migration_level"}.
		Perform(t.Context(), []migrations.MigrationFn{
			func(ctx context.Context) error {
				// While migrations run, only the connection that holds the lock is idle in a transaction
				var terminated int
				rErr := pool.
					QueryRow(ctx, "SELECT COUNT(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle in transaction'", appName).
					Scan(&terminated)
				if rErr != nil {
					return rErr
				}
				if terminated != 1 {
					return fmt.Errorf("expected to terminate 1 connection, but got %d", terminated)
				}
				return nil
			},
			func(ctx context.Context) error {
				t.Error("second migration must not run without the lock")
				return nil
			},
		}, slog.New(slog.DiscardHandler))
	require.ErrorContains(t, err, "failed to verify that the migration lock is still held")

	// The migration level was not updated
	var count int
	err = pool.
		QueryRow(t.Context(), fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE key = $1", tableName), "migration_level").
		Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 0, count)

	_, err = pool.Exec(t.Context(), "DROP TABLE "+tableName)
	require.NoError(t, err)
}
