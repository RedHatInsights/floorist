package exporter

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type DBClient struct {
	pool *pgxpool.Pool
}

func NewDBClient(ctx context.Context, cfg *Config) (*DBClient, error) {
	sslMode := cfg.DatabaseSSLMode
	if sslMode == "" {
		sslMode = "disable"
		// In Clowder, ACG_CONFIG provides sslMode; respect PGSSLMODE env if set
		if v := os.Getenv("PGSSLMODE"); v != "" {
			sslMode = v
		} else if isClowderEnabled() {
			// Clowder databases typically require TLS; prior Python used libpq default (prefer) without forcing disable
			sslMode = "require"
		}
	}
	dsn := fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=%s", cfg.DatabaseUser, cfg.DatabasePass, cfg.DatabaseHost, cfg.DatabaseName, sslMode)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgx pool: %w", err)
	}
	return &DBClient{pool: pool}, nil
}

func (d *DBClient) Ping(ctx context.Context) error {
	return d.pool.Ping(ctx)
}

func (d *DBClient) Close(_ context.Context) {
	d.pool.Close()
}

func (d *DBClient) Query(ctx context.Context, sql string) (Rows, error) {
	rows, err := d.pool.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return &pgxRows{rows: rows}, nil
}

type pgxRows struct {
	rows interface {
		Next() bool
		Values() ([]any, error)
		Close()
		Err() error
		FieldDescriptions() []pgconn.FieldDescription
	}
}

func (r *pgxRows) Next() bool             { return r.rows.Next() }
func (r *pgxRows) Values() ([]any, error) { return r.rows.Values() }
func (r *pgxRows) Close()                 { r.rows.Close() }
func (r *pgxRows) Err() error             { return r.rows.Err() }
func (r *pgxRows) FieldDescriptions() []FieldDesc {
	fds := r.rows.FieldDescriptions()
	out := make([]FieldDesc, len(fds))
	for i, fd := range fds {
		out[i] = FieldDesc{Name: fd.Name, DataTypeOID: fd.DataTypeOID}
	}
	return out
}

func isClowderEnabled() bool {
	if v := os.Getenv("CLOWDER_ENABLED"); v == "true" || v == "1" {
		return true
	}
	if v := os.Getenv("ACG_CONFIG"); v != "" {
		return true
	}
	return false
}
