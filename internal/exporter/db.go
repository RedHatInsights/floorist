package exporter

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// defaultFetchSize is the number of rows fetched per round trip when the floorplan entry
// asks for a single object (chunksize 0). It bounds the memory used by one dump while
// keeping the number of round trips reasonable.
const defaultFetchSize = 10000

type DBClient struct {
	pool *pgxpool.Pool
}

// dsnFromConfig builds the connection string. net/url percent-encodes the user name and
// password, so a password containing '%', '#', '?', '/' or '@' no longer corrupts the
// connection string.
func dsnFromConfig(cfg *Config) (string, error) {
	if cfg.DatabaseHost == "" {
		return "", errors.New("database host is not configured")
	}
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.DatabaseUser, cfg.DatabasePass),
		Host:   cfg.DatabaseHost,
		Path:   "/" + cfg.DatabaseName,
	}
	// Only set sslmode when it is configured explicitly. Leaving it out keeps libpq's
	// default ("prefer": try TLS first, fall back to plaintext), which is what psycopg2
	// did; forcing "disable" silently downgraded every connection.
	if mode := strings.TrimSpace(cfg.DatabaseSSLMode); mode != "" {
		u.RawQuery = url.Values{"sslmode": {mode}}.Encode()
	}
	return u.String(), nil
}

func NewDBClient(ctx context.Context, cfg *Config) (*DBClient, error) {
	dsn, err := dsnFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("database config: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("database pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database connection: %w", err)
	}
	return &DBClient{pool: pool}, nil
}

func (d *DBClient) Ping(ctx context.Context) error {
	return d.pool.Ping(ctx)
}

func (d *DBClient) Close(_ context.Context) {
	d.pool.Close()
}

// Query opens a server-side cursor for query and returns an iterator over the result set.
// Rows are fetched fetchSize at a time, so memory use depends on the fetch size and not on
// the size of the result set. fetchSize <= 0 selects defaultFetchSize.
func (d *DBClient) Query(ctx context.Context, query string, fetchSize int) (Rows, error) {
	conn, err := d.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection: %w", err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	if fetchSize <= 0 {
		fetchSize = defaultFetchSize
	}
	cursor := "floorist_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	// DECLARE runs through the simple query protocol: the statement is not prepared, so
	// reporting SQL that the previous exporter accepted is not rejected on protocol
	// grounds, and the cursor lives for the whole dump.
	mrr := conn.Conn().PgConn().Exec(ctx, "DECLARE "+cursor+" NO SCROLL CURSOR FOR "+query)
	results, err := mrr.ReadAll()
	if err == nil && len(results) > 0 {
		err = results[0].Err
	}
	if err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		conn.Release()
		return nil, fmt.Errorf("declare cursor: %w", err)
	}

	r := &cursorRows{ctx: ctx, tx: tx, conn: conn, cursor: cursor, fetchSize: fetchSize}
	if err := r.fetch(); err != nil {
		r.err = err
		r.Close()
		return nil, err
	}
	return r, nil
}

// cursorRows iterates a server-side cursor in fixed size batches.
type cursorRows struct {
	ctx       context.Context
	tx        pgx.Tx
	conn      *pgxpool.Conn
	cursor    string
	fetchSize int

	fields []FieldDesc
	batch  [][]any
	idx    int
	done   bool
	closed bool
	err    error
}

// fetch pulls the next batch from the cursor. An empty batch means the cursor is
// exhausted.
func (r *cursorRows) fetch() error {
	if r.done {
		return nil
	}
	rows, err := r.tx.Query(r.ctx, "FETCH FORWARD "+strconv.Itoa(r.fetchSize)+" FROM "+r.cursor)
	if err != nil {
		return fmt.Errorf("fetch from cursor: %w", err)
	}
	defer rows.Close()

	if r.fields == nil {
		fds := rows.FieldDescriptions()
		r.fields = make([]FieldDesc, len(fds))
		for i := range fds {
			r.fields[i] = FieldDesc{Name: fds[i].Name, DataTypeOID: fds[i].DataTypeOID}
		}
	}
	r.batch = r.batch[:0]
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return fmt.Errorf("read row: %w", err)
		}
		r.batch = append(r.batch, vals)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("fetch from cursor: %w", err)
	}
	r.idx = 0
	if len(r.batch) == 0 {
		r.done = true
	}
	return nil
}

func (r *cursorRows) Next() bool {
	if r.closed || r.done {
		return false
	}
	if r.idx < len(r.batch) {
		r.idx++
		return true
	}
	if err := r.fetch(); err != nil {
		r.err = err
		return false
	}
	if r.done {
		return false
	}
	r.idx++
	return true
}

func (r *cursorRows) Values() ([]any, error) {
	if r.idx == 0 || r.idx > len(r.batch) {
		return nil, errors.New("Values called before Next")
	}
	return r.batch[r.idx-1], nil
}

func (r *cursorRows) FieldDescriptions() []FieldDesc {
	return r.fields
}

// Err reports the error that stopped iteration, if any.
func (r *cursorRows) Err() error {
	return r.err
}

// Close ends the transaction (releasing the cursor) and returns the connection to the
// pool. The dump only reads, so rolling back is the correct way to finish it.
func (r *cursorRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	_ = r.tx.Rollback(context.WithoutCancel(r.ctx))
	r.conn.Release()
}
