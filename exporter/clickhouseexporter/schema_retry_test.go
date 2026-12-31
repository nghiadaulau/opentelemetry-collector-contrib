// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

// columnRows answers DESC TABLE with the given column names.
type columnRows struct {
	driver.Rows
	names []string
}

func (r *columnRows) Next() bool { return len(r.names) > 0 }

func (r *columnRows) Scan(dest ...any) error {
	*dest[0].(*string) = r.names[0]
	r.names = r.names[1:]
	return nil
}

func (*columnRows) Close() error { return nil }

// schemaConn fails to describe the table until it is up, and records the insert statements.
type schemaConn struct {
	noopConn
	columns []string

	mu        sync.Mutex
	up        bool
	described int
	inserts   []string
}

func (c *schemaConn) Query(context.Context, string, ...any) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.up {
		return nil, errors.New("connection refused")
	}
	c.described++
	return &columnRows{names: c.columns}, nil
}

func (c *schemaConn) PrepareBatch(_ context.Context, sql string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inserts = append(c.inserts, sql)
	return noopBatch{}, nil
}

func TestSchemaDetectionIsRepeated(t *testing.T) {
	// Nothing listens on this port, so the detection in start fails.
	cfg := withDefaultConfig(func(c *Config) {
		c.Endpoint = "tcp://127.0.0.1:1"
		c.CreateSchema = false
	})

	tests := map[string]struct {
		column string
		start  func(t *testing.T, conn driver.Conn) (push func(context.Context) error)
	}{
		"logs": {
			column: logsColumnEventName,
			start: func(t *testing.T, conn driver.Conn) func(context.Context) error {
				e := newLogsExporter(zap.NewNop(), cfg)
				require.NoError(t, e.start(t.Context(), nil))
				require.NoError(t, e.db.Close())
				e.db = conn
				return func(ctx context.Context) error { return e.pushLogsData(ctx, plog.NewLogs()) }
			},
		},
		"logs json": {
			column: logsJSONColumnEventName,
			start: func(t *testing.T, conn driver.Conn) func(context.Context) error {
				e := newLogsJSONExporter(zap.NewNop(), cfg)
				require.NoError(t, e.start(t.Context(), nil))
				require.NoError(t, e.db.Close())
				e.db = conn
				return func(ctx context.Context) error { return e.pushLogsData(ctx, plog.NewLogs()) }
			},
		},
		"traces": {
			column: tracesColumnScopeAttributes,
			start: func(t *testing.T, conn driver.Conn) func(context.Context) error {
				e := newTracesExporter(zap.NewNop(), cfg)
				require.NoError(t, e.start(t.Context(), nil))
				require.NoError(t, e.db.Close())
				e.db = conn
				return func(ctx context.Context) error { return e.pushTraceData(ctx, ptrace.NewTraces()) }
			},
		},
		"traces json": {
			column: tracesJSONColumnResourceAttributesKeys,
			start: func(t *testing.T, conn driver.Conn) func(context.Context) error {
				e := newTracesJSONExporter(zap.NewNop(), cfg)
				require.NoError(t, e.start(t.Context(), nil))
				require.NoError(t, e.db.Close())
				e.db = conn
				return func(ctx context.Context) error { return e.pushTraceData(ctx, ptrace.NewTraces()) }
			},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			conn := &schemaConn{columns: []string{"Timestamp", test.column}}
			push := test.start(t, conn)

			require.ErrorContains(t, push(t.Context()), "connection refused")
			require.Empty(t, conn.inserts, "nothing may be written without knowing the columns")

			conn.up = true
			var wg sync.WaitGroup
			errs := make([]error, 8)
			for i := range errs {
				wg.Go(func() { errs[i] = push(t.Context()) })
			}
			wg.Wait()

			require.NoError(t, errors.Join(errs...))
			require.Equal(t, 1, conn.described, "one successful detection is enough")
			require.Len(t, conn.inserts, len(errs))
			for _, sql := range conn.inserts {
				require.Contains(t, sql, test.column)
			}
		})
	}
}
