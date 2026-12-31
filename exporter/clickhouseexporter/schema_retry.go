// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clickhouseexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/clickhouseexporter"

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// schemaRetry repeats a schema detection that failed at startup, for example because ClickHouse was not
// reachable. Without it, optional columns would stay empty until the collector restarts.
type schemaRetry struct {
	mu     sync.Mutex
	needed atomic.Bool
}

// run calls detect until it succeeds once. Inserts wait for it, because it changes the insert statement.
func (r *schemaRetry) run(detect func() error) error {
	if !r.needed.Load() {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.needed.Load() {
		return nil
	}

	if err := detect(); err != nil {
		return fmt.Errorf("schema detection failed: %w", err)
	}
	r.needed.Store(false)

	return nil
}
