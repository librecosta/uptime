package app

import (
	"context"
	"errors"
	"github.com/gofiber/contrib/v3/uptime"
	"os"

	uptimestorage "github.com/gofiber/contrib/v3/uptime/storage"
	"github.com/librecosta/uptime/internal/config"
	"github.com/librecosta/uptime/internal/history"
	bolt "go.etcd.io/bbolt"
)

// ServiceStorage provides standalone history access without an HTTP server or
// monitoring workers. Use OpenServiceStorage; do not copy it. Queries retain the
// backend's consistency guarantees, not a transaction across separate calls.
type ServiceStorage struct {
	store     uptimestorage.Store
	resources *runtimeStorage
}

// OpenServiceStorage accepts normalized configuration and opens only its selected
// storage. bbolt requires an existing database and exclusive file access; Valkey
// initialization adds a five-second deadline to the caller's context.
// Context cancellation cannot forcibly interrupt all underlying disk/network I/O.
// The caller owns the result and must Close it after all operations have stopped.
func OpenServiceStorage(ctx context.Context, cfg config.Config) (*ServiceStorage, error) {
	if err := ctx.Err(); err != nil {
		return nil, safeError("cannot open service storage", err)
	}
	resources, err := openStorageWithExistingBbolt(cfg.Storage, true)
	if err != nil {
		if cfg.Storage.Type == config.StorageBbolt && errors.Is(err, os.ErrNotExist) {
			return nil, safeError("cannot open service storage: an existing bbolt database is required", err)
		}
		if errors.Is(err, bolt.ErrTimeout) {
			return nil, safeError("cannot open service storage: bbolt database is locked; stop serve before maintenance", err)
		}
		return nil, safeError("cannot open service storage", err)
	}
	return newServiceStorage(ctx, cfg.Uptime.Retention, resources)
}

// newServiceStorage takes ownership of resources, including on failure.
func newServiceStorage(ctx context.Context, retention config.CalendarDays, resources *runtimeStorage) (_ *ServiceStorage, result error) {
	defer func() {
		if result != nil {
			result = errors.Join(result, safeError("cannot close service storage", resources.Close()))
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, safeError("cannot initialize service storage", err)
	}
	var store uptimestorage.Store = resources.bbolt
	if resources.kind == config.StorageValkey {
		initCtx, cancel := context.WithTimeout(ctx, valkeyStartupTimeout)
		defer cancel()
		if retention < 0 || retention > 106750 {
			return nil, uptime.ErrRetentionDaysOverflow
		}
		store = history.New(resources.valkeyClient, resources.keyPrefix, int(retention))
		err := errors.Join(resources.Ping(initCtx), initCtx.Err())
		if err != nil {
			return nil, safeError("cannot initialize Valkey service storage", err)
		}
		if err := initCtx.Err(); err != nil {
			return nil, safeError("cannot initialize Valkey service storage", err)
		}
	}
	return &ServiceStorage{store: store, resources: resources}, nil
}

// ListServices returns the backend's registered services.
func (s *ServiceStorage) ListServices(ctx context.Context) ([]uptimestorage.Service, error) {
	rows, err := s.store.ListServices(ctx)
	return rows, safeError("cannot list services", err)
}

// QueryDaily returns daily history using the upstream query contract.
func (s *ServiceStorage) QueryDaily(ctx context.Context, options uptimestorage.QueryDailyOptions) ([]uptimestorage.DailyStatus, error) {
	rows, err := s.store.QueryDaily(ctx, options)
	return rows, safeError("cannot query daily service history", err)
}

// QueryTodaySamples returns samples for the requested day and services.
func (s *ServiceStorage) QueryTodaySamples(ctx context.Context, options uptimestorage.QueryTodaySamplesOptions) ([]uptimestorage.TodaySampleStatus, error) {
	rows, err := s.store.QueryTodaySamples(ctx, options)
	return rows, safeError("cannot query service samples", err)
}

// RemoveService explicitly removes a service and its history. It does not check
// YAML membership or require a registered service; policy belongs to the caller,
// which must also coordinate deletion with other writers.
// Atomicity follows the selected backend's contract.
func (s *ServiceStorage) RemoveService(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return safeError("cannot remove service", err)
	}
	var err error
	if s.resources.kind == config.StorageValkey {
		if err = s.resources.Ping(ctx); err == nil {
			err = history.New(s.resources.valkeyClient, s.resources.keyPrefix, 0).RemoveService(ctx, id)
		}
	} else {
		err = s.resources.bbolt.RemoveService(ctx, id)
	}
	return safeError("cannot remove service", err)
}

// Close releases this session's resources once. It must follow all queries and
// deletions; Valkey closes its owned client.
func (s *ServiceStorage) Close() error {
	return safeError("cannot close service storage", s.resources.Close())
}
