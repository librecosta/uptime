package app

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gofiber/contrib/v3/uptime"
	"github.com/librecosta/uptime/internal/config"
	"github.com/librecosta/uptime/internal/history"
	"github.com/librecosta/uptime/storage/bbolt"
	vk "github.com/valkey-io/valkey-go"
	valkey "github.com/valkey-io/valkey-go/valkeycompat"
)

const valkeyStartupTimeout = 5 * time.Second

// Monitoring and alerts borrow the single client owned by runtimeStorage.
type runtimeStorage struct {
	kind         config.StorageType
	bbolt        runtimeStore
	closeValkey  func() error
	valkeyClient valkey.Cmdable
	keyPrefix    string
	closeOnce    sync.Once
	closeErr     error
}

func openStorage(cfg config.StorageConfig) (*runtimeStorage, error) {
	return openStorageWithExistingBbolt(cfg, false)
}

func openStorageWithExistingBbolt(cfg config.StorageConfig, mustExist bool) (*runtimeStorage, error) {
	switch cfg.Type {
	case config.StorageBbolt:
		store, err := bbolt.Open(bbolt.Config{Path: cfg.Bbolt.Path, MustExist: mustExist})
		if err != nil {
			return nil, err
		}
		return &runtimeStorage{kind: cfg.Type, bbolt: store}, nil
	case config.StorageValkey:
		opts, err := stateOptions(cfg.Valkey.URL.String())
		if err != nil {
			return nil, safeError("invalid Valkey connection configuration", err)
		}
		c, err := vk.NewClient(opts)
		if c == nil {
			return nil, safeError("cannot create Valkey client", err)
		}
		return &runtimeStorage{kind: cfg.Type, valkeyClient: valkey.NewAdapter(c), closeValkey: func() error { c.Close(); return nil }, keyPrefix: cfg.Valkey.KeyPrefix}, nil
	default:
		return nil, errors.New("unsupported storage type")
	}
}

func (s *runtimeStorage) Ping(ctx context.Context) error {
	if s.kind == config.StorageValkey {
		return s.valkeyClient.Ping(ctx).Err()
	}
	return s.bbolt.Ping(ctx)
}

func (s *runtimeStorage) Close() error {
	s.closeOnce.Do(func() {
		if s.kind == config.StorageValkey {
			s.closeErr = s.closeValkey()
		} else {
			s.closeErr = s.bbolt.Close()
		}
	})
	return s.closeErr
}

func (s *runtimeStorage) applyToUptime(u *uptime.Config) {
	u.Storage, u.Store, u.StorageKeyPrefix = nil, nil, ""
	if s.kind == config.StorageValkey {
		u.Storage = history.New(s.valkeyClient, s.keyPrefix, u.RetentionDays)
	} else {
		u.Storage = s.bbolt
	}
}

func stateOptions(raw string) (vk.ClientOption, error) {
	o, err := vk.ParseURL(raw)
	o.DisableRetry, o.DisableCache, o.ForceSingleClient = true, true, true
	o.ClientSetInfo = vk.DisableClientSetInfo
	o.Dialer.Timeout = valkeyStartupTimeout
	o.ConnWriteTimeout = valkeyStartupTimeout
	return o, err
}
