package app

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/librecosta/uptime/internal/config"
	valkey "github.com/valkey-io/valkey-go/valkeycompat"
)

// Only health/lifecycle commands are substituted; no Valkey persistence engine
// is emulated. Persistence behavior is covered by opt-in real Valkey tests.
type pingClient struct {
	valkey.Cmdable
	ping        func(context.Context) error
	closeClient func() error
}

func (c *pingClient) Ping(ctx context.Context) *valkey.StatusCmd {
	cmd := new(valkey.StatusCmd)
	cmd.SetVal("PONG")
	if c.ping != nil {
		cmd.SetErr(c.ping(ctx))
	}
	return cmd
}
func (c *pingClient) Close() error {
	if c.closeClient != nil {
		return c.closeClient()
	}
	return nil
}
func wrapValkey(client *pingClient) *runtimeStorage {
	return &runtimeStorage{kind: config.StorageValkey, closeValkey: client.Close, valkeyClient: client, keyPrefix: "test:uptime"}
}
func valkeyTestConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := testConfig(t, "http://never-resolves.invalid")
	cfg.Storage = config.StorageConfig{Type: config.StorageValkey, Valkey: &config.ValkeyConfig{URL: &url.URL{Scheme: "valkey", Host: "never-resolves.invalid"}, KeyPrefix: "test:uptime"}}
	return cfg
}

func TestValkeyStorageMappingAndOwnership(t *testing.T) {
	closeErr := errors.New("injected close error")
	var closes atomic.Int32
	client := &pingClient{}
	store := wrapValkey(client)
	client.closeClient = func() error {
		closes.Add(1)
		return closeErr
	}
	cfg := valkeyTestConfig(t)
	u := buildUptimeConfig(fiber.New(), store, cfg)
	if u.Storage == nil || u.Store != nil || u.StorageKeyPrefix != "" || u.ServiceID != "" || u.ServiceName != "" || u.ServiceDescription != "" {
		t.Fatal("Valkey mapping")
	}
	// Switching the mapping cannot leave an inactive branch behind.
	b := wrapBbolt(&testStore{})
	b.applyToUptime(&u)
	if u.Storage != b.bbolt || u.Store != nil || u.StorageKeyPrefix != "" {
		t.Fatal("Valkey branch retained in bbolt mapping")
	}
	store.applyToUptime(&u)
	if u.Storage == nil || u.Store != nil {
		t.Fatal("bbolt branch retained in Valkey mapping")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if !errors.Is(store.Close(), closeErr) {
				t.Error("Close error lost")
			}
		})
	}
	wg.Wait()
	if closes.Load() != 1 {
		t.Fatal("owned client closed more than once")
	}
}

func TestValkeyClientOptions(t *testing.T) {
	cfg := valkeyTestConfig(t)
	u, err := url.Parse("valkeys://user:SECRET@never-resolves.invalid:6380/3")
	must(t, err)
	cfg.Storage.Valkey.URL = u
	opts, err := stateOptions(cfg.Storage.Valkey.URL.String())
	must(t, err)
	if !opts.DisableRetry || !opts.DisableCache || !opts.ForceSingleClient || opts.SelectDB != 3 || opts.Username != "user" || opts.Password != "SECRET" || opts.TLSConfig == nil {
		t.Fatal("invalid state options")
	}
}

func TestStoragePreflight(t *testing.T) {
	for _, kind := range []config.StorageType{config.StorageBbolt, config.StorageValkey} {
		for _, outcome := range []string{"failure", "deadline", "cancel", "cancel with cleanup error"} {
			t.Run(string(kind)+"/"+outcome, func(t *testing.T) {
				cfg := testConfig(t, "http://never-resolves.invalid")
				if kind == config.StorageValkey {
					cfg = valkeyTestConfig(t)
				}
				s, err := New(cfg)
				must(t, err)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				cause := errors.New("valkey://user:SECRET@host")
				closeErr := errors.New("close SECRET")
				closed := false
				ping := func(pingCtx context.Context) error {
					deadline, hasDeadline := pingCtx.Deadline()
					if kind == config.StorageValkey && (!hasDeadline || time.Until(deadline) <= 0 || time.Until(deadline) > valkeyStartupTimeout) {
						t.Error("Valkey preflight missing 5s context")
					}
					if outcome == "deadline" {
						return context.DeadlineExceeded
					}
					if strings.HasPrefix(outcome, "cancel") {
						cancel()
						return pingCtx.Err()
					}
					return cause
				}
				closeFn := func() error {
					closed = true
					if outcome == "cancel with cleanup error" {
						return closeErr
					}
					return nil
				}
				s.deps.openStorage = func(config.StorageConfig) (*runtimeStorage, error) {
					if kind == config.StorageValkey {
						return wrapValkey(&pingClient{ping: ping, closeClient: closeFn}), nil
					}
					return wrapBbolt(&testStore{ping: ping, closeStore: closeFn}), nil
				}
				s.deps.listen = func(string, string) (net.Listener, error) {
					t.Error("listen reached after failed preflight")
					return nil, cause
				}
				err = s.Run(ctx)
				if !closed || s.app != nil || s.listener != nil {
					t.Fatal("preflight leaked resources or constructed runtime")
				}
				switch outcome {
				case "cancel":
					must(t, err)
				case "cancel with cleanup error":
					if !errors.Is(err, closeErr) {
						t.Fatal("cancellation lost cleanup error")
					}
				case "deadline":
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal("startup timeout reported as success")
					}
				default:
					if !errors.Is(err, cause) {
						t.Fatal("preflight cause lost")
					}
				}
				if err != nil && strings.Contains(err.Error(), "SECRET") {
					t.Fatal("unsafe startup diagnostic")
				}
			})
		}
	}
}

func TestValkeyAlreadyCanceled(t *testing.T) {
	s, err := New(valkeyTestConfig(t))
	must(t, err)
	s.deps.openStorage = func(config.StorageConfig) (*runtimeStorage, error) {
		t.Error("storage constructed")
		return nil, errors.New("unexpected")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	must(t, s.Run(ctx))
	if s.store != nil || s.app != nil {
		t.Fatal("canceled Run created runtime state")
	}
}

func TestValkeyReadinessRecovery(t *testing.T) {
	var fail atomic.Bool
	client := &pingClient{ping: func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > time.Second {
			t.Error("readiness missing 1s context")
		}
		if fail.Load() {
			return errors.New("SECRET")
		}
		return nil
	}}
	s := &Server{app: fiber.New(), store: wrapValkey(client)}
	s.registerHealth()
	s.ready.Store(true)
	for _, failed := range []bool{false, true, false} {
		fail.Store(failed)
		status, body := 200, "ready\n"
		if failed {
			status, body = 503, "not ready\n"
		}
		response, err := s.app.Test(httptest.NewRequest("GET", "/readyz", nil))
		must(t, err)
		assertHealth(t, response, status, body)
		response.Body.Close()
		response, err = s.app.Test(httptest.NewRequest("GET", "/livez", nil))
		must(t, err)
		assertHealth(t, response, 200, "ok\n")
		response.Body.Close()
	}
	must(t, s.store.Close())
}
