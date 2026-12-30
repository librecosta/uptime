package app

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/contrib/v3/uptime"
	"github.com/librecosta/uptime/internal/alerts"
	"github.com/librecosta/uptime/internal/config"
	"github.com/librecosta/uptime/internal/history"
	"github.com/librecosta/uptime/internal/service"
	vk "github.com/valkey-io/valkey-go"
	valkey "github.com/valkey-io/valkey-go/valkeycompat"
)

func TestValkeyIntegrationServiceStorage(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	prefix := valkeyIntegrationPrefix(t, valkeyURL)
	var requests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer target.Close()
	cfg := valkeyIntegrationConfig(t, valkeyURL, prefix, "target", target.URL)
	cfg.Server.Address = target.Listener.Addr().String() // Opening storage must not bind.
	cfg.Uptime.Retention = 7
	owner, err := openStorage(cfg.Storage)
	must(t, err)
	defer owner.Close()
	writer := history.New(owner.valkeyClient, prefix, 7)
	seedServiceHistory(t, writer, "history", 1)
	seedServiceHistory(t, writer, "keep", 2)
	session, err := OpenServiceStorage(context.Background(), cfg)
	must(t, err)
	defer session.Close()
	assertServiceHistory(t, session, "history", true)
	assertReadOnlyServiceExport(t, session)
	// Inspect only this test's prefix; production access never knows Valkey keys.
	ctx := context.Background()
	seedServiceHistory(t, session.store, "session", 3)
	ttl, err := owner.valkeyClient.PTTL(ctx, prefix+":service:session").Result()
	must(t, err)
	if ttl <= 8*24*time.Hour-5*time.Second || ttl > 8*24*time.Hour {
		t.Fatalf("configured retention lost: TTL = %v", ttl)
	}
	otherCfg := cfg
	otherValkey := *cfg.Storage.Valkey
	otherValkey.KeyPrefix = valkeyIntegrationPrefix(t, valkeyURL)
	otherCfg.Storage.Valkey = &otherValkey
	other, err := OpenServiceStorage(ctx, otherCfg)
	must(t, err)
	defer other.Close()
	rows, err := other.ListServices(ctx)
	must(t, err)
	if len(rows) != 0 {
		t.Fatal("query crossed configured Valkey prefixes")
	}
	seedServiceHistory(t, other.store, "history", 1)
	must(t, service.CheckDetached("history", []string{cfg.Endpoints[0].ID}))
	must(t, service.Remove(ctx, session, "history"))
	assertServiceHistory(t, session, "history", false)
	assertServiceHistory(t, session, "keep", true)
	assertServiceHistory(t, other, "history", true)
	if err := service.Remove(ctx, session, "missing"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("unknown service removal: %v", err)
	}
	rows, err = session.ListServices(ctx)
	must(t, err)
	if len(rows) != 2 || requests.Load() != 0 {
		t.Fatal("standalone access started monitoring")
	}
	// An explicitly empty endpoint set permits retiring the remaining services.
	for _, id := range []string{"keep", "session"} {
		must(t, service.CheckDetached(id, []string{}))
		must(t, service.Remove(ctx, session, id))
		assertServiceHistory(t, session, id, false)
	}
	rows, err = session.ListServices(ctx)
	must(t, err)
	if len(rows) != 0 {
		t.Fatal("last service remains after removal")
	}
	assertServiceHistory(t, other, "history", true)
	t.Log("guarded removal: target history removed, unknown ID rejected, other prefix preserved, last service retired")
	must(t, session.Close())
	must(t, session.Close())
	assertValkeyClosed(t, session.resources)
	must(t, owner.Ping(ctx)) // Closing the session cannot close another owner.
	_, err = writer.ListServices(ctx)
	must(t, err)
	_, err = session.ListServices(ctx)
	if !errors.Is(err, vk.ErrClosing) {
		t.Fatal("query after Close did not preserve client error")
	}
}

func TestValkeyIntegrationServiceStorageStartupFailure(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	u, err := url.Parse(valkeyURL)
	must(t, err)
	u.User = url.UserPassword("missing-"+rand.Text(), "SECRET")
	cfg := valkeyIntegrationConfig(t, u.String(), valkeyIntegrationPrefix(t, valkeyURL), "target", "http://never-resolves.invalid")
	session, err := OpenServiceStorage(context.Background(), cfg)
	if session != nil || err == nil || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), u.String()) {
		t.Fatal("missing or unsafe standalone Valkey initialization failure")
	}
}

func TestValkeyIntegrationAlertRuntime(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	prefix := valkeyIntegrationPrefix(t, valkeyURL)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer target.Close()
	cfg := valkeyIntegrationConfig(t, valkeyURL, prefix, "target", target.URL)
	cfg.Alerts = config.AlertsConfig{Enabled: true, ConsecutiveFailures: 1}
	s, err := New(cfg)
	must(t, err)
	var closes atomic.Int32
	s.deps.openAlerts = func(ctx context.Context, resources *runtimeStorage, cfg config.Config) (alerts.Store, func() error, error) {
		store, closeStore, err := openAlertStore(ctx, resources, cfg)
		if err != nil {
			return nil, nil, err
		}
		// Wrap only resource closure after both native stores have borrowed the
		// same real client. No second pool/client is constructed for alerts.
		closeClient := resources.closeValkey
		resources.closeValkey = func() error { closes.Add(1); return closeClient() }
		return store, closeStore, nil
	}
	r := startServer(t, s)
	var active *alerts.Incident
	poll(t, func() bool {
		active, err = s.alerts.store.Active(context.Background(), "target")
		must(t, err)
		return active != nil
	})
	valkeySnapshot(t, r, cfg.UI.Path, "target", "down")
	otherCfg := cfg
	otherValkey := *cfg.Storage.Valkey
	otherValkey.KeyPrefix = valkeyIntegrationPrefix(t, valkeyURL)
	otherCfg.Storage.Valkey = &otherValkey
	other, err := openStorage(otherCfg.Storage)
	must(t, err)
	defer other.Close()
	isolated, closeOther, err := openAlertStore(context.Background(), other, otherCfg)
	must(t, err)
	defer closeOther()
	if incident, err := isolated.Active(context.Background(), "target"); err != nil || incident != nil {
		t.Fatal("alert query crossed deployment prefixes")
	}
	r.cancel()
	must(t, r.wait(t))
	must(t, s.store.Close())
	if closes.Load() != 1 {
		t.Fatal("shared client was not closed exactly once")
	}
	assertValkeyClosed(t, s.store)
	// Independent reopening sees both monitoring history and the alert incident.
	owner, err := openStorage(cfg.Storage)
	must(t, err)
	defer owner.Close()
	reopened, closeAlert, err := openAlertStore(context.Background(), owner, cfg)
	must(t, err)
	defer closeAlert()
	persisted, err := reopened.Active(context.Background(), "target")
	must(t, err)
	if persisted == nil || persisted.ID != active.ID {
		t.Fatal("shutdown lost FIRING")
	}
	query := history.New(owner.valkeyClient, prefix, 90)
	must(t, err)
	services, err := query.ListServices(context.Background())
	must(t, err)
	if len(services) != 1 || services[0].ID != "target" {
		t.Fatal("alert storage damaged monitoring history")
	}
	must(t, closeAlert()) // Borrowed alert lifetime must not close the owner.
	must(t, owner.Ping(context.Background()))
}

func TestValkeyIntegrationAlertDelivery(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	var success atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !success.Load() {
			w.WriteHeader(500)
		}
	}))
	defer target.Close()
	cfg := valkeyIntegrationConfig(t, valkeyURL, valkeyIntegrationPrefix(t, valkeyURL), "target", target.URL)
	exerciseAlertDelivery(t, cfg, &success)
}

func TestValkeyIntegrationAlertStartupFailure(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	for _, suffix := range []string{"incidents", "active", "outbox", "history", "meta"} {
		t.Run(suffix, func(t *testing.T) {
			prefix := valkeyIntegrationPrefix(t, valkeyURL)
			cfg := valkeyIntegrationConfig(t, valkeyURL, prefix, "target", "http://never-resolves.invalid/")
			cfg.Alerts.Enabled = true
			owner, err := openStorage(cfg.Storage)
			must(t, err)
			defer owner.Close()
			key := prefix + ":alerts:v1:" + suffix
			must(t, owner.valkeyClient.Set(context.Background(), key, "foreign SECRET data", 0).Err())
			s, err := New(cfg)
			must(t, err)
			s.deps.listen = func(network, _ string) (net.Listener, error) { return net.Listen(network, "127.0.0.1:0") }
			err = s.Run(context.Background())
			if err == nil || strings.Contains(err.Error(), "SECRET") || s.alerts != nil || s.ready.Load() {
				t.Fatalf("incompatible namespace did not fail safely: %v", err)
			}
			assertValkeyClosed(t, s.store)
			value, err := owner.valkeyClient.Get(context.Background(), key).Result()
			must(t, err)
			if value != "foreign SECRET data" {
				t.Fatal("startup changed a foreign key")
			}
		})
	}
}

func valkeyIntegrationURL(t *testing.T) string {
	t.Helper()
	value := os.Getenv("UPTIME_TEST_VALKEY_URL")
	if value == "" {
		t.Skip("Valkey integration URL not configured")
	}
	if _, err := stateOptions(value); err != nil {
		t.Fatal("invalid Valkey integration URL")
	}
	return value
}

func valkeyIntegrationConfig(t *testing.T, valkeyURL, prefix, id, target string) config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "uptime.yaml")
	data := fmt.Sprintf("server: {address: '127.0.0.1:8080', shutdown_timeout: 3s}\nstorage: {type: valkey, valkey: {state: {url: %q, key_prefix: %q}}}\nuptime: {interval: 1s}\nui: {path: /status}\nendpoints: [{id: %q, url: %q, timeout: 500ms}]\n", valkeyURL, prefix, id, target)
	must(t, os.WriteFile(path, []byte(data), 0600))
	cfg, err := config.LoadFile(path)
	must(t, err)
	if cfg.Storage.Bbolt != nil {
		t.Fatal("Valkey YAML retained bbolt")
	}
	return cfg
}

// Each test owns only its generated namespace. Never reset/flush the database.
func valkeyIntegrationPrefix(t *testing.T, valkeyURL string) string {
	t.Helper()
	prefix := "deepfurry:test:" + rand.Text()
	t.Cleanup(func() {
		opts, err := stateOptions(valkeyURL)
		if err != nil {
			t.Error("invalid Valkey cleanup URL")
			return
		}
		raw, err := vk.NewClient(opts)
		must(t, err)
		defer raw.Close()
		client := valkey.NewAdapter(raw)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var cursor uint64
		for {
			keys, next, err := client.Scan(ctx, cursor, prefix+":*", 100).Result()
			if err != nil {
				t.Error("cannot scan owned Valkey test prefix")
				return
			}
			for _, key := range keys {
				if !strings.HasPrefix(key, prefix+":") {
					t.Error("cleanup key outside owned prefix")
					return
				}
			}
			if len(keys) > 0 {
				if err := client.Del(ctx, keys...).Err(); err != nil {
					t.Error("cannot clean owned Valkey test keys")
					return
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	})
	return prefix
}

func valkeySnapshot(t *testing.T, r *runningServer, path, id, status string) uptime.StatusResponse {
	t.Helper()
	var result uptime.StatusResponse
	poll(t, func() bool {
		v, ok := r.snapshot(path)
		if !ok || v.Storage.Driver != "valkey" || v.Storage.Status != "ok" || len(v.Services) != 1 || v.Services[0].ID != id || (status != "" && v.Services[0].CurrentStatus != status) {
			return false
		}
		result = v
		return true
	})
	return result
}

func assertValkeyClosed(t *testing.T, store *runtimeStorage) {
	t.Helper()
	if err := store.valkeyClient.Ping(context.Background()).Err(); !errors.Is(err, vk.ErrClosing) {
		t.Fatal("owned Valkey client left open")
	}
	if store.bbolt != nil {
		t.Fatal("Valkey runtime constructed bbolt")
	}
}

func TestValkeyIntegrationEndpoints(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	for _, code := range []int{200, 500} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }))
			defer target.Close()
			cfg := valkeyIntegrationConfig(t, valkeyURL, valkeyIntegrationPrefix(t, valkeyURL), "target", target.URL)
			s, err := New(cfg)
			must(t, err)
			r := startServer(t, s)
			status := "up"
			if code == 500 {
				status = "down"
			}
			valkeySnapshot(t, r, cfg.UI.Path, "target", status)
			r.health(t, "/livez", 200, "ok\n")
			r.health(t, "/readyz", 200, "ready\n")
			r.cancel()
			must(t, r.wait(t))
			assertValkeyClosed(t, s.store)
		})
	}
}

func TestValkeyIntegrationRestart(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	prefix := valkeyIntegrationPrefix(t, valkeyURL)
	var code atomic.Int32
	code.Store(200)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(int(code.Load())) }))
	defer target.Close()
	cfg := valkeyIntegrationConfig(t, valkeyURL, prefix, "persistent", target.URL)
	s, err := New(cfg)
	must(t, err)
	r := startServer(t, s)
	var before uptime.StatusResponse
	poll(t, func() bool {
		v, ok := r.snapshot(cfg.UI.Path)
		if !ok || len(v.Services) != 1 || v.Services[0].CurrentStatus != "up" {
			return false
		}
		for _, day := range v.Services[0].Daily {
			if day.UpSlots > 0 {
				before = v
				return true
			}
		}
		return false
	})
	code.Store(500) // The restarted runtime cannot manufacture a new UP sample.
	r.cancel()
	must(t, r.wait(t))
	assertValkeyClosed(t, s.store)
	cfg = valkeyIntegrationConfig(t, valkeyURL, prefix, "persistent", target.URL)
	s, err = New(cfg)
	must(t, err)
	r = startServer(t, s)
	after := valkeySnapshot(t, r, cfg.UI.Path, "persistent", "")
	if after.Services[0].LastSeenAt.Before(before.Services[0].LastSeenAt) {
		t.Fatal("restart lost last-seen history")
	}
	for _, old := range before.Services[0].Daily {
		if old.UpSlots == 0 {
			continue
		}
		found := false
		for _, day := range after.Services[0].Daily {
			if day.Day == old.Day && day.UpSlots >= old.UpSlots {
				found = true
			}
		}
		if !found {
			t.Fatal("restart lost successful heartbeat history")
		}
	}
	r.cancel()
	must(t, r.wait(t))
	assertValkeyClosed(t, s.store)
}

func TestValkeyIntegrationPrefixIsolation(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }))
	defer target.Close()
	var runs []*runningServer
	for _, id := range []string{"alpha", "beta"} {
		cfg := valkeyIntegrationConfig(t, valkeyURL, valkeyIntegrationPrefix(t, valkeyURL), id, target.URL)
		s, err := New(cfg)
		must(t, err)
		r := startServer(t, s)
		runs = append(runs, r)
		valkeySnapshot(t, r, cfg.UI.Path, id, "up")
	}
	// Recheck A after B has written data to the same Valkey database.
	valkeySnapshot(t, runs[0], "/status", "alpha", "up")
	for _, r := range runs {
		r.cancel()
		must(t, r.wait(t))
	}
}

type valkeyOperationGate struct {
	fail           atomic.Bool
	pings          atomic.Int32
	allowPreflight bool
}

func TestValkeyIntegrationFailureAndRecovery(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	for _, afterPreflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("after-preflight=%v", afterPreflight), func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }))
			defer target.Close()
			cfg := valkeyIntegrationConfig(t, valkeyURL, valkeyIntegrationPrefix(t, valkeyURL), "target", target.URL)
			s, err := New(cfg)
			must(t, err)
			gate := &valkeyOperationGate{allowPreflight: afterPreflight}
			s.deps.openStorage = func(c config.StorageConfig) (*runtimeStorage, error) {
				store, err := openStorage(c)
				if err == nil {
					client := store.valkeyClient
					store.valkeyClient = &pingClient{Cmdable: client, ping: func(ctx context.Context) error {
						n := gate.pings.Add(1)
						if gate.fail.Load() {
							return errors.New("injected Valkey outage")
						}
						err := client.Ping(ctx).Err()
						if gate.allowPreflight && n == 1 {
							gate.fail.Store(true)
						}
						return err
					}}
				}
				return store, err
			}
			r := startServer(t, s)
			if gate.pings.Load() < 1 {
				t.Fatal("preflight Ping was suppressed")
			}
			if !afterPreflight {
				valkeySnapshot(t, r, cfg.UI.Path, "target", "up")
				r.health(t, "/readyz", 200, "ready\n")
				gate.fail.Store(true)
			}
			r.health(t, "/livez", 200, "ok\n")
			r.health(t, "/readyz", 503, "not ready\n")
			select {
			case <-r.done:
				t.Fatal("Valkey outage stopped the process")
			default:
			}
			gate.fail.Store(false)
			r.health(t, "/readyz", 200, "ready\n")
			valkeySnapshot(t, r, cfg.UI.Path, "target", "up")
			r.cancel()
			must(t, r.wait(t))
			assertValkeyClosed(t, s.store)
		})
	}
}

func TestValkeyIntegrationStartupFailure(t *testing.T) {
	valkeyURL := valkeyIntegrationURL(t)
	u, err := url.Parse(valkeyURL)
	must(t, err)
	u.User = url.UserPassword("missing-"+rand.Text(), "SECRET")
	cfg := valkeyIntegrationConfig(t, u.String(), "deepfurry:test:"+rand.Text(), "target", "http://never-resolves.invalid")
	s, err := New(cfg)
	must(t, err)
	open := s.deps.openStorage
	var closed atomic.Bool
	s.deps.openStorage = func(cfg config.StorageConfig) (*runtimeStorage, error) {
		owner, err := open(cfg)
		if err == nil {
			closeClient := owner.closeValkey
			owner.closeValkey = func() error { err := closeClient(); closed.Store(true); return err }
		}
		return owner, err
	}
	s.deps.listen = func(string, string) (net.Listener, error) {
		t.Error("listener created after failed Valkey preflight")
		return nil, errors.New("unexpected listener")
	}
	err = s.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cannot connect Valkey storage") || strings.Contains(err.Error(), "SECRET") {
		t.Fatal("missing or unsafe Valkey startup error")
	}
	if s.app != nil || s.listener != nil {
		t.Fatal("failed preflight started runtime")
	}
	if s.store == nil {
		t.Fatal("expected real Valkey preflight")
	}
	if !closed.Load() {
		t.Fatal("failed preflight did not close its client")
	}
}

func TestValkeyIntegrationAlertHistoryHTTP(t *testing.T) {
	value := valkeyIntegrationURL(t)
	prefix := valkeyIntegrationPrefix(t, value)
	options, err := stateOptions(value)
	must(t, err)
	raw, err := vk.NewClient(options)
	must(t, err)
	defer raw.Close()
	client := valkey.NewAdapter(raw)
	store, err := alerts.NewValkeyStore(client, prefix)
	must(t, err)
	must(t, store.Check(t.Context()))
	exerciseHistoryHTTP(t, store)
}
