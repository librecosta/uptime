package config

import (
	"fmt"
	"strings"
	"testing"

	valkey "github.com/valkey-io/valkey-go"
)

func TestValkeyRetentionLimit(t *testing.T) {
	for _, backend := range []string{"bbolt", "valkey"} {
		for _, days := range []int{1, 90, 106750, 106751, 200000} {
			changes := map[string]any{"storage.type": backend, "storage.valkey.state.url": "valkey://user:SECRET@never-resolves.invalid", "uptime.retention": fmt.Sprintf("%dd", days), "uptime.window": "1d"}
			cfg, err := load(configData(t, changes), emptyEnv)
			if backend == "valkey" && days > 106750 {
				if err == nil || !strings.Contains(err.Error(), "uptime.retention") || strings.Contains(err.Error(), "SECRET") {
					t.Fatalf("missing or unsafe Valkey retention error: %v", err)
				}
			} else if err != nil || cfg.Uptime.Retention != CalendarDays(days) {
				t.Fatalf("%s retention %d: %v", backend, days, err)
			}
		}
		cfg := mustLoad(t, configData(t, map[string]any{"storage.type": backend, "storage.valkey.state.url": "valkey://never-resolves.invalid"}), emptyEnv)
		if cfg.Uptime.Retention != 90 {
			t.Fatal("retention default changed")
		}
	}
}

func TestValkeyURLParserContract(t *testing.T) {
	for _, value := range []string{
		"valkey://never-resolves.invalid",
		"valkey://user:SECRET@never-resolves.invalid:6379/2",
		"valkeys://user:SECRET@never-resolves.invalid:6380/3",
		"valkey://[::1]:6379/0",
	} {
		cfg := mustLoad(t, configData(t, map[string]any{"storage.type": "valkey", "storage.valkey.state.url": value}), emptyEnv)
		if cfg.Storage.Valkey.URL.String() != value || cfg.Storage.Bbolt != nil {
			t.Fatal("normalized Valkey URL changed")
		}
		opts, err := valkey.ParseURL(cfg.Storage.Valkey.URL.String())
		if err != nil {
			t.Fatal("configuration accepted a URL rejected by valkey-go")
		}
		if strings.HasPrefix(value, "valkeys://") && opts.TLSConfig == nil {
			t.Fatal("valkeys lost client TLS")
		}
	}
	for _, value := range []string{
		"valkey://user:SECRET@host/0#SECRET", "valkey://host/0#",
		"valkey://user:SECRET@host/SECRET", "valkey://host/1/SECRET",
		"valkey://host?unknown=SECRET", "valkey://host?read_timeout=SECRET",
		"valkey://host?db=SECRET", "valkey://host?max_retries=SECRET",
		"unix:///SECRET", "valkey:///1", "valkey://user:SECRET@:6379/0",
	} {
		for _, input := range []string{value, "${VALKEY_URL}"} {
			_, err := load(configData(t, map[string]any{"storage.type": "valkey", "storage.valkey.state.url": input}), env(map[string]string{"VALKEY_URL": value}))
			if err == nil || !strings.Contains(err.Error(), "storage.valkey.state.url") || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), value) {
				t.Fatalf("unsafe/missing Valkey validation error: %v", err)
			}
		}
	}
	// Inactive values remain opaque, even when invalid or unresolved.
	mustLoad(t, configData(t, map[string]any{"storage.valkey.state.url": "valkey://user:SECRET@host/invalid", "storage.valkey.state.key_prefix": "${MISSING}"}), emptyEnv)
}

func TestValkeyKeyPrefix(t *testing.T) {
	for _, prefix := range []string{"fiber:uptime", "prod:asia:uptime", "生产:监控", "internal space", "nested::prefix"} {
		for _, input := range []string{prefix, "${PREFIX}"} {
			cfg := mustLoad(t, configData(t, map[string]any{"storage.type": "valkey", "storage.valkey.state.url": "valkey://never-resolves.invalid", "storage.valkey.state.key_prefix": input}), env(map[string]string{"PREFIX": prefix}))
			if cfg.Storage.Valkey.KeyPrefix != prefix {
				t.Fatal("prefix changed")
			}
		}
	}
	for _, prefix := range []string{"", ":uptime", "uptime:", ":", " uptime", "uptime ", "\u2003uptime", "uptime\u00a0", "up\ntime", "up\ttime", "up\x00time", "up\x7ftime", "up\u0085time"} {
		for _, input := range []string{prefix, "${PREFIX}"} {
			wantInvalid(t, configData(t, map[string]any{"storage.type": "valkey", "storage.valkey.state.url": "valkey://never-resolves.invalid", "storage.valkey.state.key_prefix": input}), env(map[string]string{"PREFIX": prefix}), "storage.valkey.state.key_prefix")
		}
	}
	for _, field := range []string{"pool_size", "sentinel", "cluster", "reset", "dial_timeout", "state_ttl"} {
		wantInvalid(t, configData(t, map[string]any{"storage.type": "valkey", "storage.valkey.state.url": "valkey://never-resolves.invalid", "storage.valkey.state." + field: 1}), emptyEnv, "unknown field")
	}
}
