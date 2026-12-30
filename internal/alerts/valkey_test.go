package alerts

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	vk "github.com/valkey-io/valkey-go"
	valkey "github.com/valkey-io/valkey-go/valkeycompat"
)

// Use the existing opt-in URL and an owned prefix; never clear a database.
func alertValkey(t *testing.T) (*ValkeyStore, valkey.Cmdable) {
	t.Helper()
	value := os.Getenv("UPTIME_TEST_VALKEY_URL")
	if value == "" {
		t.Skip("UPTIME_TEST_VALKEY_URL not configured")
	}
	client := integrationClient(t)
	prefix := "librecosta:test:" + rand.Text()
	s, err := NewValkeyStore(client, prefix)
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Every key created by this fixture is known; no scan or global reset.
		must(t, client.Del(ctx, s.incidents, s.active, s.outbox, s.history, s.meta, prefix+":monitor").Err())
		client.Client().Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal("Valkey integration instance unavailable")
	}
	must(t, s.Check(ctx))
	return s, client
}

func TestValkeyIntegrationAlerts(t *testing.T) {
	s, client := alertValkey(t)
	exerciseStore(t, s)
	ctx := context.Background()
	for _, key := range []string{s.incidents, s.active, s.outbox} {
		ttl, err := client.TTL(ctx, key).Result()
		must(t, err)
		// Valkey deletes a hash when its final field is removed. Only the empty
		// active index may be absent; durable incidents/tasks must still exist.
		if ttl != -1 && !(key == s.active && ttl == -2) {
			t.Fatalf("durable alert key has TTL %v", ttl)
		}
	}
	other, _ := alertValkey(t)
	if i, err := other.Active(ctx, "race"); err != nil || i != nil {
		t.Fatal("prefix isolation failed")
	}
	tasks, err := other.Outbox(ctx)
	must(t, err)
	if len(tasks) != 0 {
		t.Fatal("outbox crossed prefixes")
	}
	monitorKey := strings.TrimSuffix(s.incidents, "alerts:v1:incidents") + "monitor"
	must(t, client.Set(ctx, monitorKey, "untouched", 0).Err())
	_, err = s.Apply(ctx, Transition{Down, testIncident("isolation", "isolated")})
	must(t, err)
	value, err := client.Get(ctx, monitorKey).Result()
	must(t, err)
	if value != "untouched" {
		t.Fatal("changed monitoring key")
	}
	// Reconstructing the store and engine must restore FIRING without memory.
	reopened, err := NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	e, err := NewEngine(reopened, nil)
	must(t, err)
	state, err := e.Observe(ctx, Observation{EndpointID: "isolated", CheckedAt: testTime.Add(3 * time.Second), Success: true}, Policy{ChannelIDs: []string{"new"}})
	must(t, err)
	if state != Healthy {
		t.Fatal("Valkey firing recovery failed")
	}
}

func TestValkeyIntegrationAlertsAtomicFailure(t *testing.T) {
	// Mark the whole integration test skipped when no explicit instance exists.
	if os.Getenv("UPTIME_TEST_VALKEY_URL") == "" {
		t.Skip("UPTIME_TEST_VALKEY_URL not configured")
	}
	ctx := context.Background()
	for _, kind := range []EventType{Down, Recovered} {
		t.Run(string(kind), func(t *testing.T) {
			s, client := alertValkey(t)
			i := testIncident("atomic", "api")
			if kind == Recovered {
				_, err := s.Apply(ctx, Transition{Down, i})
				must(t, err)
				i.RecoveredAt = i.ConfirmedAt.Add(time.Second)
			}
			must(t, client.Set(ctx, s.outbox, "wrong type", 0).Err())
			if _, err := s.Apply(ctx, Transition{kind, i}); err == nil {
				t.Fatal("invalid outbox did not abort transaction")
			}
			stored, err := s.Get(ctx, i.ID)
			must(t, err)
			if kind == Down && stored != nil {
				t.Fatal("partial DOWN")
			}
			if kind == Recovered && (stored == nil || !stored.RecoveredAt.IsZero()) {
				t.Fatal("partial recovery")
			}
		})
	}
}

type lostExecReply struct {
	fail    atomic.Bool
	command string
}

// Force another executor to recover between the incident and active-index reads.
// The losing reader must revalidate WATCH rather than report a false conflict.
type interleavedRecovery struct {
	activeKey string
	once      atomic.Bool
	recover   func() error
}

func integrationClient(t *testing.T) valkey.Cmdable {
	t.Helper()
	o, err := vk.ParseURL(os.Getenv("UPTIME_TEST_VALKEY_URL"))
	must(t, err)
	o.ForceSingleClient, o.DisableCache, o.DisableRetry = true, true, true
	raw, err := vk.NewClient(o)
	must(t, err)
	return valkey.NewAdapter(raw)
}

type faultClient struct {
	valkey.Cmdable
	recovery *interleavedRecovery
	loss     *lostExecReply
	scan     string
}
type faultTx struct {
	valkey.Tx
	fault *faultClient
}

func (c *faultClient) Watch(ctx context.Context, fn func(valkey.Tx) error, keys ...string) error {
	return c.Cmdable.Watch(ctx, func(tx valkey.Tx) error { return fn(&faultTx{tx, c}) }, keys...)
}

func (x *faultTx) HGet(ctx context.Context, key, field string) *valkey.StringCmd {
	if h := x.fault.recovery; h != nil && key == h.activeKey && h.once.CompareAndSwap(false, true) {
		if err := h.recover(); err != nil {
			cmd := new(valkey.StringCmd)
			cmd.SetErr(err)
			return cmd
		}
	}
	return x.Tx.HGet(ctx, key, field)
}

func (x *faultTx) HScan(ctx context.Context, key string, cursor uint64, match string, count int64) *valkey.ScanCmd {
	if key == x.fault.scan {
		count = 1000
	}
	return x.Tx.HScan(ctx, key, cursor, match, count)
}

type faultPipeline struct {
	valkey.Pipeliner
	hset, zadd bool
}

func (p *faultPipeline) HSet(ctx context.Context, k string, args ...any) *valkey.IntCmd {
	p.hset = true
	return p.Pipeliner.HSet(ctx, k, args...)
}

func (p *faultPipeline) ZAdd(ctx context.Context, k string, args ...valkey.Z) *valkey.IntCmd {
	p.zadd = true
	return p.Pipeliner.ZAdd(ctx, k, args...)
}

func (x *faultTx) TxPipelined(ctx context.Context, fn func(valkey.Pipeliner) error) ([]valkey.Cmder, error) {
	var p faultPipeline
	cmds, err := x.Tx.TxPipelined(ctx, func(pipe valkey.Pipeliner) error { p.Pipeliner = pipe; return fn(&p) })
	if h := x.fault.loss; h != nil && err == nil && ((h.command == "zadd" && p.zadd) || (h.command == "" && p.hset)) && h.fail.CompareAndSwap(true, false) {
		return cmds, errInjected
	}
	return cmds, err
}

func TestValkeyIntegrationRecoveryTornRead(t *testing.T) {
	s, client := alertValkey(t)
	ctx := context.Background()
	i := testIncident("interleaved", "api")
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	i.RecoveredAt = i.ConfirmedAt.Add(time.Second)
	otherClient := integrationClient(t)
	defer otherClient.Client().Close()
	other, err := NewValkeyStore(otherClient, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	h := &interleavedRecovery{activeKey: s.active, recover: func() error { _, err := other.Apply(ctx, Transition{Recovered, i}); return err }}
	s.client = &faultClient{Cmdable: client, recovery: h}
	_, err = s.Apply(ctx, Transition{Recovered, i})
	must(t, err)
	if !h.once.Load() {
		t.Fatal("interleaving was not exercised")
	}
	tasks, err := s.Outbox(ctx)
	must(t, err)
	if len(tasks) != 4 {
		t.Fatal("interleaved recovery duplicated or lost tasks")
	}
	// A stable conflicting request must still fail, not be accepted as a retry.
	i.FirstFailureAt = i.FirstFailureAt.Add(-time.Second)
	if _, err := s.Apply(ctx, Transition{Recovered, i}); !errors.Is(err, ErrConflict) {
		t.Fatal("real conflict accepted")
	}
}

func TestValkeyIntegrationAlertsUncertainCommit(t *testing.T) {
	s, client := alertValkey(t)
	hook := &lostExecReply{}
	s.client = &faultClient{Cmdable: client, loss: hook}
	ctx := context.Background()
	tr := Transition{Down, testIncident("uncertain", "api")}
	hook.fail.Store(true)
	_, err := s.Apply(ctx, tr)
	if !errors.Is(err, errInjected) {
		t.Fatalf("missing injected lost EXEC response: %v", err)
	}
	i, err := s.Get(ctx, tr.Incident.ID)
	must(t, err)
	if i == nil {
		t.Fatal("test did not commit before losing response")
	}
	_, err = s.Apply(ctx, tr)
	must(t, err)
	tasks, err := s.Outbox(ctx)
	must(t, err)
	if len(tasks) != 2 {
		t.Fatal("uncertain DOWN duplicated tasks")
	}
	i.RecoveredAt = i.ConfirmedAt.Add(time.Second)
	hook.fail.Store(true)
	e, err := NewEngine(s, nil)
	must(t, err)
	state, err := e.Observe(ctx, Observation{EndpointID: "api", CheckedAt: i.RecoveredAt, Success: true}, Policy{})
	must(t, err)
	if state != Healthy {
		t.Fatal("uncertain recovery not reconciled")
	}
	tasks, err = s.Outbox(ctx)
	must(t, err)
	if len(tasks) != 4 {
		t.Fatal("uncertain recovery duplicated tasks")
	}
}

func TestValkeyIntegrationDelivery(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseDelivery(t, s)
}

func TestValkeyIntegrationDeliveryConcurrency(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseDeliveryConcurrency(t, s)
}

func TestValkeyIntegrationDeliveryLegacyAndUncertainCommit(t *testing.T) {
	s, client := alertValkey(t)
	ctx := context.Background()
	i := testIncident("legacy-outcome", "api")
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	task := readTask(t, s, i, Down, "a")
	must(t, client.HSet(ctx, s.outbox, task.EventID, legacyTaskJSON(t, task)).Err())
	hook := &lostExecReply{}
	s.client = &faultClient{Cmdable: client, loss: hook}
	o := deliveryOutcome(task, TaskPending, i.ConfirmedAt)
	hook.fail.Store(true)
	if _, err := s.RecordOutcome(ctx, o); !errors.Is(err, errInjected) {
		t.Fatal("lost EXEC response was hidden")
	}
	// Recreate the store as on restart, borrowing the same owned client.
	reopened, err := NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	persisted := readTask(t, reopened, i, Down, "a")
	matched, err := persisted.HasOutcome(o)
	must(t, err)
	if !matched || persisted.Attempts != 1 {
		t.Fatal("lost response was not reconcilable after reopening")
	}
	_, err = reopened.RecordOutcome(ctx, o)
	must(t, err)
	i.RecoveredAt = i.ConfirmedAt.Add(time.Second)
	_, err = reopened.Apply(ctx, Transition{Recovered, i})
	must(t, err)
	failed := deliveryOutcome(persisted, TaskFailed, persisted.NextAttemptAt)
	hook.fail.Store(true)
	if _, err := reopened.RecordOutcome(ctx, failed); !errors.Is(err, errInjected) {
		t.Fatal("missing lost failed-outcome response")
	}
	if readTask(t, reopened, i, Recovered, "a").Status != TaskSkipped {
		t.Fatal("lost response left partial skip")
	}
	_, err = reopened.RecordOutcome(ctx, failed)
	must(t, err)
	if readTask(t, reopened, i, Down, "a").Attempts != 2 {
		t.Fatal("replayed outcome incremented attempts")
	}
	other, _ := alertValkey(t)
	if task, err := other.GetTask(ctx, persisted.EventID); err != nil || task != nil {
		t.Fatal("task query crossed namespaces")
	}
	if len(allDue(t, other, testTime.Add(time.Hour), 1)) != 0 {
		t.Fatal("due query crossed namespaces")
	}
	for _, key := range []string{s.incidents, s.active, s.outbox} {
		ttl, err := client.TTL(ctx, key).Result()
		must(t, err)
		if ttl != -1 && !(key == s.active && ttl == -2) {
			t.Fatal("delivery introduced a TTL")
		}
	}
}

func TestValkeyIntegrationDeliveryAtomicFailure(t *testing.T) {
	s, client := alertValkey(t)
	ctx := context.Background()
	i := testIncident("delivery-rollback", "api")
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	i.RecoveredAt = i.ConfirmedAt.Add(time.Second)
	_, err = s.Apply(ctx, Transition{Recovered, i})
	must(t, err)
	down := readTask(t, s, i, Down, "a")
	id := eventID(i.ID, Recovered, "a")
	must(t, client.HSet(ctx, s.outbox, id, "corrupt SECRET data").Err())
	if _, err := s.RecordOutcome(ctx, deliveryOutcome(down, TaskFailed, i.RecoveredAt)); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid recovery accepted")
	}
	if task := readTask(t, s, i, Down, "a"); task.Attempts != 0 || task.Status != TaskPending {
		t.Fatal("partial Valkey outcome")
	}
}

func TestValkeyIntegrationReminders(t *testing.T) { s, _ := alertValkey(t); exerciseReminders(t, s) }

func TestValkeyIntegrationReminderRace(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseReminderRace(t, s)
}

func TestValkeyIntegrationHistory(t *testing.T) { s, _ := alertValkey(t); exerciseHistory(t, s) }

func TestValkeyIntegrationReminderEngine(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseReminderEngine(t, s)
}

// Force a legal oversized HSCAN response to exercise persisted batch offsets.
type migrationBatchReplyLoss struct {
	lostExecReply
	incidents string
}

func TestValkeyIntegrationV1MigrationResume(t *testing.T) {
	s, client := alertValkey(t)
	ctx := t.Context()
	i := testIncident("legacy-migrate", "old")
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	down := readTask(t, s, i, Down, "a")
	before, err := s.RecordOutcome(ctx, deliveryOutcome(down, TaskPending, i.ConfirmedAt))
	must(t, err)
	for n := range 60 {
		old := testIncident(fmt.Sprintf("legacy-%02d", n), fmt.Sprintf("retired-%02d", n))
		old.ChannelIDs = nil
		old.RecoveredAt = old.ConfirmedAt.Add(time.Second)
		data, err := json.Marshal(old)
		must(t, err)
		must(t, client.HSet(ctx, s.incidents, old.ID, data).Err())
	}
	must(t, client.Del(ctx, s.meta, s.history).Err()) // Only owned test keys, emulating v1.
	reopened, err := NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	hook := &migrationBatchReplyLoss{lostExecReply: lostExecReply{command: "zadd"}, incidents: s.incidents}
	reopened.client = &faultClient{Cmdable: client, loss: &hook.lostExecReply, scan: hook.incidents}
	hook.fail.Store(true)
	if err := reopened.Check(ctx); !errors.Is(err, errInjected) {
		t.Fatal("migration interruption not exercised")
	}
	if state, err := client.HGet(ctx, s.meta, "state").Result(); err != nil || state != "migrating" {
		t.Fatal("premature ready mark")
	}
	count, err := client.ZCard(ctx, s.history).Result()
	must(t, err)
	if count != 25 {
		t.Fatal("index batch was not committed before interruption")
	}
	offset, err := client.HGet(ctx, s.meta, "offset").Result()
	must(t, err)
	if offset != "25" {
		t.Fatal("oversized batch progress not saved")
	}
	// Simulate process restart after a persisted batch and lost response.
	reopened, err = NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	must(t, reopened.Check(ctx))
	after, err := reopened.GetTask(ctx, before.EventID)
	must(t, err)
	b1, _ := json.Marshal(before)
	b2, _ := json.Marshal(after)
	if string(b1) != string(b2) {
		t.Fatal("migration changed task history")
	}
	page, err := reopened.ListIncidents(ctx, HistoryQuery{})
	must(t, err)
	if len(page.Incidents) != 20 || page.Incidents[0].ReminderPolicy != nil {
		t.Fatal("migration changed legacy policy")
	}
	count, err = client.ZCard(ctx, s.history).Result()
	must(t, err)
	if count != 61 {
		t.Fatal("resumed migration lost index rows")
	}
	for _, key := range []string{s.incidents, s.outbox, s.history, s.meta} {
		ttl, err := client.TTL(ctx, key).Result()
		must(t, err)
		if ttl != -1 {
			t.Fatal("migration introduced TTL")
		}
	}
}

func TestValkeyIntegrationReminderUncertainCommit(t *testing.T) {
	s, client := alertValkey(t)
	ctx := t.Context()
	i := reminderFixture()
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	hook := &lostExecReply{}
	s.client = &faultClient{Cmdable: client, loss: hook}
	hook.fail.Store(true)
	e, err := NewEngine(s, nil)
	must(t, err)
	_, err = e.Observe(ctx, Observation{EndpointID: i.EndpointID, CheckedAt: i.NextReminderAt}, Policy{})
	must(t, err)
	stored, err := s.Get(ctx, i.ID)
	must(t, err)
	if stored.ReminderCount != 1 {
		t.Fatal("lost reply not reconciled")
	}
	// Replaying the exact conditional operation after restart is idempotent.
	_, err = s.ApplyReminder(ctx, ReminderChange{i.ID, 0, i.NextReminderAt})
	must(t, err)
	tasks, err := s.Outbox(ctx)
	must(t, err)
	if len(tasks) != 4 {
		t.Fatal("lost reply duplicated sequence")
	}
}

func TestValkeyIntegrationMigrationRejectsCorruption(t *testing.T) {
	for _, kind := range []string{"incident", "outbox", "active", "history-type", "meta-type", "future"} {
		t.Run(kind, func(t *testing.T) {
			s, client := alertValkey(t)
			ctx := t.Context()
			i := testIncident("bad-migration", "old")
			_, err := s.Apply(ctx, Transition{Down, i})
			must(t, err)
			must(t, client.Del(ctx, s.meta, s.history).Err())
			switch kind {
			case "incident":
				must(t, client.HSet(ctx, s.incidents, i.ID, "bad").Err())
			case "outbox":
				must(t, client.HSet(ctx, s.outbox, eventID(i.ID, Down, "a"), "bad").Err())
			case "active":
				must(t, client.HSet(ctx, s.active, "orphan", "missing").Err())
			case "history-type":
				must(t, client.Set(ctx, s.history, "foreign", 0).Err())
			case "meta-type":
				must(t, client.Set(ctx, s.meta, "foreign", 0).Err())
			case "future":
				must(t, client.HSet(ctx, s.meta, "format", alertFormat, "schema_version", "3", "state", "ready", "phase", "done", "cursor", "0").Err())
			}
			fresh, err := NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
			must(t, err)
			if err := fresh.Check(ctx); !errors.Is(err, ErrInvalid) {
				t.Fatal("invalid migration accepted")
			}
		})
	}
}

func TestValkeyIntegrationReminderKeyTypeAtomicity(t *testing.T) {
	for _, which := range []string{"history", "meta"} {
		t.Run(which, func(t *testing.T) {
			s, client := alertValkey(t)
			ctx := t.Context()
			i := reminderFixture()
			_, err := s.Apply(ctx, Transition{Down, i})
			must(t, err)
			key := s.history
			if which == "meta" {
				key = s.meta
			}
			must(t, client.Del(ctx, key).Err())
			must(t, client.Set(ctx, key, "foreign", 0).Err())
			if _, err := s.ApplyReminder(ctx, ReminderChange{i.ID, 0, i.NextReminderAt}); !errors.Is(err, ErrInvalid) {
				t.Fatal("wrong type accepted")
			}
			stored, err := s.Get(ctx, i.ID)
			must(t, err)
			if stored.ReminderCount != 0 {
				t.Fatal("partial counter after wrong type")
			}
			id, _ := ReminderEventID(i.ID, 1, "a")
			task, err := s.GetTask(ctx, id)
			must(t, err)
			if task != nil {
				t.Fatal("partial task after wrong type")
			}
			value, err := client.Get(ctx, key).Result()
			must(t, err)
			if value != "foreign" {
				t.Fatal("replaced foreign key")
			}
		})
	}
}

func TestValkeyIntegrationHistoryCorruption(t *testing.T) {
	for _, which := range []string{"missing", "score", "time"} {
		t.Run(which, func(t *testing.T) {
			s, client := alertValkey(t)
			ctx := t.Context()
			i := testIncident("corrupt-history", "api")
			_, err := s.Apply(ctx, Transition{Down, i})
			must(t, err)
			key, err := historyKey(i)
			must(t, err)
			switch which {
			case "missing":
				must(t, client.HDel(ctx, s.incidents, i.ID).Err())
			case "score":
				must(t, client.ZAdd(ctx, s.history, valkey.Z{Member: key, Score: 1}).Err())
			case "time":
				i.ConfirmedAt = i.ConfirmedAt.Add(time.Second)
				b, _ := json.Marshal(i)
				must(t, client.HSet(ctx, s.incidents, i.ID, b).Err())
			}
			if _, err := s.ListIncidents(ctx, HistoryQuery{}); !errors.Is(err, ErrInvalid) {
				t.Fatal("corrupt history silently skipped")
			}
		})
	}
}

func TestValkeyIntegrationRefusesMissingRuntimeIndex(t *testing.T) {
	s, client := alertValkey(t)
	i := reminderFixture()
	_, err := s.Apply(t.Context(), Transition{Down, i})
	must(t, err)
	key, err := historyKey(i)
	must(t, err)
	must(t, client.ZRem(t.Context(), s.history, key).Err())
	if _, err = s.ApplyReminder(t.Context(), ReminderChange{i.ID, 0, i.NextReminderAt}); !errors.Is(err, ErrInvalid) {
		t.Fatal("runtime repaired missing history index")
	}
	stored, err := s.Get(t.Context(), i.ID)
	must(t, err)
	if stored.ReminderCount != 0 {
		t.Fatal("partial count on index failure")
	}
}

func TestValkeyIntegrationHistoryDoesNotMigrate(t *testing.T) {
	s, client := alertValkey(t)
	ctx := t.Context()
	must(t, client.Del(ctx, s.meta, s.history).Err())
	legacy, err := NewValkeyStore(s.client, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	if _, err = legacy.ListIncidents(ctx, HistoryQuery{}); !errors.Is(err, ErrInvalid) {
		t.Fatal("history accepted uninitialized schema")
	}
	count, err := client.Exists(ctx, s.meta, s.history).Result()
	must(t, err)
	if count != 0 {
		t.Fatal("read-only history query performed migration")
	}
	must(t, legacy.Check(ctx))
	_, err = legacy.ListIncidents(ctx, HistoryQuery{})
	must(t, err)
}

func TestValkeyIntegrationIncidentDetails(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseIncidentDetails(t, s)
}

func TestValkeyIntegrationIncidentDetailRace(t *testing.T) {
	s, _ := alertValkey(t)
	exerciseDetailRecoveryRace(t, s)
}

func TestValkeyIntegrationIncidentDetailCorruption(t *testing.T) {
	s, client := alertValkey(t)
	i := testIncident("detail-corrupt", "detail-corrupt")
	_, err := s.Apply(t.Context(), Transition{Down, i})
	must(t, err)
	must(t, client.HDel(t.Context(), s.outbox, eventID(i.ID, Down, "a")).Err())
	if page, err := s.ReadIncident(t.Context(), DetailQuery{IncidentID: i.ID}); !errors.Is(err, ErrInvalid) || len(page.Tasks) != 0 {
		t.Fatal("missing task silently omitted")
	}
}

func TestValkeyIntegrationIncidentDetailTornRead(t *testing.T) {
	s, client := alertValkey(t)
	ctx := t.Context()
	i := testIncident("detail-interleaved", "detail-interleaved")
	_, err := s.Apply(ctx, Transition{Down, i})
	must(t, err)
	otherClient := integrationClient(t)
	defer otherClient.Client().Close()
	other, err := NewValkeyStore(otherClient, strings.TrimSuffix(s.incidents, ":alerts:v1:incidents"))
	must(t, err)
	i.RecoveredAt = i.ConfirmedAt.Add(time.Minute)
	hook := &interleavedRecovery{activeKey: s.outbox, recover: func() error { _, err := other.Apply(ctx, Transition{Recovered, i}); return err }}
	s.client = &faultClient{Cmdable: client, recovery: hook}
	page, err := s.ReadIncident(ctx, DetailQuery{IncidentID: i.ID})
	must(t, err)
	if !hook.once.Load() || page.Incident.RecoveredAt.IsZero() || len(page.Tasks) != 4 {
		t.Fatal("detail did not retry invalidated snapshot")
	}
}
