// Adapted from Fiber Uptime 2800b7917d0e internal/storage to preserve its data format.
// MIT License
//
// Copyright (c) 2021 Fiber
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package history

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	uptimestorage "github.com/gofiber/contrib/v3/uptime/storage"
	valkey "github.com/valkey-io/valkey-go/valkeycompat"
)

const defaultValkeyKeyPrefix = "fiber:uptime"
const defaultValkeyInstanceTTL = 24 * time.Hour

// setMaxNanoScript stores ARGV[2] in hash field ARGV[1] on KEYS[1] when
// the current value is missing or lower. Keeping the comparison inside Valkey
// prevents older concurrent heartbeats from moving last_seen_at backwards.
const setMaxNanoScript = `
local current = redis.call("HGET", KEYS[1], ARGV[1])
if (not current) or tonumber(current) < tonumber(ARGV[2]) then
	redis.call("HSET", KEYS[1], ARGV[1], ARGV[2])
	return 1
end
return 0
`

// writeDailyIfUnfinalizedScript writes a finalized daily row only while the
// row is not already finalized. This keeps late concurrent rollups from
// replacing a previously finalized day after another instance has cleaned up
// the raw samples. ARGV[7] refreshes the TTL backstop on both keys.
const writeDailyIfUnfinalizedScript = `
local ttl = tonumber(ARGV[7])
local function touch()
	if ttl and ttl > 0 then
		redis.call("EXPIRE", KEYS[1], ttl)
		redis.call("EXPIRE", KEYS[2], ttl)
	end
end
local finalized = redis.call("HGET", KEYS[1], "finalized")
if finalized and finalized ~= "0" then
	redis.call("ZADD", KEYS[2], ARGV[6], ARGV[2])
	touch()
	return 0
end
redis.call("HSET", KEYS[1],
	"service_id", ARGV[1],
	"day", ARGV[2],
	"up_slots", ARGV[3],
	"expected_slots", ARGV[4],
	"finalized", ARGV[5])
redis.call("ZADD", KEYS[2], ARGV[6], ARGV[2])
touch()
return 1
`

// cleanupExpiredInstanceScript deletes an instance hash only if its expiration
// score was not renewed after the caller fetched the expired index member.
const cleanupExpiredInstanceScript = `
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if (not score) or tonumber(score) > tonumber(ARGV[2]) then
	return 0
end
redis.call("DEL", KEYS[2])
redis.call("ZREM", KEYS[1], ARGV[1])
return 1
`

type Service = uptimestorage.Service
type Instance = uptimestorage.Instance
type Heartbeat = uptimestorage.Heartbeat
type DailyStatus = uptimestorage.DailyStatus
type TodaySampleStatus = uptimestorage.TodaySampleStatus
type RollupOptions = uptimestorage.RollupOptions
type CleanupOptions = uptimestorage.CleanupOptions
type QueryDailyOptions = uptimestorage.QueryDailyOptions
type QueryTodaySamplesOptions = uptimestorage.QueryTodaySamplesOptions

type ValkeyStore struct {
	client    valkey.Cmdable
	namespace string
	ttl       time.Duration
}

func New(client valkey.Cmdable, prefix string, days int) *ValkeyStore {
	if days == 0 {
		days = 90
	}
	return &ValkeyStore{client: client, namespace: prefix, ttl: time.Duration(days+1) * 24 * time.Hour}
}

func (s *ValkeyStore) Name() string { return "valkey" }

func (s *ValkeyStore) UpsertService(ctx context.Context, service Service) error {
	if service.ID == "" {
		return errors.New("valkey uptime store: service id is required")
	}

	serviceKey := s.serviceKey(service.ID)
	if err := s.client.SAdd(ctx, s.servicesKey(), service.ID).Err(); err != nil {
		return err
	}
	if service.CreatedAt.IsZero() {
		service.CreatedAt = service.LastSeenAt
	}
	if !service.CreatedAt.IsZero() {
		if err := s.client.HSetNX(ctx, serviceKey, "created_at", unixNano(service.CreatedAt)).Err(); err != nil {
			return err
		}
	}
	if err := s.client.HSet(ctx, serviceKey,
		"service_id", service.ID,
		"name", service.Name,
		"description", service.Description,
		"sample_interval_nanos", int64(service.SampleInterval),
	).Err(); err != nil {
		return err
	}
	if err := s.setMaxNano(ctx, serviceKey, "last_seen_at", unixNano(service.LastSeenAt)); err != nil {
		return err
	}
	if s.ttl <= 0 {
		return nil
	}
	return s.client.Expire(ctx, serviceKey, s.ttl).Err()
}

func (s *ValkeyStore) UpsertInstance(ctx context.Context, instance Instance) error {
	if instance.ID == 0 {
		return errors.New("valkey uptime store: instance id is required")
	}

	instanceKey := s.instanceKey(instance.ID)
	if instance.StartedAt.IsZero() {
		instance.StartedAt = instance.LastSeenAt
	}
	if !instance.StartedAt.IsZero() {
		if err := s.client.HSetNX(ctx, instanceKey, "started_at", unixNano(instance.StartedAt)).Err(); err != nil {
			return err
		}
	}
	if err := s.client.HSet(ctx, instanceKey,
		"instance_id", instance.ID,
		"service_id", instance.ServiceID,
		"hostname", instance.Hostname,
		"pid", instance.PID,
	).Err(); err != nil {
		return err
	}
	if err := s.setMaxNano(ctx, instanceKey, "last_seen_at", unixNano(instance.LastSeenAt)); err != nil {
		return err
	}
	return s.touchInstance(ctx, instance.ID)
}

func (s *ValkeyStore) WriteHeartbeat(ctx context.Context, heartbeat Heartbeat) error {
	if err := s.setMaxNano(ctx, s.serviceKey(heartbeat.ServiceID), "last_seen_at", unixNano(heartbeat.SeenAt)); err != nil {
		return err
	}
	if err := s.setMaxNano(ctx, s.instanceKey(heartbeat.InstanceID), "last_seen_at", unixNano(heartbeat.SeenAt)); err != nil {
		return err
	}
	if err := s.touchInstance(ctx, heartbeat.InstanceID); err != nil {
		return err
	}
	if err := s.client.SAdd(ctx, s.sampleKey(heartbeat.ServiceID, heartbeat.Day), strconv.FormatInt(heartbeat.Slot, 10)).Err(); err != nil {
		return err
	}
	if err := s.addDay(ctx, s.sampleDaysKey(heartbeat.ServiceID), heartbeat.Day); err != nil {
		return err
	}
	return s.refreshStateTTL(ctx, heartbeat.ServiceID, heartbeat.Day)
}

// refreshStateTTL re-arms the TTL backstop on the keys this heartbeat touched.
func (s *ValkeyStore) refreshStateTTL(ctx context.Context, serviceID, day string) error {
	ttl := s.ttl
	if ttl <= 0 {
		return nil
	}
	_, err := s.client.Pipelined(ctx, func(pipe valkey.Pipeliner) error {
		pipe.Expire(ctx, s.serviceKey(serviceID), ttl)
		pipe.Expire(ctx, s.sampleKey(serviceID, day), ttl)
		pipe.Expire(ctx, s.sampleDaysKey(serviceID), ttl)
		return nil
	})
	return err
}

// RemoveService deletes every key holding state for serviceID, including its
// history. Use it after retiring or renaming a service so it stops appearing
// on the dashboard as permanently down.
func (s *ValkeyStore) RemoveService(ctx context.Context, serviceID string) error {
	if serviceID == "" {
		return errors.New("valkey uptime store: service id is required")
	}

	indexes := []struct {
		daysKey string
		keyFor  func(string) string
	}{
		{s.sampleDaysKey(serviceID), func(day string) string { return s.sampleKey(serviceID, day) }},
		{s.dailyDaysKey(serviceID), func(day string) string { return s.dailyKey(serviceID, day) }},
	}
	for _, index := range indexes {
		days, err := s.client.ZRangeByScore(ctx, index.daysKey, valkey.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
		if err != nil {
			return err
		}
		for _, day := range days {
			if err := s.client.Del(ctx, index.keyFor(day)).Err(); err != nil {
				return err
			}
		}
		if err := s.client.Del(ctx, index.daysKey).Err(); err != nil {
			return err
		}
	}
	if err := s.client.Del(ctx, s.serviceKey(serviceID)).Err(); err != nil {
		return err
	}
	return s.client.SRem(ctx, s.servicesKey(), serviceID).Err()
}

func (s *ValkeyStore) RollupDaily(ctx context.Context, options RollupOptions) error {
	if options.BeforeDay == "" {
		return nil
	}

	services, err := s.ListServices(ctx)
	if err != nil {
		return err
	}
	for _, service := range services {
		days, err := s.daysBefore(ctx, s.sampleDaysKey(service.ID), options.BeforeDay)
		if err != nil {
			return err
		}
		for _, day := range days {
			upSlots64, err := s.client.SCard(ctx, s.sampleKey(service.ID, day)).Result()
			if err != nil {
				return err
			}
			// A day only enters the index once a sample was written, so an empty
			// set means the samples expired. Finalizing 0 here would persist a
			// red day the guard script then refuses to correct.
			if upSlots64 == 0 {
				if err := s.client.ZRem(ctx, s.sampleDaysKey(service.ID), day).Err(); err != nil {
					return err
				}
				continue
			}
			expectedSlots := 0
			if options.ExpectedSlots != nil {
				expectedSlots = options.ExpectedSlots(service, day)
			}
			if err := s.writeDaily(ctx, DailyStatus{
				ServiceID:     service.ID,
				Day:           day,
				UpSlots:       int(upSlots64),
				ExpectedSlots: expectedSlots,
				Finalized:     true,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *ValkeyStore) Cleanup(ctx context.Context, options CleanupOptions) error {
	if err := s.cleanupExpiredInstances(ctx, time.Now()); err != nil {
		return err
	}

	services, err := s.ListServices(ctx)
	if err != nil {
		return err
	}
	for _, service := range services {
		if options.SamplesBeforeDay != "" {
			if err := s.cleanupSampleDays(ctx, service.ID, options.SamplesBeforeDay); err != nil {
				return err
			}
		}
		if options.DailyBeforeDay != "" {
			if err := s.cleanupDays(ctx, s.dailyDaysKey(service.ID), options.DailyBeforeDay, func(day string) string {
				return s.dailyKey(service.ID, day)
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *ValkeyStore) ListServices(ctx context.Context) ([]Service, error) {
	serviceIDs, err := s.client.SMembers(ctx, s.servicesKey()).Result()
	if err != nil {
		return nil, err
	}
	sort.Strings(serviceIDs)
	if len(serviceIDs) == 0 {
		return nil, nil
	}

	cmds := make([]*valkey.StringStringMapCmd, len(serviceIDs))
	if _, err := s.client.Pipelined(ctx, func(pipe valkey.Pipeliner) error {
		for i, serviceID := range serviceIDs {
			cmds[i] = pipe.HGetAll(ctx, s.serviceKey(serviceID))
		}
		return nil
	}); err != nil {
		return nil, err
	}

	services := make([]Service, 0, len(serviceIDs))
	for i, serviceID := range serviceIDs {
		fields, err := cmds[i].Result()
		if err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		service, err := serviceFromValkeyHash(serviceID, fields)
		if err != nil {
			return nil, err
		}
		services = append(services, service)
	}
	return services, nil
}

func (s *ValkeyStore) QueryDaily(ctx context.Context, options QueryDailyOptions) ([]DailyStatus, error) {
	serviceIDs, err := s.queryServiceIDs(ctx, options.ServiceIDs)
	if err != nil {
		return nil, err
	}
	if len(serviceIDs) == 0 {
		return nil, nil
	}

	type dailyQuery struct {
		serviceID string
		day       string
	}
	queries := make([]dailyQuery, 0)

	dayCommands := make([]*valkey.StringSliceCmd, len(serviceIDs))
	if _, err := s.client.Pipelined(ctx, func(pipe valkey.Pipeliner) error {
		for i, serviceID := range serviceIDs {
			cmd, err := s.daysBetweenPipe(ctx, pipe, s.dailyDaysKey(serviceID), options.FromDay, options.ToDay)
			if err != nil {
				return err
			}
			dayCommands[i] = cmd
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for i, serviceID := range serviceIDs {
		days, err := dayCommands[i].Result()
		if err != nil {
			return nil, err
		}
		for _, day := range days {
			queries = append(queries, dailyQuery{serviceID: serviceID, day: day})
		}
	}
	if len(queries) == 0 {
		return nil, nil
	}

	cmds := make([]*valkey.StringStringMapCmd, len(queries))
	if _, err := s.client.Pipelined(ctx, func(pipe valkey.Pipeliner) error {
		for i, query := range queries {
			cmds[i] = pipe.HGetAll(ctx, s.dailyKey(query.serviceID, query.day))
		}
		return nil
	}); err != nil {
		return nil, err
	}

	statuses := make([]DailyStatus, 0, len(queries))
	for i, query := range queries {
		fields, err := cmds[i].Result()
		if err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		status, err := dailyFromValkeyHash(query.serviceID, query.day, fields)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, status)
	}
	return statuses, nil
}

func (s *ValkeyStore) QueryTodaySamples(ctx context.Context, options QueryTodaySamplesOptions) ([]TodaySampleStatus, error) {
	if options.Day == "" {
		return nil, nil
	}

	serviceIDs, err := s.queryServiceIDs(ctx, options.ServiceIDs)
	if err != nil {
		return nil, err
	}
	if len(serviceIDs) == 0 {
		return nil, nil
	}

	cmds := make([]*valkey.IntCmd, len(serviceIDs))
	if _, err := s.client.Pipelined(ctx, func(pipe valkey.Pipeliner) error {
		for i, serviceID := range serviceIDs {
			cmds[i] = pipe.SCard(ctx, s.sampleKey(serviceID, options.Day))
		}
		return nil
	}); err != nil {
		return nil, err
	}

	statuses := make([]TodaySampleStatus, 0, len(serviceIDs))
	for i, serviceID := range serviceIDs {
		upSlots, err := cmds[i].Result()
		if err != nil {
			return nil, err
		}
		if upSlots == 0 {
			continue
		}
		statuses = append(statuses, TodaySampleStatus{
			ServiceID: serviceID,
			Day:       options.Day,
			UpSlots:   int(upSlots),
		})
	}
	return statuses, nil
}

func (s *ValkeyStore) queryServiceIDs(ctx context.Context, serviceIDs []string) ([]string, error) {
	if serviceIDs != nil {
		return append([]string(nil), serviceIDs...), nil
	}
	services, err := s.ListServices(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(services))
	for _, service := range services {
		out = append(out, service.ID)
	}
	return out, nil
}

func (s *ValkeyStore) touchInstance(ctx context.Context, instanceID int64) error {
	if instanceID == 0 {
		return nil
	}
	ttl := defaultValkeyInstanceTTL
	instanceKey := s.instanceKey(instanceID)
	exists, err := s.client.Expire(ctx, instanceKey, ttl).Result()
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	expiresAt := time.Now().Add(ttl).Unix()
	return s.client.ZAdd(ctx, s.instanceExpirationsKey(), valkey.Z{
		Score:  float64(expiresAt),
		Member: strconv.FormatInt(instanceID, 10),
	}).Err()
}

func (s *ValkeyStore) setMaxNano(ctx context.Context, key, field string, value int64) error {
	if value == 0 {
		return nil
	}
	return s.client.Eval(ctx, setMaxNanoScript, []string{key}, field, value).Err()
}

func (s *ValkeyStore) writeDaily(ctx context.Context, status DailyStatus) error {
	finalized := 0
	if status.Finalized {
		finalized = 1
	}
	score, err := valkeyDayScore(status.Day)
	if err != nil {
		return err
	}
	return s.client.Eval(ctx, writeDailyIfUnfinalizedScript,
		[]string{s.dailyKey(status.ServiceID, status.Day), s.dailyDaysKey(status.ServiceID)},
		status.ServiceID,
		status.Day,
		status.UpSlots,
		status.ExpectedSlots,
		finalized,
		score,
		int64(s.ttl/time.Second),
	).Err()
}

func (s *ValkeyStore) addDay(ctx context.Context, key, day string) error {
	score, err := valkeyDayScore(day)
	if err != nil {
		return err
	}
	return s.client.ZAdd(ctx, key, valkey.Z{Score: float64(score), Member: day}).Err()
}

func (s *ValkeyStore) daysBefore(ctx context.Context, key, beforeDay string) ([]string, error) {
	score, err := valkeyDayScore(beforeDay)
	if err != nil {
		return nil, err
	}
	return s.client.ZRangeByScore(ctx, key, valkey.ZRangeBy{
		Min: "-inf",
		Max: "(" + strconv.FormatInt(score, 10),
	}).Result()
}

func (s *ValkeyStore) daysBetweenPipe(ctx context.Context, pipe valkey.Pipeliner, key, fromDay, toDay string) (*valkey.StringSliceCmd, error) {
	min := "-inf"
	if fromDay != "" {
		score, err := valkeyDayScore(fromDay)
		if err != nil {
			return nil, err
		}
		min = strconv.FormatInt(score, 10)
	}
	max := "+inf"
	if toDay != "" {
		score, err := valkeyDayScore(toDay)
		if err != nil {
			return nil, err
		}
		max = strconv.FormatInt(score, 10)
	}
	if pipe == nil {
		return s.client.ZRangeByScore(ctx, key, valkey.ZRangeBy{
			Min: min,
			Max: max,
		}), nil
	}
	return pipe.ZRangeByScore(ctx, key, valkey.ZRangeBy{
		Min: min,
		Max: max,
	}), nil
}

func (s *ValkeyStore) cleanupDays(ctx context.Context, zsetKey, beforeDay string, keyForDay func(string) string) error {
	days, err := s.daysBefore(ctx, zsetKey, beforeDay)
	if err != nil {
		return err
	}
	for _, day := range days {
		if err := s.client.Del(ctx, keyForDay(day)).Err(); err != nil {
			return err
		}
		if err := s.client.ZRem(ctx, zsetKey, day).Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *ValkeyStore) cleanupSampleDays(ctx context.Context, serviceID, beforeDay string) error {
	days, err := s.daysBefore(ctx, s.sampleDaysKey(serviceID), beforeDay)
	if err != nil {
		return err
	}
	for _, day := range days {
		finalized, err := s.dailyFinalized(ctx, serviceID, day)
		if err != nil {
			return err
		}
		if !finalized {
			continue
		}
		if err := s.client.Del(ctx, s.sampleKey(serviceID, day)).Err(); err != nil {
			return err
		}
		if err := s.client.ZRem(ctx, s.sampleDaysKey(serviceID), day).Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *ValkeyStore) cleanupExpiredInstances(ctx context.Context, now time.Time) error {
	instanceIDs, err := s.client.ZRangeByScore(ctx, s.instanceExpirationsKey(), valkey.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(now.Unix(), 10),
	}).Result()
	if err != nil {
		return err
	}
	for _, instanceID := range instanceIDs {
		id, err := strconv.ParseInt(instanceID, 10, 64)
		if err != nil {
			return fmt.Errorf("valkey uptime store: parse instance id: %w", err)
		}
		if err := s.client.Eval(ctx, cleanupExpiredInstanceScript,
			[]string{s.instanceExpirationsKey(), s.instanceKey(id)},
			instanceID,
			now.Unix(),
		).Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *ValkeyStore) dailyFinalized(ctx context.Context, serviceID, day string) (bool, error) {
	raw, err := s.client.HGet(ctx, s.dailyKey(serviceID, day), "finalized").Result()
	if errors.Is(err, valkey.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return raw != "" && raw != "0", nil
}

func (s *ValkeyStore) servicesKey() string {
	return s.key("services")
}

func (s *ValkeyStore) serviceKey(serviceID string) string {
	return s.key("service", serviceID)
}

func (s *ValkeyStore) instanceKey(instanceID int64) string {
	return s.key("instance", strconv.FormatInt(instanceID, 10))
}

func (s *ValkeyStore) instanceExpirationsKey() string {
	return s.key("instance-expirations")
}

func (s *ValkeyStore) sampleKey(serviceID, day string) string {
	return s.key("samples", serviceID, day)
}

func (s *ValkeyStore) sampleDaysKey(serviceID string) string {
	return s.key("sample-days", serviceID)
}

func (s *ValkeyStore) dailyKey(serviceID, day string) string {
	return s.key("daily", serviceID, day)
}

func (s *ValkeyStore) dailyDaysKey(serviceID string) string {
	return s.key("daily-days", serviceID)
}

func (s *ValkeyStore) key(parts ...string) string {
	prefix := strings.Trim(s.namespace, ":")
	if prefix == "" {
		prefix = defaultValkeyKeyPrefix
	}
	if len(parts) == 0 {
		return prefix
	}
	return prefix + ":" + strings.Join(parts, ":")
}

func serviceFromValkeyHash(serviceID string, fields map[string]string) (Service, error) {
	createdAt, err := int64Field(fields, "created_at")
	if err != nil {
		return Service{}, err
	}
	lastSeenAt, err := int64Field(fields, "last_seen_at")
	if err != nil {
		return Service{}, err
	}
	intervalNanos, err := int64Field(fields, "sample_interval_nanos")
	if err != nil {
		return Service{}, err
	}
	name := fields["name"]
	if name == "" {
		name = serviceID
	}
	return Service{
		ID:             serviceID,
		Name:           name,
		Description:    fields["description"],
		CreatedAt:      fromUnixNano(createdAt),
		LastSeenAt:     fromUnixNano(lastSeenAt),
		SampleInterval: time.Duration(intervalNanos),
	}, nil
}

func dailyFromValkeyHash(serviceID, day string, fields map[string]string) (DailyStatus, error) {
	upSlots, err := intField(fields, "up_slots")
	if err != nil {
		return DailyStatus{}, err
	}
	expectedSlots, err := intField(fields, "expected_slots")
	if err != nil {
		return DailyStatus{}, err
	}
	finalized, err := intField(fields, "finalized")
	if err != nil {
		return DailyStatus{}, err
	}
	return DailyStatus{
		ServiceID:     serviceID,
		Day:           day,
		UpSlots:       upSlots,
		ExpectedSlots: expectedSlots,
		Finalized:     finalized != 0,
	}, nil
}

// Parsed as int rather than narrowed from int64Field, so an out-of-range value
// reports strconv.ErrRange instead of silently truncating on 32-bit builds.
func intField(fields map[string]string, name string) (int, error) {
	raw := fields[name]
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("valkey uptime store: parse %s: %w", name, err)
	}
	return value, nil
}

func int64Field(fields map[string]string, name string) (int64, error) {
	raw := fields[name]
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("valkey uptime store: parse %s: %w", name, err)
	}
	return value, nil
}

func valkeyDayScore(day string) (int64, error) {
	parsed, err := time.Parse("2006-01-02", day)
	if err != nil {
		return 0, fmt.Errorf("valkey uptime store: parse day %q: %w", day, err)
	}
	return parsed.Unix() / int64((24 * time.Hour / time.Second)), nil
}

func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func fromUnixNano(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v).UTC()
}
