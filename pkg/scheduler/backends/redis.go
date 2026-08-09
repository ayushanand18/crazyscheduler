package backends

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/ayushanand18/crazyqueue/pkg/redisconfig"
	"github.com/ayushanand18/crazyscheduler/pkg/scheduler/types"
	"github.com/redis/go-redis/v9"
)

const redisSchedulerKey = "scheduler:pending"

// popDueScript atomically claims and removes all items due by the given score.
var popDueScript = redis.NewScript(`
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '0', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #items == 0 then return {} end
redis.call('ZREM', KEYS[1], unpack(items))
return items
`)

type redisSchedulerBackend struct {
	client *redis.Client
}

func NewRedisSchedulerBackend(address string) (types.SchedulerBackend, error) {
	opt, err := redisconfig.ParseOptions(address)
	if err != nil {
		return nil, fmt.Errorf("invalid redis address %q: %w", address, err)
	}

	client := redis.NewClient(opt)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, err
	}

	return &redisSchedulerBackend{client: client}, nil
}

func (b *redisSchedulerBackend) Add(ctx context.Context, item types.ScheduledItem) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}

	score := float64(item.ScheduledAt.UnixMilli())
	return b.client.ZAdd(ctx, redisSchedulerKey, redis.Z{
		Score:  score,
		Member: string(data),
	}).Err()
}

func (b *redisSchedulerBackend) PopDue(ctx context.Context, now time.Time, limit int) ([]types.ScheduledItem, error) {
	nowMs := strconv.FormatInt(now.UnixMilli(), 10)
	res, err := popDueScript.Run(ctx, b.client, []string{redisSchedulerKey}, nowMs, strconv.Itoa(limit)).StringSlice()
	if err != nil && err != redis.Nil {
		return nil, err
	}

	items := make([]types.ScheduledItem, 0, len(res))
	for _, raw := range res {
		var item types.ScheduledItem
		if err := json.Unmarshal([]byte(raw), &item); err != nil {
			continue
		}
		items = append(items, item)
	}

	return items, nil
}

func (b *redisSchedulerBackend) Close() {
	b.client.Close()
}
