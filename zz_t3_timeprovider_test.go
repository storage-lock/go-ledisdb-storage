package ledisdb_storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// fixedTimeProviderT3 是测试用固定时间源，用来证明注入的 TimeProvider 真的被 GetTime 使用。
type fixedTimeProviderT3 struct{ t time.Time }

func (f *fixedTimeProviderT3) GetTime(context.Context) (time.Time, error) { return f.t, nil }

// TestGetTimeUsesInjectedProvider 守着 T3 新增的时间源注入点。
// 此前 LedisDBStorageOptions 没有 TimeProvider 字段，GetTime 硬编码 time.Now()，
// 声明了 CapabilityReliableTime 却没有任何办法让使用方注入可靠时间源。
func TestGetTimeUsesInjectedProvider(t *testing.T) {
	fixed := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

	opts := NewLedisDBStorageOptions().SetTimeProvider(&fixedTimeProviderT3{t: fixed})
	assert.NotNil(t, opts.TimeProvider)
	s := &LedisDBStorage{options: opts}

	got, err := s.GetTime(context.Background())
	assert.NoError(t, err)
	assert.True(t, got.Equal(fixed), "GetTime 应使用注入的时间源，got %v", got)

	// 不注入时回退本机时间（LedisDB 不支持 TIME 命令）
	plain := &LedisDBStorage{options: NewLedisDBStorageOptions()}
	got2, err := plain.GetTime(context.Background())
	assert.NoError(t, err)
	assert.WithinDuration(t, time.Now(), got2, time.Second)

	// options 为 nil 时也不能 panic
	empty := &LedisDBStorage{}
	got3, err := empty.GetTime(context.Background())
	assert.NoError(t, err)
	assert.WithinDuration(t, time.Now(), got3, time.Second)
}
