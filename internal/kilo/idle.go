package kilo

import (
	"errors"
	"io"
	"sync"
	"time"
)

// ErrIdleTimeout 表示上游流在空闲超时内没有任何字节到达。
var ErrIdleTimeout = errors.New("idle timeout: 上游流空闲超时")

// NewIdleReader 包一层空闲看门狗：连续 idle 时长没有**任何字节**到达就关闭底层流。
//
// 关键点（本渠道必须）：计时按「读到字节」刷新，而不是按「解析出事件」刷新。
// 上游排队时下发的 `: KILO PROCESSING` 是 SSE 注释行，通用解析器会跳过它，
// 但它恰恰证明连接活着——字节级刷新才能让这些保活行发挥作用。
func NewIdleReader(rc io.ReadCloser, idle time.Duration) io.ReadCloser {
	if rc == nil || idle <= 0 {
		return rc
	}
	r := &idleReader{rc: rc, idle: idle}
	r.timer = time.AfterFunc(idle, r.fire)
	return r
}

type idleReader struct {
	rc    io.ReadCloser
	idle  time.Duration
	mu    sync.Mutex
	timer *time.Timer
	fired bool
}

func (r *idleReader) fire() {
	r.mu.Lock()
	r.fired = true
	r.mu.Unlock()
	_ = r.rc.Close()
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if n > 0 {
		r.mu.Lock()
		if !r.fired && r.timer != nil {
			r.timer.Reset(r.idle)
		}
		r.mu.Unlock()
	}
	if err != nil {
		r.mu.Lock()
		fired := r.fired
		r.mu.Unlock()
		if fired {
			return n, ErrIdleTimeout
		}
	}
	return n, err
}

func (r *idleReader) Close() error {
	r.mu.Lock()
	if r.timer != nil {
		r.timer.Stop()
	}
	r.mu.Unlock()
	return r.rc.Close()
}
