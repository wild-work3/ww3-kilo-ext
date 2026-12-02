package kilo

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/wild-work3/ww3-protocol/errkind"
)

// TestParseStreamSkipsCommentLines 验证排队保活注释行不会打断解析，
// 且不会污染正文——`: KILO PROCESSING` 正是上游排队时的保活手段。
func TestParseStreamSkipsCommentLines(t *testing.T) {
	src := strings.Join([]string{
		": KILO PROCESSING",
		"",
		`data: {"choices":[{"delta":{"reasoning_content":"想"}}]}`,
		": KILO PROCESSING",
		`data: {"choices":[{"delta":{"content":"你好"}}]}`,
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`,
		`data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18,"prompt_tokens_details":{"cached_tokens":4}}}`,
		"data: [DONE]",
		"",
	}, "\n")

	var events []string
	var text strings.Builder
	usage, finish, err := ParseStream(strings.NewReader(src), func(ev string, payload any) error {
		events = append(events, ev)
		if ev == "text.delta" {
			if m, ok := payload.(map[string]any); ok {
				text.WriteString(m["content"].(string))
			}
		}
		return nil
	}, "kilo/kilo-auto/free")
	if err != nil {
		t.Fatalf("ParseStream 失败: %v", err)
	}
	if finish != "stop" {
		t.Fatalf("finish=%q，期望 stop", finish)
	}
	if text.String() != "你好" {
		t.Fatalf("正文=%q，期望 你好", text.String())
	}
	if usage == nil || usage.PromptTokens != 11 || usage.CompletionTokens != 7 || usage.TotalTokens != 18 {
		t.Fatalf("usage=%+v，期望 11/7/18", usage)
	}
	if usage.Cache == nil || !usage.Cache.CachedReported || usage.Cache.Cached != 4 {
		t.Fatalf("cache=%+v，期望 cached=4 且已上报", usage.Cache)
	}
	want := []string{"reasoning.delta", "text.delta"}
	if len(events) != len(want) {
		t.Fatalf("事件=%v，期望 %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("事件=%v，期望 %v", events, want)
		}
	}
}

// TestIdleReaderRefreshedByCommentBytes 验证空闲看门狗按**字节**刷新：
// 只有注释行（无 data 事件）时也绝不能被判定为空闲超时。
func TestIdleReaderRefreshedByCommentBytes(t *testing.T) {
	pr, pw := io.Pipe()
	rc := NewIdleReader(pr, 150*time.Millisecond)
	defer rc.Close()

	go func() {
		for i := 0; i < 6; i++ {
			if _, err := pw.Write([]byte(": KILO PROCESSING\n\n")); err != nil {
				return
			}
			time.Sleep(60 * time.Millisecond)
		}
		pw.Close()
	}()

	buf := make([]byte, 4096)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n, err := rc.Read(buf)
		if n > 0 {
			continue
		}
		if err != nil {
			if errors.Is(err, ErrIdleTimeout) {
				t.Fatalf("注释行保活期间被判定空闲超时")
			}
			if errors.Is(err, io.EOF) {
				return
			}
			t.Fatalf("读取失败: %v", err)
		}
	}
	t.Fatal("超时未结束")
}

// TestUpstreamModel 验证只剥第一段前缀（上游 ID 自身可能带斜杠）。
func TestUpstreamModel(t *testing.T) {
	cases := []struct{ in, want, errSub string }{
		{"kilo/kilo-auto/free", "kilo-auto/free", ""},
		{"kilo/nvidia/nemotron-3.5-super-vl:free", "nvidia/nemotron-3.5-super-vl:free", ""},
		{"kilo-auto/free", "kilo-auto/free", ""},
		{"raccoon/foo", "", "不属于本渠道"},
		{"", "", "缺 model"},
		{"kilo/", "", "模型名为空"},
	}
	for _, c := range cases {
		got, err := UpstreamModel(c.in)
		if c.errSub != "" {
			if err == nil || !strings.Contains(err.Error(), c.errSub) {
				t.Fatalf("UpstreamModel(%q) err=%v，期望含 %q", c.in, err, c.errSub)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Fatalf("UpstreamModel(%q)=(%q,%v)，期望 %q", c.in, got, err, c.want)
		}
	}
}

// TestClassifyNeverSessionDead 验证分类器绝不返回 SessionDead：
// 那会让 pool 永久禁用唯一的虚拟账号，而本渠道没有重新登录这条路。
func TestClassifyNeverSessionDead(t *testing.T) {
	for _, status := range []int{0, 400, 401, 402, 403, 404, 429, 500, 503} {
		for _, body := range []string{"", "unauthorized", "invalid token", "PAID_MODEL_AUTH_REQUIRED", "moderation flagged"} {
			if k := Classify(status, body); k == errkind.SessionDead {
				t.Fatalf("Classify(%d,%q) 返回 session_dead", status, body)
			}
		}
	}
}

// TestIdleReaderFiresOnSilence 验证真静默会触发空闲超时（不是无限等待）。
func TestIdleReaderFiresOnSilence(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	rc := NewIdleReader(pr, 80*time.Millisecond)
	defer rc.Close()

	buf := make([]byte, 64)
	_, err := rc.Read(buf)
	if !errors.Is(err, ErrIdleTimeout) {
		t.Fatalf("静默读取 err=%v，期望 ErrIdleTimeout", err)
	}
}

// TestParseStreamErrorFrame 验证上游错误帧按 kilo.Classify 归类（付费模型提示 → client）。
func TestParseStreamErrorFrame(t *testing.T) {
	src := `data: {"error":{"message":"PAID_MODEL_AUTH_REQUIRED: model needs a key","status":400}}` + "\n"
	_, _, err := ParseStream(strings.NewReader(src), func(string, any) error { return nil }, "kilo/x")
	if err == nil {
		t.Fatal("期望返回错误")
	}
	e, ok := err.(*Error)
	if !ok {
		t.Fatalf("err 类型=%T，期望 *Error", err)
	}
	if e.Kind != errkind.Client || e.Status != 400 {
		t.Fatalf("kind=%v status=%d，期望 client/400", e.Kind, e.Status)
	}
}
