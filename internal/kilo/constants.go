// Package kilo 实现 Kilo AI 免费池渠道（kilo-ext）的上游协议与领域逻辑。
//
// 渠道特性（2026-10-17 依据 dsh-our-free-model 的 src/kilo.js 142 行只读分析得出，
// 移植自 dev/internal/kilo/constants.go）：
//   - **免密**：网关的免费池不需要任何凭据——没有 Authorization、没有 key、也没有
//     指纹头。本仓所有渠道里启动成本最低的一条。
//   - **免费集合由上游声明**：模型清单里 `isFree === true` 的行才是本渠道的服务范围；
//     请求付费 id 会得到 `PAID_MODEL_AUTH_REQUIRED`（凭据问题，不是请求问题），
//     故不在清单侧按模型名猜「哪个像免费」。
//   - **无账号**：没有登录、没有 token 轮换、没有签到、没有积分——与 oczen 同属
//     「无账号渠道」形态（R16）：不建 auth 加载器、不进 reloadAccounts，
//     由 accounts.list 下发唯一虚拟账号（凭据不落盘）。
//   - **SSE 注释行**：上游在排队时下发 `: KILO PROCESSING` 这类注释行来保活。
//     通用 SSE 解析会跳注释行，故无需在渠道侧特判；但**绝不能**把它当成 idle
//     超时的证据（它恰恰证明连接活着）。idle 计时按「读到字节」刷新，见 idle.go。
//   - 为什么不预先接备用上游通道（backuplink）：本仓与参考实现都没有观测到该网关的
//     地区限制（没有 403 RegionError 记录）。按 R57「备用通道默认不参与任何请求，仅
//     渠道按需取用」，在没有证据的情况下接上它，等于把流量默认发给第三方出口——那是
//     比「暂时不可用」更坏的默认值。若实测出现地区拒绝，再按 R62 的 backuplink.Replay
//     编排补上（oczen 与 cline 是现成范式）。
package kilo

import (
	"encoding/json"
	"strings"
	"time"
)

const (
	// ChannelName 是渠道标识，同时是模型名前缀：客户端填 "kilo/<上游模型ID>"。
	ChannelName = "kilo"
	// AuthPrefix 是凭据文件名前缀（本渠道无凭据，仅作账号稳定标识用）。
	AuthPrefix = ChannelName

	// DefaultBase 是上游网关基址。
	DefaultBase = "https://api.kilo.ai/api/gateway"
	// EpChat / EpModels 是网关端点（相对 DefaultBase）。
	EpChat   = "/chat/completions"
	EpModels = "/models"

	// AnonymousUID 是整池唯一的虚拟账号（不可增删停用）。
	AnonymousUID = "kilo-anonymous"
	// AnonymousName 是该虚拟账号的展示名。
	AnonymousName = "免费池"
	// anonymousToken 是占位凭据：上游免费池不校验凭据，但内部结构需要非空。
	anonymousToken = "public"

	// userAgent 如实标识本工具（上游不校验指纹）。
	userAgent = "wild-work"

	// NoExpiry 是虚拟账号的到期时刻（2100-01-01）。
	// 必须是远期值：core 对 expires_at <= 0 恒判定「需刷新」，会让 server 与
	// 定价刷新路径反复调用 accounts.refresh 并冷却这个唯一账号。
	NoExpiry int64 = 4102444800

	// DefaultModel 是离线兜底的唯一模型（有公开出处的自动路由入口）。
	DefaultModel = "kilo-auto/free"

	// requestTimeout 是非流式请求的总超时兜底（旧版固定 2 分钟）。
	// 渠道配置里的 timeout（秒）优先；config.schema 的面板默认值是 300。
	requestTimeout = 2 * time.Minute
	// listTimeout 是模型清单拉取超时（旧版参考实现 15s，留国内出口余量）。
	listTimeout = 20 * time.Second
	// headerTimeout 是等待响应头的上限（流式请求靠它兜住建连后的静默）。
	headerTimeout = 120 * time.Second
	// DefaultIdleTimeout 是流式读的空闲超时（无字节到达）。
	// 与旧版一致取 idle.DefaultTimeout = 300s；上游排队时靠 `: KILO PROCESSING`
	// 保活，放宽阈值比掐断长回答安全。
	DefaultIdleTimeout = 300 * time.Second
	// DefaultTimeoutSeconds 是 config.schema 里 timeout 的默认值（秒）。
	DefaultTimeoutSeconds = 300
)

// Config 是 channel_config 里与 kilo 相关的配置项。
type Config struct {
	Proxy   string `json:"proxy,omitempty"`
	Timeout int    `json:"timeout,omitempty"`  // 秒；0 表示默认
	BaseURL string `json:"base_url,omitempty"` // 覆盖上游基址（联调/自建反代用）
}

// ParseConfig 尽力解析渠道配置；空/非法时返回零值（不报错，交由调用方决定）。
func ParseConfig(raw json.RawMessage) Config {
	var c Config
	if len(raw) == 0 {
		return c
	}
	_ = json.Unmarshal(raw, &c)
	return c
}

// Base 返回上游基址（去掉尾部斜杠）。
func (c Config) Base() string {
	if s := strings.TrimSpace(c.BaseURL); s != "" {
		return strings.TrimRight(s, "/")
	}
	return DefaultBase
}

// TimeoutDur 返回非流式请求总超时。
//
// 渠道配置里的 timeout（秒）优先；未配置时退回旧版的 requestTimeout（2 分钟）。
func (c Config) TimeoutDur() time.Duration {
	if c.Timeout > 0 {
		return time.Duration(c.Timeout) * time.Second
	}
	return requestTimeout
}

// PrefixModel 给模型 ID 加渠道前缀（models.list 展示用）。
func PrefixModel(id string) string {
	if id == "" {
		return id
	}
	if strings.HasPrefix(id, ChannelName+"/") {
		return id
	}
	return ChannelName + "/" + id
}

// foreignPrefixes 是其它 ww3 渠道的模型命名空间前缀。
//
// 为什么需要这张表而不是「任何非 kilo 前缀都拒绝」：上游自身的模型 ID 常常带
// 斜杠（`kilo-auto/free`、`anthropic/claude-sonnet-4`），首段并不是渠道名，
// 一律当外渠道前缀会把合法模型打成 ModelBlocked。
var foreignPrefixes = map[string]bool{
	"oczen": true, "cline": true, "raccoon": true, "workbuddy": true,
	"workbuddyai": true, "qoder": true, "qwenwork": true, "traework": true,
	"glm": true, "minimax": true, "loomy": true, "monkeycode": true,
	"lobsterai": true, "zcode": true, "gemini": true, "codearts": true,
	"officeace": true, "custom-api": true,
}

// UpstreamModel 剥掉本渠道前缀并校验归属，返回真正发给上游的模型 ID。
//
// 只剥**第一段**（上游 ID 自身可能带斜杠）；裸 "<id>" 原样返回（CLI 直调）。
func UpstreamModel(full string) (string, error) {
	m := strings.TrimSpace(full)
	if m == "" {
		return "", errText("请求缺 model 字段")
	}
	i := strings.Index(m, "/")
	if i < 0 {
		return m, nil
	}
	pfx := m[:i]
	if pfx == ChannelName {
		m = strings.TrimSpace(m[i+1:])
		if m == "" {
			return "", errText("模型名为空")
		}
		return m, nil
	}
	if foreignPrefixes[pfx] {
		return "", errText("模型 " + full + " 属于 " + pfx + " 命名空间，不属于本渠道（" + ChannelName + "）")
	}
	// 首段不是渠道名 ⇒ 是上游自己的命名空间，原样透传。
	return m, nil
}

// errText 是极简错误类型（避免为一个字符串引入 fmt 依赖）。
type errText string

func (e errText) Error() string { return string(e) }
