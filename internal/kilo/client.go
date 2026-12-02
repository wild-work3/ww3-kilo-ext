package kilo

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wild-work3/ww3-protocol/authflow"
	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/meta"
)

// Client 是 Kilo 免费池的上游客户端。
//
// 与旧版 dev/internal/kilo.Client 的差异只在签名：旧版要实现 provider.Upstream
// 的方法集（RefreshToken/UserResource/DailyCheckin 等空实现），ww3 里渠道只暴露
// 真正会被调用的两个动作（ChatStream / FetchModels），语义不变。
type Client struct {
	HTTP        *http.Client // 非流式：带总超时
	StreamHTTP  *http.Client // 流式：不设总超时，靠 idle 看门狗兜底
	IdleTimeout time.Duration
	Base        string
	cfgErr      error // 配置非法（如代理串解析失败）；请求时直接报错，不静默回退
}

// NewClient 按渠道配置构造客户端。
func NewClient(cfg Config) *Client {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 15 * time.Second,
		}).DialContext,
		// 强制 HTTP/1.1：上游网关的 h2 连接在长流下更容易被中间设备掐断。
		ForceAttemptHTTP2:     false,
		TLSNextProto:          map[string]func(string, *tls.Conn) http.RoundTripper{},
		TLSHandshakeTimeout:   10 * time.Second,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: headerTimeout,
		ExpectContinueTimeout: 1 * time.Second,
	}
	pu, perr := parseProxy(cfg.Proxy)
	if perr == nil && pu != nil {
		tr.Proxy = http.ProxyURL(pu)
	}
	return &Client{
		HTTP:        &http.Client{Timeout: cfg.TimeoutDur(), Transport: tr},
		StreamHTTP:  &http.Client{Transport: tr},
		IdleTimeout: DefaultIdleTimeout,
		Base:        cfg.Base(),
		// 代理串写错时不能静默回退到环境变量代理（那会把流量发到用户没指定的出口）。
		cfgErr: perr,
	}
}

// parseProxy 解析代理串；空串或非法返回 (nil, nil)（退回环境变量）。
func parseProxy(p string) (*url.URL, error) {
	p = strings.TrimSpace(p)
	if p == "" {
		return nil, nil
	}
	u, err := url.Parse(p)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("代理地址非法: %s", p)
	}
	return u, nil
}

// base 返回上游基址（去掉尾部斜杠）。
func (c *Client) base() string {
	if c != nil {
		if b := strings.TrimSpace(c.Base); b != "" {
			return strings.TrimRight(b, "/")
		}
	}
	return DefaultBase
}

// idleTimeout 返回流式空闲超时。
func (c *Client) idleTimeout() time.Duration {
	if c != nil && c.IdleTimeout > 0 {
		return c.IdleTimeout
	}
	return DefaultIdleTimeout
}

// headered 补齐公共请求头。免费池不需要任何凭据头（无 Authorization / key / 指纹）。
func headered(req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("User-Agent", userAgent)
}

// ChatStream 发起流式对话请求。
//
// 返回 (rc, status, body, err)：
//   - 传输层失败 → (nil, 0, nil, err)
//   - 上游 >= 400 → (nil, status, 错误正文, nil)：正文里含付费提示/审核原因，
//     由调用方分类后透传
//   - 成功 → (idle 包裹的 body, 200, nil, nil)
//
// 强制 stream=true：客户端要非流式时由调用方本地收敛。
func (c *Client) ChatStream(ctx context.Context, body []byte) (io.ReadCloser, int, []byte, error) {
	if c.cfgErr != nil {
		return nil, 0, nil, NewErr(errkind.BadParams, 0, c.cfgErr.Error())
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, 0, nil, fmt.Errorf("kilo: empty request body")
	}
	obj["stream"] = true
	buf, err := json.Marshal(obj)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("kilo: 请求体序列化失败: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base()+EpChat, strings.NewReader(string(buf)))
	if err != nil {
		return nil, 0, nil, err
	}
	headered(req)
	resp, err := c.StreamHTTP.Do(req)
	if err != nil {
		// 传输层失败归 Conn（可轮转），不要归 Server（不可轮转）：
		// 连接层抖动应该允许 core 换模型/换路由再试。
		return nil, 0, nil, NewErr(kindOfNetErr(err), 0, "连接上游失败: "+err.Error())
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		// 上游错误详情含付费提示与审核原因，1MB 足够。
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, resp.StatusCode, raw, nil
	}
	return NewIdleReader(resp.Body, c.idleTimeout()), resp.StatusCode, nil, nil
}

// FetchModels 拉取模型清单并逐模型标注倍率。
//
// 免费池一律 0 倍率。Explicit=true 让面板显示「免费」而不是「未知」——
// 这里确实知道它是 0，因为它根本不在计费面上（对齐旧版 FetchModelPricing）。
// 静态兜底条目同样是免费池成员，同样标注。
func (c *Client) FetchModels(ctx context.Context) []meta.ModelInfo {
	ms := c.fetchModels(ctx)
	yes := true
	for i := range ms {
		ms[i].Pricing = &meta.Pricing{Rate: 0, Explicit: &yes}
	}
	return ms
}

// fetchModels 拉取模型清单。
//
// 任何失败（网络/HTTP/空清单）都退回静态兜底且**不报错**：清单拉不到不该让渠道
// 在面板里消失，也不该被当成账号故障——本渠道没有账号。
func (c *Client) fetchModels(ctx context.Context) []meta.ModelInfo {
	rows, err := c.fetchListing(ctx)
	if err != nil || len(rows) == 0 {
		return StaticModels()
	}
	free := FilterFree(rows)
	if len(free) == 0 {
		return StaticModels()
	}
	return free
}

// fetchListing 拉取原始清单行。
func (c *Client) fetchListing(ctx context.Context) ([]listingRow, error) {
	if c.cfgErr != nil {
		return nil, c.cfgErr
	}
	cctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, c.base()+EpModels, nil)
	if err != nil {
		return nil, err
	}
	headered(req)
	req.Header.Set("Accept", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("kilo: models http %d", resp.StatusCode)
	}
	var out struct {
		Data []listingRow `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

// ---------- 虚拟账号 ----------

// Auth 是本渠道的虚拟账号（免费池无凭据，字段仅用于展示与稳定标识）。
type Auth struct {
	AccessToken string `json:"accessToken,omitempty"`
	ExpiresAt   int64  `json:"expiresAt,omitempty"` // Unix 秒
	UID         string `json:"uid,omitempty"`
	Nickname    string `json:"nickname,omitempty"`
	Region      string `json:"region,omitempty"`
}

// AnonymousAuth 返回整池唯一的虚拟账号。
//
// 占位 token：上游免费池不校验凭据，但内部结构需要非空；
// ExpiresAt 取远期值，让「需刷新」判定恒假——否则反复刷新这个唯一账号只会换来
// 一次无谓的冷却。
func AnonymousAuth() *Auth {
	return &Auth{
		AccessToken: anonymousToken,
		ExpiresAt:   NoExpiry,
		UID:         AnonymousUID,
		Nickname:    AnonymousName,
		Region:      AuthPrefix,
	}
}

// IsAnonymous 报告该账号是否走免费池车道（本渠道恒为 true）。
func (a *Auth) IsAnonymous() bool {
	if a == nil {
		return true
	}
	return a.UID == AnonymousUID || a.UID == "" || strings.TrimSpace(a.AccessToken) == anonymousToken
}

// ExpiresAtText 返回 RFC3339 文本（空表示未知）。
func (a *Auth) ExpiresAtText() string {
	if a == nil || a.ExpiresAt <= 0 {
		return ""
	}
	return time.Unix(a.ExpiresAt, 0).Format(time.RFC3339)
}

// RegionOf 返回账号所属区域（单区域，固定为渠道前缀）。
func (a *Auth) RegionOf() string {
	if a == nil || strings.TrimSpace(a.Region) == "" {
		return AuthPrefix
	}
	return a.Region
}

// AuthFileName 返回账号的稳定文件名（不含 .json）：kilo-kilo-anonymous。
//
// 本渠道**不落盘**凭据（无凭据可存）；这个值只作为 accounts.list 里下发的
// 跨进程稳定标识，core 用它做账号键。
func AuthFileName(a *Auth) string {
	uid := AnonymousUID
	if a != nil && strings.TrimSpace(a.UID) != "" {
		uid = strings.TrimSpace(a.UID)
	}
	return AuthPrefix + "-" + uid
}

// LoginKind 返回本渠道的登录范式（none）。
func LoginKind() string { return string(authflow.TypeNone) }
