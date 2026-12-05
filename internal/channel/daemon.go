// Package channel 是 kilo-ext（Kilo AI 免费池）渠道插件的实现：控制面 + 会话面同一份方法表。
//
// 运行形态（与 raccoon-ext / oczen-ext 一致）：`call` 一次性（stdin 一条 invoke →
// 事件 + result → 退出）与 `stdio` 常连；core 一律用 call，无常驻进程。
//
// 本渠道是「无账号渠道」（none 范式）：
//   - 没有登录、没有 token 轮换、没有签到、没有积分；
//   - 整池只有一个虚拟账号（kilo-anonymous），凭据不落盘，accounts.list 直接返回内存里那一条；
//   - 因此**不声明** auth.begin/status/finish/cancel（面板不显示「登录」按钮），
//     也不声明 rewards.claim。
package channel

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"wild-work3/kilo-ext/internal/kilo"
	"github.com/wild-work3/ww3-protocol/authflow"
	"github.com/wild-work3/ww3-protocol/chat"
	"github.com/wild-work3/ww3-protocol/cli"
	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/meta"
	"github.com/wild-work3/ww3-protocol/plugin"
	"github.com/wild-work3/ww3-protocol/stat"
)

// PluginID 是插件 ID（模型命名空间前缀同为 kilo）。
const PluginID = kilo.ChannelName

// Log 是插件进程级日志器（main 里初始化；nil 时静默）。
var Log *cli.Logger

// Manifest 返回插件清单。
//
// 能力表刻意不含 auth.begin/auth.status/auth.finish/auth.cancel/rewards.claim：
// 免费池没有登录态也没有签到活动，声明了只会让面板出现点不动的入口。
func Manifest() meta.Manifest {
	return meta.Manifest{
		ID:              PluginID,
		Name:            "Kilo 免费池（kilo）",
		// Anonymous:true = 开箱即用的免费通道（W3-78）：匿名免密，装上插件就能用，
		// 账号页不出「＋ Kilo」按钮（没有可添加的东西）。
		DefaultChannels: []meta.DefaultChannel{{ID: PluginID, Name: "Kilo", Config: map[string]any{}, Anonymous: true}},
		Version:         "1.0.2",
		Protocol:        meta.ProtocolRng{Min: 1, Max: 1},
		Execution: meta.Execution{
			Control:      plugin.ModeCall,
			Conversation: plugin.ModeCall,
			MaxWorkers:   4,
		},
		Capabilities: meta.Capabilities{
			Control: []string{
				"models.list", "config.schema", "config.get", "config.set",
				"auth.methods",
				"accounts.list", "accounts.resource_detail", "accounts.refresh",
				"credits.get", "stats.get", "health.check", "ping",
			},
			Conversation: []string{"chat.generate"},
		},
		Icon:  "kilo",
		Color: "#6c5ce7",
		Description: "Kilo AI 免费池渠道：免密匿名访问（无 Authorization/key/指纹头），" +
			"服务范围由上游模型清单的 isFree 声明，模型前缀 kilo。",
	}
}

// Daemon 是控制面状态（只有数据目录与统计；本渠道没有凭据仓库、没有登录流程）。
type Daemon struct {
	dataDir string
	stat    *stat.Store
}

// NewDaemon 创建控制面（dataDir 由 core 通过 --data 注入）。
func NewDaemon(dataDir string) *Daemon {
	return &Daemon{dataDir: dataDir, stat: stat.OpenFor(dataDir, PluginID)}
}

// Serve 运行插件（唯一形态 call，W3-65）。
func Serve(ctx context.Context, dataDir string, in io.Reader, out io.Writer) error {
	r := registry(NewDaemon(dataDir))
	// W3-59：请求/响应落盘（WW3_TRACE=1 时生效），联调复盘看「core 发了什么 / 我们回了什么」。
	r.SetTrace(cli.Trace(dataDir, PluginID))
	_ = plugin.ModeCall // 唯一形态（W3-65）：conversation/control 都只走 call
	return r.ServeOnce(ctx, in, out)
}

// registry 组装完整方法表（控制面 + 会话面）。
func registry(d *Daemon) *plugin.Registry {
	r := plugin.New()
	r.Lifecycle(Manifest())

	r.Handle("config.schema", func(_ context.Context, _ Raw) (Raw, *Err) {
		return mustJSON(configSchema()), nil
	})
	r.Handle("config.get", func(_ context.Context, p Raw) (Raw, *Err) {
		cfg := d.loadConfig()
		if in := parseConfig(p); in.Proxy != "" || in.BaseURL != "" || in.Timeout != 0 {
			cfg = mergeOne(cfg, in)
		}
		return mustJSON(map[string]any{"config": cfg}), nil
	})
	r.Handle("config.set", func(_ context.Context, p Raw) (Raw, *Err) {
		cfg := mergeOne(d.loadConfig(), parseConfig(p))
		if err := d.saveConfig(cfg); err != nil {
			return nil, errf(errkind.BadParams, errkind.ScopeRequest, "保存配置失败: %v", err)
		}
		return mustJSON(map[string]any{"ok": true}), nil
	})

	// 无登录：只声明 auth.methods（返回空方法表），不实现 begin/status/finish/cancel。
	r.Handle("auth.methods", func(_ context.Context, _ Raw) (Raw, *Err) {
		return mustJSON(d.authMethods()), nil
	})

	r.Handle("accounts.list", func(_ context.Context, _ Raw) (Raw, *Err) {
		return d.accountsList(), nil
	})
	r.Handle("accounts.resource_detail", func(_ context.Context, _ Raw) (Raw, *Err) {
		// 契约（W3-17 / docs/WW3_FRONTEND_API.md §3.4）：额度明细返回**裸数组**。
		// 上游免费池没有余额接口，恒返回空明细（不报错，避免面板刷新链报红）。
		return mustJSON([]meta.ResourceItem{}), nil
	})
	r.Handle("accounts.refresh", func(_ context.Context, _ Raw) (Raw, *Err) {
		// 免费池无凭据可刷：直接回报账号事实，保持调度器绿灯。
		return mustJSON(map[string]any{
			"ok":      true,
			"message": "免费池无凭据可刷新（匿名访问，恒定有效）",
		}), nil
	})

	r.Handle("models.list", func(ctx context.Context, p Raw) (Raw, *Err) {
		return d.modelsList(ctx, p), nil
	})
	r.Handle("credits.get", func(_ context.Context, _ Raw) (Raw, *Err) {
		// 上游无余额端点：balance=null（未提供，≠ 0），items 空。
		return mustJSON(map[string]any{
			"balance": nil,
			"items":   []meta.ResourceItem{},
			"unit":    "credits",
			"note":    "Kilo 免费池不计量积分，可用范围由上游模型清单的 isFree 声明",
		}), nil
	})
	r.Handle("stats.get", func(_ context.Context, p Raw) (Raw, *Err) {
		return d.statsGet(p), nil
	})

	r.HandleStream("chat.generate", d.generate)
	return r
}

// ---------- 配置 ----------

func (d *Daemon) configPath() string {
	if d.dataDir == "" {
		return ""
	}
	return filepath.Join(d.dataDir, "config.json")
}

func (d *Daemon) loadConfig() kilo.Config {
	p := d.configPath()
	if p == "" {
		return kilo.Config{}
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return kilo.Config{}
	}
	var cfg kilo.Config
	_ = json.Unmarshal(b, &cfg)
	return cfg
}

func (d *Daemon) saveConfig(cfg kilo.Config) error {
	p := d.configPath()
	if p == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func mergeOne(base, in kilo.Config) kilo.Config {
	if in.Proxy != "" {
		base.Proxy = in.Proxy
	}
	if in.Timeout != 0 {
		base.Timeout = in.Timeout
	}
	if in.BaseURL != "" {
		base.BaseURL = in.BaseURL
	}
	return base
}

// parseConfig 解析 core 下发的渠道配置（兼容 {"config":{...}} 与直给两种形态）。
func parseConfig(p Raw) kilo.Config {
	var w struct {
		Config kilo.Config `json:"config"`
	}
	if err := json.Unmarshal(p, &w); err == nil && (w.Config.Proxy != "" || w.Config.BaseURL != "" || w.Config.Timeout != 0) {
		return w.Config
	}
	var direct kilo.Config
	_ = json.Unmarshal(p, &direct)
	return direct
}

// channelConfig 解析 chat.generate 参数里的 channel_config 字段。
func channelConfig(raw Raw) kilo.Config {
	var w struct {
		ChannelConfig json.RawMessage `json:"channel_config"`
	}
	_ = json.Unmarshal(raw, &w)
	if len(w.ChannelConfig) == 0 {
		return kilo.Config{}
	}
	return kilo.ParseConfig(w.ChannelConfig)
}

// mergeConfig 用请求内嵌的渠道配置覆盖外层配置（非空字段优先）。
func mergeConfig(cfg kilo.Config, req chat.GenerateRequest) kilo.Config {
	in := kilo.ParseConfig(req.ChannelConfig)
	if in.Proxy != "" {
		cfg.Proxy = in.Proxy
	}
	if in.Timeout != 0 {
		cfg.Timeout = in.Timeout
	}
	if in.BaseURL != "" {
		cfg.BaseURL = in.BaseURL
	}
	return cfg
}

func configSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"proxy": map[string]any{
				"type":        "string",
				"title":       "代理",
				"description": "HTTP(S) 代理，例如 http://127.0.0.1:7890",
			},
			"timeout": map[string]any{
				"type":        "integer",
				"title":       "超时（秒）",
				"default":     kilo.DefaultTimeoutSeconds,
				"description": "上游请求超时（秒）",
			},
			"base_url": map[string]any{
				"type":        "string",
				"title":       "上游基址",
				"default":     kilo.DefaultBase,
				"description": "高级：覆盖上游基址（联调/自建反代用）",
			},
		},
	}
}

// ---------- 登录（none 范式）----------

// authMethods 返回空方法表：免费池不需要任何凭据。
//
// core 只在 capabilities 含 auth.begin 时才渲染「登录」按钮，本插件不声明它，
// 所以面板不会出现登录入口；这里返回 []（而非 nil，nil 会序列化成 null）。
func (d *Daemon) authMethods() authflow.MethodsResult {
	return authflow.MethodsResult{
		Region:  kilo.AuthPrefix,
		Methods: []authflow.Method{},
		Note:    "Kilo 免费池无需登录：不需要 Authorization、key 或指纹头，直接可用。",
	}
}

// ---------- 账号 ----------

// accountsList 返回唯一的虚拟账号（内存构造，不读盘）。
func (d *Daemon) accountsList() Raw {
	a := kilo.AnonymousAuth()
	out := []meta.AccountInfo{{
		UID:       a.UID,
		Nickname:  a.Nickname,
		Status:    "ok",
		LoginKind: kilo.LoginKind(),
		ExpiresAt: a.ExpiresAtText(),
		ChannelID: PluginID,
		Region:    a.RegionOf(),
		Prefixes:  []string{kilo.AuthPrefix},
		AuthFile:  kilo.AuthFileName(a),
	}}
	return mustJSON(map[string]any{"accounts": out})
}

// account 解析请求指向的账号。
//
// 整池只有一个虚拟账号，因此任何 uid 都映射到它（空、UID、展示名、auth_file 名皆可），
// 且**不要求**任何凭据文件存在——本渠道没有凭据。
func (d *Daemon) account(_ context.Context, _ kilo.Config, uid string) (*kilo.Auth, *kilo.Error) {
	a := kilo.AnonymousAuth()
	if s := strings.TrimSpace(uid); s != "" {
		switch s {
		case a.UID, a.Nickname, kilo.AuthFileName(a), kilo.AuthPrefix:
			// 都是同一个虚拟账号的等价标识。
		default:
			return nil, kilo.NewErr(errkind.Auth, 0, "本渠道只有匿名免费池账号（"+a.UID+"），未找到账号 "+s)
		}
	}
	return a, nil
}

// ---------- 模型 / 统计 ----------

// modelsList 拉取上游清单并筛出 isFree 行；任何失败退回静态兜底。
func (d *Daemon) modelsList(ctx context.Context, p Raw) Raw {
	cfg := mergeOne(d.loadConfig(), parseConfig(p))
	ms := d.client(cfg).FetchModels(ctx)
	if len(ms) == 0 {
		ms = kilo.StaticModels()
	}
	return mustJSON(map[string]any{"models": prefixModels(ms)})
}

func prefixModels(ms []meta.ModelInfo) []meta.ModelInfo {
	out := make([]meta.ModelInfo, 0, len(ms))
	for _, m := range ms {
		m.ID = kilo.PrefixModel(m.ID)
		out = append(out, m)
	}
	return out
}

func (d *Daemon) statsGet(p Raw) Raw {
	var q struct {
		Days int `json:"days"`
	}
	_ = json.Unmarshal(p, &q)
	days := q.Days
	if days <= 0 {
		days = 7
	}
	if d.stat == nil {
		return mustJSON(stat.Summary{Days: []stat.Day{}})
	}
	return mustJSON(stat.Summarize(d.stat.Query(days)))
}

// client 构造按配置定制的上游客户端。
func (d *Daemon) client(cfg kilo.Config) *kilo.Client {
	return kilo.NewClient(cfg)
}

// statRecord 是待写入统计的一条记录（会话面内部结构）。
type statRecord struct {
	Kind               string
	OK                 bool
	Model              string
	Account            string
	Region             string
	ErrKind            string
	PromptTokens       int
	CompletionTokens   int
	TotalTokens        int
	CachedTokens       int
	CachedReported     bool
	PromptReported     bool
	CompletionReported bool
	TotalReported      bool
	FirstTokenMs       int
	Time               time.Duration
}

// appendStat 把内部记录写入 stat.Store（fail-open；未上报 token 记 -1）。
func (d *Daemon) appendStat(rec statRecord) {
	if d.stat == nil {
		return
	}
	p, cp, t := rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens
	if p == 0 && cp == 0 && t == 0 {
		p, cp, t = -1, -1, -1
	}
	d.stat.Append(stat.Record{
		Kind:               rec.Kind,
		Channel:            PluginID,
		Account:            rec.Account,
		Region:             rec.Region,
		Model:              rec.Model,
		ErrKind:            rec.ErrKind,
		OK:                 rec.OK,
		PromptTokens:       p,
		CompletionTokens:   cp,
		TotalTokens:        t,
		CachedTokens:       rec.CachedTokens,
		CachedReported:     rec.CachedReported,
		PromptReported:     rec.PromptReported,
		CompletionReported: rec.CompletionReported,
		TotalReported:      rec.TotalReported,
		TimeMs:             int(rec.Time.Milliseconds()),
		FirstTokenMs:       rec.FirstTokenMs,
	})
}
