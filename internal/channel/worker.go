package channel

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"wild-work3/kilo-ext/internal/kilo"
	"github.com/wild-work3/ww3-protocol/chat"
	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/plugin"
)

// generate 是 chat.generate 的实现：解析请求 → 选账号 → 构造上游体 → 流式透传。
func (d *Daemon) generate(ctx context.Context, raw Raw, emit plugin.Emit) (Raw, *Err) {
	var req chat.GenerateRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "请求体解析失败: %v", err)
	}

	// 陷阱 20：渠道配置在 req.ChannelConfig 里（不是顶层 params），
	// mergeConfig 会用请求内嵌配置覆盖外层 config.json。
	cfg := channelConfig(raw)
	cfg = mergeConfig(cfg, req)

	// 模型归属校验：只剥第一段前缀（上游 ID 自身可能带斜杠，如 kilo-auto/free）。
	model, merr := kilo.UpstreamModel(req.Model)
	if merr != nil {
		return nil, errf(errkind.ModelBlocked, errkind.ScopeModel, "%s", merr.Error())
	}

	a, aerr := d.account(ctx, cfg, req.AccountUID)
	if aerr != nil {
		return nil, errf(aerr.Kind, scopeOfKind(aerr.Kind), "%s", aerr.Msg)
	}

	client := d.client(cfg)
	body, err := buildUpstreamBody(&req, model)
	if err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "构造上游请求失败: %v", err)
	}

	start := time.Now()
	rc, status, respBody, err := client.ChatStream(ctx, body)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			d.recordChat(a, req.Model, false, errkind.Cancel, nil, 0, time.Since(start))
			return nil, errf(errkind.Cancel, errkind.ScopeRequest, "请求已取消")
		}
		e := kilo.AsError(err, errkind.Server)
		d.recordChat(a, req.Model, false, e.Kind, nil, 0, time.Since(start))
		return nil, errf(e.Kind, scopeOfKind(e.Kind), "上游请求失败: %s", e.Msg)
	}

	// 陷阱 21：**先判 rc == nil 再 defer rc.Close()** —— 非 200 时 rc 为 nil。
	if rc == nil {
		kind := kilo.Classify(status, string(respBody))
		if kind == "" {
			kind = errkind.Server
		}
		e := kilo.AsError(errFromStatus(status, respBody), kind)
		d.recordChat(a, req.Model, false, e.Kind, nil, 0, time.Since(start))
		return nil, errf(kind, scopeOfKind(kind), "上游返回 %d: %s", status, e.Msg)
	}
	defer rc.Close()

	// 首字耗时：第一条增量事件的时间（reasoning 也算首字，否则思考型模型会显示 0）。
	var firstMs int64
	wrapped := func(ev string, payload any) error {
		if firstMs == 0 && (ev == "text.delta" || ev == "reasoning.delta" || ev == "tool_call.delta") {
			firstMs = time.Since(start).Milliseconds()
		}
		return emit(ev, payload)
	}

	usage, finish, perr := kilo.ParseStream(rc, kilo.Emitter(wrapped), model)
	if perr != nil {
		if errors.Is(perr, context.Canceled) || errors.Is(perr, context.DeadlineExceeded) || ctx.Err() != nil {
			d.recordChat(a, req.Model, false, errkind.Cancel, usage, int(firstMs), time.Since(start))
			return nil, errf(errkind.Cancel, errkind.ScopeRequest, "请求已取消")
		}
		e := kilo.AsError(perr, errkind.Server)
		if errors.Is(perr, kilo.ErrIdleTimeout) {
			e = kilo.AsError(perr, errkind.IdleTimeout)
		}
		d.recordChat(a, req.Model, false, e.Kind, usage, int(firstMs), time.Since(start))
		return nil, errf(e.Kind, scopeOfKind(e.Kind), "流式读取失败: %s", e.Msg)
	}

	if finish == "" {
		finish = "stop"
	}
	_ = emit("finish_reason", map[string]any{"reason": finish})
	if usage == nil {
		usage = &chat.Usage{}
	}
	usage.FirstTokenMs = firstMs
	usage.TimeMs = time.Since(start).Milliseconds()
	_ = emit("usage", usage)
	_ = emit("completed", map[string]any{})
	d.recordChat(a, req.Model, true, "", usage, int(firstMs), time.Since(start))
	return mustJSON(usage), nil
}

// buildUpstreamBody 把协议请求拼成上游 OpenAI 兼容请求体。
func buildUpstreamBody(req *chat.GenerateRequest, model string) ([]byte, error) {
	m := map[string]any{}
	if len(req.Extra) > 0 {
		_ = json.Unmarshal(req.Extra, &m)
	}
	if m == nil {
		m = map[string]any{}
	}
	// 协议层字段不下发上游。
	delete(m, "channel_config")
	delete(m, "account_uid")
	delete(m, "conversation_id")
	// 思考档位：本渠道不透传（上游默认即最深思考，下发任何档位都会削弱它）。
	delete(m, "reasoning_effort")
	delete(m, "thinking")

	m["model"] = model
	m["messages"] = req.Messages
	m["stream"] = true
	if len(req.Tools) > 0 {
		m["tools"] = req.Tools
	}
	if req.ToolChoice != nil {
		m["tool_choice"] = req.ToolChoice
	}
	if req.Temperature != nil {
		m["temperature"] = *req.Temperature
	}
	if req.MaxTokens != nil {
		m["max_tokens"] = *req.MaxTokens
	}
	// 归一化由核心完成；这里只补上游必需项：末帧 usage 要靠它才下发。
	if _, ok := m["stream_options"]; !ok {
		m["stream_options"] = map[string]any{"include_usage": true}
	}
	return json.Marshal(m)
}

// errFromStatus 把上游错误正文整理成 *kilo.Error（尽量取出可读 message）。
func errFromStatus(status int, body []byte) error {
	msg := string(body)
	var w struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Msg     string `json:"msg"`
	}
	if err := json.Unmarshal(body, &w); err == nil {
		switch {
		case w.Message != "":
			msg = w.Message
		case w.Msg != "":
			msg = w.Msg
		}
	}
	if msg == "" {
		msg = "上游未返回错误详情"
	}
	return kilo.NewErr(kilo.Classify(status, msg), status, msg)
}

// recordChat 写入一条会话统计（fail-open）。
func (d *Daemon) recordChat(a *kilo.Auth, model string, ok bool, kind errkind.Kind, usage *chat.Usage, firstTokenMs int, dtime time.Duration) {
	if d.stat == nil {
		return
	}
	rec := statRecord{Kind: "chat", OK: ok, Model: model, Time: dtime}
	if a != nil {
		rec.Account = a.UID
		rec.Region = a.RegionOf()
	}
	if kind != "" {
		rec.ErrKind = string(kind)
	}
	if usage == nil {
		rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens = -1, -1, -1
	} else {
		rec.PromptTokens = usage.PromptTokens
		rec.CompletionTokens = usage.CompletionTokens
		rec.TotalTokens = usage.TotalTokens
		rec.PromptReported = usage.PromptReported
		rec.CompletionReported = usage.CompletionReported
		rec.TotalReported = usage.TotalReported
		if usage.Cache != nil {
			rec.CachedTokens = usage.Cache.Cached
			rec.CachedReported = usage.Cache.CachedReported
		}
	}
	rec.FirstTokenMs = firstTokenMs
	if rec.FirstTokenMs == 0 && usage != nil && usage.FirstTokenMs > 0 {
		rec.FirstTokenMs = int(usage.FirstTokenMs)
	}
	d.appendStat(rec)
}
