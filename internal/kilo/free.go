package kilo

import (
	"strings"

	"github.com/wild-work3/ww3-protocol/meta"
)

// 判定口径**只认上游声明**：清单行里 `isFree === true` 才算免费池
// （参考实现 catalog.js:330-331 的 isKiloFreeRow）。不按模型名含 "free" 猜——
// 那是 oczen 的口径（其上游不声明该字段）。

// listingRow 是 /models 清单行（只取本渠道用到的字段）。
type listingRow struct {
	ID                  string   `json:"id"`
	Name                string   `json:"name"`
	IsFree              bool     `json:"isFree"`
	ContextLength       int64    `json:"context_length"`
	SupportedParameters []string `json:"supported_parameters"`
	TopProvider         struct {
		ContextLength int64 `json:"context_length"`
	} `json:"top_provider"`
	MaxOutput int64 `json:"max_output"`
}

const (
	// defaultContextWindow 是参考实现 catalog.js:355 的兜底上下文窗口。
	// 只作估值，不当成上游事实。
	defaultContextWindow int64 = 131072
)

// IsFreeRow 报告清单行是否属于免费池。
func IsFreeRow(r listingRow) bool {
	return r.IsFree && strings.TrimSpace(r.ID) != ""
}

// rowToModelInfo 把清单行转成 meta.ModelInfo。
//
// context 优先取顶层 context_length，其次 top_provider.context_length；
// 两者都没有则退回 131072 并标记 ContextFromAPI=false。
// 能力位从 supported_parameters（小写）推导。
func rowToModelInfo(r listingRow) meta.ModelInfo {
	ctx := r.ContextLength
	if ctx <= 0 {
		ctx = r.TopProvider.ContextLength
	}
	if ctx <= 0 {
		ctx = defaultContextWindow
	}

	name := strings.TrimSpace(r.Name)
	if name == "" {
		name = r.ID
	}
	var caps meta.Capabilities2
	for _, p := range r.SupportedParameters {
		switch strings.ToLower(strings.TrimSpace(p)) {
		case "reasoning":
			caps.Reasoning = true
		case "tools", "tool_choice":
			caps.Tools = true
		case "vision", "image", "image_url":
			caps.Vision = true
		}
	}
	n := int(ctx)
	return meta.ModelInfo{
		ID:           strings.TrimSpace(r.ID),
		Name:         name,
		Context:      &n,
		Capabilities: caps,
	}
}

// staticFree 是离线兜底的免费模型清单。
//
// 只有这一条有公开可查出处：参考实现 README 明确写了 Kilo 免费池含
// kilo-auto/free 自动路由。其余模型名一律不猜。
func staticFree() []meta.ModelInfo {
	n := int(defaultContextWindow)
	return []meta.ModelInfo{{
		ID:      DefaultModel,
		Name:    "Kilo Auto (Free)",
		Context: &n,
	}}
}

// StaticModels 返回静态兜底模型（供 models.list 在上游不可用时使用）。
func StaticModels() []meta.ModelInfo { return staticFree() }

// staticByID 建立静态兜底索引（合并时用）。
func staticByID() map[string]meta.ModelInfo {
	out := make(map[string]meta.ModelInfo, 4)
	for _, m := range staticFree() {
		out[m.ID] = m
	}
	return out
}

// FilterFree 从上游清单里挑出免费行，保持上游顺序、按 id 去重，
// 并与静态兜底目录合并（上游 Name 优先；能力位取并集；容量只在
// 上游确实声明过时才覆盖——否则会用一个假精度替换已知估值）。
func FilterFree(rows []listingRow) []meta.ModelInfo {
	dir := staticByID()
	seen := make(map[string]bool, len(rows))
	out := make([]meta.ModelInfo, 0, len(rows))
	for _, r := range rows {
		if !IsFreeRow(r) {
			continue
		}
		mi := rowToModelInfo(r)
		if seen[mi.ID] {
			continue
		}
		seen[mi.ID] = true
		if base, ok := dir[mi.ID]; ok {
			if strings.TrimSpace(r.Name) == "" {
				mi.Name = base.Name
			}
			mi.Capabilities.Tools = mi.Capabilities.Tools || base.Capabilities.Tools
			mi.Capabilities.Vision = mi.Capabilities.Vision || base.Capabilities.Vision
			mi.Capabilities.Reasoning = mi.Capabilities.Reasoning || base.Capabilities.Reasoning
			// 上游没声明容量 ⇒ 用静态估值（rowToModelInfo 已回落到同值）。
		}
		out = append(out, mi)
	}
	return out
}
