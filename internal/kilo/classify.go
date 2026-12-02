package kilo

import (
	"context"
	"errors"
	"strings"

	"github.com/wild-work3/ww3-protocol/errkind"
)

// Error 是带分类的上游错误。
type Error struct {
	Kind   errkind.Kind
	Status int
	Msg    string
}

func (e *Error) Error() string { return e.Msg }

// NewErr 构造分类错误。
func NewErr(kind errkind.Kind, status int, msg string) *Error {
	return &Error{Kind: kind, Status: status, Msg: msg}
}

// AsError 把任意 error 归一到 *Error（默认 kind 由调用方给出）。
func AsError(err error, kind errkind.Kind) *Error {
	if err == nil {
		return NewErr(kind, 0, "")
	}
	var e *Error
	if errors.As(err, &e) {
		if e.Kind == "" {
			e.Kind = kind
		}
		return e
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return NewErr(errkind.Cancel, 0, err.Error())
	}
	return NewErr(kind, 0, err.Error())
}

// paidMarkers / clientMarkers 是上游 4xx 里「凭据问题 + 审核问题」的文本特征。
var clientMarkers = []string{
	"paid_model_auth_required",
	"moderation",
	"flagged",
	"filtered",
}

// Classify 把 HTTP 状态 + 错误正文归到 errkind.Kind。
//
// 与 raccoon/cline 的通用分类刻意不同：**不得**返回 SessionDead。
// 本渠道只有一个虚拟账号且没有重新登录这条路，一旦归 SessionDead，core 会
// 永久禁用这个唯一账号，整条渠道下线且无法自愈。
func Classify(status int, body string) errkind.Kind {
	switch {
	case status == 0:
		return errkind.Server
	case status == 429:
		return errkind.SoftRate
	case status >= 500:
		return errkind.Server
	case status >= 400:
		low := strings.ToLower(body)
		for _, m := range clientMarkers {
			if strings.Contains(low, m) {
				return errkind.Client
			}
		}
		return errkind.Passthrough
	}
	return ""
}

// kindOfNetErr 把传输层错误归到 Conn/Cancel。
func kindOfNetErr(err error) errkind.Kind {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errkind.Cancel
	}
	return errkind.Conn
}
