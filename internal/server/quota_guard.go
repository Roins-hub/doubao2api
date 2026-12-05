package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var quotaKeywords = []string{
	"免费额度已用完",
	"额度已用完",
	"开通订阅畅享更多额度",
	"免费次数已用完",
	"今日额度已用完",
	"已达到使用上限",
	"已达使用上限",
	"quota exceeded",
	"usage limit reached",
}

var quotaHintTokens = []string{
	"近", "免", "额", "今", "已", "开", "订", "次", "上", "quota", "limit",
}

var reQuotaRecover = regexp.MustCompile(`预计\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日\s*(\d{1,2}):(\d{2})`)

// isQuotaExhaustedText 判断上游 200 正文是否为豆包「免费额度耗尽」提示。
func isQuotaExhaustedText(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || utf8.RuneCountInString(s) > 160 {
		return false
	}
	low := strings.ToLower(s)
	for _, kw := range quotaKeywords {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}

// couldBeQuotaPrefix 判断首包短文本是否有可能是额度耗尽提示的前缀。
func couldBeQuotaPrefix(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return true
	}
	low := strings.ToLower(s)
	for _, kw := range quotaKeywords {
		if strings.Contains(low, kw) {
			return true
		}
	}
	for _, h := range quotaHintTokens {
		if strings.Contains(low, h) {
			return true
		}
	}
	return false
}

// parseQuotaCooldown 解析「预计12月12日 20:30 恢复」类文案，返回冷却时长（默认 6h，限制在 30m~7d）。
func parseQuotaCooldown(msg string, now time.Time) time.Duration {
	const (
		defCD = 6 * time.Hour
		minCD = 30 * time.Minute
		maxCD = 7 * 24 * time.Hour
	)
	m := reQuotaRecover.FindStringSubmatch(msg)
	if len(m) != 5 {
		return defCD
	}
	mon, err1 := strconv.Atoi(m[1])
	day, err2 := strconv.Atoi(m[2])
	hr, err3 := strconv.Atoi(m[3])
	min, err4 := strconv.Atoi(m[4])
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return defCD
	}
	if mon < 1 || mon > 12 || day < 1 || day > 31 || hr < 0 || hr > 23 || min < 0 || min > 59 {
		return defCD
	}
	loc := now.Location()
	target := time.Date(now.Year(), time.Month(mon), day, hr, min, 0, 0, loc)
	if target.Before(now.Add(-time.Hour)) {
		// 跨年（如 12 月末提示 1 月初恢复）
		target = time.Date(now.Year()+1, time.Month(mon), day, hr, min, 0, 0, loc)
	}
	d := target.Sub(now)
	if d < minCD {
		return minCD
	}
	if d > maxCD {
		return maxCD
	}
	return d
}

// peekStreamForQuota 在向客户端写 HTTP 200 响应头之前窥探上游 SSE 流开头：
// - 正常思考/正文在首个有效块立刻放行，无感知零延迟，原样重放已缓冲字节；
// - 忽略 FULL_MSG_NOTIFY（上游回显完整用户输入，长上下文时常超过 64KB 且 Pump 本身不消费它），
//   避免长对话时提前耗尽窥探字节上限而漏判紧随其后的额度耗尽提示；
// - 命中豆包「额度已用完」话术则返回 quotaMsg，让 dispatchChat 无感换号重试。
func peekStreamForQuota(body io.Reader) (io.Reader, string) {
	const maxPeekBytes = 512 << 10
	br := bufio.NewReaderSize(body, 16<<10)
	var rawBuf bytes.Buffer
	var evBuf bytes.Buffer
	var textAcc strings.Builder

	var curEv string
	var curData []string
	sawChunkDelta := false
	earlyExit := false
	quotaMsg := ""

	flushEv := func() {
		defer evBuf.Reset()
		if curEv == "" && len(curData) == 0 {
			if evBuf.Len() > 0 {
				rawBuf.Write(evBuf.Bytes())
			}
			return
		}
		ev := curEv
		payload := strings.Join(curData, "\n")
		curEv, curData = "", nil
		if ev != "FULL_MSG_NOTIFY" && evBuf.Len() > 0 {
			rawBuf.Write(evBuf.Bytes())
		}
		if payload == "" || ev == "FULL_MSG_NOTIFY" {
			return
		}
		switch ev {
		case "CHUNK_DELTA":
			var d struct {
				Text string `json:"text"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil && d.Text != "" {
				sawChunkDelta = true
				textAcc.WriteString(d.Text)
			}
		case "STREAM_CHUNK":
			var d struct {
				PatchOp []struct {
					PatchValue struct {
						ContentBlock []struct {
							BlockType int `json:"block_type"`
							Content   struct {
								TextBlock *struct {
									Text string `json:"text"`
								} `json:"text_block"`
								ThinkingBlock *struct {
									StreamingTitle string `json:"streaming_title"`
									FinishTitle    string `json:"finish_title"`
								} `json:"thinking_block"`
							} `json:"content"`
						} `json:"content_block"`
					} `json:"patch_value"`
				} `json:"patch_op"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil {
				for _, op := range d.PatchOp {
					for _, b := range op.PatchValue.ContentBlock {
						switch b.BlockType {
						case 10040:
							// 一旦开始思考，说明不是额度耗尽静态提示，立刻放行
							if b.Content.ThinkingBlock != nil && (b.Content.ThinkingBlock.StreamingTitle != "" || b.Content.ThinkingBlock.FinishTitle != "") {
								earlyExit = true
							}
						case 10000:
							if !sawChunkDelta && b.Content.TextBlock != nil && b.Content.TextBlock.Text != "" {
								textAcc.WriteString(b.Content.TextBlock.Text)
							}
						}
					}
				}
			}
		case "SSE_REPLY_END":
			var d struct {
				MsgFinishAttr struct {
					Brief string `json:"brief"`
				} `json:"msg_finish_attr"`
			}
			if json.Unmarshal([]byte(payload), &d) == nil && d.MsgFinishAttr.Brief != "" && textAcc.Len() == 0 {
				textAcc.WriteString(d.MsgFinishAttr.Brief)
			}
			if isQuotaExhaustedText(textAcc.String()) {
				quotaMsg = strings.TrimSpace(textAcc.String())
			}
			earlyExit = true
		}

		cur := textAcc.String()
		if cur != "" {
			if isQuotaExhaustedText(cur) {
				quotaMsg = strings.TrimSpace(cur)
				earlyExit = true
				return
			}
			rc := utf8.RuneCountInString(cur)
			if rc >= 80 || (rc >= 6 && !couldBeQuotaPrefix(cur)) {
				earlyExit = true
			}
		}
	}

	for !earlyExit && rawBuf.Len() < maxPeekBytes {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			evBuf.WriteString(line)
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				flushEv()
			} else if strings.HasPrefix(trimmed, "event:") {
				curEv = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
			} else if strings.HasPrefix(trimmed, "data:") {
				curData = append(curData, strings.TrimSpace(strings.TrimPrefix(trimmed, "data:")))
			}
		}
		if err != nil {
			flushEv()
			break
		}
	}
	if evBuf.Len() > 0 && curEv != "FULL_MSG_NOTIFY" {
		rawBuf.Write(evBuf.Bytes())
		evBuf.Reset()
	}

	if quotaMsg != "" {
		return nil, quotaMsg
	}
	return io.MultiReader(bytes.NewReader(rawBuf.Bytes()), br), ""
}

// checkPostStreamQuota 兜底检查：若流结束后正文仍是额度耗尽提示，仍补记账号冷却并解绑粘性会话。
func (s *Server) checkPostStreamQuota(acct, convKey, fullText string) {
	if acct == "" || !isQuotaExhaustedText(fullText) {
		return
	}
	cd := parseQuotaCooldown(fullText, time.Now())
	s.pool.NoteQuotaExhausted(acct, cd, truncate(strings.TrimSpace(fullText), 120))
	s.pool.UnbindSticky(convKey)
	s.deleteConv(convKey)
	logf("quota_exhausted_post acct=%s cooldown=%s msg=%s", acct, cd.Round(time.Minute), truncate(strings.TrimSpace(fullText), 100))
}
