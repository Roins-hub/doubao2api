package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"doubao2api/internal/config"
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

// reStrictDoubaoQuotaBanner 匹配豆包官方静态额度耗尽横幅格式，避免把普通翻译/摘要/故障解释短文误判为额度耗尽。
var reStrictDoubaoQuotaBanner = regexp.MustCompile(`^(?:您的|当前|近\s*\d+\s*天|今日|本周|本月)?(?:免费额度已用完|免费次数已用完|今日额度已用完|额度已用完)(?:$|[，,。！!；;\s])`)

// isQuotaExhaustedText 判断上游 200 正文是否疑似豆包「免费额度耗尽」官方系统横幅。
// 仅作为触发可信额度接口核验的候选信号：严格排除翻译/摘要/报错解释等普通短回答，
// 且最终是否写入持久化长冷却由 confirmQuotaExhausted 通过可信上游额度接口决定。
func isQuotaExhaustedText(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || utf8.RuneCountInString(s) > 160 {
		return false
	}
	// 包含多行结构或常见元描述/翻译/报错说明前缀的短文属于正常模型回答，直接放行
	if strings.ContainsAny(s, "\n\r") {
		return false
	}
	low := strings.ToLower(s)
	for _, meta := range []string{
		"翻译", "译文", "摘要", "总结", "说明", "解释", "意思是", "是指", "表示",
		"错误", "报错", "故障", "例如", "比如", "文案", "示例", "提示词",
		"translation", "summary", "error", "example", "means", "status",
	} {
		if strings.Contains(low, meta) {
			return false
		}
	}
	if strings.Contains(s, "开通订阅畅享更多额度") {
		return true
	}
	return reStrictDoubaoQuotaBanner.MatchString(s)
}

type quotaConfirmStatus uint8

const (
	quotaNotExhausted quotaConfirmStatus = iota // 可信接口确认仍有余量，或正文不构成官方额度横幅
	quotaConfirmed                              // 可信额度接口确认已耗尽（Total > 0 && Remaining <= 0）
	quotaUnverified                             // 正文匹配官方横幅但额度接口不可达/无结构化余量，仅做短暂非持久化切号，绝不写长冷却
)

// confirmQuotaExhausted 在写入任何冷却之前，优先调用豆包可信额度接口确认账号是否真实耗尽：
// - 若接口确认仍有余量（Remaining > 0），判定为普通回答，绝不冷却/切号；
// - 若接口确认已耗尽（Total > 0 && Remaining <= 0），返回 quotaConfirmed，允许写入持久化长冷却；
// - 若接口不可达或未返回结构化窗口数据，返回 quotaUnverified（仅当命中官方恢复日期/订阅横幅时做短暂非持久化切号，避免写入 6h/7d 持久化冷却）。
func (s *Server) confirmQuotaExhausted(ctx context.Context, acct config.Account, quotaMsg string) quotaConfirmStatus {
	if !isQuotaExhaustedText(quotaMsg) {
		return quotaNotExhausted
	}
	if acct.Name == "" || acct.Cookie == "" {
		return quotaNotExhausted
	}
	qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	q, err := s.queryAccountQuota(qctx, acct)
	if err == nil && q.Total > 0 {
		exhausted := q.Remaining <= 0
		if !exhausted {
			for _, g := range q.Groups {
				if g.Total > 0 && g.Used >= g.Total {
					exhausted = true
					break
				}
			}
		}
		if exhausted {
			return quotaConfirmed
		}
		logf("quota_text_false_positive acct=%s remaining=%.2f total=%.2f text=%s", acct.Name, q.Remaining, q.Total, truncate(quotaMsg, 80))
		return quotaNotExhausted
	}
	// 上游额度接口不可达或无结构化配额数据时：仅当命中强特征官方横幅（含恢复时间或开通订阅引导）才临时切号，且绝不写持久化长冷却
	if strings.Contains(quotaMsg, "开通订阅畅享更多额度") || reQuotaRecover.MatchString(quotaMsg) {
		return quotaUnverified
	}
	return quotaNotExhausted
}

// applyQuotaDecision 根据可信核验结果决定是否冷却与切号；返回 true 表示需要切号重试（且不应把该响应回传客户端）。
func (s *Server) applyQuotaDecision(ctx context.Context, acct config.Account, convKey, quotaMsg string) bool {
	switch s.confirmQuotaExhausted(ctx, acct, quotaMsg) {
	case quotaConfirmed:
		cd := parseQuotaCooldown(quotaMsg, time.Now())
		s.pool.NoteQuotaExhausted(acct.Name, cd, truncate(quotaMsg, 120))
		s.pool.UnbindSticky(convKey)
		s.deleteConv(convKey)
		agentDelete(convKey)
		logf("quota_exhausted_confirmed acct=%s cooldown=%s msg=%s", acct.Name, cd.Round(time.Minute), truncate(quotaMsg, 100))
		return true
	case quotaUnverified:
		// 仅文本命中且未能通过额度接口核实：只记短暂内存冷却（不落盘 pool_state.json、不写 6h/7d 长冷却），并允许本次无感换号
		s.pool.NoteOverloadWithReason(acct.Name, truncate(quotaMsg, 120))
		s.pool.UnbindSticky(convKey)
		s.deleteConv(convKey)
		agentDelete(convKey)
		logf("quota_exhausted_unverified acct=%s action=short_cooldown msg=%s", acct.Name, truncate(quotaMsg, 100))
		return true
	default:
		return false
	}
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

type readLineRes struct {
	line string
	err  error
}

type lineChanReader struct {
	ch       <-chan readLineRes
	rem      []byte
	err      error
	stopOnce sync.Once
	stopRead chan struct{}
}

func (r *lineChanReader) Close() error {
	r.stopOnce.Do(func() {
		if r.stopRead != nil {
			close(r.stopRead)
		}
	})
	return nil
}

type peekedStreamReader struct {
	r      io.Reader
	closer io.Closer
}

func (p *peekedStreamReader) Read(b []byte) (int, error) {
	return p.r.Read(b)
}

func (p *peekedStreamReader) Close() error {
	if p.closer != nil {
		return p.closer.Close()
	}
	return nil
}

func (r *lineChanReader) Read(p []byte) (int, error) {
	if len(r.rem) > 0 {
		n := copy(p, r.rem)
		r.rem = r.rem[n:]
		return n, nil
	}
	if r.err != nil {
		return 0, r.err
	}
	res, ok := <-r.ch
	if !ok {
		return 0, io.EOF
	}
	if len(res.line) > 0 {
		r.rem = []byte(res.line)
		r.err = res.err
		n := copy(p, r.rem)
		r.rem = r.rem[n:]
		return n, nil
	}
	if res.err != nil {
		r.err = res.err
		return 0, res.err
	}
	return 0, nil
}

// peekStreamForQuota 在向客户端写 HTTP 200 响应头之前窥探上游 SSE 流开头：
// - 正常思考/正文在首个有效块立刻放行，无感知零延迟，原样重放已缓冲字节；
// - 忽略 FULL_MSG_NOTIFY（上游回显完整用户输入，长上下文时常超过 64KB 且 Pump 本身不消费它），
//   避免长对话时提前耗尽窥探字节上限而漏判紧随其后的额度耗尽提示；
// - 命中豆包「额度已用完」话术则返回 quotaMsg，让 dispatchChat 无感换号重试。
func peekStreamForQuota(body io.Reader) (io.Reader, string) {
	return peekStreamForQuotaTimed(context.Background(), body, 0)
}

// peekStreamForQuotaTimed 是支持上下文取消与最大等待时限的流首包窥探版本：
// 当 maxWait > 0 时，若在时限内上游仅发 ACK/心跳而无正文（例如 Agent Bridge 等待工具回填），
// 会立即释放已缓冲内容并把后续行通过 lineChanReader 无损交给下游 Pump，避免阻塞工具轮询与心跳。
func peekStreamForQuotaTimed(ctx context.Context, body io.Reader, maxWait time.Duration) (io.Reader, string) {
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
							// 一旦开始思考，说明不是额度耗尽静态提示，立刻放行并清除候选标记
							if b.Content.ThinkingBlock != nil && (b.Content.ThinkingBlock.StreamingTitle != "" || b.Content.ThinkingBlock.FinishTitle != "") {
								quotaMsg = ""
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
			} else {
				quotaMsg = ""
			}
			earlyExit = true
		}

		cur := textAcc.String()
		if cur != "" {
			rc := utf8.RuneCountInString(cur)
			if isQuotaExhaustedText(cur) {
				// 命中额度耗尽关键词时继续预读至 SSE_REPLY_END / EOF（以完整捕获「预计X月X日恢复」日期），
				// 若正文后续变成多行/解释文本或超过 160 字，则立即清除 quotaMsg 并正常放行。
				quotaMsg = strings.TrimSpace(cur)
				return
			}
			if quotaMsg != "" {
				quotaMsg = ""
				if rc > 160 || strings.ContainsAny(cur, "\n\r") {
					earlyExit = true
					return
				}
			}
			if rc >= 80 || (rc >= 6 && !couldBeQuotaPrefix(cur)) {
				earlyExit = true
			}
		}
	}

	processLine := func(line string, err error) bool {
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
			return false
		}
		return true
	}

	if maxWait <= 0 {
		for !earlyExit && rawBuf.Len() < maxPeekBytes {
			line, err := br.ReadString('\n')
			if !processLine(line, err) {
				break
			}
		}
		if evBuf.Len() > 0 && curEv != "FULL_MSG_NOTIFY" {
			rawBuf.Write(evBuf.Bytes())
			evBuf.Reset()
		}
		return io.MultiReader(bytes.NewReader(rawBuf.Bytes()), br), quotaMsg
	}

	lineCh := make(chan readLineRes, 1)
	stopRead := make(chan struct{})
	go func() {
		defer close(lineCh)
		for {
			line, err := br.ReadString('\n')
			select {
			case lineCh <- readLineRes{line: line, err: err}:
			case <-stopRead:
				return
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	timer := time.NewTimer(maxWait)
	defer timer.Stop()

peekLoop:
	for !earlyExit && rawBuf.Len() < maxPeekBytes {
		select {
		case res, ok := <-lineCh:
			if !ok {
				flushEv()
				break peekLoop
			}
			if !processLine(res.line, res.err) {
				break peekLoop
			}
		case <-ctx.Done():
			break peekLoop
		case <-timer.C:
			break peekLoop
		}
	}
	if evBuf.Len() > 0 && curEv != "FULL_MSG_NOTIFY" {
		rawBuf.Write(evBuf.Bytes())
		evBuf.Reset()
	}

	lcr := &lineChanReader{ch: lineCh, stopRead: stopRead}
	return &peekedStreamReader{
		r:      io.MultiReader(bytes.NewReader(rawBuf.Bytes()), lcr),
		closer: lcr,
	}, quotaMsg
}

// checkPostStreamQuota 兜底检查：若流结束后无思考过程且正文命中官方额度横幅，则优先调用可信额度接口确认：
// - 仅当可信额度接口确认耗尽时才写入持久化长冷却；
// - 若接口确认仍有余量则绝不冷却；若接口不可达则仅记短暂非持久化冷却，避免误杀健康账号。
func (s *Server) checkPostStreamQuota(ctx context.Context, acctName, convKey, fullText, reasoning string) bool {
	if acctName == "" || strings.TrimSpace(reasoning) != "" || !isQuotaExhaustedText(fullText) {
		return false
	}
	acct, ok := s.account(acctName)
	if !ok {
		return false
	}
	return s.applyQuotaDecision(ctx, acct, convKey, strings.TrimSpace(fullText))
}
