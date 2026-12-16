package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	version = "2.3-go"
	accentC = 110
	warnC   = 179
	badC    = 167
	speedC  = 213
	memC    = 141
	tempC   = 214
	powerC  = 220
	cpuC    = 114
	diskC   = 81
	ttftC   = 208
)

// ── data ─────────────────────────────────────────────────────────────────────

type Status struct {
	Ready                bool   `json:"ready"`
	MaximumContextTokens int64  `json:"maximum_context_tokens"`
	ThermalState         string `json:"thermal_state"`
	Instance             struct {
		Model string `json:"model"`
	} `json:"instance"`
	Scheduler struct {
		Queued     float64 `json:"queued"`
		Decoding   float64 `json:"decoding"`
		Prefilling float64 `json:"prefilling"`
	} `json:"scheduler"`
	Admission struct {
		Waiting float64 `json:"waiting"`
	} `json:"admission"`
	Weights struct {
		Released           bool    `json:"released"`
		IdleReleaseSeconds float64 `json:"idle_release_seconds"`
	} `json:"weights"`
	MemoryGovernor struct {
		ChargedBytes float64 `json:"charged_bytes"`
		LimitBytes   float64 `json:"limit_bytes"`
	} `json:"memory_governor"`
	MemoryPlan struct {
		Device struct {
			DeviceName          string  `json:"device_name"`
			MacosVersion        string  `json:"macos_version"`
			GpuCoreCount        float64 `json:"gpu_core_count"`
			PhysicalMemoryBytes float64 `json:"physical_memory_bytes"`
		} `json:"device"`
		Model struct {
			Memory struct {
				TargetWeightsBytes float64 `json:"target_weights_bytes"`
				DraftWeightsBytes  float64 `json:"draft_weights_bytes"`
				VisionWeightsBytes float64 `json:"vision_weights_bytes"`
			} `json:"memory"`
		} `json:"model"`
	} `json:"memory_plan"`
	State struct {
		Bytes float64 `json:"bytes"`
	} `json:"state"`
	KV struct {
		ActiveBytes float64 `json:"active_bytes"`
	} `json:"kv"`
	Disk struct {
		UsedBytes  float64 `json:"used_bytes"`
		LimitBytes float64 `json:"limit_bytes"`
	} `json:"disk"`
	Requests struct {
		Completed float64 `json:"completed"`
		Submitted float64 `json:"submitted"`
		Failed    float64 `json:"failed"`
	} `json:"requests"`
	Metrics struct {
		TtftMs struct {
			P50 float64 `json:"p50"`
			P95 float64 `json:"p95"`
		} `json:"ttft_ms"`
	} `json:"metrics"`
	Cache struct {
		HitRate float64 `json:"hit_rate"`
	} `json:"cache"`
}

type Fan struct {
	Rpm *float64 `json:"rpm"`
}

type Mac struct {
	GpuUsage    []float64         `json:"gpu_usage"`
	GpuFreqMhz  float64           `json:"gpu_freq_mhz"`
	GpuPower    float64           `json:"gpu_power"`
	CpuPower    float64           `json:"cpu_power"`
	SysPower    float64           `json:"sys_power"`
	AllPower    float64           `json:"all_power"`
	CpuUsagePct float64           `json:"cpu_usage_pct"`
	EcpuCores   []json.RawMessage `json:"ecpu_cores"`
	PcpuCores   []json.RawMessage `json:"pcpu_cores"`
	DiskRead    float64           `json:"disk_read"`
	DiskWrite   float64           `json:"disk_write"`
	Memory      struct {
		RamTotal  float64 `json:"ram_total"`
		RamUsage  float64 `json:"ram_usage"`
		SwapUsage float64 `json:"swap_usage"`
	} `json:"memory"`
	Temp struct {
		GpuTempAvg float64 `json:"gpu_temp_avg"`
		CpuTempAvg float64 `json:"cpu_temp_avg"`
	} `json:"temp"`
	Fans []Fan `json:"fans"`
}

type Req struct {
	id      string
	T       string
	Status  string
	In      int64
	Cached  int64
	Out     int64
	HasOut  bool
	TPS     float64
	HasTPS  bool
	TTFT    float64
	HasTTFT bool
}

var (
	startedRe = regexp.MustCompile(`^(\d\d:\d\d:\d\d) Started · request (\d+) · input ([\d,]+) · cached ([\d,]+)`)
	doneRe    = regexp.MustCompile(`^(\d\d:\d\d:\d\d) Done · request (\d+) · input ([\d,]+) · cached ([\d,]+) · output ([\d,]+).*?TTFT ([\d.]+)s · ([\d.]+) tok/s`)
)

type Store struct {
	mu        sync.RWMutex
	status    *Status
	hasStatus bool
	metrics   map[string]float64
	errMsg    string
	mac       *Mac
	reqs      []*Req
	speed     []float64
	ttft      []float64
	gpu       []float64
	power     []float64
	cpu       []float64
	disk      []float64
	mem       []float64
	gpuTemp   []float64
}

func NewStore() *Store {
	return &Store{metrics: map[string]float64{}}
}

func pushH(h []float64, v float64) []float64 {
	h = append(h, v)
	if len(h) > 120 {
		h = h[len(h)-120:]
	}
	return h
}

func truncRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

func fitRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	if n == 1 {
		return "…"
	}
	return truncRunes(s, n-1) + "…"
}

func (s *Store) fetch(client *http.Client, url string) (string, error) {
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return "", err
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("HTTP Error %d: %s", resp.StatusCode, http.StatusText(resp.StatusCode))
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (s *Store) pollHTTP(base string, interval time.Duration, stop <-chan struct{}) {
	client := &http.Client{Timeout: 3 * time.Second}
	for {
		select {
		case <-stop:
			return
		default:
		}
		var err error
		body, e := s.fetch(client, base+"/status")
		if e != nil {
			err = e
		} else {
			var st Status
			if e := json.Unmarshal([]byte(body), &st); e != nil {
				err = e
			} else {
				s.mu.Lock()
				s.status = &st
				s.hasStatus = true
				frac := 0.0
				if st.MemoryGovernor.LimitBytes > 0 {
					frac = st.MemoryGovernor.ChargedBytes / st.MemoryGovernor.LimitBytes
				}
				s.mem = pushH(s.mem, frac)
				s.mu.Unlock()
			}
		}
		if err == nil {
			body, e := s.fetch(client, base+"/metrics")
			if e != nil {
				err = e
			} else {
				m := map[string]float64{}
				for _, line := range strings.Split(body, "\n") {
					if line == "" || line[0] == '#' || strings.ContainsRune(line, '{') {
						continue
					}
					k, v, _ := strings.Cut(line, " ")
					if f, e := strconv.ParseFloat(v, 64); e == nil {
						m[k] = f
					}
				}
				s.mu.Lock()
				s.metrics = m
				s.errMsg = ""
				s.mu.Unlock()
			}
		}
		if err != nil {
			msg := truncRunes(err.Error(), 80)
			s.mu.Lock()
			s.errMsg = msg
			s.mu.Unlock()
		}
		select {
		case <-stop:
			return
		case <-time.After(interval):
		}
	}
}

func (s *Store) onMac(line string) {
	var d Mac
	if json.Unmarshal([]byte(line), &d) != nil {
		return
	}
	var gpuPct float64
	if len(d.GpuUsage) > 1 {
		gpuPct = d.GpuUsage[1] * 100
	}
	pw := d.SysPower
	if pw == 0 {
		pw = d.AllPower
	}
	s.mu.Lock()
	s.mac = &d
	s.gpu = pushH(s.gpu, gpuPct)
	s.power = pushH(s.power, pw)
	s.cpu = pushH(s.cpu, d.CpuUsagePct*100)
	s.disk = pushH(s.disk, d.DiskRead/1e6)
	s.gpuTemp = pushH(s.gpuTemp, d.Temp.GpuTempAvg)
	s.mu.Unlock()
}

func parseNumCsv(s string) int64 {
	n, _ := strconv.ParseInt(strings.ReplaceAll(s, ",", ""), 10, 64)
	return n
}

func (s *Store) upsertReq(id string, rec *Req) {
	for i, r := range s.reqs {
		if r.id == id {
			s.reqs = append(s.reqs[:i], s.reqs[i+1:]...)
			break
		}
	}
	s.reqs = append(s.reqs, rec)
	for len(s.reqs) > 50 {
		s.reqs = s.reqs[1:]
	}
}

func (s *Store) onLog(line string) {
	if strings.Contains(line, "Warming up") || strings.Contains(line, "Decode step costs") ||
		strings.Contains(line, "TTFT of request") {
		return
	}
	if m := doneRe.FindStringSubmatch(line); m != nil {
		rec := &Req{T: m[1], Status: "Done", In: parseNumCsv(m[3]), Cached: parseNumCsv(m[4]),
			Out: parseNumCsv(m[5]), HasOut: true}
		rec.TPS, _ = strconv.ParseFloat(m[7], 64)
		rec.HasTPS = true
		rec.TTFT, _ = strconv.ParseFloat(m[6], 64)
		rec.HasTTFT = true
		rec.id = m[2]
		s.mu.Lock()
		s.upsertReq(m[2], rec)
		s.speed = pushH(s.speed, rec.TPS)
		s.ttft = pushH(s.ttft, rec.TTFT)
		s.mu.Unlock()
	} else if m := startedRe.FindStringSubmatch(line); m != nil {
		rec := &Req{T: m[1], Status: "Running", In: parseNumCsv(m[3]), Cached: parseNumCsv(m[4])}
		rec.id = m[2]
		s.mu.Lock()
		s.upsertReq(m[2], rec)
		s.mu.Unlock()
	}
}

// ── processes ────────────────────────────────────────────────────────────────

type ProcTracker struct {
	mu   sync.Mutex
	cmds []*exec.Cmd
	ins  []io.WriteCloser
}

func (p *ProcTracker) add(cmd *exec.Cmd, in io.WriteCloser) {
	p.mu.Lock()
	p.cmds = append(p.cmds, cmd)
	p.ins = append(p.ins, in)
	p.mu.Unlock()
}

func (p *ProcTracker) remove(cmd *exec.Cmd) {
	p.mu.Lock()
	for i, c := range p.cmds {
		if c == cmd {
			p.cmds = append(p.cmds[:i], p.cmds[i+1:]...)
			p.ins = append(p.ins[:i], p.ins[i+1:]...)
			break
		}
	}
	p.mu.Unlock()
}

func (p *ProcTracker) cleanup() {
	p.mu.Lock()
	cmds := p.cmds
	ins := p.ins
	p.cmds = nil
	p.ins = nil
	p.mu.Unlock()
	for _, in := range ins {
		if in != nil {
			in.Close()
		}
	}
	for _, c := range cmds {
		if c.Process != nil {
			_ = c.Process.Signal(syscall.SIGTERM)
		}
	}
}

func (s *Store) stream(tracker *ProcTracker, ssh, cmd string, onLine func(string), stop <-chan struct{}) {
	// The remote command dies when its stdin (our open pipe) closes, i.e. when we quit.
	// one ssh per stream, retried every 5 s; ~/.ssh/config ControlMaster shares the connection
	for {
		select {
		case <-stop:
			return
		default:
		}
		wrapped := fmt.Sprintf("%s & p=$!; cat >/dev/null; pkill -P $p; kill $p", cmd)
		var c *exec.Cmd
		if ssh == "local" {
			c = exec.Command("sh", "-c", wrapped)
		} else {
			c = exec.Command("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", ssh, wrapped)
		}
		in, err := c.StdinPipe()
		if err != nil {
			time.Sleep(5 * time.Second)
			continue
		}
		out, err := c.StdoutPipe()
		if err != nil {
			in.Close()
			time.Sleep(5 * time.Second)
			continue
		}
		c.Stderr = io.Discard
		if err := c.Start(); err != nil {
			time.Sleep(5 * time.Second)
			continue
		}
		tracker.add(c, in)
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 64*1024), 64*1024*1024)
		for sc.Scan() {
			line := strings.TrimRight(sc.Text(), "\r\n")
			onLine(line)
		}
		_ = c.Wait()
		tracker.remove(c)
		in.Close()
		select {
		case <-stop:
			return
		case <-time.After(5 * time.Second):
		}
	}
}

// ── styling / screen ─────────────────────────────────────────────────────────

type Style struct {
	fg      int
	fgSet   bool
	bold    bool
	dim     bool
	reverse bool
}

func (s Style) isZero() bool { return !s.fgSet && !s.bold && !s.dim && !s.reverse }

func combine(a, b Style) Style {
	if b.fgSet {
		a.fg = b.fg
		a.fgSet = true
	}
	a.bold = a.bold || b.bold
	a.dim = a.dim || b.dim
	a.reverse = a.reverse || b.reverse
	return a
}

type Cell struct {
	Ch rune
	St Style
}

type UI struct {
	out      *os.File
	color256 bool
	w, h     int
	cells    []Cell
	prev     []Cell
	prevW    int
	prevH    int
}

func newUI(out *os.File) *UI {
	term := os.Getenv("TERM")
	color256 := strings.Contains(term, "256") || strings.Contains(term, "kitty") ||
		strings.Contains(term, "direct") || strings.Contains(os.Getenv("COLORTERM"), "truecolor")
	return &UI{out: out, color256: color256}
}

func (u *UI) color(code int) Style {
	if u.color256 {
		return Style{fg: code, fgSet: true}
	}
	switch code {
	case accentC:
		return Style{fg: 34, fgSet: true}
	case warnC:
		return Style{fg: 33, fgSet: true}
	case badC:
		return Style{fg: 31, fgSet: true}
	case speedC, memC:
		return Style{fg: 35, fgSet: true}
	case tempC, powerC, ttftC:
		return Style{fg: 33, fgSet: true}
	case cpuC:
		return Style{fg: 32, fgSet: true}
	case diskC:
		return Style{fg: 36, fgSet: true}
	default:
		return Style{fg: 37, fgSet: true}
	}
}

func (u *UI) grey(level int) Style {
	if u.color256 {
		return Style{fg: level, fgSet: true}
	}
	return Style{dim: true}
}

func (u *UI) level(frac, warn, bad float64) Style {
	return u.levelC(frac, warn, bad, accentC)
}

func (u *UI) levelC(frac, warn, bad float64, base int) Style {
	if frac >= bad {
		return u.color(badC)
	}
	if frac >= (warn+bad)/2 {
		return u.color(tempC)
	}
	if frac >= warn {
		return u.color(powerC)
	}
	if frac >= warn*0.6 {
		return u.color(cpuC)
	}
	return u.color(base)
}

func (u *UI) levelAbs(v, warn, bad float64, base int) Style {
	if bad > 0 && v >= bad {
		return u.color(badC)
	}
	if warn > 0 && bad > 0 {
		if v >= (warn+bad)/2 {
			return u.color(tempC)
		}
		if v >= warn {
			return u.color(powerC)
		}
		if v >= warn*0.6 {
			return u.color(cpuC)
		}
	} else if warn > 0 && v >= warn {
		return u.color(powerC)
	}
	return u.color(base)
}

func (u *UI) resize(w, h int) {
	if w < 1 {
		w = 80
	}
	if h < 1 {
		h = 24
	}
	u.w, u.h = w, h
	u.cells = make([]Cell, w*h)
	for i := range u.cells {
		u.cells[i] = Cell{Ch: ' '}
	}
}

func (u *UI) clearFrame() {
	for i := range u.cells {
		u.cells[i] = Cell{Ch: ' '}
	}
}

func (u *UI) put(y, x int, text string, st Style, right int) int {
	n := utf8.RuneCountInString(text)
	if y >= 0 && y < u.h && x >= 0 && x < u.w {
		end := u.w
		if right > 0 && right < end {
			end = right
		}
		if x < end {
			col := x
			for _, r := range text {
				if col >= end {
					break
				}
				if col >= 0 && col < u.w {
					u.cells[y*u.w+col] = Cell{Ch: r, St: st}
				}
				col++
			}
		}
	}
	return x + n
}

func (u *UI) ansiStyle(st Style) string {
	params := []string{"0"}
	if st.bold {
		params = append(params, "1")
	}
	if st.dim {
		params = append(params, "2")
	}
	if st.reverse {
		params = append(params, "7")
	}
	if st.fgSet {
		if u.color256 {
			params = append(params, "38", "5", strconv.Itoa(st.fg))
		} else {
			params = append(params, strconv.Itoa(st.fg))
		}
	}
	return "\x1b[" + strings.Join(params, ";") + "m"
}

func (u *UI) flush() {
	var sb strings.Builder
	if u.prev == nil || u.prevW != u.w || u.prevH != u.h {
		sb.WriteString("\x1b[2J")
		u.prev = make([]Cell, len(u.cells))
		u.prevW, u.prevH = u.w, u.h
		for i := range u.prev {
			u.prev[i] = Cell{Ch: 0}
		}
	}
	for y := 0; y < u.h; y++ {
		row := u.cells[y*u.w : (y+1)*u.w]
		old := u.prev[y*u.w : (y+1)*u.w]
		changed := false
		for x := range row {
			if row[x] != old[x] {
				changed = true
				break
			}
		}
		if !changed {
			continue
		}
		fmt.Fprintf(&sb, "\x1b[%d;1H", y+1)
		var cur Style
		started := false
		for x := 0; x < u.w; x++ {
			c := row[x]
			if !started || c.St != cur {
				sb.WriteString(u.ansiStyle(c.St))
				cur = c.St
				started = true
			}
			ch := c.Ch
			if ch == 0 {
				ch = ' '
			}
			sb.WriteRune(ch)
		}
		sb.WriteString("\x1b[0m")
		copy(old, row)
	}
	_, _ = io.WriteString(u.out, sb.String())
}

// ── formatting ───────────────────────────────────────────────────────────────

var SPARK = []rune(" ▁▂▃▄▅▆▇█")

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func gb(b float64) string { return fmt.Sprintf("%.1f", b/1e9) }

func formatNum(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func commaInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func kfmt(n int64, ok bool) string {
	if !ok {
		return "…"
	}
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1e6)
	}
	if n >= 1000 {
		return fmt.Sprintf("%.1fk", float64(n)/1e3)
	}
	return strconv.FormatInt(n, 10)
}

func sparkline(vals []float64, width int, top float64, hasTop bool) string {
	if width <= 0 {
		return ""
	}
	if len(vals) > width {
		vals = vals[len(vals)-width:]
	}
	if !hasTop || top == 0 {
		top = 0
		for _, v := range vals {
			if v > top {
				top = v
			}
		}
		if top == 0 {
			top = 1
		}
	}
	var out []rune
	for _, v := range vals {
		idx := 1 + int(math.Round(clamp01(v/top)*7))
		if idx < 1 {
			idx = 1
		}
		if idx > 8 {
			idx = 8
		}
		out = append(out, SPARK[idx])
	}
	return strings.Repeat(string(SPARK[0]), width-len(out)) + string(out)
}

// sparklineAt draws a sparkline with each column colored by its value level.
func (u *UI) sparklineAt(y, x int, vals []float64, width int, top float64, hasTop bool, base int, warn, bad float64) {
	if width <= 0 {
		return
	}
	if len(vals) > width {
		vals = vals[len(vals)-width:]
	}
	if !hasTop || top == 0 {
		top = 0
		for _, v := range vals {
			if v > top {
				top = v
			}
		}
		if top == 0 {
			top = 1
		}
	}
	start := width - len(vals)
	for i, v := range vals {
		idx := 1 + int(math.Round(clamp01(v/top)*7))
		if idx < 1 {
			idx = 1
		}
		if idx > 8 {
			idx = 8
		}
		u.put(y, x+start+i, string(SPARK[idx]), u.levelAbs(v, warn, bad, base), 0)
	}
}

func subRunes(s string, start, end int) string {
	r := []rune(s)
	if start < 0 {
		start = 0
	}
	if start > len(r) {
		return ""
	}
	if end > len(r) || end < 0 {
		end = len(r)
	}
	if end < start {
		end = start
	}
	return string(r[start:end])
}

func padStr(s string, width int, right bool) string {
	r := []rune(s)
	if len(r) > width {
		r = r[:width]
	}
	s = string(r)
	pad := width - len(r)
	if pad > 0 {
		if right {
			s = strings.Repeat(" ", pad) + s
		} else {
			s = s + strings.Repeat(" ", pad)
		}
	}
	return s
}

// ── rendering ────────────────────────────────────────────────────────────────

func (u *UI) chart(y, x int, vals []float64, width, height int, top float64, hasTop bool) Style {
	A := u.color(accentC)
	if width <= 0 || height <= 0 {
		return A
	}
	if len(vals) > width {
		vals = vals[len(vals)-width:]
	}
	padded := make([]float64, width)
	copy(padded[width-len(vals):], vals)
	if !hasTop || top == 0 {
		top = 0
		for _, v := range padded {
			if v > top {
				top = v
			}
		}
		if top == 0 {
			top = 1
		}
	}
	for col, v := range padded {
		eighths := int(math.Round(clamp01(v/top) * float64(height) * 8))
		for r := 0; r < height; r++ {
			cell := eighths - r*8
			if cell > 8 {
				cell = 8
			}
			if cell < 0 {
				cell = 0
			}
			if cell > 0 {
				u.put(y+height-1-r, x+col, string(SPARK[cell]), A, 0)
			} else if r == 0 {
				u.put(y+height-1, x+col, "▁", u.grey(238), 0)
			}
		}
	}
	return A
}

func (u *UI) hbar(y, x int, frac float64, width int, attr Style, right int, fill, empty string) {
	wid := width
	rb := u.w
	if right > 0 {
		rb = right
	}
	if wid > rb-x {
		wid = rb - x
	}
	if wid <= 0 {
		return
	}
	if frac < 0 {
		frac = 0
	}
	if frac > 1 {
		frac = 1
	}
	n := int(frac * float64(wid))
	if fill == "" {
		fill = "▉"
	}
	if empty == "" {
		empty = "▉"
	}
	st := attr
	if st.isZero() {
		st = u.color(accentC)
	}
	u.put(y, x, strings.Repeat(fill, n), st, 0)
	u.put(y, x+n, strings.Repeat(empty, wid-n), u.grey(238), 0)
}

func (u *UI) panelFrame(topY, bottomY, x, width int, title, rightText string, line, accent, dim Style) int {
	if width < 4 || bottomY < topY {
		return x + 2
	}
	u.put(topY, x, "╭"+strings.Repeat("─", width-2)+"╮", line, 0)
	tLen := 0
	if title != "" {
		t := truncRunes(title, maxInt(0, width-8))
		tLen = utf8.RuneCountInString(t)
		u.put(topY, x+2, " ", line, 0)
		u.put(topY, x+3, t, accent, 0)
		u.put(topY, x+3+tLen, " ", line, 0)
	}
	if rightText != "" {
		rs := " " + rightText + " "
		rsLen := utf8.RuneCountInString(rs)
		start := x + width - 1 - rsLen
		minStart := x + 3
		if title != "" {
			minStart = x + 4 + tLen
		}
		if start >= minStart {
			u.put(topY, start, rs, dim, 0)
		}
	}
	for r := topY + 1; r < bottomY; r++ {
		u.put(r, x, "│", line, 0)
		u.put(r, x+width-1, "│", line, 0)
	}
	u.put(bottomY, x, "╰"+strings.Repeat("─", width-2)+"╯", line, 0)
	return x + 2
}

type metric struct {
	label    string
	value    string
	sub      string
	shortSub string
	kind     string // "spark" or "bar"
	vals     []float64
	frac     float64
	top      float64
	hasTop   bool
	base     int
	warn     float64
	bad      float64
	attr     Style
}

type reqCol struct {
	key   string
	label string
	width int
	align bool // true = right
	fmt   func(*Req) string
	attr  func(*Req) Style
}

type memRow struct {
	name  string
	frac  float64
	label string
	attr  Style
}

func recentReqs(reqs []*Req, n int) []*Req {
	if n <= 0 || len(reqs) == 0 {
		return nil
	}
	start := len(reqs) - n
	if start < 0 {
		start = 0
	}
	out := make([]*Req, 0, len(reqs)-start)
	for i := len(reqs) - 1; i >= start; i-- {
		out = append(out, reqs[i])
	}
	return out
}

func (u *UI) render(st *Store, frozen bool) {
	st.mu.RLock()
	u.build(st, frozen)
	st.mu.RUnlock()
	u.flush()
}

func (u *UI) build(st *Store, frozen bool) {
	u.clearFrame()
	w, h := u.w, u.h
	B := Style{bold: true}
	A := u.color(accentC)
	BAD := u.color(badC)
	DIM := u.grey(245)
	FAINT := u.grey(240)
	LINE := u.grey(238)
	AC := combine(B, A)

	stt := &Status{}
	if st.status != nil {
		stt = st.status
	}
	mac := &Mac{}
	if st.mac != nil {
		mac = st.mac
	}
	inst := &stt.Instance
	sched := &stt.Scheduler
	weights := &stt.Weights
	dev := &stt.MemoryPlan.Device
	ctx := stt.MaximumContextTokens

	gpuFrac := 0.0
	if len(mac.GpuUsage) > 1 {
		gpuFrac = mac.GpuUsage[1]
	}
	gt, ct := mac.Temp.GpuTempAvg, mac.Temp.CpuTempAvg
	used := stt.MemoryGovernor.ChargedBytes
	lim := stt.MemoryGovernor.LimitBytes
	if lim == 0 {
		lim = 1
	}
	pw := mac.SysPower
	if pw == 0 {
		pw = mac.AllPower
	}
	ncores := len(mac.EcpuCores) + len(mac.PcpuCores)
	fanRpm := "-"
	if len(mac.Fans) > 0 && mac.Fans[0].Rpm != nil {
		fanRpm = formatNum(*mac.Fans[0].Rpm)
	}
	coreStr := "?"
	if dev.GpuCoreCount != 0 {
		coreStr = formatNum(dev.GpuCoreCount)
	}
	thermal := stt.ThermalState
	if thermal == "" {
		thermal = "?"
	}
	sp := st.speed
	lastSpeed := 0.0
	if len(sp) > 0 {
		lastSpeed = sp[len(sp)-1]
	}
	avg := st.metrics["splash_decode_tokens_per_second"]
	if avg == 0 {
		sum := 0.0
		for _, v := range sp {
			sum += v
		}
		if len(sp) > 0 {
			avg = sum / float64(len(sp))
		}
	}

	// ── model state + header ─────────────────────────────────────────────────
	queued := sched.Queued + stt.Admission.Waiting
	state := "Idle"
	if st.errMsg != "" || (st.hasStatus && !stt.Ready) {
		state = "Error"
	} else if weights.Released {
		state = "Released"
	} else if sched.Decoding != 0 {
		state = "Generating"
	} else if sched.Prefilling != 0 {
		state = "Reading"
	} else if queued != 0 {
		state = "Queued"
	}
	stateColor := A
	switch state {
	case "Error":
		stateColor = BAD
	case "Idle":
		stateColor = FAINT
	case "Queued":
		stateColor = u.color(warnC)
	case "Released":
		stateColor = DIM
	}
	grid := w >= 77 && h >= 32

	ctxS := ""
	if ctx != 0 {
		ctxS = fmt.Sprintf("%dK", ctx/1024)
	}
	modelS := inst.Model
	if modelS == "" {
		modelS = "…"
	}
	if w < 108 {
		if idx := strings.LastIndex(modelS, "/"); idx >= 0 {
			modelS = modelS[idx+1:]
		}
	}
	devS := ""
	if dev.DeviceName != "" || dev.MacosVersion != "" || dev.GpuCoreCount != 0 || dev.PhysicalMemoryBytes != 0 {
		mv := dev.MacosVersion
		if mv == "" {
			mv = "?"
		}
		devS = fmt.Sprintf("%s · macOS %s", dev.DeviceName, mv)
	}

	hDone, hTotal, hFailed := formatNum(stt.Requests.Completed), formatNum(stt.Requests.Submitted), formatNum(stt.Requests.Failed)
	hMins := int(weights.IdleReleaseSeconds) / 60
	hSummary := ""
	switch {
	case w >= 110:
		hSummary = fmt.Sprintf("%s/%s done · %s failed · idle %dm", hDone, hTotal, hFailed, hMins)
	case w >= 70:
		hSummary = fmt.Sprintf("%s/%s done · fail %s · %dm", hDone, hTotal, hFailed, hMins)
	case w >= 44:
		hSummary = fmt.Sprintf("%s/%s · %dm", hDone, hTotal, hMins)
	}
	if frozen {
		hSummary = " FROZEN "
	}

	BAR := Style{fg: accentC, fgSet: true, reverse: true}
	u.put(0, 0, strings.Repeat(" ", w), BAR, 0)
	leftHdr := " ◆ SPLASH  " + modelS
	if ctxS != "" {
		leftHdr += "  [" + ctxS + "]"
	}
	leftMax := w - 1
	if hSummary != "" {
		leftMax = w - utf8.RuneCountInString(hSummary) - 3
	}
	if leftMax < 8 {
		leftMax = w - 1
	}
	leftHdr = fitRunes(leftHdr, maxInt(0, leftMax))
	u.put(0, 0, leftHdr, BAR, 0)
	if hSummary != "" {
		rs := w - utf8.RuneCountInString(hSummary) - 1
		if rs > utf8.RuneCountInString(leftHdr)+1 {
			u.put(0, rs, hSummary, BAR, 0)
		}
	}

	xx := u.put(1, 1, "● "+state, combine(B, stateColor), 0)
	if queued != 0 {
		xx = u.put(1, xx+2, formatNum(queued)+" queued", combine(B, u.color(warnC)), 0)
	}
	if st.errMsg != "" {
		u.put(1, xx+2, "✖ "+truncRunes(st.errMsg, maxInt(0, w-xx-4)), BAD, 0)
	} else {
		info := baseURL
		if devS != "" && w >= 90 {
			info += "  ·  " + devS
		}
		avail := w - 1 - (xx + 2)
		if avail > 4 {
			u.put(1, xx+2, truncRunes(info, avail), DIM, 0)
		}
	}
	top := 2
	if grid {
		top = 3
	}

	// ── shared metrics ───────────────────────────────────────────────────────
	powerTop := 20.0
	for _, v := range st.power {
		if v > powerTop {
			powerTop = v
		}
	}
	metrics := []metric{
		{label: "Speed", value: fmt.Sprintf("%.1f tok/s", lastSpeed), sub: fmt.Sprintf("avg %.0f", avg),
			shortSub: fmt.Sprintf("avg %.0f", avg), kind: "spark", vals: sp,
			base: speedC, attr: u.color(speedC)},
		{label: "GPU", value: fmt.Sprintf("%.0f%%", gpuFrac*100),
			sub:      fmt.Sprintf("%s MHz · %s cores", formatNum(mac.GpuFreqMhz), coreStr),
			shortSub: fmt.Sprintf("%sMHz · %sc", formatNum(mac.GpuFreqMhz), coreStr),
			kind:     "spark", vals: st.gpu, top: 100, hasTop: true,
			base: accentC, warn: 80, bad: 95,
			attr: u.levelC(gpuFrac, 0.80, 0.95, accentC)},
		{label: "Memory", value: fmt.Sprintf("%s / %s GB", gb(used), gb(lim)), sub: "unified · wired",
			shortSub: "unified · wired", kind: "spark", vals: st.mem, top: 1, hasTop: true,
			base: memC, warn: 0.95, bad: 0.99,
			attr: u.levelC(used/lim, 0.95, 0.99, memC)},
		{label: "GPU temp", value: fmt.Sprintf("%.0f °C", gt),
			sub:      fmt.Sprintf("cpu %.0f °C · %s", ct, thermal),
			shortSub: fmt.Sprintf("cpu %.0f°C", ct),
			kind:     "spark", vals: st.gpuTemp, top: 100, hasTop: true,
			base: tempC, warn: 80, bad: 90,
			attr: u.levelC(gt/100, 0.80, 0.90, tempC)},
		{label: "Power", value: fmt.Sprintf("%.1f W", pw),
			sub:      fmt.Sprintf("gpu %.1f · cpu %.1f W", mac.GpuPower, mac.CpuPower),
			shortSub: fmt.Sprintf("g%.1f · c%.1fW", mac.GpuPower, mac.CpuPower),
			kind:     "spark", vals: st.power, top: powerTop, hasTop: true,
			base: powerC, warn: 48, bad: 72,
			attr: u.levelC(pw/80, 0.60, 0.90, powerC)},
		{label: "CPU", value: fmt.Sprintf("%.0f%%", mac.CpuUsagePct*100),
			sub:      fmt.Sprintf("%d cores · fan %s rpm", ncores, fanRpm),
			shortSub: fmt.Sprintf("%dc · fan %s", ncores, fanRpm),
			kind:     "spark", vals: st.cpu, top: 100, hasTop: true,
			base: cpuC, warn: 70, bad: 90,
			attr: u.levelC(mac.CpuUsagePct, 0.70, 0.90, cpuC)},
		{label: "Disk", value: fmt.Sprintf("%.1f MB/s", mac.DiskRead/1e6),
			sub:      fmt.Sprintf("write %.1f MB/s", mac.DiskWrite/1e6),
			shortSub: fmt.Sprintf("write %.1fM/s", mac.DiskWrite/1e6),
			kind:     "spark", vals: st.disk,
			base: diskC, attr: u.color(diskC)},
		{label: "TTFT", value: fmt.Sprintf("%.2f s", stt.Metrics.TtftMs.P50/1000),
			sub:      fmt.Sprintf("p95 %.2f s · cache %.0f%%", stt.Metrics.TtftMs.P95/1000, stt.Cache.HitRate*100),
			shortSub: fmt.Sprintf("p95 %.2fs · %.0f%%", stt.Metrics.TtftMs.P95/1000, stt.Cache.HitRate*100),
			kind:     "spark", vals: st.ttft,
			base: ttftC, warn: 3, bad: 6,
			attr: u.levelC((stt.Metrics.TtftMs.P50/1000)/6, 0.50, 1.0, ttftC)},
	}
	// six hardware charts stay in the top grid; Speed/TTFT are shown separately
	chartMetrics := []metric{metrics[1], metrics[2], metrics[3], metrics[4], metrics[5], metrics[6]}
	auxMetrics := []metric{metrics[0], metrics[7]}

	// ── memory / request rows ────────────────────────────────────────────────
	rt := mac.Memory.RamTotal
	if rt == 0 {
		rt = dev.PhysicalMemoryBytes
	}
	if rt == 0 {
		rt = 1
	}
	ru := mac.Memory.RamUsage
	mp := stt.MemoryPlan.Model.Memory
	wb := mp.TargetWeightsBytes + mp.DraftWeightsBytes + mp.VisionWeightsBytes
	kvb := stt.State.Bytes + stt.KV.ActiveBytes
	dused := stt.Disk.UsedBytes
	dlim := stt.Disk.LimitBytes
	if dlim == 0 {
		dlim = 1
	}
	reqDone, reqTotal, reqFailed := stt.Requests.Completed, stt.Requests.Submitted, stt.Requests.Failed
	idleMins := int(weights.IdleReleaseSeconds) / 60
	relSuffix := ""
	if weights.Released {
		relSuffix = "  released"
	}
	memRows := []memRow{
		{"Weights", wb / lim, gb(wb) + " GB" + relSuffix, Style{}},
		{"KV + states", kvb / lim, gb(kvb) + " GB", Style{}},
		{"System RAM", ru / rt, fmt.Sprintf("%s / %s GB  swap %s", gb(ru), gb(rt), gb(mac.Memory.SwapUsage)),
			u.level(ru/rt, 0.85, 0.95)},
		{"SSD cache", dused / dlim, fmt.Sprintf("%s / %s GB", gb(dused), gb(dlim)), Style{}},
	}

	statusAttr := func(r *Req) Style {
		if r.Status == "Done" {
			return A
		}
		return B
	}
	ttftAttr := func(r *Req) Style {
		v := 0.0
		if r.HasTTFT {
			v = r.TTFT
		}
		frac := v / 5
		if frac > 1 {
			frac = 1
		}
		return u.level(frac, 0.4, 1.0)
	}
	sparkStyle := func(*Req) Style { return Style{} }
	fullCols := []reqCol{
		{"time", "TIME", 9, false, func(r *Req) string { return subRunes(r.T, 0, 8) }, func(*Req) Style { return DIM }},
		{"status", "STATUS", 9, false, func(r *Req) string { return subRunes(r.Status, 0, 8) }, statusAttr},
		{"in", "PROMPT", 8, true, func(r *Req) string { return commaInt(r.In) }, sparkStyle},
		{"cache", "REUSED", 8, true, func(r *Req) string { return commaInt(r.Cached) }, sparkStyle},
		{"out", "OUTPUT", 8, true, func(r *Req) string {
			if !r.HasOut {
				return "…"
			}
			return commaInt(r.Out)
		}, sparkStyle},
		{"tps", "TOK/S", 8, true, func(r *Req) string {
			if !r.HasTPS || r.TPS == 0 {
				return "…"
			}
			return fmt.Sprintf("%.1f", r.TPS)
		}, sparkStyle},
		{"ttft", "TTFT", 7, true, func(r *Req) string {
			if !r.HasTTFT {
				return "…"
			}
			return fmt.Sprintf("%.1fs", r.TTFT)
		}, ttftAttr},
	}
	midCols := []reqCol{
		{"time", "TIME", 6, false, func(r *Req) string { return subRunes(r.T, 0, 5) }, func(*Req) Style { return DIM }},
		{"status", "STATUS", 8, false, func(r *Req) string { return subRunes(r.Status, 0, 7) }, statusAttr},
		{"in", "PROMPT", 6, true, func(r *Req) string { return kfmt(r.In, true) }, sparkStyle},
		{"out", "OUTPUT", 7, true, func(r *Req) string { return kfmt(r.Out, r.HasOut) }, sparkStyle},
		{"tps", "TOK/S", 6, true, func(r *Req) string {
			if !r.HasTPS || r.TPS == 0 {
				return "…"
			}
			return fmt.Sprintf("%.1f", r.TPS)
		}, sparkStyle},
		{"ttft", "TTFT", 6, true, func(r *Req) string {
			if !r.HasTTFT {
				return "…"
			}
			return fmt.Sprintf("%.1fs", r.TTFT)
		}, ttftAttr},
	}
	shortStatus := func(r *Req) string {
		if r.Status == "Done" {
			return "Done"
		}
		return "Run"
	}
	narrowCols := []reqCol{
		{"time", "TIME", 6, false, func(r *Req) string { return subRunes(r.T, 3, 8) }, func(*Req) Style { return DIM }},
		{"status", "STAT", 5, false, shortStatus, statusAttr},
		{"in", "IN", 6, true, func(r *Req) string { return kfmt(r.In, true) }, sparkStyle},
		{"out", "OUT", 6, true, func(r *Req) string { return kfmt(r.Out, r.HasOut) }, sparkStyle},
		{"ttft", "TTFT", 5, true, func(r *Req) string {
			if !r.HasTTFT {
				return "…"
			}
			return fmt.Sprintf("%.1f", r.TTFT)
		}, ttftAttr},
	}
	miniCols := []reqCol{
		{"time", "TIME", 6, false, func(r *Req) string { return subRunes(r.T, 3, 8) }, func(*Req) Style { return DIM }},
		{"status", "STAT", 5, false, shortStatus, statusAttr},
		{"out", "OUT", 6, true, func(r *Req) string { return kfmt(r.Out, r.HasOut) }, sparkStyle},
		{"ttft", "TTFT", 5, true, func(r *Req) string {
			if !r.HasTTFT {
				return "…"
			}
			return fmt.Sprintf("%.1f", r.TTFT)
		}, ttftAttr},
	}
	tinyCols := []reqCol{
		{"time", "TIME", 6, false, func(r *Req) string { return subRunes(r.T, 3, 8) }, func(*Req) Style { return DIM }},
		{"out", "OUT", 5, true, func(r *Req) string { return kfmt(r.Out, r.HasOut) }, sparkStyle},
	}
	pickCols := func(avail int) []reqCol {
		for _, cols := range [][]reqCol{fullCols, midCols, narrowCols, miniCols, tinyCols} {
			sum := 0
			for _, c := range cols {
				sum += c.width
			}
			if sum <= avail {
				return cols
			}
		}
		return tinyCols
	}
	drawReqRow := func(yy, xx int, rec *Req, cols []reqCol) {
		for _, c := range cols {
			s := padStr(c.fmt(rec), c.width, c.align)
			u.put(yy, xx, s, c.attr(rec), 0)
			xx += c.width
		}
	}
	drawReqHeader := func(yy, xx int, cols []reqCol) {
		for _, c := range cols {
			u.put(yy, xx, padStr(c.label, c.width, c.align), DIM, 0)
			xx += c.width
		}
	}

	// ── layout ───────────────────────────────────────────────────────────────
	reqSummary := func(width int) string {
		doneS, totalS, failedS := formatNum(reqDone), formatNum(reqTotal), formatNum(reqFailed)
		switch {
		case width >= 58:
			return fmt.Sprintf("requests %s/%s done · failed %s · idle %dm", doneS, totalS, failedS, idleMins)
		case width >= 38:
			return fmt.Sprintf("%s/%s · fail %s · %dm", doneS, totalS, failedS, idleMins)
		default:
			return fmt.Sprintf("%s/%s · %dm", doneS, totalS, idleMins)
		}
	}
	drawPanelMemory := func(topY, bottomY, x, width int, compactVals bool, bars bool) {
		cx := u.panelFrame(topY, bottomY, x, width, "Memory", "", LINE, AC, DIM)
		cw := width - 4
		contentRows := bottomY - (topY + 1)
		rows := memRows
		if compactVals {
			rows = nil
			for _, r := range memRows {
				_ = r
			}
			rows = append(rows, memRows...)
		}
		if bars {
			for i, row := range rows {
				if i >= 4 {
					break
				}
				ly := topY + 1 + i*2
				if ly+1 >= bottomY {
					break
				}
				name := row.name
				val := row.label
				compactVal := ""
				if i == 0 {
					compactVal = gb(wb) + "G" + relSuffix
				} else if i == 1 {
					compactVal = gb(kvb) + "G"
				} else if i == 2 {
					compactVal = fmt.Sprintf("%s/%sG", gb(ru), gb(rt))
				} else {
					compactVal = fmt.Sprintf("%s/%sG", gb(dused), gb(dlim))
				}
				if compactVals || utf8.RuneCountInString(val) > cw-utf8.RuneCountInString(name)-1 {
					val = compactVal
				}
				u.put(ly, cx, truncRunes(name, maxInt(0, cw-10)), DIM, 0)
				val = truncRunes(val, maxInt(0, cw-utf8.RuneCountInString(name)-1))
				vn := utf8.RuneCountInString(val)
				u.put(ly, cx+cw-vn, val, combine(B, row.attr), 0)
				u.hbar(ly+1, cx, row.frac, cw, row.attr, 0, "━", "─")
			}
		} else {
			for i, row := range rows {
				if i >= 4 || i >= contentRows {
					break
				}
				ly := topY + 1 + i
				name := row.name
				val := row.label
				compactVal := ""
				if i == 0 {
					compactVal = gb(wb) + "G" + relSuffix
				} else if i == 1 {
					compactVal = gb(kvb) + "G"
				} else if i == 2 {
					compactVal = fmt.Sprintf("%s/%sG", gb(ru), gb(rt))
				} else {
					compactVal = fmt.Sprintf("%s/%sG", gb(dused), gb(dlim))
				}
				if compactVals || utf8.RuneCountInString(val) > cw-utf8.RuneCountInString(name)-1 {
					val = compactVal
				}
				u.put(ly, cx, truncRunes(name, maxInt(0, cw-10)), DIM, 0)
				val = truncRunes(val, maxInt(0, cw-utf8.RuneCountInString(name)-1))
				vn := utf8.RuneCountInString(val)
				u.put(ly, cx+cw-vn, val, combine(B, row.attr), 0)
			}
		}
	}
	drawPanelRecent := func(topY, bottomY, x, width int) {
		cx := u.panelFrame(topY, bottomY, x, width, "Recent requests", reqSummary(width), LINE, AC, DIM)
		cw := width - 4
		cols := pickCols(cw)
		topRow := topY + 1
		if topRow >= bottomY {
			return
		}
		drawReqHeader(topRow, cx, cols)
		if topRow+1 >= bottomY {
			return
		}
		u.put(topRow+1, cx, strings.Repeat("─", cw), LINE, 0)
		nrows := bottomY - (topRow + 2)
		if nrows < 0 {
			nrows = 0
		}
		for i, rec := range recentReqs(st.reqs, nrows) {
			if topRow+2+i >= bottomY {
				break
			}
			drawReqRow(topRow+2+i, cx, rec, cols)
		}
	}
	drawPanelInfo := func(topY, bottomY, x, width int) {
		cx := u.panelFrame(topY, bottomY, x, width, "Session", "", LINE, AC, DIM)
		cw := width - 4
		doneS, totalS, failedS := formatNum(reqDone), formatNum(reqTotal), formatNum(reqFailed)
		failStyle := Style{}
		if reqFailed != 0 {
			failStyle = BAD
		}
		ctxVal := ctxS
		if ctxVal == "" {
			ctxVal = "-"
		}
		type sessionRow struct {
			name, short   string
			val, shortVal string
			attr          Style
		}
		rows := []sessionRow{
			{"Requests", "Req", doneS + " / " + totalS, doneS, Style{}},
			{"Failed", "Fail", failedS, failedS, failStyle},
			{"Cache hit", "Hit", fmt.Sprintf("%.0f%%", stt.Cache.HitRate*100), fmt.Sprintf("%.0f%%", stt.Cache.HitRate*100), Style{}},
			{"Swap", "Sw", gb(mac.Memory.SwapUsage) + " GB", gb(mac.Memory.SwapUsage) + "G", Style{}},
			{"Idle release", "Idle", fmt.Sprintf("%dm", idleMins), fmt.Sprintf("%dm", idleMins), Style{}},
			{"Context", "Ctx", ctxVal, ctxVal, Style{}},
		}
		step := 1
		cols := 2
		if cw >= 42 {
			cols = 3
		}
		cellW := cw / cols
		for i, row := range rows {
			col, gr := i%cols, i/cols
			ly := topY + 1 + gr*step
			if ly >= bottomY {
				break
			}
			cellX := cx + col*cellW
			cellR := cellX + cellW - 2
			if col == cols-1 {
				cellR = cx + cw - 1
			}
			cellw := cellR - cellX + 1
			name, val := row.name, row.val
			if cellw < 18 {
				name, val = row.short, row.shortVal
			}
			val = truncRunes(val, cellw)
			label := truncRunes(name, maxInt(0, cellw-utf8.RuneCountInString(val)-1))
			if label == "" {
				u.put(ly, cellR-utf8.RuneCountInString(val)+1, val, combine(B, row.attr), 0)
				continue
			}
			u.put(ly, cellX, label, DIM, 0)
			vn := utf8.RuneCountInString(val)
			u.put(ly, cellR-vn+1, val, combine(B, row.attr), 0)
		}
	}
	_ = drawPanelMemory
	_ = drawPanelRecent

	if grid {
		// boxed dashboards on wide/tall terminals
		cardH := 5
		cw := (w - 4) / 3
		if cw < 18 {
			cw = 18
		}
		contentW := cw - 4
		fullTitles := map[string]string{"GPU": "GPU load", "Memory": "Model memory", "Disk": "Disk read", "TTFT": "Time to first token"}
		for i, m := range chartMetrics {
			row, col := i/3, i%3
			cy, cx := top+row*(cardH+1), 1+col*(cw+1)
			title := fullTitles[m.label]
			if title == "" {
				title = m.label
			}
			if utf8.RuneCountInString(title) > cw-5 {
				title = m.label
			}
			ccx := u.panelFrame(cy, cy+cardH-1, cx, cw, title, "", LINE, AC, DIM)
			u.put(cy+1, ccx, fitRunes(m.value, contentW), combine(B, m.attr), ccx+contentW)
			subTxt := m.sub
			if contentW < 19 && m.shortSub != "" {
				subTxt = m.shortSub
			}
			u.put(cy+2, ccx, fitRunes(subTxt, contentW), DIM, ccx+contentW)
			if m.kind == "spark" {
				u.sparklineAt(cy+3, ccx, m.vals, contentW, m.top, m.hasTop, m.base, m.warn, m.bad)
			} else {
				u.hbar(cy+3, ccx, m.frac, contentW, m.attr, 0, "━", "─")
			}
		}
		cardsBottom := top + 2*cardH
		panelTop := cardsBottom + 2
		panelBottom := h - 2
		if auxY := cardsBottom + 1; auxY < panelTop {
			x := 1
			for i, m := range auxMetrics {
				if x >= w-1 {
					break
				}
				if i > 0 {
					x = u.put(auxY, x, "  ·  ", DIM, 0)
				}
				x = u.put(auxY, x, m.label+" ", DIM, 0)
				u.put(auxY, x, m.value, combine(B, m.attr), 0)
			}
		}
		if panelTop < panelBottom-1 {
			totalW := w - 2
			gap := 1
			leftW := int(float64(w) * 0.38)
			if leftW < 34 {
				leftW = 34
			}
			if leftW > 50 {
				leftW = 50
			}
			if leftW > totalW-20 {
				leftW = totalW - 20
			}
			rightW := totalW - leftW - gap
			rightX := 1 + leftW + gap
			if panelBottom-panelTop+1 >= 14 {
				memBottom := panelTop + 9
				drawPanelMemory(panelTop, memBottom, 1, leftW, false, true)
				infoTop := memBottom + 2
				if infoTop < panelBottom-1 {
					drawPanelInfo(infoTop, panelBottom, 1, leftW)
				}
			} else {
				drawPanelMemory(panelTop, panelBottom, 1, leftW, false, true)
			}
			drawPanelRecent(panelTop, panelBottom, rightX, rightW)
		}
	} else {
		y := top
		end := h - 1
		if w >= 39 {
			cols := 2
			if w >= 76 {
				cols = 3
			}
			cw := (w - 3) / cols
			shortLabels := map[string]string{"Memory": "Mem", "GPU temp": "Temp"}
			rows := (len(chartMetrics) + cols - 1) / cols
			for c := 1; c < cols; c++ {
				dx := c*(cw+1) - 1
				for r := 0; r < rows*2; r++ {
					if y+r < end {
						u.put(y+r, dx, "│", LINE, 0)
					}
				}
			}
			drawMini := func(cy, cx, cw int, m metric) {
				lab := shortLabels[m.label]
				if lab == "" {
					lab = m.label
				}
				val := strings.ReplaceAll(m.value, " / ", "/")
				val = strings.ReplaceAll(val, " GB", "G")
				val = truncRunes(val, maxInt(0, cw-utf8.RuneCountInString(lab)-1))
				xx := u.put(cy, cx, lab, DIM, cx+cw)
				u.put(cy, xx+1, val, combine(B, m.attr), cx+cw)
				if m.kind == "spark" {
					u.sparklineAt(cy+1, cx, m.vals, cw, m.top, m.hasTop, m.base, m.warn, m.bad)
				} else {
					u.hbar(cy+1, cx, m.frac, cw, m.attr, 0, "━", "─")
				}
			}
			for i, m := range chartMetrics {
				col, row := i%cols, i/cols
				cy, cx := y+row*2, 1+col*(cw+1)
				if cy+1 >= end {
					break
				}
				drawMini(cy, cx, cw, m)
			}
			y += rows * 2
			// Speed + TTFT: separate two-cell row under the six charts
			if y+1 < end {
				auxCW := (w - 3) / 2
				dx := auxCW + 1
				for r := 0; r < 2 && y+r < end; r++ {
					u.put(y+r, dx, "│", LINE, 0)
				}
				for i, m := range auxMetrics {
					cx := 1 + i*(auxCW+1)
					drawMini(y, cx, auxCW, m)
				}
				y += 2
			}
		} else {
			plainLabels := map[string]string{"GPU": "GPU load", "Memory": "Model mem", "Disk": "Disk read"}
			for _, m := range metrics {
				if y >= end {
					break
				}
				lab := plainLabels[m.label]
				if lab == "" {
					lab = m.label
				}
				u.put(y, 1, padStr(lab, 10, false), DIM, 0)
				val := strings.ReplaceAll(m.value, " / ", "/")
				val = truncRunes(val, maxInt(0, w-12))
				u.put(y, 11, val, combine(B, m.attr), 0)
				y++
			}
		}

		if y < end {
			u.put(y, 1, strings.Repeat("─", maxInt(0, w-2)), LINE, 0)
			y++
		}
		rem := end - y
		compactMem := []memRow{
			{"Weights", wb / lim, gb(wb) + " G", Style{}},
			{"KV + states", kvb / lim, gb(kvb) + " G", Style{}},
			{"System RAM", ru / rt, fmt.Sprintf("%s/%s G", gb(ru), gb(rt)), u.level(ru/rt, 0.85, 0.95)},
			{"SSD cache", dused / dlim, fmt.Sprintf("%s/%s G", gb(dused), gb(dlim)), Style{}},
		}
		if weights.Released {
			compactMem[0].label += " rel"
		}
		if w >= 64 && rem >= 6 {
			totalW := w - 2
			gap := 1
			leftW := int(float64(w) * 0.38)
			if leftW < 30 {
				leftW = 30
			}
			if leftW > 50 {
				leftW = 50
			}
			if leftW > totalW-22 {
				leftW = totalW - 22
			}
			rightW := totalW - leftW - gap
			rightX := 1 + leftW + gap
			panelTop := y
			panelBottom := end - 1
			contentRows := panelBottom - (panelTop + 1)
			if panelBottom-panelTop+1 >= 14 {
				memBottom := panelTop + 9
				drawPanelMemory(panelTop, memBottom, 1, leftW, true, true)
				infoTop := memBottom + 2
				if infoTop < panelBottom-1 {
					drawPanelInfo(infoTop, panelBottom, 1, leftW)
				}
			} else {
				drawPanelMemory(panelTop, panelBottom, 1, leftW, true, contentRows >= 8)
			}
			drawPanelRecent(panelTop, panelBottom, rightX, rightW)
		} else if rem >= 5 {
			// narrow stacked fallback
			memTitle := func(yy int) {
				xx := u.put(yy, 1, "▍", A, 0)
				xx = u.put(yy, xx, " Memory", AC, 0)
				doneS, totalS, failedS := formatNum(reqDone), formatNum(reqTotal), formatNum(reqFailed)
				failedStyle := DIM
				if reqFailed != 0 {
					failedStyle = BAD
				}
				if w >= 58 {
					xx = u.put(yy, xx+2, fmt.Sprintf("requests %s/%s done · ", doneS, totalS), DIM, 0)
					xx = u.put(yy, xx, "failed "+failedS, failedStyle, 0)
					u.put(yy, xx, fmt.Sprintf(" · idle release %dm", idleMins), DIM, 0)
				} else if w >= 40 {
					xx = u.put(yy, xx+2, fmt.Sprintf("%s/%s done · ", doneS, totalS), DIM, 0)
					xx = u.put(yy, xx, "fail "+failedS, failedStyle, 0)
					u.put(yy, xx, fmt.Sprintf(" · %dm", idleMins), DIM, 0)
				} else if w >= 28 {
					xx = u.put(yy, xx+2, fmt.Sprintf("%s/%s · ", doneS, totalS), DIM, 0)
					xx = u.put(yy, xx, "f"+failedS, failedStyle, 0)
					u.put(yy, xx, fmt.Sprintf(" · %dm", idleMins), DIM, 0)
				} else {
					u.put(yy, xx+2, fmt.Sprintf("%s/%s", doneS, totalS), DIM, 0)
				}
			}
			drawRecentStacked := func(yy, bottom int) {
				if yy >= bottom {
					return
				}
				u.put(yy, 1, "▍", A, 0)
				u.put(yy, 3, "Recent requests", AC, 0)
				cols := pickCols(w - 1)
				if yy+1 < bottom {
					drawReqHeader(yy+1, 1, cols)
				}
				nrows := bottom - yy - 2
				if nrows < 0 {
					nrows = 0
				}
				for i, rec := range recentReqs(st.reqs, nrows) {
					if yy+2+i >= bottom {
						break
					}
					drawReqRow(yy+2+i, 1, rec, cols)
				}
			}
			if rem >= 11 {
				memTitle(y)
				for i, row := range compactMem {
					r := y + 1 + i
					if r >= end {
						break
					}
					xx := u.put(r, 1, padStr(row.name, 13, false), Style{}, 0)
					val := padStr(truncRunes(row.label, 12), 12, false)
					xx = u.put(r, xx, val, DIM, 0)
					avail := w - xx - 1
					if avail >= 6 {
						u.hbar(r, xx+1, row.frac, avail, row.attr, 0, "━", "─")
					}
				}
				drawRecentStacked(y+1+len(compactMem), end)
			} else if rem >= 6 {
				memTitle(y)
				var l1, l2 string
				if w >= 38 {
					l1 = fmt.Sprintf("W %sG  KV %sG  RAM %s/%sG", gb(wb), gb(kvb), gb(ru), gb(rt))
					l2 = fmt.Sprintf("SSD %s/%sG  swap %sG", gb(dused), gb(dlim), gb(mac.Memory.SwapUsage))
				} else {
					l1 = fmt.Sprintf("W%s KV%s RAM%s/%sG", gb(wb), gb(kvb), gb(ru), gb(rt))
					l2 = fmt.Sprintf("SSD%s/%sG SW%sG", gb(dused), gb(dlim), gb(mac.Memory.SwapUsage))
				}
				u.put(y+1, 1, l1, DIM, 0)
				u.put(y+2, 1, l2, DIM, 0)
				drawRecentStacked(y+3, end)
			} else if rem >= 5 {
				memTitle(y)
			}
		} else if rem >= 3 {
			memTitle := func(yy int) {
				xx := u.put(yy, 1, "▍", A, 0)
				xx = u.put(yy, xx, " Memory", AC, 0)
				doneS, totalS, failedS := formatNum(reqDone), formatNum(reqTotal), formatNum(reqFailed)
				extra := ""
				if reqFailed != 0 {
					extra = " · f" + failedS
				}
				u.put(yy, xx+2, fmt.Sprintf("%s/%s done · %dm%s", doneS, totalS, idleMins, extra), DIM, 0)
			}
			memTitle(y)
			var l1, l2 string
			l1 = fmt.Sprintf("W%s KV%s RAM%s/%sG", gb(wb), gb(kvb), gb(ru), gb(rt))
			l2 = fmt.Sprintf("SSD%s/%sG SW%sG", gb(dused), gb(dlim), gb(mac.Memory.SwapUsage))
			u.put(y+1, 1, l1, DIM, 0)
			if y+2 < end {
				u.put(y+2, 1, l2, DIM, 0)
			}
		}
	}

	footer := "space freeze  ·  r redraw  ·  q quit"
	if w < 39 {
		footer = "space  r  q"
	}
	if w < 12 {
		footer = "q"
	}
	fstart := 1
	if fl := utf8.RuneCountInString(footer); fl+2 < w {
		fstart = (w - fl) / 2
	}
	u.put(h-1, fstart, footer, FAINT, 0)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ── terminal ─────────────────────────────────────────────────────────────────

func termSize() (int, int) {
	ws, err := unix.IoctlGetWinsize(int(os.Stdout.Fd()), unix.TIOCGWINSZ)
	if err != nil || ws.Col == 0 || ws.Row == 0 {
		return 80, 24
	}
	return int(ws.Col), int(ws.Row)
}

func makeRaw(fd int) (*unix.Termios, error) {
	old, err := unix.IoctlGetTermios(fd, getTermiosReq)
	if err != nil {
		return nil, err
	}
	raw := *old
	raw.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
	raw.Oflag &^= unix.OPOST
	raw.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	raw.Cflag &^= unix.CSIZE | unix.PARENB
	raw.Cflag |= unix.CS8
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, setTermiosReq, &raw); err != nil {
		return nil, err
	}
	return old, nil
}

func runUI(st *Store, interval time.Duration) error {
	fd := int(os.Stdin.Fd())
	old, err := makeRaw(fd)
	if err != nil {
		return err
	}
	defer unix.IoctlSetTermios(fd, setTermiosReq, old)
	_, _ = io.WriteString(os.Stdout, "\x1b[?1049h\x1b[?25l\x1b[?7l\x1b[2J")
	defer io.WriteString(os.Stdout, "\x1b[0m\x1b[?7h\x1b[?25h\x1b[?1049l")

	keys := make(chan byte, 32)
	go func() {
		buf := make([]byte, 1)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				select {
				case keys <- buf[0]:
				default:
				}
			}
			if err != nil {
				close(keys)
				return
			}
		}
	}()

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM, syscall.SIGWINCH)
	defer signal.Stop(sigCh)

	u := newUI(os.Stdout)
	frozen := false
	draw := true
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if draw {
			w, h := termSize()
			if w != u.w || h != u.h || u.cells == nil {
				u.resize(w, h)
			}
			u.render(st, frozen)
			draw = false
		}
		select {
		case b, ok := <-keys:
			if !ok {
				return nil
			}
			switch b {
			case 'q', 'Q', 27, 3:
				return nil
			case ' ':
				frozen = !frozen
				draw = true
			case 'r':
				u.prev = nil
				draw = true
			}
		case sig := <-sigCh:
			if sig == syscall.SIGWINCH {
				u.prev = nil
				draw = true
			} else {
				return nil
			}
		case <-ticker.C:
			if !frozen {
				draw = true
			}
		}
	}
}

// ── main ─────────────────────────────────────────────────────────────────────

var baseURL, apiKey string

func main() {
	host := flag.String("host", "localhost", "splash server host")
	port := flag.Int("port", 8000, "splash server port")
	sshFlag := flag.String("ssh", "", "ssh target for macmon + log (default: run locally for localhost, else ssh to --host; 'none' to skip)")
	logPath := flag.String("log", "~/Library/Logs/splash.log", "remote splash log path")
	intervalF := flag.Float64("interval", 1.0, "refresh interval in seconds")
	showVersion := flag.Bool("version", false, "print version and exit")
	keyFlag := flag.String("key", "", "API key (default: $SPLASH_API_KEY, else ~/.config/splash/api-key)")
	flag.Parse()
	if *showVersion {
		fmt.Printf("splash-top %s\n", version)
		return
	}

	apiKey = *keyFlag
	if apiKey == "" {
		apiKey = os.Getenv("SPLASH_API_KEY")
	}
	if apiKey == "" {
		home, _ := os.UserHomeDir()
		b, _ := os.ReadFile(home + "/.config/splash/api-key")
		apiKey = strings.TrimSpace(string(b))
	}

	baseURL = fmt.Sprintf("http://%s:%d", *host, *port)
	hostName, _ := os.Hostname()
	firstName := strings.Split(*host, ".")[0]
	firstHost := strings.Split(hostName, ".")[0]
	local := firstName == "localhost" || firstName == "127" || firstName == firstHost
	if local {
		baseURL = fmt.Sprintf("http://127.0.0.1:%d", *port)
	}
	ssh := ""
	if *sshFlag != "none" {
		switch {
		case local && *sshFlag == "":
			ssh = "local"
		case *sshFlag != "":
			ssh = *sshFlag
		default:
			ssh = *host // user and keys come from ~/.ssh/config
		}
	}

	interval := time.Duration(*intervalF * float64(time.Second))
	st := NewStore()
	stop := make(chan struct{})
	tracker := &ProcTracker{}
	defer func() {
		close(stop)
		tracker.cleanup()
	}()

	go st.pollHTTP(baseURL, interval, stop)
	if ssh != "" {
		go st.stream(tracker, ssh, fmt.Sprintf("/opt/homebrew/bin/macmon pipe -i %d", int(*intervalF*1000)),
			st.onMac, stop)
		go st.stream(tracker, ssh, "tail -n 300 -F "+*logPath, st.onLog, stop)
	}
	if err := runUI(st, interval); err != nil {
		if errors.Is(err, io.EOF) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
