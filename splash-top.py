#!/usr/bin/env python3
"""splash-top: live dashboard for a splash LLM server (default: the Mac mini over Tailscale).

Reads /status and /metrics over HTTP, and over SSH streams "macmon pipe"
(power, GPU, CPU, disk, temps) and the server log.

  splash-top [--host nhat-mac-mini] [--port 8000] [--ssh nhath@nhat-mac-mini | none]
             [--log '~/Library/Logs/splash.log'] [--interval 1]

Keys: space freeze  r redraw  q quit

Layout adapts to the terminal: full card grid on wide/tall screens, compact
list on small ones (phones, split panes, 80x24).
"""
import argparse, collections, curses, json, re, socket, subprocess, threading, time, urllib.request

p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
p.add_argument("--host", default="100.78.166.38")
p.add_argument("--port", type=int, default=8000)
p.add_argument("--ssh", default="macmini", help="ssh target for macmon + log (default: macmini; 'none' to skip)")
p.add_argument("--log", default="~/Library/Logs/splash.log")
p.add_argument("--interval", type=float, default=1.0)
a = p.parse_args()
base = f"http://{a.host}:{a.port}"
local = a.host.split(".")[0] in ("localhost", "127", socket.gethostname().split(".")[0])
if local:
    base = f"http://127.0.0.1:{a.port}"
ssh = None if a.ssh == "none" else ("local" if local and not a.ssh else (a.ssh or f"nhath@{a.host}"))

PROCS = []  # ssh streams, stopped on exit
H = lambda: collections.deque(maxlen=120)
S = {"status": None, "metrics": {}, "err": "", "mac": None, "log": collections.deque(maxlen=500),
     "reqs": collections.OrderedDict(), "speed": H(), "ttft": H(), "gpu": H(), "power": H(), "cpu": H(), "disk": H()}

STARTED = re.compile(r"^(\d\d:\d\d:\d\d) Started · request (\d+) · input ([\d,]+) · cached ([\d,]+)")
DONE = re.compile(r"^(\d\d:\d\d:\d\d) Done · request (\d+) · input ([\d,]+) · cached ([\d,]+) · output ([\d,]+)"
                  r".*?TTFT ([\d.]+)s · ([\d.]+) tok/s")
num = lambda s: int(s.replace(",", ""))


def fetch(path):
    with urllib.request.urlopen(base + path, timeout=3) as r:
        return r.read().decode()


def poll_http():
    while True:
        try:
            S["status"] = json.loads(fetch("/status"))
            m = {}
            for line in fetch("/metrics").splitlines():
                if line and line[0] != "#" and "{" not in line:
                    k, _, v = line.partition(" ")
                    m[k] = float(v)
            S["metrics"], S["err"] = m, ""
        except Exception as e:  # server down / restarting: keep last values, show the error
            S["err"] = str(e)[:80]
        time.sleep(a.interval)


def stream(cmd, on_line):
    # The remote command dies when its stdin (our open pipe) closes, i.e. when we quit.
    # ponytail: one ssh per stream, retried every 5 s; ~/.ssh/config ControlMaster shares the connection
    while True:
        try:
            wrapped = f"{cmd} & p=$!; cat >/dev/null; pkill -P $p; kill $p"
            argv = ["sh", "-c", wrapped] if ssh == "local" else ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", ssh, wrapped]
            pr = subprocess.Popen(argv,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            PROCS.append(pr)
            for line in pr.stdout:
                on_line(line.rstrip("\r\n"))
        except Exception:
            pass
        time.sleep(5)


def on_mac(line):
    try:
        d = json.loads(line)
    except ValueError:
        return
    S["mac"] = d
    S["gpu"].append((d.get("gpu_usage") or [0, 0])[1] * 100)
    S["power"].append(d.get("sys_power") or d.get("all_power") or 0)
    S["cpu"].append((d.get("cpu_usage_pct") or 0) * 100)
    S["disk"].append((d.get("disk_read") or 0) / 1e6)


def on_log(line):
    if any(s in line for s in ("Warming up", "Decode step costs", "TTFT of request")):
        return
    S["log"].append(line)
    reqs = S["reqs"]
    if m := DONE.match(line):
        t, rid, inp, cached, out, ttft, tps = m.groups()
        reqs[rid] = (t, "Done", num(inp), num(cached), num(out), float(tps), float(ttft))
        S["speed"].append(float(tps))
        S["ttft"].append(float(ttft))
    elif m := STARTED.match(line):
        t, rid, inp, cached = m.groups()
        reqs.pop(rid, None)  # ids restart with the server: newest wins
        reqs[rid] = (t, "Running", num(inp), num(cached), None, None, None)
    while len(reqs) > 50:
        reqs.popitem(last=False)


SPARK = " ▁▂▃▄▅▆▇█"

# One accent colour; yellow/red only when a value needs attention.
ACCENT, WARN, BAD = 78, 179, 167   # 256-colour codes; 8-colour terminals use green/yellow/red
_pairs = {}


def color(code):
    if curses.COLORS < 256:
        code = {ACCENT: curses.COLOR_GREEN, WARN: curses.COLOR_YELLOW, BAD: curses.COLOR_RED}.get(code, curses.COLOR_WHITE)
    if code not in _pairs:
        n = len(_pairs) + 10
        curses.init_pair(n, code, -1)
        _pairs[code] = curses.color_pair(n)
    return _pairs[code]


def grey(level=237):
    return color(level) if curses.COLORS >= 256 else curses.A_DIM


def level(frac, warn=0.8, bad=0.9):
    return color(BAD if frac >= bad else WARN if frac >= warn else ACCENT)


def gb(b):
    return f"{(b or 0) / 1e9:.1f}"


def kfmt(n):
    if n is None:
        return "…"
    if n >= 1_000_000:
        return f"{n / 1e6:.1f}M"
    if n >= 1000:
        return f"{n / 1e3:.1f}k"
    return str(n)


def sparkline(vals, width, top=None):
    """Single-line sparkline, newest on the right."""
    if width <= 0:
        return ""
    vals = list(vals)[-width:]
    top = top or max(vals, default=0) or 1
    out = []
    for v in vals:
        idx = 1 + round(max(0.0, min(1.0, v / top)) * 7)
        out.append(SPARK[max(1, min(8, idx))])
    return SPARK[0] * (width - len(out)) + "".join(out)


def main(scr):
    try:
        curses.curs_set(0)
    except curses.error:
        pass
    try:
        curses.use_default_colors()
    except curses.error:
        pass
    B = curses.A_BOLD
    scr.timeout(int(a.interval * 1000))
    frozen = False

    while True:
        k = scr.getch()
        if k in (ord("q"), ord("Q"), 27):
            return
        if k == ord(" "):
            frozen = not frozen
        elif k == ord("r"):
            scr.clear()
        if frozen and k == -1:
            continue

        scr.erase()
        h, w = scr.getmaxyx()
        A, DIM, FAINT, LINE = color(ACCENT), grey(245), grey(240), grey(238)

        def put(y, x, text, attr=0, right=None):
            if 0 <= y < h and 0 <= x < w:
                end = w if right is None else min(w, right)
                if x < end:
                    try:
                        scr.addnstr(y, x, text, end - x, attr)
                    except curses.error:
                        pass
            return x + len(text)

        def chart(y, x, vals, width, height, top=None):
            """Bar chart, newest on the right."""
            if width <= 0 or height <= 0:
                return
            vals = list(vals)[-width:]
            vals = [0.0] * (width - len(vals)) + vals
            top = top or max(vals) or 1
            for col, v in enumerate(vals):
                eighths = round(max(0.0, min(1.0, v / top)) * height * 8)
                for r in range(height):
                    cell = max(0, min(8, eighths - r * 8))
                    if cell:
                        put(y + height - 1 - r, x + col, SPARK[cell], A)
                    elif r == 0:
                        put(y + height - 1, x + col, "▁", LINE)

        def hbar(y, x, frac, width, attr=None, right=None, fill="▉", empty="▉"):
            width = max(0, min(width, (right or w) - x))
            if width <= 0:
                return
            n = int(max(0.0, min(1.0, frac or 0)) * width)
            put(y, x, fill * n, attr or A)
            put(y, x + n, empty * (width - n), grey(236))

        st, m, mac = S["status"] or {}, S["metrics"], S["mac"] or {}
        inst, sched, weights = st.get("instance") or {}, st.get("scheduler") or {}, st.get("weights") or {}
        ctx = st.get("maximum_context_tokens") or 0
        dev = (st.get("memory_plan") or {}).get("device") or {}
        mem = mac.get("memory") or {}
        gu = mac.get("gpu_usage") or [0, 0]
        temp = mac.get("temp") or {}
        gt, ct = temp.get("gpu_temp_avg") or 0, temp.get("cpu_temp_avg") or 0
        gov = st.get("memory_governor") or {}
        used, lim = gov.get("charged_bytes") or 0, gov.get("limit_bytes") or 1
        fan = (mac.get("fans") or [{}])[0]
        pw = mac.get("sys_power") or 0
        ncores = len(mac.get("ecpu_cores") or []) + len(mac.get("pcpu_cores") or [])
        tt = (st.get("metrics") or {}).get("ttft_ms") or {}
        sp = list(S["speed"])
        avg = m.get("splash_decode_tokens_per_second") or (sum(sp) / len(sp) if sp else 0)

        # ── header ───────────────────────────────────────────────────────────
        frozen_s = " FROZEN " if frozen else ""
        limit = w - (len(frozen_s) + 1 if frozen else 0)
        ctx_s = f"{ctx // 1024}K" if ctx else ""
        model_s = inst.get("model", "…")
        dev_s = f"{dev.get('device_name', '')}  macOS {dev.get('macos_version', '?')}" if dev else ""
        if w >= 60:
            items = [("SPLASH", B | A, 0), (base, B, 2), (model_s, B, 3), (ctx_s, DIM, 2)]
            if w >= 108:
                items.append((dev_s, DIM, 3))
        else:
            items = [("SPLASH", B | A, 0), (model_s, B, 2), (ctx_s, DIM, 2), (base, DIM, 2)]
        x = 1
        for txt, attr, gap in items:
            if not txt:
                continue
            nx = x + gap if x > 1 else x
            if nx >= limit:
                break
            room = limit - nx
            if room < 3:
                break
            if len(txt) > room:
                txt = txt[:room - 1] + "…"
            x = put(0, nx, txt, attr)
        if frozen:
            put(0, w - len(frozen_s) - 1, frozen_s, B | curses.A_REVERSE)
        put(1, 0, "─" * (w - 1), LINE)

        # ── model state ──────────────────────────────────────────────────────
        queued = sched.get("queued", 0) + (st.get("admission") or {}).get("waiting", 0)
        if S["err"] or (S["status"] and not st.get("ready")):
            state = "Error"
        elif weights.get("released"):
            state = "Released"
        elif sched.get("decoding"):
            state = "Generating"
        elif sched.get("prefilling"):
            state = "Reading"
        elif queued:
            state = "Queued"
        else:
            state = "Idle"
        states = ("Idle", "Reading", "Generating", "Queued", "Released", "Error")
        grid = w >= 77 and h >= 32
        state_y = 3 if grid else 2  # old UI keeps row 2 blank above the state line
        if grid and w >= 80:
            x = put(state_y, 1, "Model state" if w >= 96 else "State", B | A) + 2
            for s_ in states:
                on = s_ == state
                attr = (B | (color(BAD) if s_ == "Error" else A)) if on else FAINT
                x = put(state_y, x, f"[{s_}]" if on else f" {s_} ", attr) + 1
            put(state_y, w - 12, f"{queued:>3} queued", B if queued else FAINT)
        else:
            on_attr = B | (color(BAD) if state == "Error" else (FAINT if state == "Idle" else A))
            x = put(state_y, 1, "State", DIM)
            x = put(state_y, x + 2, state, on_attr)
            if queued:
                put(state_y, x + 2, f"{queued} queued", B)
        if S["err"]:
            put(state_y + 1, 1, S["err"], color(BAD))
        top = state_y + (2 if S["err"] else 1)

        # ── shared metrics ───────────────────────────────────────────────────
        metric_defs = [
            ("Speed", f"{sp[-1] if sp else 0:.1f} tok/s", f"avg {avg:.0f}", "spark", S["speed"], None, 0),
            ("GPU", f"{gu[1]:.0%}", f"{mac.get('gpu_freq_mhz', 0)} MHz · {dev.get('gpu_core_count', '?')} cores",
             "spark", S["gpu"], 100, 0),
            ("Memory", f"{gb(used)} / {gb(lim)} GB", "unified · wired",
             "bar", used / lim, None, level(used / lim, 0.95, 0.99)),
            ("GPU temp", f"{gt:.0f} °C", f"cpu {ct:.0f} °C · {st.get('thermal_state', '?')}",
             "bar", gt / 100, None, level(gt / 100, 0.8, 0.9) if gt >= 80 else 0),
            ("Power", f"{pw:.1f} W", f"gpu {mac.get('gpu_power') or 0:.1f} · cpu {mac.get('cpu_power') or 0:.1f} W",
             "spark", S["power"], max(list(S["power"]) + [20]), 0),
            ("CPU", f"{mac.get('cpu_usage_pct') or 0:.0%}", f"{ncores} cores · fan {fan.get('rpm', '-')} rpm",
             "spark", S["cpu"], 100, 0),
            ("Disk", f"{(mac.get('disk_read') or 0) / 1e6:.1f} MB/s",
             f"write {(mac.get('disk_write') or 0) / 1e6:.1f} MB/s",
             "spark", S["disk"], None, 0),
            ("TTFT", f"{(tt.get('p50') or 0) / 1000:.2f} s",
             f"p95 {(tt.get('p95') or 0) / 1000:.2f} s · cache {(st.get('cache') or {}).get('hit_rate', 0):.0%}",
             "spark", S["ttft"], None, 0),
        ]

        # ── memory / request rows ────────────────────────────────────────────
        rt = mem.get("ram_total") or dev.get("physical_memory_bytes") or 1
        ru = mem.get("ram_usage") or 0
        mp = ((st.get("memory_plan") or {}).get("model") or {}).get("memory") or {}
        wb = sum(mp.get(k) or 0 for k in ("target_weights_bytes", "draft_weights_bytes", "vision_weights_bytes"))
        kvb = ((st.get("state") or {}).get("bytes") or 0) + ((st.get("kv") or {}).get("active_bytes") or 0)
        disk = st.get("disk") or {}
        dused, dlim = disk.get("used_bytes") or 0, disk.get("limit_bytes") or 1
        req = st.get("requests") or {}
        mem_rows = [
            ("Weights", wb / lim, f"{gb(wb)} GB" + ("  released" if weights.get("released") else ""), None),
            ("KV + states", kvb / lim, f"{gb(kvb)} GB", None),
            ("System RAM", ru / rt, f"{gb(ru)} / {gb(rt)} GB  swap {gb(mem.get('swap_usage'))}", level(ru / rt, 0.85, 0.95)),
            ("SSD cache", dused / dlim, f"{gb(dused)} / {gb(dlim)} GB", None),
        ]

        def status_attr(rec):
            return A if rec[1] == "Done" else B

        def ttft_attr(rec):
            return level(min(1, (rec[6] or 0) / 5), 0.4, 1.0)

        full_cols = [
            ("time", "TIME", 9, lambda r: r[0][:8], lambda r: DIM, "<"),
            ("status", "STATUS", 9, lambda r: r[1][:8], status_attr, "<"),
            ("in", "PROMPT", 8, lambda r: f"{r[2]:,}", lambda r: 0, ">"),
            ("cache", "REUSED", 8, lambda r: f"{r[3]:,}", lambda r: 0, ">"),
            ("out", "OUTPUT", 8, lambda r: "…" if r[4] is None else f"{r[4]:,}", lambda r: 0, ">"),
            ("tps", "TOK/S", 8, lambda r: f"{r[5]:.1f}" if r[5] else "…", lambda r: 0, ">"),
            ("ttft", "TTFT", 7, lambda r: "…" if r[6] is None else f"{r[6]:.1f}s", ttft_attr, ">"),
        ]
        mid_cols = [
            ("time", "TIME", 6, lambda r: r[0][:5], lambda r: DIM, "<"),
            ("status", "STATUS", 8, lambda r: r[1][:7], status_attr, "<"),
            ("in", "PROMPT", 6, lambda r: kfmt(r[2]), lambda r: 0, ">"),
            ("out", "OUTPUT", 7, lambda r: kfmt(r[4]), lambda r: 0, ">"),
            ("tps", "TOK/S", 6, lambda r: f"{r[5]:.1f}" if r[5] else "…", lambda r: 0, ">"),
            ("ttft", "TTFT", 6, lambda r: "…" if r[6] is None else f"{r[6]:.1f}s", ttft_attr, ">"),
        ]
        narrow_cols = [
            ("time", "TIME", 6, lambda r: r[0][3:8], lambda r: DIM, "<"),
            ("status", "STAT", 5, lambda r: "Done" if r[1] == "Done" else "Run", status_attr, "<"),
            ("in", "IN", 6, lambda r: kfmt(r[2]), lambda r: 0, ">"),
            ("out", "OUT", 6, lambda r: kfmt(r[4]), lambda r: 0, ">"),
            ("ttft", "TTFT", 5, lambda r: "…" if r[6] is None else f"{r[6]:.1f}", ttft_attr, ">"),
        ]
        mini_cols = [
            ("time", "TIME", 6, lambda r: r[0][3:8], lambda r: DIM, "<"),
            ("status", "STAT", 5, lambda r: "Done" if r[1] == "Done" else "Run", status_attr, "<"),
            ("out", "OUT", 6, lambda r: kfmt(r[4]), lambda r: 0, ">"),
            ("ttft", "TTFT", 5, lambda r: "…" if r[6] is None else f"{r[6]:.1f}", ttft_attr, ">"),
        ]
        tiny_cols = [
            ("time", "TIME", 6, lambda r: r[0][3:8], lambda r: DIM, "<"),
            ("out", "OUT", 5, lambda r: kfmt(r[4]), lambda r: 0, ">"),
        ]

        def pick_cols(avail):
            for cols in (full_cols, mid_cols, narrow_cols, mini_cols, tiny_cols):
                if sum(c[2] for c in cols) <= avail:
                    return cols
            return tiny_cols

        def draw_req_row(yy, xx, rec, cols):
            for _, label, cw, fmt, attr, align in cols:
                s = str(fmt(rec))[:cw]
                s = s.rjust(cw) if align == ">" else s.ljust(cw)
                put(yy, xx, s, attr(rec))
                xx += cw

        def draw_req_header(yy, xx, cols):
            for _, label, cw, _, _, align in cols:
                s = label[:cw]
                s = s.rjust(cw) if align == ">" else s.ljust(cw)
                put(yy, xx, s, DIM)
                xx += cw

        # ── layout ───────────────────────────────────────────────────────────
        if grid:
            # full card grid (4 × 2) + memory/requests side by side
            ch = 3 if h >= 44 else 2 if h >= 38 else 1
            card_h = 4 + ch
            cw = max(18, (w - 4) // 4)
            inner = cw - 4

            def card(row, col, title, value, sub, draw, vattr=0):
                y, x = 6 + row * (card_h + 1), 1 + col * (cw + 1)
                r_edge = x + cw - 1
                ts = f" {title} "[:max(0, cw - 3)]
                top_s = "╭─" + ts
                top_s += "─" * max(0, cw - len(top_s) - 1) + "╮"
                put(y, x, top_s, LINE)
                put(y, x + 3, title, DIM, right=r_edge)
                for i in range(1, card_h - 1):
                    put(y + i, x, "│", LINE)
                    put(y + i, x + cw - 1, "│", LINE)
                put(y + card_h - 1, x, "╰" + "─" * (cw - 2) + "╯", LINE)
                put(y + 1, x + 2, value, B | vattr, right=r_edge)
                put(y + 2, x + 2, sub, DIM, right=r_edge)
                draw(y + 3, x + 2)

            def card_chart(vals, top=None):
                return lambda y, x: chart(y, x, vals, inner, ch, top)

            def card_bar(frac, attr=None):
                return lambda y, x: [hbar(y + i, x, frac, inner, attr) for i in range(ch)]

            # cards in metric_defs order, row-major
            full_titles = {"GPU": "GPU load", "Memory": "Model memory", "Disk": "Disk read", "TTFT": "Time to first token"}
            specs = []
            for label, value, sub, kind, vals, mtop, vattr in metric_defs:
                title = full_titles.get(label, label)
                if len(title) > cw - 5:
                    title = label
                if kind == "spark":
                    specs.append((title, value, sub, card_chart(vals, mtop), vattr))
                else:
                    bar_attr = vattr or None
                    specs.append((title, value, sub, card_bar(vals, bar_attr), vattr))
            for i, (title, value, sub, draw, vattr) in enumerate(specs):
                card(i // 4, i % 4, title, value, sub, draw, vattr)

            # memory (left) · recent requests (right)
            y = 6 + 2 * (card_h + 1) + 1
            lw = max(30, w // 2 - 6)
            rx = lw + 6
            put(y, 1, "Memory", B | A)
            for i, (name, frac, label, attr) in enumerate(mem_rows):
                yy = y + 1 + i * 2
                put(yy, 1, name, 0, right=lw + 1)
                put(yy, 14, label, DIM, right=lw + 1)
                hbar(yy + 1, 1, frac, lw, attr)
            yy = y + 2 + len(mem_rows) * 2
            done, total, failed = req.get("completed", 0), req.get("submitted", 0), req.get("failed", 0)
            mins = int(weights.get("idle_release_seconds") or 0) // 60
            full_sum = f"requests {done}/{total} done failed {failed} idle release {mins}m"
            if len(full_sum) <= rx - 2:
                xx = put(yy, 1, f"requests {done}/{total} done", DIM, right=rx - 1)
                xx = put(yy, xx + 1, f"failed {failed}", color(BAD) if failed else DIM, right=rx - 1)
                put(yy, xx + 1, f"idle release {mins}m", DIM, right=rx - 1)
            else:
                xx = put(yy, 1, f"req {done}/{total}", DIM, right=rx - 1)
                xx = put(yy, xx + 1, f"fail {failed}", color(BAD) if failed else DIM, right=rx - 1)
                put(yy, xx + 1, f"idle {mins}m", DIM, right=rx - 1)

            put(y, rx, "Recent requests", B | A, right=w)
            cols = pick_cols(w - rx)
            draw_req_header(y + 1, rx, cols)
            nrows = max(0, h - y - 3)
            recent = list(S["reqs"].values())[-nrows:][::-1] if nrows else []
            for i, rec in enumerate(recent):
                draw_req_row(y + 2 + i, rx, rec, cols)

        else:
            # compact list layout for small / short terminals
            y = top
            end = h - 1  # footer occupies h - 1

            # metrics: compact mini-cards (label+value over a sparkline/bar)
            if w >= 39:
                cols = 4 if w >= 76 else 3 if w >= 57 else 2
                cw = (w - 3) // cols
                short_labels = {"Memory": "Mem", "GPU temp": "Temp"}
                for i, (label, value, sub, kind, vals, mtop, vattr) in enumerate(metric_defs):
                    col, row = i % cols, i // cols
                    cy, cx = y + row * 2, 1 + col * (cw + 1)
                    if cy + 1 >= end:
                        break
                    lab = short_labels.get(label, label)
                    val = value.replace(" / ", "/").replace(" GB", "G")
                    val = val[:max(0, cw - len(lab) - 1)]
                    xx = put(cy, cx, lab, DIM, right=cx + cw)
                    put(cy, xx + 1, val, B | vattr, right=cx + cw)
                    if kind == "spark":
                        put(cy + 1, cx, sparkline(vals, cw, mtop), A, right=cx + cw)
                    else:
                        hbar(cy + 1, cx, vals, cw, vattr or None, fill="█", empty="░")
                y += ((len(metric_defs) + cols - 1) // cols) * 2
            else:
                plain_labels = {"GPU": "GPU load", "Memory": "Model mem", "Disk": "Disk read"}
                for label, value, sub, kind, vals, mtop, vattr in metric_defs:
                    if y >= end:
                        break
                    put(y, 1, f"{plain_labels.get(label, label):<10}", DIM)
                    put(y, 11, value.replace(" / ", "/")[:max(0, w - 12)], B | vattr)
                    y += 1

            rem = end - y
            compact_mem = [
                ("Weights", wb / lim, f"{gb(wb)} G" + (" rel" if weights.get("released") else ""), None),
                ("KV + states", kvb / lim, f"{gb(kvb)} G", None),
                ("System RAM", ru / rt, f"{gb(ru)}/{gb(rt)} G", level(ru / rt, 0.85, 0.95)),
                ("SSD cache", dused / dlim, f"{gb(dused)}/{gb(dlim)} G", None),
            ]

            def mem_title(yy):
                done, total, failed = req.get("completed", 0), req.get("submitted", 0), req.get("failed", 0)
                mins = int(weights.get("idle_release_seconds") or 0) // 60
                xx = put(yy, 1, "Memory", B | A)
                if w >= 58:
                    xx = put(yy, xx + 2, f"requests {done}/{total} done · ", DIM)
                    xx = put(yy, xx, f"failed {failed}", color(BAD) if failed else DIM)
                    put(yy, xx, f" · idle release {mins}m", DIM)
                elif w >= 34:
                    xx = put(yy, xx + 2, f"{done}/{total} done · ", DIM)
                    xx = put(yy, xx, f"fail {failed}", color(BAD) if failed else DIM)
                    put(yy, xx, f" · {mins}m", DIM)
                else:
                    put(yy, xx + 2, f"{done}/{total} done · {mins}m" + (f" · f{failed}" if failed else ""), DIM)

            def mem_full(yy):
                mem_title(yy)
                for i, (label, frac, value, attr) in enumerate(compact_mem):
                    r = yy + 1 + i
                    if r >= end:
                        break
                    xx = put(r, 1, f"{label:<13}", 0)
                    xx = put(r, xx, f"{value[:12]:<12}", DIM)
                    avail = w - xx - 1
                    if avail >= 6:
                        hbar(r, xx + 1, frac, avail, attr, fill="█", empty="░")
                return yy + 1 + len(compact_mem)

            def mem_slim(yy):
                mem_title(yy)
                if w >= 38:
                    l1 = f"W {gb(wb)}G  KV {gb(kvb)}G  RAM {gb(ru)}/{gb(rt)}G"
                    l2 = f"SSD {gb(dused)}/{gb(dlim)}G  swap {gb(mem.get('swap_usage'))}G"
                else:
                    l1 = f"W{gb(wb)} KV{gb(kvb)} RAM{gb(ru)}/{gb(rt)}G"
                    l2 = f"SSD{gb(dused)}/{gb(dlim)}G SW{gb(mem.get('swap_usage'))}G"
                put(yy + 1, 1, l1, DIM)
                put(yy + 2, 1, l2, DIM)
                return yy + 3

            def draw_recent(yy, bottom):
                if yy >= bottom:
                    return
                put(yy, 1, "Recent requests", B | A)
                cols = pick_cols(w - 1)
                if yy + 1 < bottom:
                    draw_req_header(yy + 1, 1, cols)
                nrows = max(0, bottom - yy - 2)
                recent = list(S["reqs"].values())[-nrows:][::-1] if nrows else []
                for i, rec in enumerate(recent):
                    if yy + 2 + i >= bottom:
                        break
                    draw_req_row(yy + 2 + i, 1, rec, cols)

            if rem >= 11:
                y = mem_full(y)
                draw_recent(y, end)
            elif rem >= 6:
                y = mem_slim(y)
                draw_recent(y, end)
            elif rem >= 5:
                mem_full(y)
            elif rem >= 3:
                mem_slim(y)

        put(h - 1, 1, "space freeze  r redraw  q quit", FAINT, right=w - 1)
        scr.refresh()


threading.Thread(target=poll_http, daemon=True).start()
if ssh:
    threading.Thread(target=stream, args=(f"/opt/homebrew/bin/macmon pipe -i {int(a.interval * 1000)}", on_mac),
                     daemon=True).start()
    threading.Thread(target=stream, args=(f"tail -n 300 -F {a.log}", on_log), daemon=True).start()
try:
    curses.wrapper(main)
except KeyboardInterrupt:
    pass
finally:
    for pr in PROCS:
        pr.terminate()
