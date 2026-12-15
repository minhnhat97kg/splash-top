# splash-top

A `top`-style live dashboard for a **splash** LLM server running on Apple Silicon.
One Go binary, no dependencies beyond `golang.org/x/sys`. Run it on the Mac itself,
or from any machine on your Tailscale network (it works fine in Termux on a phone).

![splash-top running against a Mac mini (M5 Pro)](docs/screenshot.png)

## What it shows

- **Header** – loaded model, context size, weights state (loaded / released), device and macOS version, request totals.
- **Cards with sparklines** – GPU load and frequency, model memory, GPU/CPU temperature and thermal state,
  power (GPU / CPU / system), CPU usage and fan speed, disk read/write.
- **Speed and TTFT** – generation tok/s and time-to-first-token history.
- **Memory** – weights, KV cache + states, system RAM and swap, SSD cache usage.
- **Session** – requests, failures, prefix-cache hit rate, idle time, context window.
- **Recent requests** – prompt / reused (cached) / output tokens, tok/s and TTFT per request,
  coloured by latency.
- **Log tab** (`Tab`) – the calls captured by the `splash-log` proxy: client, path, prompt, reasoning and answer.

The layout adapts to the terminal: a full card grid on large screens, a compact list on small ones
(phones, split panes, 80×24).

## Data sources

| Source | How |
| --- | --- |
| `/status`, `/metrics` | HTTP polling of the splash server (default port `8000`) |
| `macmon pipe` | power, GPU, CPU, temps, disk – streamed locally or over SSH |
| `~/Library/Logs/splash.log` | request start/finish lines (`tail -F`) |
| `~/Library/Logs/splash-requests.jsonl` | full request/response log from `splash-log` |

## Install

```sh
brew install macmon      # on the Mac that runs splash
make install             # builds and installs to ~/.local/bin/splash-top
```

Cross-compile for a phone / Linux box: `GOOS=linux GOARCH=arm64 go build -o splash-top .`

## Usage

```sh
splash-top                                   # on the Mac: localhost + local macmon/logs
splash-top --host nhat-mac-mini --ssh nhath@nhat-mac-mini   # remotely, over SSH
splash-top --ssh none                        # HTTP stats only
```

| Flag | Default | |
| --- | --- | --- |
| `--host` | Mac mini (Tailscale) | splash server host |
| `--port` | `8000` | splash server port |
| `--ssh` | local on macOS, `macmini` elsewhere | SSH target for `macmon` and logs; `none` to skip |
| `--log` | `~/Library/Logs/splash.log` | server log path |
| `--reqlog` | `~/Library/Logs/splash-requests.jsonl` | request log written by `splash-log` |
| `--interval` | `1` | refresh interval, seconds |
| `--key` | `$SPLASH_API_KEY`, else `~/.config/splash/api-key` | API key for `/status` |

### Keys

| Key | Action |
| --- | --- |
| `Tab` | switch dashboard / request log |
| `Space` | freeze the display |
| `r` | redraw |
| `j` / `k`, `u` / `d`, `g` / `G` | scroll the log |
| `R` | toggle full reasoning text |
| `q`, `Esc`, `Ctrl-C` | quit |

`splash-top.py` is the original curses version, kept for reference.
