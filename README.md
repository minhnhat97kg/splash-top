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

The layout adapts to the terminal: a full card grid on large screens, a compact list on small ones
(phones, split panes, 80×24).

## Data sources

| Source | How |
| --- | --- |
| `/status`, `/metrics` | HTTP polling of the splash server (default port `8000`) |
| `macmon pipe` | power, GPU, CPU, temps, disk – streamed locally or over SSH |
| `~/Library/Logs/splash.log` | request start/finish lines (`tail -F`) |

## Install

```sh
go install github.com/minhnhat97kg/splash-top@latest
brew install macmon      # on the Mac that runs splash
```

Or from a checkout: `make install` (builds and installs to `~/.local/bin/splash-top`).

Cross-compile for a phone / Linux box: `GOOS=linux GOARCH=arm64 go build -o splash-top .`

## Usage

```sh
splash-top                       # on the Mac: localhost + local macmon/logs
splash-top --host my-mac         # remotely: HTTP to my-mac, macmon/logs over `ssh my-mac`
splash-top --host my-mac --ssh user@10.0.0.5   # different SSH target
splash-top --host my-mac --ssh none            # HTTP stats only
```

| Flag | Default | |
| --- | --- | --- |
| `--host` | `localhost` | splash server host |
| `--port` | `8000` | splash server port |
| `--ssh` | local for `localhost`, else `--host` | SSH target for `macmon` and logs (uses `~/.ssh/config`); `none` to skip |
| `--log` | `~/Library/Logs/splash.log` | server log path |
| `--interval` | `1` | refresh interval, seconds |
| `--key` | `$SPLASH_API_KEY`, else `~/.config/splash/api-key` | API key for `/status` |

### Keys

| Key | Action |
| --- | --- |
| `Space` | freeze the display |
| `r` | redraw |
| `q`, `Esc`, `Ctrl-C` | quit |

## License

MIT – see [LICENSE](LICENSE).
