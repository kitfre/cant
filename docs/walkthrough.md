# Walkthrough

`cant repl` starts the daemon on first use and opens a workspace keyed to the current directory. Anything you bind in one call stays in memory for the next call. Run `cant repl` with no arguments for an interactive prompt (`:vars`, `:history`, `:reset`), or pass `--session demo` for an isolated workspace.

## 1. Keep state between runs

Suppose you want to inspect the sections of `README.md`. The first command searches for level-two headings and saves the matches under the name `hits`. The second command reads the first matching line using the saved line number.

**Janet**

```sh
cant repl --language janet '(def hits (get (files/grep "^## " :path "README.md") :matches)) (length hits)'
cant repl --language janet '(def first-hit (get hits 0)) (get (files/read "README.md" :offset (get first-hit :line) :limit 1) :text)'
```

**Monty**

```sh
cant repl --language monty 'from cant import files
hits = files.grep("^## ", path="README.md").matches
len(hits)'
cant repl --language monty 'files.read("README.md", offset=hits[0].line, limit=1).text'
```

The first call prints the number of headings found. The second call prints `"## Install"`. Cant kept `hits` alive in the workspace between processes, so the second call did not search the file again.

When calling the `repl` tool from an agent, pass untrusted or multiline text through `inputs` so you never have to escape quotes into code: `(length (get inputs "label"))` in Janet, `len(inputs["label"])` in Monty, `inputs.label.length` in PsychoScript.

### Give it a try

- Print every heading text from the matches you already saved:
  `cant repl --language janet '(map |($ :text) hits)'`
- Introduce a typo: run `cant repl --language janet 'hitss'`, then run `cant repl --language janet '(length hits)'`. Cant reports the unknown symbol and keeps your earlier bindings intact.
- List the user bindings currently live in this workspace with `cant repl --op inspect --origin user`, or ask Janet what file operations exist with `cant repl --language janet '(doc "files/")'`.

## 2. Save a helper as a module

A binding in the REPL lives in that workspace. When a small helper turns out to be useful across sessions, save it as a module. Private drafts are ordinary `0600` files stored outside your checkout under `<Cant data dir>/modules/<scope>/`.

Save the heading search as a draft module named `headings`. Revision `0` creates a new draft; later saves pass the current revision. Module bodies compile in isolation with explicit top-level `defn` forms and docstrings.

```sh
cant repl --language janet '(def saved (modules/save "headings" "(defn find-headings \"Return level-two headings in path.\" [path]\n  (map (fn [m] (get m :text))\n       (get (files/grep \"^## \" :path path) :matches)))\n" 0)) (get saved :path)'
```

Saving writes the file and prints its path without running any code. Load it explicitly and call it:

```sh
cant repl --language janet '(import cant/headings) (headings/find-headings "README.md")'
```

You can edit that draft file in your own editor. Source changes on disk never reload behind your back. Once you have reviewed the edit, run `(reload cant/headings)`. If the edited file fails to compile, Cant keeps the last working version.

When a helper belongs in the repository, promote the reviewed revision with `(modules/promote "headings" (get saved :revision))`. Cant writes `.agents/modules/janet/headings.janet` and removes the private draft. It never overwrites an existing file or creates a commit. You can also place personal helpers in `~/.agents/modules/janet/` (project modules override global modules of the same name). Monty (`from cant import headings`, `.agents/modules/python/`) and PsychoScript (`import { headings } from "cant"`, `.agents/modules/javascript/`) follow the same flow in their own syntax.

See [Reusable modules](modules.md) for full details on precedence, conflict handling, and limits.

## 3. Talk to the daemon over HTTP and WebSocket

Cant serves one HTTP/1.1 and WebSocket API ([Protocol v2](protocol-v2.md)) over both its local Unix socket and an opt-in loopback TCP address. You can enable the TCP listener with `--listen`, `CANT_HTTP_LISTEN`, or `http.listen` in `config.json`.

```sh
# Start an isolated daemon with a loopback HTTP/WS listener alongside its Unix socket
cant daemon --listen 127.0.0.1:7420

# Probe health or run a typed RPC from curl or the CLI
curl -s http://127.0.0.1:7420/v2/health
curl -s http://127.0.0.1:7420/v2/rpc \
  -H 'Content-Type: application/json' \
  -d '{"type":"ping"}'
cant --url http://127.0.0.1:7420 status
```

The API has three endpoints:

| Endpoint | Purpose |
| --- | --- |
| `GET /v2/health` | Liveness, active guest/drivers, and current event-log frontier (`epoch`, `earliest_seq`, `latest_seq`) |
| `POST /v2/rpc` | Stateless JSON RPCs (`Content-Type: application/json`, fixed `Content-Length`, optional `Idempotency-Key`) |
| `GET /v2/ws` | RFC 6455 WebSocket for cursor-based `sync` / `event` replay, multiplexed RPCs, and adapter callbacks |

To reach the loopback listener from a phone or another machine, put it behind Tailscale Serve (`tailscale serve https / http://127.0.0.1:7420`) or an SSH tunnel.

## Quick reference

| Task | Janet | Monty |
| --- | --- | --- |
| Run a command | `(get (system/run ["git" "status" "--short"]) :exit-code)` | `system.run(["git", "status", "--short"]).exit_code` |
| Start a background job | `(jobs/start ["cargo" "check"])` | `jobs.start(["cargo", "check"])` |
| List active jobs | `(jobs/list :active-only true)` | `jobs.list(active_only=True)` |
| Find local peers | `(peers/list)` | `peers.list()` |
| Revisit submission 3 | `(results/get 3)` | `results.get(3)` |
| Recall the last result | `(results/last)` | `results.last()` |

Inspect the full capability catalog live with `cant repl --op search --query files`, `cant repl --op describe --name ...`, or `cant sdk catalog --language janet --markdown`.
