# AGENTS.md

Instructions for coding agents working in this repository. Read `README.md` for what the tool does for its users.

## What this repo is

`dl-queue` downloads files from direct URLs into a folder through an in-memory queue, optionally sending an API key. A CLI (`get`) or a local web console (`ui`) drives it. It uses only the Python standard library.

It is one of three related repos:

| Repo | What it is |
|---|---|
| `dl-queue` (this one, public) | The downloader |
| `cbz-webp` (public) | The archive converter. Independent of this repo |
| `harbor` (public) | Installs both and serves them on one two-tab page. It imports `DownloadQueue`, `Auth`, `DownloadAPI` and the `on_saved`/`check_after` hooks, so treat those as public API |

| Path | What it is |
|---|---|
| `dlqueue/download.py` | `Auth`, `DownloadQueue`, file naming (`safe_name`, `disposition_name`). The only module that writes files |
| `dlqueue/space.py` | `Space`: how much is free on each folder's drive, asked in threads of its own (`min_free`) |
| `dlqueue/basequeue.py` | `BaseQueue`: pending list, workers, pause, cancel, retry, clear |
| `dlqueue/paths.py` | `normalize_path` (accepts `C:\...` in WSL) and the `.part` suffix |
| `dlqueue/web.py` | The generic console server (`serve`, `list_dirs`, request guards), `DownloadAPI`, and `serve_downloads` for this tool's page |
| `dlqueue/ui.html` | The console page: one file, CSS and JS inline, no external requests |
| `dlqueue/cli.py` | `get` and `ui` subcommands |
| `bin/dl-queue` | Runs the CLI from a checkout (follows symlinks) |
| `tests/` | `unittest` suites. `helpers.py` has `FileServer`, a local HTTP server that checks keys, redirects, sends odd headers, stalls and cuts off |
| `ci/release_notes.py` | Release gate: tag must equal `v<__version__>`; prints that version's CHANGELOG section |
| `.github/workflows/` | `ci.yml` (lint, tests, package smoke test) and `release.yml` (tag → GitHub release) |

## Rules that keep downloads safe

These hold today, and the tests cover each one. Keep them:

1. Data goes to `<name>.part` in the destination folder and is renamed only when complete (byte count equals `Content-Length`, or the `Content-Range` total, when one was sent). Between retry attempts the `.part` is kept for resuming. A cancel or the final failure removes it.
   - A resume appends only when the response is `206` with a `Content-Range` that starts exactly at the `.part` size, and the request carried `If-Range` with the first response's strong `ETag` or `Last-Modified`. Anything else (a 200, no validator, a weak ETag, a `206` whose own validator is a different one) truncates and starts over. Never splice bytes from two versions of a file.
   - **After a restart** (`keep_parts`, off by default, and `add(resume=)`), only the bytes below the last safe point count: `_safe_point` records a size on `job.resume` only after `fsync`, and `_hold_part` cuts the `.part` back to it. Before a `.part` with a safe point is overwritten, `job.resume` is set to None and emitted, so a host's saved copy never describes a file being rewritten: keep that order. No safe point without a validator, at the full size (the server would answer 416), or after a failed flush of the same `.part`: the system reports a lost write only once, so a later `fsync` that succeeds proves nothing.
   - A queued job can have a `.part` only when it was added with `resume` (also one that ran and went back to waiting for space). It never reaches `_run` when cancelled, so `cancel` and `cancel_all` remove it through `_drop_waiting`. `resume` stays out of `to_dict()`, and `DownloadAPI` never takes it from a request: its file name picks a file to cut or remove (`check_resume`).
   - Only temporary failures are retried (`_Transient`): connection errors, timeouts, short reads, `RETRY_STATUS` (5xx, 408, 425, 429). Waits use `job.cancel.wait(...)` so cancel is immediate, and are capped at `MAX_DELAY`. Other 4xx fail at once, so a wrong key is never retried.
2. A download never overwrites a file. `_reserve` picks `name (1).ext` and holds the name under the lock, so two concurrent downloads can't take the same name. The final rename (`_move_into_place`) never replaces a file either: it hard-links the `.part` to the name, or, where hard links aren't supported, claims the name with an exclusive create first. If a file appeared at the name during the download, it reserves the next free name and tries again.
3. Names from `Content-Disposition` or the URL go through `safe_name`, which strips directories (no `../`) and characters Windows forbids. `filename*` wins over `filename` (RFC 6266).
4. The destination folder must exist and must not be empty text, which would mean the current directory. Only `http` and `https` URLs are accepted.
5. The API key is secret.
   - It never appears in `to_dict()`, `repr()`, messages or logs.
   - In query mode, the stored URL has no key; the key is added only when the request is made.
   - Auth headers use `add_unredirected_header`, so a redirect to another host never receives the key.
   - Header and parameter names must be RFC 9110 tokens, and keys may not contain line breaks.
   - The CLI reads the key from an environment variable or `getpass`, never from an argument.
6. `on_saved` runs only after the file is in place. An exception from it is reported in the job's message; it never deletes the file or fails the download.

If a change touches any of these, add or update a test that fails without your change.

## Testing

- Download only from `helpers.FileServer` on `127.0.0.1`. Never from a real URL in tests, and never put a real API key in a test, a fixture or a commit.
- Write only into temp folders the test creates.
- To try the console, start your own copy on a free port (`bin/dl-queue ui -p <port>`) and stop it by PID when done. Do not stop a console you did not start. Avoid `pkill -f` with a pattern that also appears in your own shell command, because it kills that shell.

```bash
python3 -m unittest discover -s tests
ruff check . && ruff format --check .
```

Both must pass before you hand work back. CI pins ruff (`RUFF_VERSION` in `ci.yml`). On Ubuntu without a venv, install it with `pip install --target <dir> ruff==<version>`. Add tests for any new behaviour: `tests/test_download.py` for the queue (its `queue()` helper turns retries off unless a test asks for them, so failure tests stay fast), `tests/test_cli_web.py` for CLI flags and HTTP endpoints, `tests/test_release_notes.py` for the release gate.

## Rules for the code

- **No dependencies.** Standard library only (`urllib`, not `requests`), and the page is plain JS with no CDN. `pyproject.toml` has `dependencies = []`; keep it that way.
- **Python 3.10+.** CI tests 3.10 through 3.14.
- **The console stays local and guarded.** It binds `127.0.0.1` unless the host asks otherwise (below). `POST` requires `Content-Type: application/json`, a `Host` of `127.0.0.1:<port>` or `localhost:<port>`, and a same-origin `Origin` if one is sent. `allowed_origins` adds exact origins (harbor's Chrome extension uses it); never a pattern or a wildcard. `X-Frame-Options` is `SAMEORIGIN` so harbor can frame a tool's page in a tab; never loosen it further. API `get` handlers must look things up by id, never take a file path from the query. `GET` checks `Host` too, which stops DNS rebinding from reading `/api/state` or `/api/dirs`. New endpoints are actions on an API object (`DownloadAPI.post`), never new branches in the handler. An API raises `ValueError` for bad input, and the server turns it into a 400. **Reaching it from elsewhere is the host's choice** (harbor's): `serve(host=, allowed_hosts=, ssl_context=, trust_proxy=)`. Defaults keep it on 127.0.0.1 with the old checks. `allowed_hosts` are bare names, matched on any port, so a name must be one the host controls. With `ssl_context` the socket is TLS and the handshake runs in the request's thread, never in `accept()`; same-origin then means `https://`. `trust_proxy` believes `X-Forwarded-Proto`/`-Host`/`-For` only on connections from this machine (a reverse proxy here), never from others. `current_client()` gives the client's address (for audit logs). An API's `get` may return a `FileBody` (a path it found by id) to stream a file with single-range support, never read whole into memory. A host may override its `open()` for a file still arriving (harbor's Video): a `read` may wait, and `b""` before the end drops the connection. Handshake errors and dropped connections are not logged.
- **Sign-in (optional).** `serve(..., auth=...)` takes a `SignIn` object from the host (harbor). The server checks the `Host` first, then asks `auth.user(headers)` who sent the request. Signed out, only what `auth.public(method, path)` allows gets through. A page request is sent to `auth.login_path` (303), and anything else gets 401. `current_user()` returns the request's user from a thread-local, which is set before an API runs and cleared after, in a `finally`. The server never creates sessions or reads passwords; that stays in the host. An optional `auth.allows(user, method, path)` can refuse a signed-in request with 403. Without `auth`, nothing changes and `current_user()` is None. `post` may return a third item, extra headers (a sign-in action uses it for `Set-Cookie`).
- **Nothing here knows about converting.** Tools built on this pass options through `after` (validated by their `check_after`) and act in `on_saved`. Don't add converter-specific fields to `Download`.
- **Queue state changes happen under `self._cond`.** Call `_emit` outside the lock. Workers check `job.cancel` between chunks, and `urlopen` has a timeout, so a stalled server can't block cancel forever.
- **The page must work offline and in dark mode.** Colours are CSS variables on `:root`, with a `prefers-color-scheme: dark` override. `render()` rewrites only the stats and table body every second; keep forms and the folder-picker `<dialog>` outside those. Only per-browser conveniences go in `localStorage` (save-to folder, auth mode), and the API key only when the user ticks "Remember".
- **Its look follows harbor's `docs/design.md`** (colours, pieces, behaviour, words), because harbor's Download tab is this page's body (`harbor/ui/download.html`). Carry a page change over there by hand. The colours are one block between two comments, the same text in harbor's `harbor/ui/shell.html` (the original) and every tool's page: change it there and copy it, because harbor's tests compare the copies. Where this page differs: it's one page with no sidebar, sub-tabs, accounts, lanes or presets (those are harbor's), and `store` keys use the `cbzwebp.` prefix, the same as cbz-webp's and harbor's pages.
- **Keep the shared code in step with cbz-webp.** This repo can't depend on cbz-webp (it would pull in Pillow), so it carries copies. harbor's tests compare the three Python copies and fail when they drift; the page markup you compare by eye. When you change one side, change the other:

  | Here | In cbz-webp |
  |---|---|
  | `class BaseQueue` in `dlqueue/basequeue.py` | `class BaseQueue` in `cbzwebp/jobqueue.py` |
  | the generic server part of `dlqueue/web.py` (between the `generic server part` markers) | the same part of `cbzwebp/web.py` |
  | `normalize_path` in `dlqueue/paths.py` | `normalize_path` in `cbzwebp/core.py` |
  | the folder-picker markup, CSS and JS in `ui.html` | the same in `cbzwebp/ui.html` and harbor's `harbor/ui/shell.html` |

## Releasing

1. Set `__version__` in `dlqueue/__init__.py` (the only place the version lives; `pyproject.toml` reads it).
2. Move the `## Unreleased` notes in `CHANGELOG.md` under a new `## <version>` heading.
3. Commit, push to `main`, wait for CI to pass.
4. `git tag v<version> && git push origin v<version>`.

`release.yml` then checks the tag against `__version__` and the CHANGELOG, runs the full CI, builds the sdist and wheel, and publishes a GitHub release with them, a `SHA256SUMS` file and the CHANGELOG section as notes. A tag with a `-` (`v0.2.0-rc1`) becomes a pre-release. harbor pins this repo by tag, so a release is how a change reaches it. Tagging and pushing tags publishes to GitHub, so do it only when the user asks for a release.

## Speed limit, quiet hours, URL ranges

- `DownloadQueue.limiter` (`RateLimiter`) is shared by every worker; `_attempt` takes from it after each chunk and treats a cancel while waiting as a cancel. `rate` 0 is no limit.
- `auth_for` (with a job's `auth_ref`) is called by `_auth` inside `_attempt`, outside `_cond`, at every attempt; its `Auth` is validated, a `ValueError` becomes a `DownloadError` (no retry). Never store what it returns on the job. `fresh()` keeps `auth_ref`.
- `url_for` works the same way (`_given_url`) and gives the address itself. **That address is a secret**: `_attempt` replaces every error text on that path, because `HTTPError`, `InvalidURL` and `check_url` repeat the URL. `UrlForTests` checks each kind of failure; add a case for any new one.
- Lanes (`Lane`, `set_lanes`) live in `DownloadQueue` too: `_next_runnable` counts running downloads per lane (a job without a lane, or whose lane is gone, counts in the default lane with `workers`), `_take` waits on the lane's `RateLimiter` and then the queue's, and `_grow` starts threads up to `workers` + every lane's workers (capped at `THREADS_MAX`). Threads are never stopped when lanes shrink; the per-lane counts limit them. `set_lanes` keeps a kept lane's limiter so running downloads keep their budget. `_lanes_paused` holds paused lane names (`set_lane_paused`); `_next_runnable` skips them, and `set_lanes` drops names that are gone. With `fair`, `_next_runnable` picks, among runnable jobs, the one whose `_site(url)` has the fewest running downloads in the same lane (first in queue order among equals, and stops early at a site with none).
- Quiet hours live in `DownloadQueue._next_runnable` and a `-clock` thread that wakes the workers every 30 s. `BaseQueue` is shared with cbz-webp, so never put them there.
- **Space to keep free** (`min_free`, `space_also`, `space.py`; off by default).
  - `_short_drive` is the one place that decides, for a queued download (`_next_runnable`) and for one whose size just came (`_claim_space`). Two answers to that question would start and hold a download in a loop.
  - The size is checked once per run, before a name is picked, a safe point is given up or a byte is written. So a download that waits has either no file and no name, or the `.part`, safe point and reserved name it came with (`_put_back`). After the check it is running and finishes.
  - Checking and taking the room is one step under `_cond`; what the other running downloads still have to write is counted, and so is what was written since the drive was asked (`Space.since`): left out, a running download seems to make room, and the held one asks the server again and again.
  - Never ask a drive with `_cond` held, in the clock thread, or in a thread `shutdown` joins: `disk_usage` can hang for good. `Space` asks each folder in its own daemon thread. No answer, an error or an old answer means the download starts.
- `expand_ranges` (in `web.py`, outside the generic server part) runs on the API's and `get`'s URL lists before `add`, capped at `MAX_EXPANDED`.
