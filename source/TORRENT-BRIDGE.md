# Luna x torrent bridge contract (v1, 2026-11-25)

`Luna.exe` starts `luna-torrent.exe` (Rust, `engine/torrent/`, librqbit 9.1, Apache-2.0) only while torrent work exists, and talks to it
with JSON lines: one UTF-8 object per line on stdin (requests) and stdout (replies, events). stderr is diagnostics. The sidecar exits when
stdin closes or on `quit`. Peer connections stay inside the sidecar. There is no local HTTP service.

## Requests (stdin)

| op | Fields | Result (`kind:"result"`, `data`) |
|---|---|---|
| `init` (first line, once) | `state_dir`, `dest`, `port` (0 = random), `dht` (bool), `upnp` (bool), `down_bps`, `up_bps` (0 or absent = none) | event `ready`, or `fatal` |
| `probe` | `id`, `source` (magnet URL or .torrent path) | `{already, hash, name, subfolder, files:[{index,path,size,done}]}`; resolves metadata without writing files |
| `add` | `id`, `source` (magnet URL or .torrent path), `dest`, `paused`, `subfolder` (bool, default `true`), `files` (indexes to download), `hash` (optional, reuses probed metadata) | `{added, item}`; `added:false` = same info hash already managed |
| `list` | `id` | `{items}` |
| `files` | `id`, `hash` | `{files:[{index,path,size,done}]}` (empty until metadata is known) |
| `pause` / `resume` | `id`, `hash` | null |
| `remove` | `id`, `hash`, `delete_files` | null |
| `select` | `id`, `hash`, `files` (indexes, at least one) | null; changes which files download |
| `cancel` | `target` (id of a waiting request) | the target answers `error` "cancelled" |
| `limits` | `id`, `down_bps`, `up_bps` | null |
| `quit` | none | the process exits after a clean stop |

A failed request is `{"kind":"error","id":N,"data":"reason"}`. A line that is not JSON gets `{"kind":"bad_request","id":0}`.

## Events (stdout)

`{"kind":"torrents","data":[item...]}` once a second, only when the list changed. `item`:
`id, hash, name, state, error, total, done, uploaded, down_bps, up_bps, peers, eta, output_folder`.
`state`: `metadata` (magnet, no file list yet), `checking`, `downloading`, `paused`, `seeding`, `error`.
Speeds are bytes per second.

## Rules

- State lives in `state_dir` (`%APPDATA%\Luna\torrent`): session JSON and fast-resume. Luna stores no torrent data.
- Luna decides when to start and stop the sidecar, and keeps it alive while any item is not `paused`/finished-and-stopped.
- Seeding policy (stop at ratio) is enforced by Luna: it reads `uploaded` and `total`, and calls `pause`.
- Spike results (2026-11-25): exe 7.9 MB, 23.5 MB working set while seeding, public CC magnet (Sintel, 129 MB) from metadata to seeding in 23 s,
  restart resumes the torrent as seeding, a repeated add returns `added:false`.

Requests run concurrently: a `probe` or `add` for a magnet waits for metadata (Luna allows 90-120 s) without blocking the others.
Luna's add dialog uses: probe -> add, so nothing is written to disk when the dialog is cancelled.
