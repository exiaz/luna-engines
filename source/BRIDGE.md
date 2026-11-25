# Luna x Mornye bridge contract (frozen; only the orchestrator changes it)

Version 2, 2026-11-23 (v2 adds Mornye Link and the engine lock). Mornye pin: `9123a2d798d9c044fdf3321f8b90c845ea3c20c6` (LGPL-3.0-only).

## 1. Shape

`Luna.exe` (C#) starts `luna-mornye.exe` (Rust, next to `Luna.exe`) and talks to it with **JSON lines**:
one UTF-8 JSON object per line on stdin (requests) and stdout (replies and events). stderr is diagnostics only.

The sidecar is a thin bridge over Mornye's desktop C ABI (`crates/desktop/src/ffi.rs`). Luna sends **the same method names and
argument shapes as Mornye's Flutter app** (`lib/services/platform_bridge.dart` and its parts), so both apps share one backend
contract and Luna follows Mornye releases by bumping the pin.

Lifetime: the sidecar exits when its stdin closes. Luna starts it only when needed (a music job, the Music page, or Mornye Link on)
and kills the process tree on exit or cancel. Luna's idle memory budget does not include it.
Calls still running when the sidecar exits get **no reply**: Luna treats every unanswered id as failed, and removes a partial
file of an unfinished download (Luna knows `output_dir` and the `item_id`).

Command line: `luna-mornye --version` (one line: `luna-mornye <ver> (mornye <sha7>)`), `luna-mornye --methods` (JSON array of
implemented method names), `luna-mornye rpc` (the JSON-lines mode below).

## 2. Requests (stdin)

| op | Fields | Meaning |
|---|---|---|
| `init` | `config` object | `mornye_init`. Keys: `app_support_dir`, `documents_dir`, `temp_dir`, `ffmpeg_path`, `ffprobe_path`, `app_version`. Send once, first. |
| `call` | `id` (u64, not 0), `method`, `args` (any JSON) | `mornye_call`. `args` is passed as-is; a method that expects a JSON string (for example `downloadByStrategy`) gets a JSON string value. |
| `cancel` | `id` | `mornye_cancel` (best effort). |
| `subscribe` / `unsubscribe` | `kind` | Start or stop a pushed event stream (10 download progress, 11 library scan, 13 log). |

Luna's paths (in an isolated test profile these follow `APPDATA`):
`app_support_dir = %APPDATA%\Luna\mornye`, `documents_dir = <Luna download folder>`, `temp_dir = %TEMP%\Luna\mornye`,
`ffmpeg_path` / `ffprobe_path` from Luna's `Tools.Find`.

## 3. Replies and events (stdout)

`{"id":N,"kind":K,"data":...}`, or `{"id":N,"kind":2,"b64":"..."}` for binary results.

| kind | Meaning |
|---|---|
| `"ready"` | `init` was applied (id 0). |
| `"bad_request"` | The request line was malformed and has no usable call id (id 0, `data` is the reason). A rejected `call` that has an id is answered as kind 1 on that id, with `data.code = "bad_request"`, so no call id stays unanswered. |
| 0 | Result of call `id`. `data` is parsed JSON, or a string when the result is not JSON. |
| 1 | Error of call `id`. `data` is Mornye's error object. |
| 2 | Binary result of call `id`, base64 in `b64`. |
| 10 | Download progress delta (id 0), as `getAllDownloadProgress`. |
| 11 | Library scan progress (id 0). |
| 12 | Inbound call (id 0): `{"method","arguments"}`; Mornye Link uses this to ask the host app (Luna) to act. |
| 13 | Log record (id 0), only while subscribed. |

## 4. Call sequences Luna uses

Startup (once per sidecar): `init` -> `initExtensionSystem` -> `initExtensionRepo` -> `loadExtensionsFromDir` (see `dispatch.rs:107-123,266`).

Music download (M9), mirroring `lib/services/download_request_payload.dart`:
1. `handleURLWithExtension` (pasted link) or `searchTracksWithMetadataProviders` (typed text) -> track metadata.
2. `subscribe` kind 10.
3. `downloadByStrategy` with a JSON **string** payload: `item_id` (Luna's job id), `output_dir`, `quality` (highest available),
   `embed_metadata: true`, `embed_lyrics`, track fields from step 1, `use_extensions: true`, `use_fallback: true`.
4. Map progress for `item_id` to Luna's queue lines; on result, the file path becomes `Saved:`; kind 1 becomes `ERROR:`.
5. Cancel: `cancelDownload {item_id}` then `cancel {id}`; Luna kills the process only if it does not stop.

Sources: `getInstalledExtensions`, `loadExtensionFromPath`, `setExtensionEnabled`, `removeExtension`, `setProviderPriority`,
repository methods. Luna installs nothing by default and never suggests a provider.

### Mornye Link (M10, contract version 2)

One engine per extension folder: Mornye refuses a second one ("extension directories are already managed"). Luna takes the
named mutex `Local\LunaMornyeEngine` around every engine. While Link is on, the window process keeps one shared engine
(`EngineHost`) and every music job, lookup and Options step of that process borrows it; music links from the browser go to
the window.

| Call | Args | Result |
|---|---|---|
| `linkStart` | `{"name","platform":"windows","features":["downloads"],"advertise":true}` | `{port,fingerprint,serverId,name,addresses,receivedDir}` |
| `linkStop` / `linkStatus` | none | `null` / `{running,...}` |
| `linkBeginPairing` / `linkEndPairing` | none | `{pin,expiresMs,fingerprint}` (5 min) / `null` |
| `linkDevices` / `linkRevoke` | none / `{"deviceId"}` | list / `null` |
| `linkReply` | `{"requestId","result"}` or `{"requestId","error":{"code","message"}}` | `null` (20 s limit on the phone side) |
| `linkSend` | `{"deviceId","message"}` | `{delivered}` |

Kind 12 events: `linkRequest {requestId, op, deviceId, args}` (GET args are strings, POST args are the JSON body,
`args._method`), `linkMessage {deviceId, message}`, `linkPaired`, `linkPairingEnded {reason}`, `linkClients`.
Handle them off the reader thread (a call made on it would wait for itself).

Ops Luna answers: `downloads` GET -> `{items:[{id,title,artist,status,progress}]}` (status: queued, downloading,
completed, failed; newest 200); POST `{url}` or `{tracks:[Track.toJson]}` -> `{queued}`; `state` -> idle player;
`queue/add` -> `{resolved:0}`; any other op -> error `not_found`. After `downloads.subscribe` (a `linkMessage`) Luna sends
`{"type":"downloads.changed","items"}` with `linkSend`, at most once a second while the queue changes.
Rust stores the TLS certificate, server id and paired devices under `<app_support_dir>\link\`; Luna stores nothing.

## 5. Rules

- No Mornye code in the Luna process. No provider extension shipped. LGPL notices ship in `app\licenses\mornye\`.
- File safety stays in Luna: Luna checks that every `Saved` path is inside the chosen output folder before it lists or moves it.
- A change to this file is a contract change: bump the version line, then update `luna-mornye` and the C# client together.
