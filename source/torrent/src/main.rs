// luna-torrent: JSON lines over stdin/stdout, see engine/TORRENT-BRIDGE.md. stderr is diagnostics only.
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ManagedTorrent, Session, SessionOptions,
    SessionPersistenceConfig, TorrentStatsState, api::TorrentIdOrHash,
};
use serde_json::{Value, json};
use librqbit::{ListenerMode, ListenerOptions};
use std::{collections::{HashMap, HashSet}, net::SocketAddr, sync::Mutex, num::NonZeroU32, path::PathBuf, sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

fn state_name(h: &Arc<ManagedTorrent>) -> (&'static str, Value) {
    let st = h.stats();
    let name = match st.state {
        TorrentStatsState::Initializing { paused: true } => "paused",
        TorrentStatsState::Initializing { .. } => "checking",
        TorrentStatsState::Paused => "paused",
        TorrentStatsState::Error => "error",
        TorrentStatsState::Live if st.finished => "seeding",
        TorrentStatsState::Live if h.metadata.load().is_none() => "metadata",
        TorrentStatsState::Live => "downloading",
    };
    (name, st.error.map(Value::from).unwrap_or(Value::Null))
}

fn item(id: usize, h: &Arc<ManagedTorrent>) -> Value {
    let st = h.stats();
    let (state, error) = state_name(h);
    let (down, up, peers, eta) = match &st.live {
        Some(l) => (
            (l.download_speed.mbps * 1_048_576.0) as u64,
            (l.upload_speed.mbps * 1_048_576.0) as u64,
            l.snapshot.peer_stats.live,
            l.time_remaining.as_ref().map(|t| t.to_string()),
        ),
        None => (0, 0, 0, None),
    };
    json!({
        "id": id, "hash": h.info_hash().as_string(), "name": h.name().unwrap_or_default(),
        "state": state, "error": error, "total": st.total_bytes, "done": st.progress_bytes,
        "uploaded": st.uploaded_bytes, "down_bps": down, "up_bps": up, "peers": peers, "eta": eta,
    })
}

fn limit(v: &Value) -> Option<NonZeroU32> {
    v.as_u64().and_then(|n| NonZeroU32::new(n.min(u32::MAX as u64) as u32))
}

fn find(session: &Arc<Session>, hash: &str) -> Option<(usize, Arc<ManagedTorrent>)> {
    session.with_torrents(|it| {
        let mut found = None;
        for (id, h) in it {
            if h.info_hash().as_string().eq_ignore_ascii_case(hash) {
                found = Some((id, h.clone()));
            }
        }
        found
    })
}

async fn handle(session: &Arc<Session>, req: &Value) -> Result<Value, String> {
    let op = req["op"].as_str().unwrap_or("");
    let hash = req["hash"].as_str().unwrap_or("");
    match op {
        "add" => {
            let src = req["source"].as_str().ok_or("source is missing")?;
            let add = if src.starts_with("magnet:") {
                AddTorrent::from_url(src)
            } else {
                let bytes = std::fs::read(src).map_err(|e| format!("cannot read the .torrent file: {e}"))?;
                AddTorrent::from_bytes(bytes)
            };
            let only: Option<Vec<usize>> = req["files"]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_u64().map(|n| n as usize)).collect());
            let opts = AddTorrentOptions {
                paused: req["paused"].as_bool().unwrap_or(false),
                output_folder: req["dest"].as_str().map(String::from),
                only_files: only,
                overwrite: false,
                ..Default::default()
            };
            match session.add_torrent(add, Some(opts)).await.map_err(|e| e.to_string())? {
                AddTorrentResponse::Added(id, h) => Ok(json!({"added": true, "item": item(id, &h)})),
                AddTorrentResponse::AlreadyManaged(id, h) => Ok(json!({"added": false, "item": item(id, &h)})),
                AddTorrentResponse::ListOnly(_) => Err("list only".into()),
            }
        }
        "list" => Ok(json!({"items": session.with_torrents(|it| it.map(|(id, h)| item(id, h)).collect::<Vec<_>>())})),
        "files" => {
            let (_, h) = find(session, hash).ok_or("unknown torrent")?;
            let st = h.stats();
            let files = h.metadata.load().as_ref().map(|m| {
                m.file_infos
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        json!({"index": i, "path": f.relative_filename.to_string_lossy(), "size": f.len,
                               "done": st.file_progress.get(i).copied().unwrap_or(0)})
                    })
                    .collect::<Vec<_>>()
            });
            Ok(json!({"files": files.unwrap_or_default()}))
        }
        "pause" => {
            let (_, h) = find(session, hash).ok_or("unknown torrent")?;
            session.pause(&h).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        "resume" => {
            let (_, h) = find(session, hash).ok_or("unknown torrent")?;
            session.unpause(&h).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        "remove" => {
            let (id, _) = find(session, hash).ok_or("unknown torrent")?;
            let files = req["delete_files"].as_bool().unwrap_or(false);
            session.delete(TorrentIdOrHash::Id(id), files).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        "select" => {
            let (_, h) = find(session, hash).ok_or("unknown torrent")?;
            let only: HashSet<usize> = req["files"]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_u64().map(|n| n as usize)).collect())
                .unwrap_or_default();
            if only.is_empty() {
                return Err("select at least one file".into());
            }
            session.update_only_files(&h, &only).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        "limits" => {
            session.ratelimits.set_download_bps(limit(&req["down_bps"]));
            session.ratelimits.set_upload_bps(limit(&req["up_bps"]));
            Ok(Value::Null)
        }
        _ => Err(format!("unknown op {op}")),
    }
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("luna-torrent {} (librqbit {})", env!("CARGO_PKG_VERSION"), librqbit::version());
        return;
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let out = tokio::spawn(async move {
        let mut so = tokio::io::stdout();
        while let Some(l) = rx.recv().await {
            if so.write_all(l.as_bytes()).await.is_err() || so.write_all(b"\n").await.is_err() || so.flush().await.is_err() {
                break;
            }
        }
    });
    let send = |v: Value| {
        let _ = tx.send(v.to_string());
    };
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    // The first line must be `init`.
    let first: Value = match lines.next_line().await {
        Ok(Some(l)) => serde_json::from_str(&l).unwrap_or(Value::Null),
        _ => return,
    };
    let state_dir = PathBuf::from(first["state_dir"].as_str().unwrap_or("."));
    let dest = PathBuf::from(first["dest"].as_str().unwrap_or("."));
    let port = first["port"].as_u64().unwrap_or(0) as u16;
    let opts = SessionOptions {
        dht: if first["dht"].as_bool().unwrap_or(true) { Some(Default::default()) } else { None },
        persistence: Some(SessionPersistenceConfig::Json { folder: Some(state_dir) }),
        fastresume: true,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpAndUtp,
            listen_addr: SocketAddr::from(([0, 0, 0, 0], port)),
            enable_upnp_port_forwarding: first["upnp"].as_bool().unwrap_or(false),
            ..Default::default()
        }),
        ..Default::default()
    };
    let session = match Session::new_with_opts(dest, opts).await {
        Ok(s) => s,
        Err(e) => {
            send(json!({"kind": "fatal", "data": e.to_string()}));
            drop(tx);
            let _ = out.await;
            return;
        }
    };
    session.ratelimits.set_download_bps(limit(&first["down_bps"]));
    session.ratelimits.set_upload_bps(limit(&first["up_bps"]));
    send(json!({"kind": "ready"}));
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last = String::new();
    let tasks: Arc<Mutex<HashMap<u64, tokio::task::AbortHandle>>> = Arc::new(Mutex::new(HashMap::new()));
    loop {
        tokio::select! {
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { break };
                let Ok(req) = serde_json::from_str::<Value>(&line) else {
                    send(json!({"kind": "bad_request", "id": 0}));
                    continue;
                };
                let id = req["id"].as_u64().unwrap_or(0);
                if req["op"] == "quit" { break; }
                if req["op"] == "cancel" {
                    // Aborts a request that is still waiting (for example an add that looks for metadata).
                    let target = req["target"].as_u64().unwrap_or(0);
                    if let Some(a) = tasks.lock().unwrap().remove(&target) {
                        a.abort();
                        send(json!({"kind": "error", "id": target, "data": "cancelled"}));
                    }
                    continue;
                }
                // Each request runs on its own task, so a slow add never blocks the others.
                let (s, t2, tk) = (session.clone(), tx.clone(), tasks.clone());
                let jh = tokio::spawn(async move {
                    let r = handle(&s, &req).await;
                    tk.lock().unwrap().remove(&id);
                    let v = match r {
                        Ok(d) => json!({"kind": "result", "id": id, "data": d}),
                        Err(e) => json!({"kind": "error", "id": id, "data": e}),
                    };
                    let _ = t2.send(v.to_string());
                });
                tasks.lock().unwrap().insert(id, jh.abort_handle());
            }
            _ = tick.tick() => {
                // Push only when something changed, so an idle sidecar writes nothing.
                let items = session.with_torrents(|it| it.map(|(id, h)| item(id, h)).collect::<Vec<_>>());
                let s = Value::from(items).to_string();
                if s != last {
                    send(json!({"kind": "torrents", "data": serde_json::from_str::<Value>(&s).unwrap_or(Value::Null)}));
                    last = s;
                }
            }
        }
    }
    session.stop().await;
    drop(tx);
    let _ = out.await;
}
