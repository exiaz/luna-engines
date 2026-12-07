// luna-torrent: JSON lines over stdin/stdout, see engine/TORRENT-BRIDGE.md. stderr is diagnostics only.
use anyhow::{Context, bail};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Magnet, ManagedTorrent, ManagedTorrentShared,
    Session, SessionOptions, SessionPersistenceConfig, TorrentMetadata, TorrentStatsState,
    ValidatedTorrentMetaV1Info, api::TorrentIdOrHash,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory},
    },
};
use serde_json::{Value, json};
use librqbit::{ListenerMode, ListenerOptions};
use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

#[cfg(windows)]
fn pread_file(f: &File, mut offset: u64, mut buf: &mut [u8]) -> anyhow::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_read(buf, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof").into());
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

#[cfg(not(windows))]
fn pread_file(f: &File, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt;
    Ok(f.read_exact_at(buf, offset)?)
}

#[cfg(windows)]
fn pwrite_file(f: &File, mut offset: u64, mut buf: &[u8]) -> anyhow::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_write(buf, offset)?;
        if n == 0 {
            bail!("write zero bytes");
        }
        offset += n as u64;
        buf = &buf[n..];
    }
    Ok(())
}

#[cfg(not(windows))]
fn pwrite_file(f: &File, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt;
    Ok(f.write_all_at(buf, offset)?)
}

struct SharedFsInner {
    fs: Mutex<FilesystemStorage>,
    rel_paths: RwLock<Vec<Option<PathBuf>>>,
    output_folder: RwLock<Option<PathBuf>>,
    read_slots: RwLock<Vec<RwLock<Option<File>>>>,
    write_slots: RwLock<Vec<RwLock<Option<File>>>>,
    fs_taken: AtomicBool,
    has_write: AtomicBool,
}

impl SharedFsInner {
    fn release_write_handles(&self, output_folder: &Path) {
        {
            let mut out = self.output_folder.write().unwrap();
            if out.is_none() {
                *out = Some(output_folder.to_path_buf());
            }
        }
        if !self.has_write.load(Ordering::Acquire) {
            return;
        }
        if !self.fs_taken.swap(true, Ordering::AcqRel) {
            let _ = self.fs.lock().unwrap().take();
        }
        let wslots = self.write_slots.read().unwrap();
        for slot in wslots.iter() {
            *slot.write().unwrap() = None;
        }
        self.has_write.store(false, Ordering::Release);
    }

    fn full_path(&self, file_id: usize) -> anyhow::Result<PathBuf> {
        let base = self
            .output_folder
            .read()
            .unwrap()
            .clone()
            .context("output folder not yet known")?;
        let rel = self
            .rel_paths
            .read()
            .unwrap()
            .get(file_id)
            .and_then(|p| p.clone())
            .context("padding or unknown file")?;
        Ok(base.join(rel))
    }
}

// Custom storage that delegates active downloads to librqbit's FilesystemStorage and drops write handles as soon as
// a torrent finishes or pauses, opening files read-only while seeding so Windows allows mounting ISOs.
#[derive(Clone, Default)]
struct SharedFsStorageFactory {
    registry: Arc<Mutex<HashMap<usize, Weak<SharedFsInner>>>>,
}

impl SharedFsStorageFactory {
    fn release_write_handles(&self, id: usize, output_folder: &Path) {
        let weak = {
            let reg = self.registry.lock().unwrap();
            match reg.get(&id).cloned() {
                Some(w) => w,
                None => return,
            }
        };
        if let Some(inner) = weak.upgrade() {
            inner.release_write_handles(output_folder);
        } else {
            self.registry.lock().unwrap().remove(&id);
        }
    }
}

struct SharedFsStorage {
    id: usize,
    inner: Arc<SharedFsInner>,
    registry: Arc<Mutex<HashMap<usize, Weak<SharedFsInner>>>>,
}

impl StorageFactory for SharedFsStorageFactory {
    type Storage = SharedFsStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<SharedFsStorage> {
        let fs = FilesystemStorageFactory::default().create(shared, metadata)?;
        let inner = Arc::new(SharedFsInner {
            fs: Mutex::new(fs),
            rel_paths: RwLock::new(Vec::new()),
            output_folder: RwLock::new(None),
            read_slots: RwLock::new(Vec::new()),
            write_slots: RwLock::new(Vec::new()),
            fs_taken: AtomicBool::new(false),
            has_write: AtomicBool::new(true),
        });
        self.registry
            .lock()
            .unwrap()
            .insert(shared.id, Arc::downgrade(&inner));
        Ok(SharedFsStorage {
            id: shared.id,
            inner,
            registry: self.registry.clone(),
        })
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        // Report FilesystemStorageFactory so librqbit's JSON session persistence and fastresume remain enabled.
        type_id == TypeId::of::<FilesystemStorageFactory>() || type_id == TypeId::of::<Self>()
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl TorrentStorage for SharedFsStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.fs.lock().unwrap().init(shared, metadata)?;
        let n = metadata.file_infos.len();
        let mut rels = Vec::with_capacity(n);
        let mut rslots = Vec::with_capacity(n);
        let mut wslots = Vec::with_capacity(n);
        for fi in metadata.file_infos.iter() {
            rels.push(if fi.attrs.padding {
                None
            } else {
                Some(fi.relative_filename.clone())
            });
            rslots.push(RwLock::new(None));
            wslots.push(RwLock::new(None));
        }
        *self.inner.rel_paths.write().unwrap() = rels;
        *self.inner.read_slots.write().unwrap() = rslots;
        *self.inner.write_slots.write().unwrap() = wslots;
        self.inner.fs_taken.store(false, Ordering::Release);
        self.inner.has_write.store(true, Ordering::Release);
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if !self.inner.fs_taken.load(Ordering::Acquire) {
            return self.inner.fs.lock().unwrap().pread_exact(file_id, offset, buf);
        }
        if let Some(f) = self
            .inner
            .write_slots
            .read()
            .unwrap()
            .get(file_id)
            .and_then(|s| s.read().unwrap().as_ref().map(|f| pread_file(f, offset, buf)))
        {
            return f;
        }
        let rslots = self.inner.read_slots.read().unwrap();
        let slot = rslots.get(file_id).context("no such file")?;
        {
            let g = slot.read().unwrap();
            if let Some(f) = g.as_ref() {
                return pread_file(f, offset, buf);
            }
        }
        let path = self.inner.full_path(file_id)?;
        let mut g = slot.write().unwrap();
        if g.is_none() {
            let f = OpenOptions::new()
                .read(true)
                .open(&path)
                .with_context(|| format!("error opening {path:?} read-only"))?;
            *g = Some(f);
        }
        pread_file(g.as_ref().unwrap(), offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        if !self.inner.fs_taken.load(Ordering::Acquire) {
            self.inner.has_write.store(true, Ordering::Release);
            return self.inner.fs.lock().unwrap().pwrite_all(file_id, offset, buf);
        }
        if let Some(slot) = self.inner.read_slots.read().unwrap().get(file_id) {
            *slot.write().unwrap() = None;
        }
        let wslots = self.inner.write_slots.read().unwrap();
        let slot = wslots.get(file_id).context("no such file")?;
        {
            let g = slot.read().unwrap();
            if let Some(f) = g.as_ref() {
                return pwrite_file(f, offset, buf);
            }
        }
        let path = self.inner.full_path(file_id)?;
        let mut g = slot.write().unwrap();
        if g.is_none() {
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("error opening {path:?} for write"))?;
            *g = Some(f);
            self.inner.has_write.store(true, Ordering::Release);
        }
        pwrite_file(g.as_ref().unwrap(), offset, buf)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        if let Some(slot) = self.inner.read_slots.read().unwrap().get(file_id) {
            *slot.write().unwrap() = None;
        }
        if let Some(slot) = self.inner.write_slots.read().unwrap().get(file_id) {
            *slot.write().unwrap() = None;
        }
        if !self.inner.fs_taken.swap(true, Ordering::AcqRel) {
            let _ = self.inner.fs.lock().unwrap().take();
        }
        self.inner.fs.lock().unwrap().remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner
            .fs
            .lock()
            .unwrap()
            .remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        if !self.inner.fs_taken.load(Ordering::Acquire) {
            return self
                .inner
                .fs
                .lock()
                .unwrap()
                .ensure_file_length(file_id, length);
        }
        let path = self.inner.full_path(file_id)?;
        if std::fs::metadata(&path).map(|m| m.len() == length).unwrap_or(false) {
            return Ok(());
        }
        let wslots = self.inner.write_slots.read().unwrap();
        let slot = wslots.get(file_id).context("no such file")?;
        let g = slot.write().unwrap();
        if let Some(f) = g.as_ref() {
            f.set_len(length)?;
        } else {
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .with_context(|| format!("error setting length for {path:?}"))?;
            f.set_len(length)?;
        }
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let fs_taken_box = self.inner.fs.lock().unwrap().take()?;
        let _ = fs_taken_box;
        if let Some(out) = self.inner.output_folder.read().unwrap().clone() {
            let _ = out;
        }
        let next_fs = {
            let g = self.inner.fs.lock().unwrap();
            // fs.take() returns a FilesystemStorage with the same output_folder and empty opened_files after we drop handles.
            g.take()?
        };
        let _ = next_fs;
        // Clear any cached handles on the old inner; return a fresh SharedFsStorage sharing the same inner state.
        let rslots = self.inner.read_slots.read().unwrap();
        for s in rslots.iter() {
            *s.write().unwrap() = None;
        }
        let wslots = self.inner.write_slots.read().unwrap();
        for s in wslots.iter() {
            *s.write().unwrap() = None;
        }
        self.inner.fs_taken.store(true, Ordering::Release);
        self.inner.has_write.store(false, Ordering::Release);
        Ok(Box::new(SharedFsStorage {
            id: self.id,
            inner: self.inner.clone(),
            registry: self.registry.clone(),
        }))
    }
}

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

struct Probed {
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    subfolder: String,
}

fn sanitize_folder_name(raw: &str) -> Option<String> {
    let mut s: String = raw
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c < '\x20' => '_',
            c => c,
        })
        .collect();
    s = s.trim().trim_end_matches(['.', ' ']).to_string();
    if s.is_empty() || s == "." || s == ".." {
        return None;
    }
    if s.chars().count() > 120 {
        s = s.chars().take(120).collect::<String>();
        s = s.trim_end_matches(['.', ' ']).to_string();
    }
    if s.is_empty() || s == "." || s == ".." {
        return None;
    }
    let stem = s.split('.').next().unwrap_or("").to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL"
            | "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            | "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
    ) {
        s.push('_');
    }
    Some(s)
}

fn torrent_subfolder<B: AsRef<[u8]>>(
    info: &ValidatedTorrentMetaV1Info<B>,
    magnet_name: Option<&str>,
    hash: &str,
) -> String {
    let files: Vec<(PathBuf, u64)> = info
        .iter_file_details()
        .map(|fd| (fd.filename.to_pathbuf(), fd.len))
        .collect();
    let info_name = info.name().map(|n| n.into_owned()).filter(|s| !s.is_empty());
    let candidate = if files.len() == 1 {
        let raw = info_name
            .or_else(|| files[0].0.file_name().map(|s| s.to_string_lossy().into_owned()))
            .or_else(|| magnet_name.map(str::to_string));
        raw.map(|r| {
            Path::new(&r)
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .filter(|s| !s.is_empty())
                .unwrap_or(r)
        })
    } else {
        info_name
            .or_else(|| magnet_name.map(str::to_string))
            .or_else(|| {
                files
                    .iter()
                    .max_by_key(|(_, l)| l)
                    .and_then(|(p, _)| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
            })
    };
    candidate
        .as_deref()
        .and_then(sanitize_folder_name)
        .unwrap_or_else(|| hash.chars().take(12).collect())
}

fn magnet_info(src: &str) -> (Option<String>, Option<String>) {
    if !src.starts_with("magnet:") {
        return (None, None);
    }
    match Magnet::parse(src) {
        Ok(m) => (m.as_id20().map(|h| h.as_string()), m.name),
        Err(_) => (None, None),
    }
}

fn build_add<'a>(src: &'a str) -> Result<AddTorrent<'a>, String> {
    if src.starts_with("magnet:") {
        Ok(AddTorrent::from_url(src))
    } else {
        let bytes = std::fs::read(src).map_err(|e| format!("cannot read the .torrent file: {e}"))?;
        Ok(AddTorrent::from_bytes(bytes))
    }
}

async fn handle(
    session: &Arc<Session>,
    default_dest: &Path,
    probed: &Arc<Mutex<HashMap<String, Probed>>>,
    storage: &SharedFsStorageFactory,
    req: &Value,
) -> Result<Value, String> {
    let op = req["op"].as_str().unwrap_or("");
    let hash = req["hash"].as_str().unwrap_or("");
    match op {
        "probe" => {
            let src = req["source"].as_str().ok_or("source is missing")?;
            let (mag_hash, mag_name) = magnet_info(src);
            if let Some(ref mh) = mag_hash {
                if let Some((_, h)) = find(session, mh) {
                    return Ok(json!({
                        "already": true,
                        "hash": mh,
                        "name": h.name().unwrap_or_default(),
                        "subfolder": "",
                        "files": []
                    }));
                }
            }
            let add = build_add(src)?;
            let probe = AddTorrentOptions {
                list_only: true,
                ..Default::default()
            };
            match session.add_torrent(add, Some(probe)).await.map_err(|e| e.to_string())? {
                AddTorrentResponse::ListOnly(lo) => {
                    let hash = lo.info_hash.as_string();
                    let already = find(session, &hash).is_some();
                    let name = lo
                        .info
                        .name()
                        .map(|n| n.into_owned())
                        .filter(|s| !s.is_empty())
                        .or_else(|| mag_name.clone())
                        .unwrap_or_else(|| hash.chars().take(12).collect());
                    let subfolder = torrent_subfolder(&lo.info, mag_name.as_deref(), &hash);
                    let files: Vec<Value> = lo
                        .info
                        .iter_file_details()
                        .enumerate()
                        .map(|(i, fd)| {
                            json!({
                                "index": i,
                                "path": fd.filename.to_pathbuf().to_string_lossy(),
                                "size": fd.len,
                                "done": 0
                            })
                        })
                        .collect();
                    if !already {
                        let mut map = probed.lock().unwrap();
                        if map.len() >= 32 {
                            map.clear();
                        }
                        map.insert(
                            hash.to_lowercase(),
                            Probed {
                                bytes: lo.torrent_bytes.to_vec(),
                                peers: lo.seen_peers,
                                subfolder: subfolder.clone(),
                            },
                        );
                    }
                    Ok(json!({
                        "already": already,
                        "hash": hash,
                        "name": name,
                        "subfolder": subfolder,
                        "files": files
                    }))
                }
                AddTorrentResponse::AlreadyManaged(_, h) | AddTorrentResponse::Added(_, h) => Ok(json!({
                    "already": true,
                    "hash": h.info_hash().as_string(),
                    "name": h.name().unwrap_or_default(),
                    "subfolder": "",
                    "files": []
                })),
            }
        }
        "add" => {
            let src = req["source"].as_str().ok_or("source is missing")?;
            let only: Option<Vec<usize>> = req["files"]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_u64().map(|n| n as usize)).collect());
            let paused = req["paused"].as_bool().unwrap_or(false);
            let subfolder = req["subfolder"].as_bool().unwrap_or(true);
            let base_dest = req["dest"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| default_dest.to_path_buf());
            let (mag_hash, mag_name) = magnet_info(src);
            let lookup_hash = req["hash"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_lowercase())
                .or_else(|| mag_hash.map(|h| h.to_lowercase()));
            let cached = lookup_hash.and_then(|h| probed.lock().unwrap().remove(&h));
            let resp = if let Some(p) = cached {
                let target = if subfolder { base_dest.join(&p.subfolder) } else { base_dest };
                let opts = AddTorrentOptions {
                    paused,
                    output_folder: Some(target.to_string_lossy().into_owned()),
                    only_files: only,
                    overwrite: true,
                    initial_peers: Some(p.peers),
                    ..Default::default()
                };
                session
                    .add_torrent(AddTorrent::from_bytes(p.bytes), Some(opts))
                    .await
                    .map_err(|e| e.to_string())?
            } else if !subfolder {
                let add = build_add(src)?;
                let opts = AddTorrentOptions {
                    paused,
                    output_folder: Some(base_dest.to_string_lossy().into_owned()),
                    only_files: only,
                    overwrite: true,
                    ..Default::default()
                };
                session.add_torrent(add, Some(opts)).await.map_err(|e| e.to_string())?
            } else {
                let add = build_add(src)?;
                let probe = AddTorrentOptions {
                    list_only: true,
                    ..Default::default()
                };
                match session.add_torrent(add, Some(probe)).await.map_err(|e| e.to_string())? {
                    AddTorrentResponse::ListOnly(lo) => {
                        let sub = torrent_subfolder(&lo.info, mag_name.as_deref(), &lo.info_hash.as_string());
                        let target = base_dest.join(&sub);
                        let opts = AddTorrentOptions {
                            paused,
                            output_folder: Some(target.to_string_lossy().into_owned()),
                            only_files: only,
                            overwrite: true,
                            initial_peers: Some(lo.seen_peers),
                            ..Default::default()
                        };
                        session
                            .add_torrent(AddTorrent::from_bytes(lo.torrent_bytes), Some(opts))
                            .await
                            .map_err(|e| e.to_string())?
                    }
                    other => other,
                }
            };
            match resp {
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
            let (id, h) = find(session, hash).ok_or("unknown torrent")?;
            session.pause(&h).await.map_err(|e| e.to_string())?;
            storage.release_write_handles(id, h.output_folder());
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
    let default_dest = Arc::new(dest.clone());
    let port = first["port"].as_u64().unwrap_or(0) as u16;
    let storage_factory = SharedFsStorageFactory::default();
    let opts = SessionOptions {
        dht: if first["dht"].as_bool().unwrap_or(true) { Some(Default::default()) } else { None },
        persistence: Some(SessionPersistenceConfig::Json { folder: Some(state_dir) }),
        fastresume: true,
        default_storage_factory: Some(storage_factory.clone().boxed()),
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
    let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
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
                let (s, dd, pr, sf, t2, tk) = (session.clone(), default_dest.clone(), probed.clone(), storage_factory.clone(), tx.clone(), tasks.clone());
                let jh = tokio::spawn(async move {
                    let r = handle(&s, &dd, &pr, &sf, &req).await;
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
                // Release write handles on completed/paused torrents and push updates only when something changed.
                let items = session.with_torrents(|it| {
                    it.map(|(id, h)| {
                        let st = h.stats();
                        if st.finished || matches!(state_name(h).0, "paused" | "seeding") {
                            storage_factory.release_write_handles(id, h.output_folder());
                        }
                        item(id, h)
                    })
                    .collect::<Vec<_>>()
                });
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

#[cfg(test)]
mod tests {
    use super::*;

    fn bencode_multifile_torrent(name: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"d4:infod5:filesld6:lengthi5e4:pathl10:README.txteed6:lengthi4e4:pathl3:sub8:data.bineee");
        out.extend_from_slice(format!("4:name{}:{}", name.len(), name).as_bytes());
        out.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
        out.extend_from_slice(&[0u8; 20]);
        out.extend_from_slice(b"ee");
        out
    }

    fn bencode_singlefile_torrent(name: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"d4:infod6:lengthi9e");
        out.extend_from_slice(format!("4:name{}:{}", name.len(), name).as_bytes());
        out.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
        out.extend_from_slice(&[0u8; 20]);
        out.extend_from_slice(b"ee");
        out
    }

    #[test]
    fn sanitize_folder_handles_invalid_and_reserved() {
        assert_eq!(sanitize_folder_name("a<b>c:d/e\\f|g?h*i"), Some("a_b_c_d_e_f_g_h_i".into()));
        assert_eq!(sanitize_folder_name("  foo. . "), Some("foo".into()));
        assert_eq!(sanitize_folder_name(".."), None);
        assert_eq!(sanitize_folder_name("CON"), Some("CON_".into()));
        assert_eq!(sanitize_folder_name("Lightroom.Classic"), Some("Lightroom.Classic".into()));
    }

    #[tokio::test]
    async fn probe_and_subfolder_single_and_multifile() {
        let root = std::env::temp_dir().join(format!("luna-tor-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let default_dest = root.join("Torrents");
        let custom_dest = root.join("Custom");
        std::fs::create_dir_all(&default_dest).unwrap();
        std::fs::create_dir_all(&custom_dest).unwrap();

        let single_path = root.join("movie.torrent");
        let t1_path = root.join("app1.torrent");
        let t2_path = root.join("app2.torrent");
        let t3_path = root.join("app3.torrent");
        std::fs::write(&single_path, bencode_singlefile_torrent("Movie.2026.mkv")).unwrap();
        std::fs::write(&t1_path, bencode_multifile_torrent("AppOne")).unwrap();
        std::fs::write(&t2_path, bencode_multifile_torrent("AppTwo")).unwrap();
        std::fs::write(&t3_path, bencode_multifile_torrent("AppThree")).unwrap();

        let sf = SharedFsStorageFactory::default();
        let opts = SessionOptions {
            dht: None,
            disable_trackers: true,
            listen: None,
            persistence: None,
            default_storage_factory: Some(sf.clone().boxed()),
            ..Default::default()
        };
        let session = Session::new_with_opts(default_dest.clone(), opts).await.unwrap();
        let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));

        let p = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "probe", "source": single_path
        })).await.unwrap();
        assert_eq!(p["already"], false);
        assert_eq!(p["name"], "Movie.2026.mkv");
        assert_eq!(p["subfolder"], "Movie.2026");
        assert_eq!(p["files"].as_array().unwrap().len(), 1);
        assert!(!default_dest.join("Movie.2026").exists());
        assert!(!default_dest.join("Movie.2026.mkv").exists());

        let single_hash = p["hash"].as_str().unwrap().to_string();
        let rs_sub = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": single_path, "dest": default_dest, "paused": true, "subfolder": true, "hash": single_hash
        })).await.unwrap();
        assert_eq!(rs_sub["added"], true);
        assert!(default_dest.join("Movie.2026").join("Movie.2026.mkv").exists());

        handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "remove", "hash": single_hash, "delete_files": true
        })).await.unwrap();

        let rs_flat = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": single_path, "dest": default_dest, "paused": true, "subfolder": false
        })).await.unwrap();
        assert_eq!(rs_flat["added"], true);
        assert!(default_dest.join("Movie.2026.mkv").exists());
        assert!(!default_dest.join("Movie.2026").exists());

        let r1 = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": t1_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r1["added"], true);

        let r2 = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": t2_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r2["added"], true);

        assert!(default_dest.join("AppOne").join("README.txt").exists());
        assert!(default_dest.join("AppTwo").join("README.txt").exists());
        assert!(!default_dest.join("README.txt").exists());

        let hash1 = r1["item"]["hash"].as_str().unwrap().to_string();
        handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "remove", "hash": hash1, "delete_files": false
        })).await.unwrap();

        let r1_again = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": t1_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r1_again["added"], true);

        let r3 = handle(&session, &default_dest, &probed, &sf, &json!({
            "op": "add", "source": t3_path, "dest": custom_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r3["added"], true);
        assert!(custom_dest.join("AppThree").join("README.txt").exists());

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn seeding_read_handle_allows_windows_share_read_only() {
        use std::io::Read;
        use std::os::windows::fs::OpenOptionsExt;

        let root = std::env::temp_dir().join(format!("luna-seed-lock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let torrent_path = root.join("disc.torrent");
        std::fs::write(&torrent_path, bencode_singlefile_torrent("disc.iso")).unwrap();

        let sf = SharedFsStorageFactory::default();
        let opts = SessionOptions {
            dht: None,
            disable_trackers: true,
            listen: None,
            persistence: None,
            default_storage_factory: Some(sf.clone().boxed()),
            ..Default::default()
        };
        let session = Session::new_with_opts(root.clone(), opts).await.unwrap();
        let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
        let r = handle(&session, &root, &probed, &sf, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        let id = r["item"]["id"].as_u64().unwrap() as usize;
        let iso_path = root.join("disc.iso");

        let storage = {
            let reg = sf.registry.lock().unwrap();
            let inner = reg.get(&id).unwrap().upgrade().unwrap();
            SharedFsStorage {
                id,
                inner,
                registry: sf.registry.clone(),
            }
        };

        // Write mode holds a write handle, so FILE_SHARE_READ-only (1) is rejected while downloading.
        storage.pwrite_all(0, 0, b"ISO9660!").unwrap();
        assert!(OpenOptions::new().read(true).share_mode(1).open(&iso_path).is_err());

        // Releasing write handles and reading back (seeding) opens read-only, so FILE_SHARE_READ-only succeeds.
        sf.release_write_handles(id, &root);
        let mut buf = [0u8; 8];
        storage.pread_exact(0, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"ISO9660!");

        let mut external = OpenOptions::new().read(true).share_mode(1).open(&iso_path).unwrap();
        let mut ext_buf = [0u8; 8];
        external.read_exact(&mut ext_buf).unwrap();
        assert_eq!(&ext_buf, b"ISO9660!");
        drop(external);

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }
}
