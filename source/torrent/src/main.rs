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
    time::{Duration, Instant},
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

// librqbit does this for its own handles. Without the flag, NTFS fills a file with zeros up to the first write: 40 GB for one small piece at the end.
#[cfg(windows)]
fn mark_sparse(f: &File) {
    use std::{ffi::c_void, os::windows::io::AsRawHandle, ptr::null_mut};
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(
            file: *mut c_void, code: u32, input: *mut c_void, input_len: u32, output: *mut c_void, output_len: u32, returned: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
    }
    #[cfg(test)]
    if tests::NO_SPARSE.get() {
        return;
    }
    const FSCTL_SET_SPARSE: u32 = 0x000900C4;
    let mut returned = 0;
    // A drive without sparse files (exFAT) refuses, and the file stays a normal one.
    unsafe { DeviceIoControl(f.as_raw_handle(), FSCTL_SET_SPARSE, null_mut(), 0, null_mut(), 0, &mut returned, null_mut()) };
}

#[cfg(not(windows))]
fn mark_sparse(_: &File) {}

// Windows: 112 ERROR_DISK_FULL, 39 ERROR_HANDLE_DISK_FULL. Works on every error text, also where librqbit gives text only.
fn disk_full(error: &str) -> bool {
    error.contains("(os error 112)") || error.contains("(os error 39)")
}

struct FsState {
    fs: FilesystemStorage,
    taken: bool,
}

struct SharedFsInner {
    fs: Mutex<FsState>,
    rel_paths: RwLock<Vec<Option<PathBuf>>>,
    output_folder: RwLock<Option<PathBuf>>,
    read_slots: RwLock<Vec<RwLock<Option<File>>>>,
    write_slots: RwLock<Vec<RwLock<Option<File>>>>,
    has_write: AtomicBool,
    // The disk had no room for the full length of a file. librqbit only logs that and downloads until the disk is full.
    no_room: AtomicBool,
}

impl SharedFsInner {
    fn set_output_folder(&self, output_folder: &Path) {
        let mut out = self.output_folder.write().unwrap();
        if out.is_none() {
            *out = Some(output_folder.to_path_buf());
        }
    }

    fn release_write_handles(&self, output_folder: &Path) {
        self.set_output_folder(output_folder);
        if !self.has_write.load(Ordering::Acquire) {
            return;
        }
        {
            let mut st = self.fs.lock().unwrap();
            if !st.taken {
                st.taken = true;
                let _ = st.fs.take();
            }
        }
        let mut wslots = self.write_slots.write().unwrap();
        for slot in wslots.iter_mut() {
            *slot.get_mut().unwrap() = None;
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
    #[cfg(test)]
    writes_left: Arc<std::sync::atomic::AtomicI64>, // 0 or less: every write fails like on a full disk
}

impl SharedFsStorageFactory {
    fn set_output_folder(&self, id: usize, output_folder: &Path) {
        let weak = {
            let reg = self.registry.lock().unwrap();
            match reg.get(&id).cloned() {
                Some(w) => w,
                None => return,
            }
        };
        if let Some(inner) = weak.upgrade() {
            inner.set_output_folder(output_folder);
        } else {
            self.registry.lock().unwrap().remove(&id);
        }
    }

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
    #[cfg(test)]
    writes_left: Arc<std::sync::atomic::AtomicI64>,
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
            fs: Mutex::new(FsState { fs, taken: false }),
            rel_paths: RwLock::new(Vec::new()),
            output_folder: RwLock::new(None),
            read_slots: RwLock::new(Vec::new()),
            write_slots: RwLock::new(Vec::new()),
            has_write: AtomicBool::new(true),
            no_room: AtomicBool::new(false),
        });
        self.registry
            .lock()
            .unwrap()
            .insert(shared.id, Arc::downgrade(&inner));
        Ok(SharedFsStorage {
            id: shared.id,
            inner,
            registry: self.registry.clone(),
            #[cfg(test)]
            writes_left: self.writes_left.clone(),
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
        self.inner.no_room.store(false, Ordering::Release);
        let mut st = self.inner.fs.lock().unwrap();
        st.fs.init(shared, metadata)?;
        st.taken = false;
        self.inner.has_write.store(true, Ordering::Release);
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        {
            let st = self.inner.fs.lock().unwrap();
            if !st.taken {
                return st.fs.pread_exact(file_id, offset, buf);
            }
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
        #[cfg(test)]
        if self.writes_left.fetch_sub(1, Ordering::AcqRel) <= 0 {
            return Err(std::io::Error::from_raw_os_error(112).into());
        }
        if self.inner.no_room.load(Ordering::Acquire) {
            return Err(std::io::Error::from_raw_os_error(112).into());
        }
        {
            let st = self.inner.fs.lock().unwrap();
            if !st.taken {
                self.inner.has_write.store(true, Ordering::Release);
                return st.fs.pwrite_all(file_id, offset, buf);
            }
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
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("error opening {path:?} for write"))?;
            mark_sparse(&f);
            *g = Some(f);
            // Set while holding wslots.read() so release_write_handles cannot clear slots and miss this handle.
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
        let mut st = self.inner.fs.lock().unwrap();
        if !st.taken {
            st.taken = true;
            let _ = st.fs.take();
        }
        st.fs.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner
            .fs
            .lock()
            .unwrap()
            .fs
            .remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        let r = self.set_file_length(file_id, length);
        if r.as_ref().is_err_and(|e| disk_full(&format!("{e:?}"))) {
            self.inner.no_room.store(true, Ordering::Release);
        }
        r
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        // librqbit calls take() during Initializing -> Paused -> Live; share the active inner without dropping handles.
        Ok(Box::new(SharedFsStorage {
            id: self.id,
            inner: self.inner.clone(),
            registry: self.registry.clone(),
            #[cfg(test)]
            writes_left: self.writes_left.clone(),
        }))
    }
}

impl SharedFsStorage {
    fn set_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        {
            let st = self.inner.fs.lock().unwrap();
            if !st.taken {
                return st.fs.ensure_file_length(file_id, length);
            }
        }
        let path = self.inner.full_path(file_id)?;
        if std::fs::metadata(&path).map(|m| m.len() == length).unwrap_or(false) {
            return Ok(());
        }
        let wslots = self.inner.write_slots.read().unwrap();
        let slot = wslots.get(file_id).context("no such file")?;
        let g = slot.read().unwrap();
        if let Some(f) = g.as_ref() {
            f.set_len(length)?;
        } else {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .with_context(|| format!("error setting length for {path:?}"))?;
            mark_sparse(&f);
            f.set_len(length)?;
        }
        Ok(())
    }
}

fn state_name_from_stats(h: &Arc<ManagedTorrent>, st: &librqbit::TorrentStats) -> (&'static str, Value) {
    let name = match st.state {
        TorrentStatsState::Initializing { paused: true } => "paused",
        TorrentStatsState::Initializing { .. } => "checking",
        TorrentStatsState::Paused => "paused",
        TorrentStatsState::Error => "error",
        TorrentStatsState::Live if st.finished => "seeding",
        TorrentStatsState::Live if h.metadata.load().is_none() => "metadata",
        TorrentStatsState::Live => "downloading",
    };
    let error = st.error.as_deref().map(|e| {
        if disk_full(e) { "The disk is full. Free some space, then press Resume.".to_string() } else { e.to_string() }
    });
    (name, error.map(Value::from).unwrap_or(Value::Null))
}

#[cfg(test)]
fn state_name(h: &Arc<ManagedTorrent>) -> (&'static str, Value) {
    let st = h.stats();
    state_name_from_stats(h, &st)
}

#[derive(Default)]
struct ControlState {
    // Serializes user pause/resume/remove against background restart_lonely and pending resumes.
    lock: tokio::sync::Mutex<()>,
    // Torrents where Resume was pressed during Initializing (librqbit drops that request if check_running is true).
    want_resume: Mutex<HashSet<usize>>,
}

fn is_lonely_downloading(h: &Arc<ManagedTorrent>, st: &librqbit::TorrentStats) -> bool {
    state_name_from_stats(h, st).0 == "downloading" && st.live.as_ref().is_some_and(|l| l.snapshot.peer_stats.live == 0)
}

fn collect_due_searches(
    entries: &[(usize, Arc<ManagedTorrent>, librqbit::TorrentStats)],
    alone: &mut HashMap<usize, Instant>,
    wait: Duration,
) -> Vec<Arc<ManagedTorrent>> {
    let lonely: Vec<_> = entries.iter().filter(|(_, h, st)| is_lonely_downloading(h, st)).map(|(id, h, _)| (*id, h.clone())).collect();
    alone.retain(|id, _| lonely.iter().any(|(i, _)| i == id));
    let mut due = Vec::new();
    for (id, h) in lonely {
        let since = alone.entry(id).or_insert_with(Instant::now);
        if since.elapsed() >= wait {
            *since = Instant::now();
            due.push(h);
        }
    }
    due
}

async fn restart_lonely(session: &Arc<Session>, ctl: &ControlState, due: Vec<Arc<ManagedTorrent>>) {
    for h in due {
        let _g = ctl.lock.lock().await;
        // Re-check under the control lock so we never override a pause/remove or disturb a torrent that recovered.
        let st = h.stats();
        if !is_lonely_downloading(&h, &st) {
            continue;
        }
        if session.pause(&h).await.is_ok() {
            let _ = session.unpause(&h).await;
        }
    }
}

async fn resume_pending(session: &Arc<Session>, ctl: &ControlState, pending: Vec<(usize, Arc<ManagedTorrent>)>) {
    for (id, h) in pending {
        let _g = ctl.lock.lock().await;
        if !matches!(h.stats().state, TorrentStatsState::Paused) {
            ctl.want_resume.lock().unwrap().remove(&id);
            continue;
        }
        if ctl.want_resume.lock().unwrap().remove(&id) {
            let _ = session.unpause(&h).await;
        }
    }
}

// librqbit tries a lost peer again after about 10 s, 1 min, 6 min, 36 min and then every 1 to 2 hours. After a long outage a download would
// sit at speed 0 for that time, so one that has no peer for this long starts its search afresh (trackers, DHT, all known addresses).
const SEARCH_AGAIN: Duration = Duration::from_secs(300);

#[cfg(test)]
async fn search_again(session: &Arc<Session>, alone: &mut HashMap<usize, Instant>, wait: Duration) {
    let entries: Vec<_> = session.with_torrents(|it| it.map(|(id, h)| (id, h.clone(), h.stats())).collect());
    let due = collect_due_searches(&entries, alone, wait);
    let ctl = ControlState::default();
    restart_lonely(session, &ctl, due).await;
}

fn item_from_stats(id: usize, h: &Arc<ManagedTorrent>, st: &librqbit::TorrentStats) -> Value {
    let (state, error) = state_name_from_stats(h, st);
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
        "output_folder": h.output_folder().to_string_lossy(),
    })
}

fn item(id: usize, h: &Arc<ManagedTorrent>) -> Value {
    let st = h.stats();
    item_from_stats(id, h, &st)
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
    source: String,
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    subfolder: String,
}

fn probed_matches_source(p: &Probed, src: &str, mag_hash: Option<&str>) -> bool {
    // Magnets are already keyed by info hash; local .torrent paths must match the probed file path.
    mag_hash.is_some() || p.source.eq_ignore_ascii_case(src)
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

fn normalize_magnet(src: &str) -> Option<String> {
    if !src.get(..7)?.eq_ignore_ascii_case("magnet:") {
        return None;
    }
    let rest = src.get(7..)?;
    let Some(query) = rest.strip_prefix('?') else {
        return Some(format!("magnet:{rest}"));
    };
    let parts: Vec<String> = query
        .split('&')
        .map(|part| {
            let Some((k, v)) = part.split_once('=') else {
                return part.to_string();
            };
            if k.eq_ignore_ascii_case("xt") {
                if let Some(h) = v
                    .get(..9)
                    .filter(|p| p.eq_ignore_ascii_case("urn:btih:"))
                    .and_then(|_| v.get(9..))
                {
                    let h = if h.len() == 32 { h.to_ascii_uppercase() } else { h.to_string() };
                    return format!("xt=urn:btih:{h}");
                }
                return format!("xt={v}");
            }
            part.to_string()
        })
        .collect();
    Some(format!("magnet:?{}", parts.join("&")))
}

fn parse_file_ids(v: &Value) -> Result<Vec<usize>, String> {
    let arr = v.as_array().ok_or("select at least one file")?;
    let mut ids = Vec::with_capacity(arr.len());
    for item in arr {
        let n = item.as_u64().ok_or("invalid file index")?;
        ids.push(n as usize);
    }
    if ids.is_empty() {
        return Err("select at least one file".into());
    }
    Ok(ids)
}

fn magnet_info(src: &str) -> (Option<String>, Option<String>) {
    let Some(norm) = normalize_magnet(src) else {
        return (None, None);
    };
    match Magnet::parse(&norm) {
        Ok(m) => (m.as_id20().map(|h| h.as_string()), m.name),
        Err(_) => (None, None),
    }
}

fn build_add(src: &str) -> Result<AddTorrent<'static>, String> {
    if let Some(norm) = normalize_magnet(src) {
        Ok(AddTorrent::from_url(norm))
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
    ctl: &ControlState,
    req: &Value,
) -> Result<Value, String> {
    let op = req["op"].as_str().unwrap_or("");
    let hash = req["hash"].as_str().unwrap_or("");
    match op {
        "probe" => {
            let src = req["source"].as_str().ok_or("source is missing")?;
            let (mag_hash, mag_name) = magnet_info(src);
            if let Some(ref mh) = mag_hash
                && let Some((_, h)) = find(session, mh)
            {
                return Ok(json!({
                    "already": true,
                    "hash": mh,
                    "name": h.name().unwrap_or_default(),
                    "subfolder": "",
                    "files": []
                }));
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
                        if map.len() >= 32
                            && let Some(old) = map.keys().next().cloned()
                        {
                            map.remove(&old);
                        }
                        map.insert(
                            hash.to_lowercase(),
                            Probed {
                                source: src.to_string(),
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
            let only: Option<Vec<usize>> = if !req["files"].is_null() {
                Some(parse_file_ids(&req["files"])?)
            } else {
                None
            };
            let paused = req["paused"].as_bool().unwrap_or(false);
            let subfolder = req["subfolder"].as_bool().unwrap_or(true);
            let base_dest = req["dest"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| default_dest.to_path_buf());
            let (mag_hash, mag_name) = magnet_info(src);
            if let Some(ref mh) = mag_hash
                && let Some((id, h)) = find(session, mh)
            {
                probed.lock().unwrap().remove(&mh.to_lowercase());
                return Ok(json!({"added": false, "item": item(id, &h)}));
            }
            // Prefer the magnet's own info hash so a stale/mismatched req["hash"] cannot reuse another torrent's probe.
            let lookup_hash = mag_hash
                .as_deref()
                .or_else(|| req["hash"].as_str().filter(|s| !s.is_empty()))
                .map(str::to_lowercase);
            let cached = lookup_hash.and_then(|h| {
                let mut map = probed.lock().unwrap();
                if map.get(&h).is_some_and(|p| probed_matches_source(p, src, mag_hash.as_deref())) {
                    map.remove(&h)
                } else {
                    None
                }
            });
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
                AddTorrentResponse::Added(id, h) => {
                    storage.set_output_folder(id, h.output_folder());
                    Ok(json!({"added": true, "item": item(id, &h)}))
                }
                AddTorrentResponse::AlreadyManaged(id, h) => {
                    storage.set_output_folder(id, h.output_folder());
                    Ok(json!({"added": false, "item": item(id, &h)}))
                }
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
            let _g = ctl.lock.lock().await;
            let (id, h) = find(session, hash).ok_or("unknown torrent")?;
            ctl.want_resume.lock().unwrap().remove(&id);
            session.pause(&h).await.map_err(|e| e.to_string())?;
            storage.release_write_handles(id, h.output_folder());
            Ok(Value::Null)
        }
        "resume" => {
            let _g = ctl.lock.lock().await;
            let (id, h) = find(session, hash).ok_or("unknown torrent")?;
            let initializing = matches!(h.stats().state, TorrentStatsState::Initializing { .. });
            if initializing {
                ctl.want_resume.lock().unwrap().insert(id);
            }
            let res = session.unpause(&h).await.map_err(|e| e.to_string());
            if res.is_err() {
                ctl.want_resume.lock().unwrap().remove(&id);
            }
            res?;
            Ok(Value::Null)
        }
        "remove" => {
            let _g = ctl.lock.lock().await;
            let (id, _) = find(session, hash).ok_or("unknown torrent")?;
            ctl.want_resume.lock().unwrap().remove(&id);
            let files = req["delete_files"].as_bool().unwrap_or(false);
            session.delete(TorrentIdOrHash::Id(id), files).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        }
        "select" => {
            let (_, h) = find(session, hash).ok_or("unknown torrent")?;
            let only: HashSet<usize> = parse_file_ids(&req["files"])?.into_iter().collect();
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
    if first["op"].as_str() != Some("init") {
        send(json!({"kind": "fatal", "data": "expected init"}));
        drop(tx);
        let _ = out.await;
        return;
    }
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
    session.with_torrents(|it| {
        for (id, h) in it {
            storage_factory.set_output_folder(id, h.output_folder());
        }
    });
    session.ratelimits.set_download_bps(limit(&first["down_bps"]));
    session.ratelimits.set_upload_bps(limit(&first["up_bps"]));
    send(json!({"kind": "ready"}));
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last = String::new();
    let mut alone = HashMap::new();
    let mut search_task: Option<tokio::task::JoinHandle<()>> = None;
    let tasks: Arc<Mutex<HashMap<u64, tokio::task::AbortHandle>>> = Arc::new(Mutex::new(HashMap::new()));
    let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
    let control = Arc::new(ControlState::default());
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
                    let aborted = if target != 0 { tasks.lock().unwrap().remove(&target) } else { None };
                    if let Some(a) = aborted {
                        a.abort();
                        send(json!({"kind": "error", "id": target, "data": "cancelled"}));
                    }
                    continue;
                }
                // Each request runs on its own task, so a slow add never blocks the others.
                let (s, dd, pr, sf, ct, t2, tk) = (session.clone(), default_dest.clone(), probed.clone(), storage_factory.clone(), control.clone(), tx.clone(), tasks.clone());
                let mut map = tasks.lock().unwrap();
                if id != 0 && map.contains_key(&id) {
                    send(json!({"kind": "error", "id": id, "data": "duplicate request id"}));
                    continue;
                }
                let jh = tokio::spawn(async move {
                    let r = handle(&s, &dd, &pr, &sf, &ct, &req).await;
                    let send_reply = if id != 0 { tk.lock().unwrap().remove(&id).is_some() } else { true };
                    if send_reply {
                        let v = match r {
                            Ok(d) => json!({"kind": "result", "id": id, "data": d}),
                            Err(e) => json!({"kind": "error", "id": id, "data": e}),
                        };
                        let _ = t2.send(v.to_string());
                    }
                });
                if id != 0 {
                    map.insert(id, jh.abort_handle());
                }
                drop(map);
            }
            _ = tick.tick() => {
                let entries: Vec<_> = session.with_torrents(|it| it.map(|(id, h)| (id, h.clone(), h.stats())).collect());
                let mut to_resume = Vec::new();
                let mut items = Vec::with_capacity(entries.len());
                for (id, h, st) in &entries {
                    // Skip Initializing so an initial check keeps sparse allocation before ensure_file_length runs.
                    if matches!(st.state, TorrentStatsState::Paused | TorrentStatsState::Error)
                        || (matches!(st.state, TorrentStatsState::Live) && st.finished)
                    {
                        storage_factory.release_write_handles(*id, h.output_folder());
                    }
                    if matches!(st.state, TorrentStatsState::Paused) {
                        if control.want_resume.lock().unwrap().contains(id) {
                            to_resume.push((*id, h.clone()));
                        }
                    } else if !matches!(st.state, TorrentStatsState::Initializing { .. }) {
                        control.want_resume.lock().unwrap().remove(id);
                    }
                    items.push(item_from_stats(*id, h, st));
                }
                let task_idle = search_task.as_ref().is_none_or(|t| t.is_finished());
                if task_idle {
                    let due = collect_due_searches(&entries, &mut alone, SEARCH_AGAIN);
                    if !due.is_empty() || !to_resume.is_empty() {
                        let (s, ct) = (session.clone(), control.clone());
                        search_task = Some(tokio::spawn(async move {
                            resume_pending(&s, &ct, to_resume).await;
                            restart_lonely(&s, &ct, due).await;
                        }));
                    }
                }
                let items_val = Value::from(items);
                let s = items_val.to_string();
                if s != last {
                    send(json!({"kind": "torrents", "data": items_val}));
                    last = s;
                }
            }
        }
    }
    if let Some(t) = search_task.take() {
        let _ = t.await;
    }
    session.stop().await;
    drop(tx);
    let _ = out.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local!(pub(super) static NO_SPARSE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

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

    fn test_factory() -> SharedFsStorageFactory {
        let sf = SharedFsStorageFactory::default();
        sf.writes_left.store(i64::MAX, Ordering::Release);
        sf
    }

    // A session on this computer only: no DHT, no trackers, no local discovery. Port 0 is a random one.
    async fn loopback_session(dir: &Path, port: u16, sf: &SharedFsStorageFactory) -> Arc<Session> {
        let opts = SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            persistence: None,
            default_storage_factory: Some(sf.clone().boxed()),
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from(([127, 0, 0, 1], port)),
                ..Default::default()
            }),
            ..Default::default()
        };
        Session::new_with_opts(dir.to_path_buf(), opts).await.unwrap()
    }

    async fn add_from(session: &Arc<Session>, torrent: &[u8], dest: &Path, peer: Option<SocketAddr>) -> Arc<ManagedTorrent> {
        let opts = AddTorrentOptions {
            overwrite: true,
            output_folder: Some(dest.to_string_lossy().into_owned()),
            initial_peers: peer.map(|p| vec![p]),
            ..Default::default()
        };
        session.add_torrent(AddTorrent::from_bytes(torrent.to_vec()), Some(opts)).await.unwrap().into_handle().unwrap()
    }

    // One folder with a file of `len` bytes that do not repeat, and its .torrent.
    async fn seed_file(dir: &Path, name: &str, len: usize) -> (Vec<u8>, Vec<u8>) {
        std::fs::create_dir_all(dir).unwrap();
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ len as u64;
        let data: Vec<u8> = (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let path = dir.join(name);
        std::fs::write(&path, &data).unwrap();
        let opts = librqbit::CreateTorrentOptions { piece_length: Some(65536), ..Default::default() };
        let t = librqbit::create_torrent(&path, opts, &librqbit::spawn_utils::BlockingSpawner::new(1)).await.unwrap();
        (t.as_bytes().unwrap().to_vec(), data)
    }

    async fn until(what: &str, h: &Arc<ManagedTorrent>, ok: impl Fn(&Arc<ManagedTorrent>) -> bool) {
        for _ in 0..600 {
            if ok(h) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{what}: still {:?} after 30 s", state_name(h));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn full_disk_stops_one_torrent_and_resume_finishes_it() {
        let root = std::env::temp_dir().join(format!("luna-full-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let (big, big_data) = seed_file(&root.join("seed"), "big.bin", 3_000_000).await;
        let (small, small_data) = seed_file(&root.join("seed"), "small.bin", 200_000).await;
        let seeder = loopback_session(&root, 0, &test_factory()).await;
        for t in [&big, &small] {
            let h = add_from(&seeder, t, &root.join("seed"), None).await;
            until("seeder", &h, |h| state_name(h).0 == "seeding").await;
        }
        let sf = test_factory();
        sf.writes_left.store(40, Ordering::Release); // 40 blocks of 16 KB: the disk is full in the middle of the big file
        let leecher = loopback_session(&root, 0, &sf).await;
        let dest = root.join("down");
        let h = add_from(&leecher, &big, &dest, seeder.listen_addr()).await;
        until("full disk", &h, |h| state_name(h).0 == "error").await;
        assert_eq!(state_name(&h).1, "The disk is full. Free some space, then press Resume.");

        sf.writes_left.store(i64::MAX, Ordering::Release);
        let other = add_from(&leecher, &small, &dest, seeder.listen_addr()).await;
        until("the other torrent", &other, |h| state_name(h).0 == "seeding").await;
        assert_eq!(state_name(&h).0, "error");
        leecher.unpause(&h).await.unwrap();
        until("resume", &h, |h| state_name(h).0 == "seeding").await;
        assert!(std::fs::read(dest.join("big.bin")).unwrap() == big_data);
        assert!(std::fs::read(dest.join("small.bin")).unwrap() == small_data);
        leecher.stop().await;
        seeder.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    // A file left out at the start shares a piece with a chosen one, so it gets a write near its end after a pause.
    #[cfg(windows)]
    #[tokio::test]
    async fn files_opened_after_a_pause_are_sparse() {
        use std::os::windows::fs::MetadataExt;
        let root = std::env::temp_dir().join(format!("luna-sparse-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let sf = test_factory();
        let session = loopback_session(&root, 0, &sf).await;
        let h = add_from(&session, &bencode_multifile_torrent("pack"), &root, None).await;
        until("checked", &h, |h| state_name(h).0 == "downloading").await;
        sf.release_write_handles(h.id(), &root);
        let inner = sf.registry.lock().unwrap().get(&h.id()).unwrap().upgrade().unwrap();
        let paths = [inner.full_path(0).unwrap(), inner.full_path(1).unwrap()];
        let storage = SharedFsStorage { id: h.id(), inner, registry: sf.registry.clone(), writes_left: sf.writes_left.clone() };
        for p in &paths {
            std::fs::remove_file(p).unwrap(); // the old file is sparse
        }
        storage.pwrite_all(0, 1 << 20, b"x").unwrap();
        storage.ensure_file_length(1, 1 << 20).unwrap();
        for p in &paths {
            assert!(std::fs::metadata(p).unwrap().file_attributes() & 0x200 != 0, "{p:?} is not sparse");
        }
        drop(storage);
        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn no_room_for_the_whole_file_fails_the_first_write() {
        let root = std::env::temp_dir().join(format!("luna-noroom-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let sf = test_factory();
        let session = loopback_session(&root, 0, &sf).await;
        let h = add_from(&session, &bencode_singlefile_torrent("disc.iso"), &root, None).await;
        until("checked", &h, |h| state_name(h).0 == "downloading").await;
        NO_SPARSE.set(true); // as on an exFAT drive
        sf.release_write_handles(h.id(), &root);
        let inner = sf.registry.lock().unwrap().get(&h.id()).unwrap().upgrade().unwrap();
        let storage = SharedFsStorage { id: h.id(), inner, registry: sf.registry.clone(), writes_left: sf.writes_left.clone() };
        std::fs::remove_file(root.join("disc.iso")).unwrap(); // the old file is sparse
        assert!(storage.ensure_file_length(0, 8 << 40).is_err()); // Windows refuses 8 TB at once and writes nothing
        let e = storage.pwrite_all(0, 0, b"x").unwrap_err();
        NO_SPARSE.set(false); // with one test thread, all tests share it
        assert!(disk_full(&format!("{e:?}")));
        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_download_without_peers_searches_again() {
        let root = std::env::temp_dir().join(format!("luna-alone-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let (torrent, data) = seed_file(&root.join("seed"), "a.bin", 3_000_000).await;
        let seeder = loopback_session(&root, 0, &test_factory()).await;
        let addr = seeder.listen_addr().unwrap();
        let h = add_from(&seeder, &torrent, &root.join("seed"), None).await;
        until("seeder", &h, |h| state_name(h).0 == "seeding").await;
        drop(h);
        let leecher = loopback_session(&root, 0, &test_factory()).await;
        leecher.ratelimits.set_download_bps(NonZeroU32::new(500_000));
        let dest = root.join("down");
        let h = add_from(&leecher, &torrent, &dest, Some(addr)).await;
        let peers = |h: &Arc<ManagedTorrent>| h.stats().live.map_or(0, |l| l.snapshot.peer_stats.live);
        until("some data", &h, |h| h.stats().progress_bytes > 200_000).await;
        let mut alone = HashMap::new();
        search_again(&leecher, &mut alone, Duration::ZERO).await;
        assert!(alone.is_empty() && peers(&h) > 0); // a download with peers is left alone

        seeder.stop().await;
        drop(seeder);
        until("peer lost", &h, |h| peers(h) == 0).await;
        assert_eq!(state_name(&h).0, "downloading");
        let have = h.stats().progress_bytes;
        let seeder = loopback_session(&root, addr.port(), &test_factory()).await;
        let s = add_from(&seeder, &torrent, &root.join("seed"), None).await;
        until("seeder again", &s, |h| state_name(h).0 == "seeding").await;
        leecher.ratelimits.set_download_bps(None);
        search_again(&leecher, &mut alone, SEARCH_AGAIN).await;
        assert_eq!(alone.len(), 1); // seen, and not yet due
        let back = Instant::now();
        search_again(&leecher, &mut alone, Duration::ZERO).await;
        assert!(h.stats().progress_bytes >= have);
        until("finished", &h, |h| state_name(h).0 == "seeding").await;
        assert!(back.elapsed() < Duration::from_secs(8), "librqbit alone waits at least 10 s: {:?}", back.elapsed());
        assert!(std::fs::read(dest.join("a.bin")).unwrap() == data);
        leecher.stop().await;
        seeder.stop().await;
        let _ = std::fs::remove_dir_all(&root);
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

        let sf = test_factory();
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
        let ctl = ControlState::default();

        let p = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "probe", "source": single_path
        })).await.unwrap();
        assert_eq!(p["already"], false);
        assert_eq!(p["name"], "Movie.2026.mkv");
        assert_eq!(p["subfolder"], "Movie.2026");
        assert_eq!(p["files"].as_array().unwrap().len(), 1);
        assert!(!default_dest.join("Movie.2026").exists());
        assert!(!default_dest.join("Movie.2026.mkv").exists());

        let single_hash = p["hash"].as_str().unwrap().to_string();
        let rs_sub = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "add", "source": single_path, "dest": default_dest, "paused": true, "subfolder": true, "hash": single_hash
        })).await.unwrap();
        assert_eq!(rs_sub["added"], true);
        assert!(default_dest.join("Movie.2026").join("Movie.2026.mkv").exists());

        handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "remove", "hash": single_hash, "delete_files": true
        })).await.unwrap();

        let rs_flat = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "add", "source": single_path, "dest": default_dest, "paused": true, "subfolder": false
        })).await.unwrap();
        assert_eq!(rs_flat["added"], true);
        assert!(default_dest.join("Movie.2026.mkv").exists());
        assert!(!default_dest.join("Movie.2026").exists());

        let r1 = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "add", "source": t1_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r1["added"], true);

        let r2 = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "add", "source": t2_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r2["added"], true);

        assert!(default_dest.join("AppOne").join("README.txt").exists());
        assert!(default_dest.join("AppTwo").join("README.txt").exists());
        assert!(!default_dest.join("README.txt").exists());

        let hash1 = r1["item"]["hash"].as_str().unwrap().to_string();
        handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "remove", "hash": hash1, "delete_files": false
        })).await.unwrap();

        let r1_again = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
            "op": "add", "source": t1_path, "dest": default_dest, "paused": true
        })).await.unwrap();
        assert_eq!(r1_again["added"], true);

        let r3 = handle(&session, &default_dest, &probed, &sf, &ctl, &json!({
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

        let sf = test_factory();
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
        let ctl = ControlState::default();
        let r = handle(&session, &root, &probed, &sf, &ctl, &json!({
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
                writes_left: sf.writes_left.clone(),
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

    #[cfg(windows)]
    #[tokio::test]
    async fn write_after_take_and_resume_after_release() {
        let root = std::env::temp_dir().join(format!("luna-take-write-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let torrent_path = root.join("disc.torrent");
        std::fs::write(&torrent_path, bencode_singlefile_torrent("disc.iso")).unwrap();

        let sf = test_factory();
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
        let ctl = ControlState::default();
        let r = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        let id = r["item"]["id"].as_u64().unwrap() as usize;

        let storage = {
            let reg = sf.registry.lock().unwrap();
            let inner = reg.get(&id).unwrap().upgrade().unwrap();
            SharedFsStorage {
                id,
                inner,
                registry: sf.registry.clone(),
                writes_left: sf.writes_left.clone(),
            }
        };

        // Simulates Initializing -> Paused -> Live transition without prior release_write_handles.
        let taken = storage.take().unwrap();
        taken.pwrite_all(0, 0, b"ISO9660!").unwrap();

        sf.release_write_handles(id, &root);
        let mut buf = [0u8; 8];
        taken.pread_exact(0, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"ISO9660!");

        // Simulates resuming after write handles were released.
        taken.pwrite_all(0, 0, b"UPDATED!").unwrap();
        taken.pread_exact(0, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"UPDATED!");

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn shared_fs_concurrent_write_and_release_has_no_race() {
        use std::os::windows::fs::OpenOptionsExt;

        let root = std::env::temp_dir().join(format!("luna-fs-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let torrent_path = root.join("disc.torrent");
        std::fs::write(&torrent_path, bencode_singlefile_torrent("disc.iso")).unwrap();

        let sf = test_factory();
        let session = loopback_session(&root, 0, &sf).await;
        let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
        let ctl = ControlState::default();
        let r = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        let id = r["item"]["id"].as_u64().unwrap() as usize;
        let inner = sf.registry.lock().unwrap().get(&id).unwrap().upgrade().unwrap();
        let make_storage = || SharedFsStorage {
            id,
            inner: inner.clone(),
            registry: sf.registry.clone(),
            writes_left: sf.writes_left.clone(),
        };

        let s_w = make_storage();
        let s_r = make_storage();
        let sf_rel = sf.clone();
        s_w.pwrite_all(0, 0, b"01234567").unwrap();
        let writer = std::thread::spawn(move || {
            for _ in 0..400 {
                s_w.pwrite_all(0, 0, b"01234567").unwrap();
            }
        });
        let reader = std::thread::spawn(move || {
            let mut buf = [0u8; 8];
            for _ in 0..400 {
                s_r.pread_exact(0, 0, &mut buf).unwrap();
                assert_eq!(&buf, b"01234567");
            }
        });
        let releaser_root = root.clone();
        let releaser = std::thread::spawn(move || {
            for _ in 0..400 {
                sf_rel.release_write_handles(id, &releaser_root);
            }
        });
        writer.join().unwrap();
        reader.join().unwrap();
        releaser.join().unwrap();

        sf.release_write_handles(id, &root);
        assert!(!inner.has_write.load(Ordering::Acquire));
        assert!(inner.write_slots.read().unwrap().iter().all(|s| s.read().unwrap().is_none()));
        let _ext = OpenOptions::new().read(true).share_mode(1).open(root.join("disc.iso")).unwrap();

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn magnet_case_empty_files_and_duplicate_add() {
        let root = std::env::temp_dir().join(format!("luna-add-edge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let torrent_path = root.join("one.torrent");
        std::fs::write(&torrent_path, bencode_singlefile_torrent("one.bin")).unwrap();

        let upper_magnet = "MAGNET:?XT=URN:BTIH:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel";
        assert_eq!(magnet_info(upper_magnet).0.as_deref(), Some("08ada5a7a6183aae1e09d831df6748d566095a10"));
        assert!(matches!(build_add(upper_magnet).unwrap(), AddTorrent::Url(ref u) if u.starts_with("magnet:?xt=urn:btih:")));
        let lower_base32 = "MAGNET:?XT=URN:BTIH:abcdefghijklmnopqrstuvwxyz234567&dn=Keep+Case";
        let norm_b32 = normalize_magnet(lower_base32).unwrap();
        assert_eq!(norm_b32, "magnet:?xt=urn:btih:ABCDEFGHIJKLMNOPQRSTUVWXYZ234567&dn=Keep+Case");
        assert!(magnet_info(lower_base32).0.is_some());

        let sf = test_factory();
        let session = loopback_session(&root, 0, &sf).await;
        let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
        let ctl = ControlState::default();

        let empty = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "files": []
        })).await.unwrap_err();
        assert_eq!(empty, "select at least one file");
        let bad_file = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "files": [0, "bad"]
        })).await.unwrap_err();
        assert_eq!(bad_file, "invalid file index");
        let not_arr = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "files": "bad"
        })).await.unwrap_err();
        assert_eq!(not_arr, "select at least one file");

        let added = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        let h = added["item"]["hash"].as_str().unwrap().to_string();
        let bad_sel = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "select", "hash": h, "files": [-1]
        })).await.unwrap_err();
        assert_eq!(bad_sel, "invalid file index");
        let dup = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": format!("MAGNET:?XT=URN:BTIH:{h}"), "hash": "0000000000000000000000000000000000000000", "dest": root, "subfolder": true
        })).await.unwrap();
        assert_eq!(dup["added"], false);
        assert_eq!(dup["item"]["hash"], h);

        // Local .torrent with a mismatched req["hash"] must not reuse another torrent's probe cache.
        let other_path = root.join("other.torrent");
        std::fs::write(&other_path, bencode_singlefile_torrent("other.bin")).unwrap();
        let probed_other = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "probe", "source": other_path
        })).await.unwrap();
        let other_hash = probed_other["hash"].as_str().unwrap().to_lowercase();
        let third_path = root.join("third.torrent");
        std::fs::write(&third_path, bencode_singlefile_torrent("third.bin")).unwrap();
        let added_third = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": third_path, "hash": other_hash, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        assert_eq!(added_third["added"], true);
        assert_ne!(added_third["item"]["hash"].as_str().unwrap().to_lowercase(), other_hash);
        assert!(probed.lock().unwrap().contains_key(&other_hash));

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pending_resume_and_restart_lonely_respect_pause() {
        let root = std::env::temp_dir().join(format!("luna-ctl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let torrent_path = root.join("one.torrent");
        std::fs::write(&torrent_path, bencode_singlefile_torrent("one.bin")).unwrap();

        let sf = test_factory();
        let session = loopback_session(&root, 0, &sf).await;
        let probed: Arc<Mutex<HashMap<String, Probed>>> = Arc::new(Mutex::new(HashMap::new()));
        let ctl = ControlState::default();
        let added = handle(&session, &root, &probed, &sf, &ctl, &json!({
            "op": "add", "source": torrent_path, "dest": root, "paused": true, "subfolder": false
        })).await.unwrap();
        let id = added["item"]["id"].as_u64().unwrap() as usize;
        let hash = added["item"]["hash"].as_str().unwrap().to_string();
        let (_, h) = find(&session, &hash).unwrap();
        until("paused", &h, |h| matches!(h.stats().state, TorrentStatsState::Paused)).await;

        // Pending resume starts a Paused torrent.
        ctl.want_resume.lock().unwrap().insert(id);
        resume_pending(&session, &ctl, vec![(id, h.clone())]).await;
        assert!(!ctl.want_resume.lock().unwrap().contains(&id));
        until("downloading", &h, |h| state_name(h).0 == "downloading").await;

        // Pausing clears a queued resume and restart_lonely leaves a paused torrent paused.
        ctl.want_resume.lock().unwrap().insert(id);
        handle(&session, &root, &probed, &sf, &ctl, &json!({"op": "pause", "hash": hash})).await.unwrap();
        assert!(!ctl.want_resume.lock().unwrap().contains(&id));
        restart_lonely(&session, &ctl, vec![h.clone()]).await;
        assert!(matches!(h.stats().state, TorrentStatsState::Paused));

        session.stop().await;
        let _ = std::fs::remove_dir_all(&root);
    }
}
