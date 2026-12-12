//! Kept results: a replay whose inputs match a kept run returns that run's
//! report instead of replaying.
//!
//! Enabled by `--cache-dir` (or `BACKTEST_CACHE_DIR`) on a run that writes a
//! JSON report. A traced run is never looked up or kept, because its product
//! is the trace.
//!
//! # What decides a match
//!
//! A kept report is returned only when all of these hold:
//!
//! - **The command.** The engine executable (by content), the strategy and
//!   fill file paths, the assets, the window, the timeframes and every other
//!   argument that changes the trades. These form the *base key*, the
//!   directory an entry lives in.
//! - **Every file the kept run read.** Config files, the script, files a
//!   script loaded with `toml_load`. The engine notes each read as it happens
//!   ([`note_read`]), so the list is what the run actually opened, not a guess
//!   made from outside. Each must still have the same content.
//! - **The market data.** The candles (and ticks) the run would load, after
//!   the window bound, source scaling and roll adjustment, hashed in load
//!   order.
//!
//! Hashing the data means loading it, which is most of what a short run
//! costs. So an entry also remembers the *stat key* of the data files it
//! was matched under: their paths, sizes and modification times. When the
//! same files are still on disk unchanged, the match is made without loading
//! anything. When a file has changed but the bars inside the window have not
//! (a live file that gained newer bars), the data hash still matches and the
//! new stat key is added to the entry.
//!
//! # Layout
//!
//! `<dir>/<base key>/<entry>.entry.json` holds the dependency list, the data
//! hash and the stat keys; `<entry>.report.json` beside it is the report body,
//! byte for byte as the run wrote it. The newest [`KEEP`] entries are kept.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::models::{Candle, Tick};

/// How many kept reports a cache directory holds before the oldest go.
pub const KEEP: usize = 500;

/// The line a run prints on stderr when it returns a kept report. A caller
/// that needs to know whether the engine replayed can look for it.
pub const REUSED_MARKER: &str = "Reused kept result";

static READS: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// Note that the run read `path` and what it held. Call it at every place
/// the engine reads a file that can change the trades. The path is kept as
/// given: a relative one is checked later against the working directory of
/// the run doing the checking, which is the file that run would read.
pub fn note_read(path: &Path, content: &[u8]) {
    let mut reads = READS.lock().unwrap_or_else(|e| e.into_inner());
    reads.insert(path.to_string_lossy().into_owned(), sha_hex(content));
}

/// [`note_read`] for a file something else is about to open (a script handed
/// to the script engine by path). An unreadable file is not noted.
pub fn note_file(path: &Path) {
    if let Ok(bytes) = std::fs::read(path) {
        note_read(path, &bytes);
    }
}

/// Every file noted so far, with its content hash, in path order.
pub fn reads() -> Vec<(String, String)> {
    let reads = READS.lock().unwrap_or_else(|e| e.into_inner());
    reads.iter().map(|(p, h)| (p.clone(), h.clone())).collect()
}

/// Content hash of a file, or `"missing"` when it cannot be read.
pub fn file_sha(path: &Path) -> String {
    match std::fs::read(path) {
        Ok(bytes) => sha_hex(&bytes),
        Err(_) => "missing".to_string(),
    }
}

/// Hash of a list of key parts. Each part is length-prefixed, so two lists
/// never collide by shifting bytes between neighbouring parts.
pub fn key_of(parts: &[String]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_le_bytes());
        h.update(p.as_bytes());
    }
    hex(&h.finalize())[..20].to_string()
}

/// The stat key of a set of data files: path, size and modification time of
/// each, in the order given. A file that cannot be examined makes the key
/// unique to this call, so it never matches.
pub fn stat_key(files: &[PathBuf]) -> String {
    let mut parts = Vec::with_capacity(files.len());
    for f in files {
        let line = match std::fs::metadata(f) {
            Ok(m) => {
                let mtime = m
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                format!("{}|{}|{}", f.display(), m.len(), mtime)
            }
            Err(_) => format!("{}|unreadable|{}", f.display(), uuid::Uuid::new_v4()),
        };
        parts.push(line);
    }
    key_of(&parts)
}

/// Running hash of the market data a run loads.
pub struct DataHasher {
    h: Sha256,
    buf: Vec<u8>,
}

impl Default for DataHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl DataHasher {
    pub fn new() -> Self {
        DataHasher {
            h: Sha256::new(),
            buf: Vec::with_capacity(1 << 16),
        }
    }

    fn section(&mut self, kind: &str, asset: &str, rows: usize) {
        self.h.update(kind.as_bytes());
        self.h.update((asset.len() as u64).to_le_bytes());
        self.h.update(asset.as_bytes());
        self.h.update((rows as u64).to_le_bytes());
    }

    fn flush(&mut self) {
        self.h.update(&self.buf);
        self.buf.clear();
    }

    /// One asset's candles, as the engine will replay them. `kind` separates
    /// the decision feed from a split-feed execution series.
    pub fn candles(&mut self, kind: &str, asset: &str, candles: &[Candle]) {
        self.section(kind, asset, candles.len());
        for c in candles {
            self.buf
                .extend_from_slice(&c.timestamp.and_utc().timestamp_micros().to_le_bytes());
            for v in [c.open, c.high, c.low, c.close, c.volume] {
                self.buf.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            self.buf.push(c.complete as u8);
            if self.buf.len() >= 1 << 16 {
                self.flush();
            }
        }
        self.flush();
    }

    /// One asset's ticks, in the order the fill simulator walks them.
    pub fn ticks(&mut self, asset: &str, ticks: &[Tick]) {
        self.section("ticks", asset, ticks.len());
        for t in ticks {
            self.buf
                .extend_from_slice(&t.timestamp.and_utc().timestamp_micros().to_le_bytes());
            self.buf.extend_from_slice(&t.price.to_bits().to_le_bytes());
            self.buf.extend_from_slice(&t.size.to_bits().to_le_bytes());
            self.buf.push(t.side);
            if self.buf.len() >= 1 << 16 {
                self.flush();
            }
        }
        self.flush();
    }

    pub fn finish(self) -> String {
        hex(&self.h.finalize())
    }
}

#[derive(Serialize, Deserialize)]
struct Entry {
    /// Every file the kept run read: (path, content hash).
    deps: Vec<(String, String)>,
    /// Hash of the market data the kept run replayed.
    data: String,
    /// Stat keys of data-file sets known to hold that data.
    stat_keys: Vec<String>,
}

/// The kept results of one base key.
pub struct Cache {
    root: PathBuf,
    dir: PathBuf,
    /// Content hashes of dependency files, looked up once per process.
    shas: HashMap<String, String>,
}

impl Cache {
    /// The kept results under `root` for the run identified by `base_key`.
    pub fn open(root: &Path, base_key: &str) -> Cache {
        Cache {
            root: root.to_path_buf(),
            dir: root.join(base_key),
            shas: HashMap::new(),
        }
    }

    fn entries(&self) -> Vec<(PathBuf, Entry)> {
        let Ok(rd) = std::fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for e in rd.flatten() {
            let p = e.path();
            let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
            if !name.ends_with(".entry.json") {
                continue;
            }
            let Ok(text) = std::fs::read_to_string(&p) else {
                continue;
            };
            if let Ok(entry) = serde_json::from_str::<Entry>(&text) {
                out.push((p, entry));
            }
        }
        out
    }

    fn deps_unchanged(&mut self, entry: &Entry) -> bool {
        entry.deps.iter().all(|(path, want)| {
            let have = self
                .shas
                .entry(path.clone())
                .or_insert_with(|| file_sha(Path::new(path)));
            have == want
        })
    }

    fn report_path(entry_path: &Path) -> PathBuf {
        let name = entry_path.file_name().unwrap_or_default().to_string_lossy();
        entry_path.with_file_name(name.replace(".entry.json", ".report.json"))
    }

    fn take(entry_path: &Path) -> Option<(String, PathBuf)> {
        let report = Self::report_path(entry_path);
        let body = std::fs::read_to_string(&report).ok()?;
        // Rewriting the report marks the entry as the most recently used.
        let _ = write_atomic(&report, body.as_bytes());
        Some((body, report))
    }

    /// A kept report whose dependencies are unchanged and which was matched
    /// before under this exact set of data files. No data is loaded.
    pub fn find_by_stat(&mut self, stat: &str) -> Option<(String, PathBuf)> {
        for (path, entry) in self.entries() {
            if entry.stat_keys.iter().any(|s| s == stat) && self.deps_unchanged(&entry) {
                if let Some(hit) = Self::take(&path) {
                    return Some(hit);
                }
            }
        }
        None
    }

    /// A kept report whose dependencies are unchanged and whose data hash is
    /// `data`. The entry learns `stat`, so the next run over the same files
    /// matches without loading them.
    pub fn find_by_data(&mut self, data: &str, stat: &str) -> Option<(String, PathBuf)> {
        for (path, mut entry) in self.entries() {
            if entry.data == data && self.deps_unchanged(&entry) {
                if let Some(hit) = Self::take(&path) {
                    if !entry.stat_keys.iter().any(|s| s == stat) {
                        entry.stat_keys.push(stat.to_string());
                        if let Ok(text) = serde_json::to_string(&entry) {
                            let _ = write_atomic(&path, text.as_bytes());
                        }
                    }
                    return Some(hit);
                }
            }
        }
        None
    }

    /// Keep `body` as the report of a run that read `deps` and replayed the
    /// data hashed as `data`, loaded from the files behind `stat`.
    pub fn store(
        &self,
        deps: Vec<(String, String)>,
        data: &str,
        stat: &str,
        body: &str,
    ) -> std::io::Result<PathBuf> {
        std::fs::create_dir_all(&self.dir)?;
        let mut parts: Vec<String> = vec![data.to_string()];
        for (p, h) in &deps {
            parts.push(format!("{p}={h}"));
        }
        let id = key_of(&parts);
        let entry_path = self.dir.join(format!("{id}.entry.json"));
        // The same run kept before (a `--recompute`): the file sets it was
        // matched under are still good for the same data.
        let mut stat_keys: Vec<String> = std::fs::read_to_string(&entry_path)
            .ok()
            .and_then(|t| serde_json::from_str::<Entry>(&t).ok())
            .map(|e| e.stat_keys)
            .unwrap_or_default();
        if !stat_keys.iter().any(|s| s == stat) {
            stat_keys.push(stat.to_string());
        }
        let entry = Entry {
            deps,
            data: data.to_string(),
            stat_keys,
        };
        let report = self.dir.join(format!("{id}.report.json"));
        write_atomic(&report, body.as_bytes())?;
        let text = serde_json::to_string(&entry).map_err(std::io::Error::other)?;
        write_atomic(&entry_path, text.as_bytes())?;
        prune(&self.root, KEEP);
        Ok(report)
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

/// Drop the least recently used reports beyond `keep`, with their entries.
fn prune(root: &Path, keep: usize) {
    let mut reports: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    let Ok(bases) = std::fs::read_dir(root) else {
        return;
    };
    for base in bases.flatten() {
        let Ok(rd) = std::fs::read_dir(base.path()) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.to_string_lossy().ends_with(".report.json") {
                let mtime = e
                    .metadata()
                    .and_then(|m| m.modified())
                    .unwrap_or(std::time::UNIX_EPOCH);
                reports.push((mtime, p));
            }
        }
    }
    if reports.len() <= keep {
        return;
    }
    reports.sort();
    let excess = reports.len() - keep;
    for (_, report) in reports.into_iter().take(excess) {
        let name = report.file_name().unwrap_or_default().to_string_lossy();
        let entry = report.with_file_name(name.replace(".report.json", ".entry.json"));
        let _ = std::fs::remove_file(&entry);
        let _ = std::fs::remove_file(&report);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candle(minute: i64, close: f64) -> Candle {
        let ts = chrono::DateTime::from_timestamp(1_700_000_000 + minute * 60, 0)
            .unwrap()
            .naive_utc();
        Candle {
            asset: 0,
            timeframe: 0,
            open: close,
            high: close,
            low: close,
            close,
            volume: 1.0,
            timestamp: ts,
            complete: true,
        }
    }

    fn data_hash(candles: &[Candle]) -> String {
        let mut h = DataHasher::new();
        h.candles("candles", "A", candles);
        h.finish()
    }

    #[test]
    fn data_hash_follows_the_bars_not_the_file() {
        let a = vec![candle(0, 1.0), candle(1, 2.0)];
        assert_eq!(data_hash(&a), data_hash(&a.clone()));
        let mut moved = a.clone();
        moved[1].close = 2.5;
        assert_ne!(data_hash(&a), data_hash(&moved));
        let mut longer = a.clone();
        longer.push(candle(2, 3.0));
        assert_ne!(data_hash(&a), data_hash(&longer));
        // The same bars under another asset name are another input.
        let mut other = DataHasher::new();
        other.candles("candles", "B", &a);
        assert_ne!(data_hash(&a), other.finish());
    }

    #[test]
    fn a_kept_report_is_found_by_stat_and_by_data() {
        let dir = tempfile::tempdir().unwrap();
        let dep = dir.path().join("strategy.toml");
        std::fs::write(&dep, "rr = 2").unwrap();
        let deps = vec![(dep.to_string_lossy().into_owned(), file_sha(&dep))];
        let root = dir.path().join("cache");

        let mut c = Cache::open(&root, "base");
        assert!(c.find_by_stat("stat-1").is_none());
        c.store(deps, "data-1", "stat-1", "{\"trades\":[]}").unwrap();

        let mut c = Cache::open(&root, "base");
        assert_eq!(c.find_by_stat("stat-1").unwrap().0, "{\"trades\":[]}");
        // Other files, same bars: found by data, and the files are learned.
        assert!(c.find_by_stat("stat-2").is_none());
        assert!(c.find_by_data("data-1", "stat-2").is_some());
        assert!(c.find_by_stat("stat-2").is_some());
        // Other bars: nothing.
        assert!(c.find_by_data("data-2", "stat-3").is_none());
        // Another command: nothing.
        assert!(Cache::open(&root, "other").find_by_stat("stat-1").is_none());
        // Kept again (a recompute): the learned file sets stay.
        let deps = vec![(dep.to_string_lossy().into_owned(), file_sha(&dep))];
        c.store(deps, "data-1", "stat-1", "{\"trades\":[]}").unwrap();
        assert!(Cache::open(&root, "base").find_by_stat("stat-2").is_some());
    }

    #[test]
    fn a_changed_dependency_ends_the_match() {
        let dir = tempfile::tempdir().unwrap();
        let dep = dir.path().join("strategy.toml");
        std::fs::write(&dep, "rr = 2").unwrap();
        let deps = vec![(dep.to_string_lossy().into_owned(), file_sha(&dep))];
        let root = dir.path().join("cache");
        Cache::open(&root, "base")
            .store(deps, "data-1", "stat-1", "{}")
            .unwrap();

        std::fs::write(&dep, "rr = 3").unwrap();
        let mut c = Cache::open(&root, "base");
        assert!(c.find_by_stat("stat-1").is_none());
        assert!(c.find_by_data("data-1", "stat-1").is_none());

        // Put back, it matches again; removed, it does not.
        std::fs::write(&dep, "rr = 2").unwrap();
        assert!(Cache::open(&root, "base").find_by_stat("stat-1").is_some());
        std::fs::remove_file(&dep).unwrap();
        assert!(Cache::open(&root, "base").find_by_stat("stat-1").is_none());
    }

    #[test]
    fn prune_drops_the_oldest_reports() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cache");
        let c = Cache::open(&root, "base");
        for i in 0..4 {
            c.store(Vec::new(), &format!("data-{i}"), "s", "{}").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
        prune(&root, 2);
        let mut c = Cache::open(&root, "base");
        assert!(c.find_by_data("data-0", "s").is_none());
        assert!(c.find_by_data("data-1", "s").is_none());
        assert!(c.find_by_data("data-2", "s").is_some());
        assert!(c.find_by_data("data-3", "s").is_some());
    }

    #[test]
    fn stat_key_changes_with_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("A_1m.parquet");
        std::fs::write(&f, "one").unwrap();
        let k1 = stat_key(std::slice::from_ref(&f));
        assert_eq!(k1, stat_key(std::slice::from_ref(&f)));
        std::fs::write(&f, "three").unwrap();
        assert_ne!(k1, stat_key(std::slice::from_ref(&f)));
        // A file that is not there never matches, not even itself.
        let gone = dir.path().join("gone.parquet");
        assert_ne!(
            stat_key(std::slice::from_ref(&gone)),
            stat_key(std::slice::from_ref(&gone))
        );
    }
}
