//! Per-connection QLOG files.
//!
//! Quinn emits events while it holds the connection lock, so the writer it is
//! given only appends to memory. One background thread does the file I/O.
//! Memory, file size and the number of files are bounded, because anyone who
//! can reach a listener can make it start connections.
use super::*;
use quinn::{QlogConfig, QlogStream};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, mpsc};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const EXTENSION: &str = "sqlog";
/// Unwritten bytes per connection. Records beyond this are skipped.
const MAX_PENDING: usize = 1024 * 1024;
/// How long to assume that a full directory is still full.
const FULL_RECHECK: Duration = Duration::from_secs(1);

static WORKER: OnceLock<Option<mpsc::Sender<Arc<Log>>>> = OnceLock::new();
static SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn worker() -> Option<&'static mpsc::Sender<Arc<Log>>> {
    WORKER
        .get_or_init(|| {
            let (tx, rx) = mpsc::channel::<Arc<Log>>();
            std::thread::Builder::new()
                .name("quicx-qlog".into())
                .spawn(move || rx.into_iter().for_each(|log| log.flush()))
                .ok()
                .map(|_| tx)
        })
        .as_ref()
}

struct Directory {
    path: PathBuf,
    max_files: usize,
    full_at: Mutex<Option<Instant>>,
}

impl Directory {
    fn is_full(&self) -> bool {
        self.full_at
            .lock()
            .unwrap()
            .is_some_and(|at| at.elapsed() < FULL_RECHECK)
    }

    /// Only the worker creates files, so counting and creating can't interleave.
    fn create(&self, name: &str) -> std::io::Result<Option<File>> {
        let logs = std::fs::read_dir(&self.path)?
            .flatten()
            .filter(|entry| {
                Path::new(&entry.file_name()).extension() == Some(OsStr::new(EXTENSION))
            })
            .take(self.max_files)
            .count();
        if logs >= self.max_files {
            *self.full_at.lock().unwrap() = Some(Instant::now());
            return Ok(None);
        }
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(self.path.join(name)).map(Some)
    }
}

/// Logs are written in the background, where nobody would see a failure.
fn probe(directory: &Path) -> std::io::Result<()> {
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path = directory.join(format!(".quicx-{}-{sequence}", std::process::id()));
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)?;
    std::fs::remove_file(path)
}

/// Starts one log per connection attempt.
#[derive(Clone)]
pub struct Sink {
    directory: Arc<Directory>,
    max_bytes: usize,
}

impl Sink {
    pub fn open(path: &str, max_bytes: usize, max_files: usize) -> Result<Self, Atom> {
        std::fs::create_dir_all(path)
            .and_then(|_| probe(Path::new(path)))
            .map_err(|_| super::qlog())?;
        Ok(Self {
            directory: Arc::new(Directory {
                path: path.into(),
                max_files,
                full_at: Mutex::new(None),
            }),
            max_bytes,
        })
    }

    pub fn start(&self, role: &str, peer: SocketAddr) -> Option<QlogStream> {
        if self.directory.is_full() {
            return None;
        }
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis());
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let log = Arc::new(Log {
            directory: self.directory.clone(),
            name: format!(
                "{millis}-{role}-{}-{sequence}.{EXTENSION}",
                std::process::id()
            ),
            max_bytes: self.max_bytes,
            state: Mutex::default(),
            file: Mutex::new(None),
        });
        let mut config = QlogConfig::default();
        config
            .title(Some(format!("quicx {role}, peer {peer}")))
            .writer(Box::new(Writer {
                log,
                record: Vec::new(),
                stopped: false,
            }));
        config.into_stream()
    }
}

#[derive(Default)]
struct State {
    pending: Vec<u8>,
    accepted: usize,
    /// Already waiting for the worker, which bounds its queue to one per log.
    queued: bool,
    stopped: bool,
}

struct Log {
    directory: Arc<Directory>,
    name: String,
    max_bytes: usize,
    state: Mutex<State>,
    file: Mutex<Option<File>>,
}

impl Log {
    /// Accepts a whole record or none of it. Returns false once the log ended.
    fn append(self: &Arc<Self>, record: &[u8]) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.accepted + record.len() > self.max_bytes {
            state.stopped = true;
        }
        if state.stopped {
            return false;
        }
        if state.pending.len() + record.len() > MAX_PENDING {
            return true;
        }
        state.pending.extend_from_slice(record);
        state.accepted += record.len();
        if !std::mem::replace(&mut state.queued, true) {
            drop(state);
            return worker().is_some_and(|tx| tx.send(self.clone()).is_ok());
        }
        true
    }

    fn flush(&self) {
        let bytes = {
            let mut state = self.state.lock().unwrap();
            state.queued = false;
            std::mem::take(&mut state.pending)
        };
        if !matches!(self.write(&bytes), Ok(true)) {
            let mut state = self.state.lock().unwrap();
            state.stopped = true;
            state.pending = Vec::new();
        }
    }

    fn write(&self, bytes: &[u8]) -> std::io::Result<bool> {
        let mut file = self.file.lock().unwrap();
        if file.is_none() {
            *file = self.directory.create(&self.name)?;
        }
        match file.as_mut() {
            Some(file) => file.write_all(bytes).map(|_| true),
            None => Ok(false),
        }
    }
}

/// Collects the serializer's small writes into newline-terminated records.
struct Writer {
    log: Arc<Log>,
    record: Vec<u8>,
    stopped: bool,
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !self.stopped {
            self.record.extend_from_slice(bytes);
            // JSON escapes newlines, so a raw one only ever ends a record.
            if bytes.ends_with(b"\n") {
                self.stopped = !self.log.append(&self.record);
                self.record.clear();
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_disks_skip_whole_records_without_ending_the_log() {
        let log = Arc::new(Log {
            directory: Arc::new(Directory {
                path: PathBuf::new(),
                max_files: 1,
                full_at: Mutex::new(None),
            }),
            name: String::new(),
            max_bytes: usize::MAX,
            // Pretend that the worker never gets around to this log.
            state: Mutex::new(State {
                queued: true,
                ..State::default()
            }),
            file: Mutex::new(None),
        });
        let record = vec![b'a'; 1000];
        for _ in 0..2 * MAX_PENDING / record.len() {
            assert!(log.append(&record));
        }
        let state = log.state.lock().unwrap();
        assert!(state.pending.len() <= MAX_PENDING);
        assert_eq!(state.pending.len() % record.len(), 0);
        assert!(!state.stopped);
    }
}
