//! The wasmtime engine + compiled module, and per-page instance creation.
//!
//! The [`Engine`] and [`Module`] are compiled once (expensive) and reused
//! across the row's pages. Each page gets a fresh [`Store`] + `Instance`
//! (cheap), which bounds linear-memory growth to a single page and keeps the
//! module stateless across pages.

use crate::config::WasmTransformConfig;
use crate::instance::WasmInstance;
use crate::metrics;
use faucet_core::FaucetError;
use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::hash::{Hash, Hasher};
use std::io::{self, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime};
use wasmtime::{
    Caller, Config, Engine, Extern, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder,
};

/// Per-store host state: the memory limiter and a monotonic epoch for the
/// `now_ns` host import.
pub(crate) struct HostState {
    pub(crate) limits: StoreLimits,
    pub(crate) epoch_base: Instant,
    pub(crate) logs: Arc<LogBudget>,
}

/// The `faucet_v1::log` budget of one compiled transform, shared by every
/// instance it creates (one per page, plus one after each trap), so the cap
/// holds for the whole run.
pub(crate) struct LogBudget {
    limit: u32,
    emitted: AtomicU32,
    pub(crate) dropped: AtomicU64,
    warned: AtomicBool,
}

impl Default for LogBudget {
    fn default() -> Self {
        Self::with_limit(MAX_LOGS_PER_RUN)
    }
}

impl LogBudget {
    /// A budget of `limit` lines per run.
    pub(crate) fn with_limit(limit: u32) -> Self {
        Self {
            limit,
            emitted: AtomicU32::new(0),
            dropped: AtomicU64::new(0),
            warned: AtomicBool::new(false),
        }
    }

    pub(crate) fn admit(&self) -> bool {
        if self.emitted.load(Ordering::Relaxed) >= self.limit {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.emitted.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Dropped lines so far, and whether this is the first time they are
    /// reported (the warning is logged once per run).
    pub(crate) fn report(&self) -> Option<u64> {
        let dropped = self.dropped.load(Ordering::Relaxed);
        (dropped > 0 && !self.warned.swap(true, Ordering::Relaxed)).then_some(dropped)
    }
}

/// Longest `faucet_v1::log` message forwarded; longer ones are truncated.
pub(crate) const MAX_LOG_BYTES: usize = 4096;
/// The most bytes of a module-supplied error message the host reads.
pub(crate) const MAX_ERROR_BYTES: usize = 4096;
/// Log lines one transform may emit per run; the rest are counted and reported.
pub(crate) const MAX_LOGS_PER_RUN: u32 = 100;
/// `on_error: skip` / `passthrough` warnings one transform may log per run;
/// the rest are counted (the error metric counts every one) and reported once.
pub(crate) const MAX_ERROR_WARNS_PER_RUN: u32 = 100;
/// Table-element ceiling, so a module cannot grow a table past the memory cap.
pub(crate) const MAX_TABLE_ELEMENTS: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ModuleStamp {
    modified: SystemTime,
    len: u64,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl ModuleStamp {
    fn from_metadata(metadata: &Metadata) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;

        Ok(Self {
            modified: metadata.modified()?,
            len: metadata.len(),
            #[cfg(unix)]
            identity: (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ),
        })
    }
}

fn read_module(mut file: File) -> io::Result<(Vec<u8>, ModuleStamp)> {
    let before = ModuleStamp::from_metadata(&file.metadata()?)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let after = ModuleStamp::from_metadata(&file.metadata()?)?;
    if before != after {
        return Err(io::Error::other("module changed while it was being read"));
    }
    Ok((bytes, after))
}

/// A compiled WASM transform: owns the wasmtime engine, the compiled module,
/// and the import linker. Cheap to build an instance from, per page.
pub(crate) struct WasmEngine {
    pub(crate) engine: Engine,
    module: Module,
    linker: Linker<HostState>,
    pub(crate) function: String,
    pub(crate) memory_bytes: usize,
    pub(crate) fuel_limit: u64,
    pub(crate) module_label: String,
    path: PathBuf,
    stamp: ModuleStamp,
    #[cfg(not(unix))]
    installed_bytes: Vec<u8>,
    reload_on_change: bool,
    pub(crate) logs: Arc<LogBudget>,
    /// Budget of the per-record error warnings of `skip` / `passthrough`.
    pub(crate) error_warns: Arc<LogBudget>,
}

impl Drop for WasmEngine {
    fn drop(&mut self) {
        let dropped = self.logs.dropped.load(Ordering::Relaxed);
        if dropped > 0 {
            tracing::warn!(
                target: "faucet::transform::wasm",
                module = %self.module_label,
                dropped,
                "wasm module log lines dropped this run (budget {MAX_LOGS_PER_RUN})"
            );
        }
    }
}

impl WasmEngine {
    /// Compile the module and validate the ABI exports. Fails fast (in `new()`)
    /// on a missing file, a malformed module, or a missing/mis-typed export.
    pub(crate) fn compile(cfg: &WasmTransformConfig) -> Result<Self, FaucetError> {
        cfg.validate()?;
        let path = PathBuf::from(&cfg.module);
        let module_label = cfg.module_label();
        let (bytes, stamp) = File::open(&path).and_then(read_module).map_err(|e| {
            FaucetError::Config(format!(
                "wasm transform: cannot read module '{}': {e}",
                path.display()
            ))
        })?;
        let (engine, module) = off_worker(|| cached_module(&path, &bytes, &module_label))?;
        let linker = build_linker(&engine)?;

        let memory_bytes = (cfg.memory_limit_mb as usize) * 1024 * 1024;
        let engine_wrap = Self {
            engine,
            module,
            linker,
            function: cfg.function.clone(),
            memory_bytes,
            fuel_limit: cfg.fuel_limit,
            module_label,
            path,
            stamp,
            #[cfg(not(unix))]
            installed_bytes: bytes,
            reload_on_change: cfg.reload_on_change,
            logs: Arc::default(),
            error_warns: Arc::new(LogBudget::with_limit(MAX_ERROR_WARNS_PER_RUN)),
        };

        // Validate the ABI by instantiating once and resolving the required
        // exports (`WasmInstance::new` fails on a missing memory / `alloc` /
        // transform function). A bad module surfaces here, at config-load time.
        let _probe = engine_wrap.new_page_instance(None)?;
        Ok(engine_wrap)
    }

    /// Check the module file; if its stamp changed, recompile and atomically
    /// swap the module in. A failed recompile keeps the last-known-good module
    /// and logs a warning (so a bad hot edit never takes down a running
    /// pipeline). No-op unless `reload_on_change`.
    pub(crate) fn reload_if_changed(&mut self) {
        if !self.reload_on_change {
            return;
        }
        let replacement = File::open(&self.path).and_then(|file| {
            #[cfg(unix)]
            if ModuleStamp::from_metadata(&file.metadata()?)? == self.stamp {
                return Ok(None);
            }
            let (bytes, stamp) = read_module(file)?;
            #[cfg(not(unix))]
            if bytes == self.installed_bytes {
                if self.stamp != stamp {
                    self.stamp = stamp;
                }
                return Ok(None);
            }
            Ok(Some((bytes, stamp)))
        });
        match replacement {
            Ok(None) => {}
            Ok(Some((bytes, stamp))) => {
                let start = Instant::now();
                match off_worker(|| Module::new(&self.engine, &bytes)) {
                    Ok(module) => {
                        metrics::compile_duration(
                            &self.module_label,
                            start.elapsed().as_secs_f64(),
                        );
                        if let Err(e) = self.instance_for(&module) {
                            tracing::warn!(
                                target: "faucet::transform::wasm",
                                module = %self.module_label,
                                error = %e,
                                "wasm module changed but fails the ABI check; keeping previous module"
                            );
                            return;
                        }
                        self.module = module;
                        self.stamp = stamp;
                        #[cfg(not(unix))]
                        {
                            self.installed_bytes = bytes;
                        }
                        tracing::info!(
                            target: "faucet::transform::wasm",
                            module = %self.module_label,
                            "reloaded changed wasm module"
                        );
                    }
                    Err(e) => {
                        // Keep last-known-good; don't advance the stamp so we retry
                        // once the file is fixed.
                        tracing::warn!(
                            target: "faucet::transform::wasm",
                            module = %self.module_label,
                            error = %e,
                            "wasm module changed but failed to recompile; keeping previous module"
                        );
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    target: "faucet::transform::wasm",
                    module = %self.module_label,
                    error = %e,
                    "wasm module changed but became unreadable; keeping previous module"
                );
            }
        }
    }

    /// Create a fresh store + instance for one page.
    pub(crate) fn new_page_instance(
        &self,
        cancel: Option<&faucet_core::CancellationToken>,
    ) -> Result<WasmInstance, FaucetError> {
        self.instance_for_with_cancel(&self.module, cancel)
    }

    #[cfg(target_has_atomic = "64")]
    pub(crate) fn engine(&self) -> Engine {
        self.engine.clone()
    }

    fn instance_for(&self, module: &Module) -> Result<WasmInstance, FaucetError> {
        self.instance_for_with_cancel(module, None)
    }

    fn instance_for_with_cancel(
        &self,
        module: &Module,
        cancel: Option<&faucet_core::CancellationToken>,
    ) -> Result<WasmInstance, FaucetError> {
        let limits = StoreLimitsBuilder::new()
            .memory_size(self.memory_bytes)
            .memories(1)
            .tables(1)
            .table_elements(MAX_TABLE_ELEMENTS)
            .instances(1)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(
            &self.engine,
            HostState {
                limits,
                epoch_base: Instant::now(),
                logs: Arc::clone(&self.logs),
            },
        );
        store.limiter(|state| &mut state.limits);
        #[cfg(target_has_atomic = "64")]
        {
            let cancel = cancel.cloned();
            store.set_epoch_deadline(1);
            store.epoch_deadline_callback(move |_| {
                if cancel
                    .as_ref()
                    .is_some_and(faucet_core::CancellationToken::is_cancelled)
                {
                    return Err(wasmtime::Error::msg("WASM page cancelled"));
                }
                Ok(wasmtime::UpdateDeadline::Continue(1))
            });
        }
        if cancel.is_some_and(faucet_core::CancellationToken::is_cancelled) {
            return Err(crate::runtime::cancelled());
        }
        // Instantiation itself burns fuel (active data-segment copies), so seed
        // the budget before instantiating; `WasmInstance::run` resets it per
        // record afterwards.
        store.set_fuel(self.fuel_limit).map_err(|e| {
            FaucetError::Config(format!("wasm transform: could not enable fuel: {e}"))
        })?;
        let instance = self.linker.instantiate(&mut store, module).map_err(|e| {
            FaucetError::Transform(format!(
                "wasm transform: instantiation failed for '{}': {e}",
                self.module_label
            ))
        })?;
        WasmInstance::new(store, instance, &self.function, self.fuel_limit)
    }
}

/// Compiled modules by content, shared across invocations: a fan-out of N
/// parents running one module compiles it once.
type ModuleCache = Mutex<HashMap<(u64, usize), (Arc<[u8]>, Engine, Module)>>;

/// Entries kept before the cache is cleared.
const MODULE_CACHE_CAP: usize = 64;

static MODULE_CACHE: OnceLock<ModuleCache> = OnceLock::new();

/// Modules compiled by this process (cache misses).
pub(crate) static MODULES_COMPILED: AtomicU64 = AtomicU64::new(0);

fn cached_module(
    path: &std::path::Path,
    bytes: &[u8],
    label: &str,
) -> Result<(Engine, Module), FaucetError> {
    let mut hasher = std::hash::DefaultHasher::new();
    bytes.hash(&mut hasher);
    let key = (hasher.finish(), bytes.len());
    let cache = MODULE_CACHE.get_or_init(Default::default);
    if let Some((cached, engine, module)) =
        cache.lock().unwrap_or_else(|e| e.into_inner()).get(&key)
        && **cached == *bytes
    {
        return Ok((engine.clone(), module.clone()));
    }
    let mut config = Config::new();
    config.consume_fuel(true);
    #[cfg(target_has_atomic = "64")]
    config.epoch_interruption(true);
    config.wasm_multi_memory(false);
    let engine = Engine::new(&config)
        .map_err(|e| FaucetError::Config(format!("wasm transform: engine init failed: {e}")))?;
    let compile_start = Instant::now();
    let module = Module::new(&engine, bytes).map_err(|e| {
        FaucetError::Config(format!(
            "wasm transform: failed to compile '{}': {e}",
            path.display()
        ))
    })?;
    MODULES_COMPILED.fetch_add(1, Ordering::Relaxed);
    metrics::compile_duration(label, compile_start.elapsed().as_secs_f64());
    let mut map = cache.lock().unwrap_or_else(|e| e.into_inner());
    if map.len() >= MODULE_CACHE_CAP {
        map.clear();
    }
    map.insert(key, (Arc::from(bytes), engine.clone(), module.clone()));
    Ok((engine, module))
}

/// Run blocking work without pinning a tokio worker: on a multi-thread
/// runtime the worker hands its other tasks off first (`block_in_place`).
pub(crate) fn off_worker<T>(f: impl FnOnce() -> T) -> T {
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if multi_thread {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

/// Build the import linker with the `faucet_v1` host functions.
fn build_linker(engine: &Engine) -> Result<Linker<HostState>, FaucetError> {
    let mut linker = Linker::new(engine);
    linker
        .func_wrap(
            "faucet_v1",
            "log",
            |mut caller: Caller<'_, HostState>, level: i32, ptr: i32, len: i32| {
                if !caller.data().logs.admit() {
                    return;
                }
                // The length is unsigned in the guest: cap it, do not drop it.
                let capped = crate::abi::guest_len(len).min(MAX_LOG_BYTES) as i32;
                let msg = read_host_string(&mut caller, ptr, capped);
                emit_log(level, &msg);
            },
        )
        .map_err(|e| FaucetError::Config(format!("wasm transform: linker log: {e}")))?;
    linker
        .func_wrap(
            "faucet_v1",
            "now_ns",
            |caller: Caller<'_, HostState>| -> i64 {
                caller.data().epoch_base.elapsed().as_nanos() as i64
            },
        )
        .map_err(|e| FaucetError::Config(format!("wasm transform: linker now_ns: {e}")))?;
    Ok(linker)
}

fn emit_log(level: i32, msg: &str) {
    match level {
        0 => tracing::trace!(target: "faucet::transform::wasm::module", "{msg}"),
        1 => tracing::debug!(target: "faucet::transform::wasm::module", "{msg}"),
        2 => tracing::info!(target: "faucet::transform::wasm::module", "{msg}"),
        3 => tracing::warn!(target: "faucet::transform::wasm::module", "{msg}"),
        _ => tracing::error!(target: "faucet::transform::wasm::module", "{msg}"),
    }
}

/// Best-effort read of a UTF-8 string from module memory for a host call.
/// Never traps the caller — a bad pointer just yields an empty string.
fn read_host_string(caller: &mut Caller<'_, HostState>, ptr: i32, len: i32) -> String {
    let Some(Extern::Memory(mem)) = caller.get_export("memory") else {
        return String::new();
    };
    let (ptr, len) = (crate::abi::guest_offset(ptr), crate::abi::guest_len(len));
    let data = mem.data(&caller);
    match data.get(ptr..ptr.saturating_add(len)) {
        Some(slice) => String::from_utf8_lossy(slice).into_owned(),
        None => String::new(),
    }
}

/// Look up the exported linear memory named `memory`.
pub(crate) fn memory_export(
    store: &mut Store<HostState>,
    instance: &wasmtime::Instance,
) -> Result<Memory, FaucetError> {
    instance.get_memory(store, "memory").ok_or_else(|| {
        FaucetError::Config(
            "wasm transform: module does not export a linear memory named 'memory'".to_owned(),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_budget_admits_its_limit_then_counts_and_reports_once() {
        let b = LogBudget::with_limit(3);
        assert!((0..3).all(|_| b.admit()));
        assert!(!b.admit() && !b.admit());
        assert_eq!(b.report(), Some(2));
        assert_eq!(b.report(), None, "reported once per run");
        assert_eq!(LogBudget::default().limit, MAX_LOGS_PER_RUN);
    }

    /// #862 I-008: a cache entry under the same digest but other bytes is a
    /// miss, never the wrong module.
    #[test]
    fn a_digest_collision_is_a_cache_miss() {
        let real = wat::parse_str(r#"(module (func (export "real")))"#).unwrap();
        let other = wat::parse_str(r#"(module (func (export "other")))"#).unwrap();
        let (engine, wrong) = cached_module(std::path::Path::new("o.wasm"), &other, "o").unwrap();
        let mut hasher = std::hash::DefaultHasher::new();
        real.hash(&mut hasher);
        let key = (hasher.finish(), real.len());
        MODULE_CACHE
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .insert(key, (Arc::from(&other[..]), engine, wrong));
        let (_, module) = cached_module(std::path::Path::new("r.wasm"), &real, "r").unwrap();
        assert!(module.get_export("real").is_some());
        assert!(module.get_export("other").is_none());
    }
}

#[cfg(all(test, unix))]
mod stamp_tests {
    use super::*;

    #[test]
    fn an_atomic_replacement_cannot_label_old_bytes_with_the_new_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("module.wasm");
        let replacement = dir.path().join("replacement.wasm");
        std::fs::write(&path, b"before").unwrap();
        let old_file = File::open(&path).unwrap();
        let modified = old_file.metadata().unwrap().modified().unwrap();
        std::fs::write(&replacement, b"after!").unwrap();
        File::open(&replacement)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
        std::fs::rename(replacement, &path).unwrap();
        let (old_bytes, old_stamp) = read_module(old_file).unwrap();
        let (new_bytes, new_stamp) = read_module(File::open(path).unwrap()).unwrap();
        assert_eq!(
            (old_bytes.as_slice(), new_bytes.as_slice()),
            (b"before".as_slice(), b"after!".as_slice())
        );
        assert_eq!(old_stamp.modified, new_stamp.modified);
        assert_ne!(old_stamp, new_stamp);
    }
}
