//! The shared file-writing layer (#777): every format, compression,
//! encryption, `{part}` rollover, the `if_exists` modes and the
//! `write_mode: overwrite` swap, over a pluggable [`StorageBackend`].
//!
//! A sink maps its config onto a [`WriteConfig`], which gives it the
//! [`WriteSettings`] and the output's [`NameTemplate`]; it builds a backend
//! for its storage, builds the one generic [`FileSink`] over it, and forwards
//! its `Sink` impl with [`delegate_sink!`](crate::delegate_sink). The local
//! `file` sink is a `FileSink<LocalBackend>`; the S3, GCS, Azure Blob and
//! SFTP sinks are `FileSink`s over the backends their stores' common crates
//! implement (RFC 0013, #886).
//!
//! Every [`FileWriter`] method is `async`. Encoding runs on the calling task
//! (moved off the async worker with `block_in_place` on a multi-thread
//! runtime); storage I/O is awaited, so dropping a sink's future — a
//! cancelled run — stops waiting on a hung upload.
//!
//! Scratch files are not encrypted while a run is in progress: an encrypted
//! output is sealed when each file is published. Scratch files that hold
//! plaintext of an encrypted output are created readable by their owner
//! only, and a remote backend keeps its scratch files in a private
//! directory.
//!
//! **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
//! minor release; any change is called out in the changelog.

mod backend;
mod config;
mod encode;
mod layout;
mod local;
mod lock;
mod options;
#[cfg(feature = "file-format-parquet")]
mod parquet;
mod remote;
mod scratch;
mod sink;
mod writer;

pub use backend::{Area, PartStream, SideCreate, StorageBackend};
pub use config::WriteConfig;
pub use layout::{
    BODY_SUFFIX, NameTemplate, PART_WIDTH, SCRATCH_ROLES, SWAP_PREFIX, SWAP_RUN_SEPARATOR,
    TMP_SUFFIX, UPLOAD_ROLE, is_replaced_aside, is_scratch_name, is_swap_dir_name, is_unfinished_output_name,
    REPLACED_SUFFIX, is_unfinished_output_key,
    is_unfinished_output_path, upload_scratch_key,
};
pub use local::LocalBackend;
pub use lock::{ExecutionFence, ExecutionFenceAttempt};
#[doc(hidden)]
pub use lock::{LockTimings, set_lock_timings};
pub use options::{
    DEFAULT_ROW_GROUP_SIZE, FileWriteMode, IfExists, JsonLinesOptions, PART_TOKEN, ParquetCodec,
    ParquetField, ParquetOptions, ParquetType, validate_parquet,
};
pub use remote::{
    BoxFuture, MultipartClient, MultipartUpload, ObjectClient, RemoteBackend, content_type,
    object_layout,
};
pub use sink::{FileDriver, FileSink, ObjectStoreDriver, SinkIdentity, WriterSink};
pub use writer::{COMMIT_MARKER, FileWriter, SWAP_MARKER, WriteSettings};
