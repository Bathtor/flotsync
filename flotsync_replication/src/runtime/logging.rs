//! Configures isolated, asynchronous log output for an embedding application.

use flotsync_core::{ApplicationId, MemberIdentity};
use kompact::KompactLogger;
use rolling_file::{BasicRollingFileAppender, RollingConditionBasic};
use slog::{Drain, Level};
use snafu::{ResultExt as _, Snafu};
use std::{
    io::{self, Write as _},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use uuid::Uuid;

/// Selects the least severe level to write to one runtime log output.
///
/// The application build may compile out some levels. By default, release builds include Info
/// and higher. The `runtime_log_filtering` feature requests that Trace and higher remain available
/// in all builds. Other dependencies may set a stricter compile-time limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogLevel {
    /// Includes detailed tracing messages and all higher levels.
    Trace,
    /// Includes debugging messages and all higher levels.
    #[default]
    Debug,
    /// Includes informational messages and all higher levels.
    Info,
    /// Includes warnings and all higher levels.
    Warning,
    /// Includes errors and critical messages.
    Error,
    /// Includes only critical messages.
    Critical,
}

impl LogLevel {
    const fn as_slog(self) -> Level {
        match self {
            Self::Trace => Level::Trace,
            Self::Debug => Level::Debug,
            Self::Info => Level::Info,
            Self::Warning => Level::Warning,
            Self::Error => Level::Error,
            Self::Critical => Level::Critical,
        }
    }
}

/// Configures logging for a single replication runtime.
///
/// The default configuration has no outputs. Passing it to the runtime builder silences this
/// runtime's logger. Omitting the builder's logging setting uses the Kompact logging defaults.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct RuntimeLogging {
    /// Sets the stdout threshold when stdout is enabled.
    stdout_min_level: Option<LogLevel>,
    /// Holds the file settings when file output is enabled.
    file: Option<FileLogging>,
}

impl RuntimeLogging {
    /// Sets the minimum level for standard output and enables that output.
    pub fn stdout(mut self, min_level: LogLevel) -> Self {
        self.stdout_min_level = Some(min_level);
        self
    }

    /// Enables file output with the supplied settings.
    pub fn file(mut self, settings: FileLogging) -> Self {
        self.file = Some(settings);
        self
    }

    /// Preserves the standard Kompact output threshold when Trace is compiled in.
    #[cfg(feature = "runtime_log_filtering")]
    pub(super) fn with_kompact_defaults() -> Self {
        let min_level = if cfg!(debug_assertions) {
            LogLevel::Trace
        } else {
            LogLevel::Info
        };
        Self::default().stdout(min_level)
    }

    /// Opens the configured file, if any, and starts the runtime's logging worker.
    pub(super) async fn open(
        self,
        application_id: ApplicationId,
    ) -> Result<RuntimeLog, RuntimeLoggingError> {
        blocking::unblock(move || self.open_blocking(&application_id)).await
    }

    fn open_blocking(
        self,
        application_id: &ApplicationId,
    ) -> Result<RuntimeLog, RuntimeLoggingError> {
        let stdout = match self.stdout_min_level {
            Some(level) => output(io::stdout(), level, "stdout"),
            None => Box::new(slog::Discard),
        };
        let file = match self.file {
            Some(options) => {
                let min_level = options.min_level;
                let file = options.open()?;
                output(file, min_level, "file")
            }
            None => Box::new(slog::Discard),
        };
        let drain = slog::Duplicate::new(stdout, file).ignore_res();
        let (async_drain, guard) = slog_async::Async::new(drain)
            .overflow_strategy(slog_async::OverflowStrategy::Block)
            .build_with_guard();
        let logger = slog::Logger::root_typed(
            Arc::new(async_drain.fuse()),
            slog::o!("application" => application_id.to_string(), "instance" => Uuid::new_v4().to_string()),
        );
        Ok(RuntimeLog {
            logger,
            guard: Arc::new(guard),
        })
    }
}

/// Configures one runtime's file output.
#[derive(Clone, Debug)]
#[must_use]
pub struct FileLogging {
    path: PathBuf,
    min_level: LogLevel,
    max_size: u64,
    backups: usize,
}

impl FileLogging {
    const DEFAULT_MAX_FILE_SIZE: u64 = 10 * 1024 * 1024;
    const DEFAULT_MAX_BACKUP_FILES: usize = 4;

    /// Appends runtime logs at Debug and higher to the selected file by default.
    ///
    /// Loading creates the file if needed. Its parent must already exist.
    /// The caller must reserve the active path and its numbered backup paths
    /// exclusively for this runtime. Rotation moves or removes files at those
    /// paths. The default threshold is 10 MiB with four backups.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            min_level: LogLevel::default(),
            max_size: Self::DEFAULT_MAX_FILE_SIZE,
            backups: Self::DEFAULT_MAX_BACKUP_FILES,
        }
    }

    /// Sets the minimum level for the file.
    pub fn min_level(mut self, min_level: LogLevel) -> Self {
        self.min_level = min_level;
        self
    }

    /// Rotates the file on the next write after it reaches or exceeds `bytes`.
    ///
    /// The threshold must be positive.
    pub fn max_file_size(mut self, bytes: u64) -> Self {
        self.max_size = bytes;
        self
    }

    /// Keeps up to `count` backups and removes the oldest first during rotation.
    ///
    /// Backups append `.1`, `.2` and so on to the file name, starting with the
    /// newest. The count must be positive.
    pub fn max_backup_files(mut self, count: usize) -> Self {
        self.backups = count;
        self
    }

    /// Validates rotation settings and opens the active file for append.
    fn open(self) -> Result<BasicRollingFileAppender, RuntimeLoggingError> {
        if self.max_size == 0 {
            return InvalidMaxFileSizeSnafu { path: self.path }.fail();
        }
        if self.backups == 0 {
            return InvalidBackupCountSnafu { path: self.path }.fail();
        }
        let path = std::path::absolute(&self.path).context(OpenFileSnafu { path: self.path })?;
        let condition = RollingConditionBasic::new().max_size(self.max_size);
        BasicRollingFileAppender::new(&path, condition, self.backups)
            .with_context(|_| OpenFileSnafu { path: path.clone() })
    }
}

/// Reports invalid log settings or failure to open the runtime output file.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum RuntimeLoggingError {
    /// The maximum log file size was set to zero.
    #[snafu(display("The size limit for runtime log '{}' must be positive.", path.display()))]
    InvalidMaxFileSize {
        /// Identifies the selected log file.
        path: PathBuf,
        /// Identifies the validation call site.
        #[snafu(implicit)]
        location: snafu::Location,
    },
    /// The maximum number of backups was set to zero.
    #[snafu(display("The backup count for runtime log '{}' must be positive.", path.display()))]
    InvalidBackupCount {
        /// Identifies the selected log file.
        path: PathBuf,
        /// Identifies the validation call site.
        #[snafu(implicit)]
        location: snafu::Location,
    },
    /// The log file path could not be resolved or opened for append.
    #[snafu(display("Could not open runtime log '{}': {source}", path.display()))]
    OpenFile {
        /// Identifies the selected log file.
        path: PathBuf,
        /// Reports the filesystem failure.
        source: io::Error,
        /// Identifies the filesystem operation's call site.
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

/// Keeps the logging worker alive during startup and while the host runs.
#[derive(Clone)]
pub(super) struct RuntimeLog {
    logger: KompactLogger,
    /// Startup shares the guard with the host so it can log a failure after host cleanup.
    guard: Arc<slog_async::AsyncGuard>,
}

impl RuntimeLog {
    /// Supplies the logger with the context available at this stage of loading.
    pub(super) fn logger(&self) -> &KompactLogger {
        &self.logger
    }

    /// Supplies the runtime logger with the identity other devices see as their peer.
    pub(super) fn with_local_member(mut self, member: &MemberIdentity) -> Self {
        self.logger = self
            .logger
            .new(slog::o!("local_member" => member.to_string()));
        self
    }

    /// Dropping the last guard drains the queue and joins the worker off the executor.
    /// Logging after the worker stops can panic because Kompact uses a fused drain.
    pub(super) async fn close(self) {
        blocking::unblock(move || drop(self.guard)).await;
    }
}

type OutputDrain = Box<dyn Drain<Ok = (), Err = slog::Never> + Send>;

/// Formats and filters an output separately so both outputs can share one worker.
fn output(
    writer: impl io::Write + Send + 'static,
    level: LogLevel,
    name: &'static str,
) -> OutputDrain {
    let decorator = slog_term::PlainSyncDecorator::new(writer);
    let failed = AtomicBool::new(false);
    let drain = slog_term::FullFormat::new(decorator)
        .use_custom_timestamp(|writer| write!(writer, "{}", jiff::Timestamp::now()))
        .use_custom_header_print(|timestamp, decorator, record, location| {
            slog_term::print_msg_header(timestamp, decorator, record, location)?;
            write!(decorator, " [component={}]", record.module())?;
            Ok(true)
        })
        .build()
        .filter_level(level.as_slog())
        .map_err(move |error| {
            if !failed.swap(true, Ordering::Relaxed) {
                let _ = writeln!(
                    io::stderr(),
                    "Failed to write Flotsync runtime log to {name}: {error}"
                );
            }
        })
        .ignore_res();
    Box::new(drain)
}
