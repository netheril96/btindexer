//! `tracing` subscriber initialization routed strictly to `stderr`.

use bt_config::{LogLevel, LoggingConfigResolved};
use tracing::Level;

const fn to_tracing_level(level: LogLevel) -> Level {
    match level {
        LogLevel::Error => Level::ERROR,
        LogLevel::Warn => Level::WARN,
        LogLevel::Info => Level::INFO,
        LogLevel::Debug => Level::DEBUG,
        LogLevel::Trace => Level::TRACE,
    }
}

/// Initializes a global `tracing` subscriber writing exclusively to `stderr`.
///
/// Uses `.try_init()` so repeated calls across in-process tests are idempotent and never panic.
pub fn init_logging(cfg: &LoggingConfigResolved) {
    let builder = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(to_tracing_level(cfg.level));

    if cfg.json_format {
        let _ = builder.json().try_init();
    } else {
        let _ = builder.try_init();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_logging_is_idempotent_across_human_and_json_modes() {
        init_logging(&LoggingConfigResolved {
            level: LogLevel::Info,
            json_format: false,
        });
        init_logging(&LoggingConfigResolved {
            level: LogLevel::Debug,
            json_format: true,
        });
    }
}
