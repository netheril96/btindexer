use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use bt_config::{
    ApiConfigResolved, ApiListeners, ConfigSource, LoadOutcome, ResolvedConfig, SysHostProbe,
    WebUiDir,
};

use crate::error::AppError;

#[derive(Debug, Clone, Default)]
pub(crate) struct CliEnv {
    pub(crate) btindexer_config: Option<OsString>,
    pub(crate) xdg_config_home: Option<OsString>,
    pub(crate) home: Option<OsString>,
    pub(crate) xdg_runtime_dir: Option<OsString>,
    pub(crate) system_config_path: Option<PathBuf>,
}

impl CliEnv {
    pub(crate) fn from_process() -> Self {
        Self {
            btindexer_config: std::env::var_os(bt_config::CONFIG_ENV_VAR),
            xdg_config_home: std::env::var_os("XDG_CONFIG_HOME"),
            home: std::env::var_os("HOME"),
            xdg_runtime_dir: std::env::var_os("XDG_RUNTIME_DIR"),
            system_config_path: Some(PathBuf::from(bt_config::SYSTEM_CONFIG_PATH)),
        }
    }

    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::default()
    }
}

pub(super) fn load_config(
    config_path: Option<&Path>,
    env: &CliEnv,
) -> Result<(LoadOutcome, ConfigSource), AppError> {
    let candidates = bt_config::default_config_candidates_with_system(
        env.xdg_config_home.as_deref(),
        env.home.as_deref(),
        env.system_config_path.as_deref(),
    );

    bt_config::load_with_default_paths_and_probe(
        config_path,
        env.btindexer_config.as_deref(),
        &candidates,
        &SysHostProbe::new(),
    )
    .map_err(AppError::from)
}

pub(super) fn log_config_source(source: &ConfigSource, info: bool) {
    match source {
        ConfigSource::Explicit(path) => {
            if info {
                tracing::info!(source = "explicit", path = %path.display(), "resolved configuration");
            } else {
                tracing::debug!(source = "explicit", path = %path.display(), "resolved configuration");
            }
        }
        ConfigSource::EnvVar(path) => {
            if info {
                tracing::info!(
                    source = "env",
                    env_var = bt_config::CONFIG_ENV_VAR,
                    path = %path.display(),
                    "resolved configuration"
                );
            } else {
                tracing::debug!(
                    source = "env",
                    env_var = bt_config::CONFIG_ENV_VAR,
                    path = %path.display(),
                    "resolved configuration"
                );
            }
        }
        ConfigSource::Discovered(path) => {
            if info {
                tracing::info!(source = "discovered", path = %path.display(), "resolved configuration");
            } else {
                tracing::debug!(source = "discovered", path = %path.display(), "resolved configuration");
            }
        }
        ConfigSource::BuiltinDefaults => {
            if info {
                tracing::info!(source = "builtin_defaults", "resolved configuration");
            } else {
                tracing::debug!(source = "builtin_defaults", "resolved configuration");
            }
        }
    }
}

pub(super) fn resolve_uds_socket_path(
    explicit_socket: Option<&Path>,
    api: &ApiConfigResolved,
    xdg_runtime_dir: Option<&OsStr>,
) -> Result<PathBuf, AppError> {
    if let Some(path) = explicit_socket {
        let raw = path.as_os_str();
        if raw.is_empty() || raw.as_encoded_bytes().contains(&0) {
            return Err(AppError::Usage(
                "--socket path must be non-empty and must not contain NUL bytes".to_owned(),
            ));
        }
        return Ok(path.to_path_buf());
    }

    if let ApiConfigResolved::Enabled {
        listeners: ApiListeners::UnixOnly(unix) | ApiListeners::Both { unix, .. },
        ..
    } = api
    {
        return Ok(unix.path.as_path().to_path_buf());
    }

    if let Some(dir) = xdg_runtime_dir
        && !dir.is_empty()
    {
        let dir_path = Path::new(dir);
        if dir_path.is_absolute() {
            return Ok(dir_path.join("btindexer").join("api.sock"));
        }
    }

    Err(AppError::Usage(
        "no Unix domain socket configured for online mode; pass `--socket <PATH>`, configure `api.listen_unix`, set an absolute `XDG_RUNTIME_DIR`, or pass `--offline`".to_owned(),
    ))
}

pub(super) fn resolve_web_ui_dir(
    cli_override: Option<&Path>,
    cfg: &ResolvedConfig,
) -> Result<Option<WebUiDir>, AppError> {
    match cli_override {
        Some(raw) => {
            if matches!(cfg.api, ApiConfigResolved::Disabled) {
                return Err(AppError::Usage(
                    "--web-ui-dir requires HTTP API to be enabled (api.disable_api is true)"
                        .to_owned(),
                ));
            }
            let validated =
                WebUiDir::from_cli_path(raw).map_err(|err| AppError::Usage(err.to_string()))?;
            bt_config::validate_web_ui_dir_no_storage_overlap(
                validated.as_path(),
                &cfg.storage,
                &cfg.dht,
                &cfg.api,
            )
            .map_err(|err| AppError::Usage(err.to_string()))?;
            Ok(Some(validated))
        }
        None => match &cfg.api {
            ApiConfigResolved::Enabled { web_ui_dir, .. } => Ok(web_ui_dir.clone()),
            ApiConfigResolved::Disabled => Ok(None),
        },
    }
}
