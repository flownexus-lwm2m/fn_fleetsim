// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! YAML configuration schema, defaults, path resolution, and validation.

use crate::backend::{DeviceMode, DeviceSpec};
use crate::error::FleetSimError;
use crate::faults::{FaultSpec, MAX_DURATION_SECONDS};
use openssl::asn1::Asn1Time;
use openssl::pkey::PKey;
use openssl::x509::X509;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

pub const DEFAULT_SERVER_URI: &str = "coap://127.0.0.1:5683";
pub const DEFAULT_CONTROL_ADDR: &str = "127.0.0.1:9100";
pub const DEFAULT_CONTROL_SOCK_LINK: &str = "logs/control.sock";
pub const DEFAULT_LOG_DIR: &str = "logs";
pub const DEFAULT_STATE_DIR: &str = "state";
pub const DEFAULT_LOG_MAX_BYTES: u64 = 10_485_760;
pub const DEFAULT_LOG_BACKUP_COUNT: usize = 5;
pub const DEFAULT_ONLINE_BINARY: &str = "firmware/zephyr-client/build/zephyr/zephyr.exe";
pub const DEFAULT_QUEUE_BINARY: &str = "firmware/zephyr-client/build-queue/zephyr/zephyr.exe";
pub const DEFAULT_DTLS_ONLINE_BINARY: &str = "firmware/zephyr-client/build-dtls/zephyr/zephyr.exe";
pub const DEFAULT_DTLS_QUEUE_BINARY: &str =
    "firmware/zephyr-client/build-dtls-queue/zephyr/zephyr.exe";
pub const DEFAULT_SHELL_PREFIX: &str = "sim";
pub const DEFAULT_ENDPOINT_PREFIX: &str = "sim";
pub const DEFAULT_SEED: u64 = 42;
pub const DEFAULT_ONLINE_COUNT: usize = 6;
pub const DEFAULT_QUEUE_COUNT: usize = 4;
pub const DTLS_CAP_MARKER: &[u8] = b"FN_FLEETSIM_CAP_DTLS=1";

/// Raw YAML target configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    pub server_uri: String,
    #[serde(default)]
    pub tls_server_name: Option<String>,
    #[serde(default)]
    pub binary: Option<PathBuf>,
    #[serde(default)]
    pub queue_binary: Option<PathBuf>,
}

/// Optional cohort grouping and tags.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CohortConfig {
    pub name: String,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub online_count: Option<usize>,
    #[serde(default)]
    pub queue_count: Option<usize>,
    #[serde(default)]
    pub endpoint_prefix: Option<String>,
    #[serde(default)]
    pub model_number: Option<String>,
    #[serde(default)]
    pub hw_version: Option<String>,
}

/// Rotating network churn configuration (`net down` / `net up`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChurnConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_churn_count")]
    pub count: usize,
    #[serde(default = "default_churn_interval")]
    pub interval_seconds: f64,
    #[serde(default = "default_churn_down")]
    pub down_seconds: f64,
}

impl Default for ChurnConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            count: default_churn_count(),
            interval_seconds: default_churn_interval(),
            down_seconds: default_churn_down(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNativeSimConfig {
    #[serde(default)]
    online_count: Option<usize>,
    #[serde(default)]
    queue_count: Option<usize>,
    #[serde(default = "default_endpoint_prefix")]
    endpoint_prefix: String,
    #[serde(default)]
    binary: Option<PathBuf>,
    #[serde(default)]
    queue_binary: Option<PathBuf>,
    #[serde(default = "default_shell_prefix")]
    shell_prefix: String,
    #[serde(default = "default_stagger_seconds")]
    stagger_seconds: f64,
    #[serde(default = "default_startup_concurrency")]
    startup_concurrency: usize,
    #[serde(default)]
    startup_rate_per_second: Option<f64>,
    #[serde(default = "default_queue_wakeup_seconds")]
    queue_wakeup_seconds: f64,
    #[serde(default)]
    churn: ChurnConfig,
}

impl Default for RawNativeSimConfig {
    fn default() -> Self {
        Self {
            online_count: None,
            queue_count: None,
            endpoint_prefix: default_endpoint_prefix(),
            binary: None,
            queue_binary: None,
            shell_prefix: default_shell_prefix(),
            stagger_seconds: default_stagger_seconds(),
            startup_concurrency: default_startup_concurrency(),
            startup_rate_per_second: None,
            queue_wakeup_seconds: default_queue_wakeup_seconds(),
            churn: ChurnConfig::default(),
        }
    }
}

/// Validated `native_sim` backend configuration with absolutized binary paths.
#[derive(Debug, Clone)]
pub struct NativeSimConfig {
    pub online_count: usize,
    pub queue_count: usize,
    pub endpoint_prefix: String,
    pub binary: PathBuf,
    pub queue_binary: PathBuf,
    pub binary_explicit: bool,
    pub queue_binary_explicit: bool,
    pub shell_prefix: String,
    pub stagger_seconds: f64,
    pub startup_concurrency: usize,
    pub startup_rate_per_second: Option<f64>,
    pub queue_wakeup_seconds: f64,
    pub churn: ChurnConfig,
}

impl NativeSimConfig {
    /// Path to the online (`U`) `native_sim` executable (already absolutized).
    pub fn resolved_binary(&self) -> PathBuf {
        self.binary.clone()
    }

    /// Path to the queue-mode (`UQ`) `native_sim` executable (already absolutized).
    pub fn resolved_queue_binary(&self) -> PathBuf {
        self.queue_binary.clone()
    }

    /// Spacing between consecutive endpoint launch starts.
    /// Uses `1 / startup_rate_per_second` when set, otherwise `stagger_seconds`.
    pub fn startup_spacing(&self) -> Duration {
        if let Some(rate) = self.startup_rate_per_second {
            Duration::from_secs_f64(1.0 / rate)
        } else {
            Duration::from_secs_f64(self.stagger_seconds)
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFleetConfig {
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    targets: Option<BTreeMap<String, TargetConfig>>,
    #[serde(default)]
    server_uri: Option<String>,
    #[serde(default)]
    tls_server_name: Option<String>,
    #[serde(default = "default_seed")]
    seed: u64,
    #[serde(default = "default_control_addr")]
    control_addr: String,
    #[serde(default)]
    control_socket: Option<PathBuf>,
    #[serde(default)]
    certs_dir: Option<PathBuf>,
    #[serde(default = "default_log_dir")]
    log_dir: PathBuf,
    #[serde(default = "default_state_dir")]
    state_dir: PathBuf,
    #[serde(default = "default_log_max_bytes")]
    log_max_bytes: u64,
    #[serde(default = "default_log_backup_count")]
    log_backup_count: usize,
    #[serde(default = "default_compress_rotated_logs")]
    compress_rotated_logs: bool,
    #[serde(default)]
    keep_runs: Option<usize>,
    #[serde(default)]
    max_log_dir_bytes: Option<u64>,
    #[serde(default = "default_udp_proxy")]
    udp_proxy: bool,
    #[serde(default = "default_telemetry_interval")]
    telemetry_interval_seconds: f64,
    #[serde(default = "default_status_interval")]
    status_interval_seconds: f64,
    #[serde(default)]
    cohorts: Vec<CohortConfig>,
    #[serde(default)]
    faults: Vec<FaultSpec>,
    #[serde(default)]
    native_sim: RawNativeSimConfig,
}

/// Validated, resolved fleet simulator configuration.
#[derive(Debug, Clone)]
pub struct FleetConfig {
    pub base_dir: PathBuf,
    pub target_name: String,
    pub server_uri: String,
    pub tls_server_name: Option<String>,
    pub seed: u64,
    pub control_addr: SocketAddr,
    pub control_socket: Option<PathBuf>,
    pub certs_dir: Option<PathBuf>,
    pub log_dir: PathBuf,
    pub state_dir: PathBuf,
    pub log_max_bytes: u64,
    pub log_backup_count: usize,
    pub compress_rotated_logs: bool,
    pub keep_runs: Option<usize>,
    pub max_log_dir_bytes: Option<u64>,
    pub udp_proxy: bool,
    pub telemetry_interval_seconds: f64,
    pub status_interval_seconds: f64,
    pub cohorts: Vec<CohortConfig>,
    pub faults: Vec<FaultSpec>,
    pub native_sim: NativeSimConfig,
}

/// Parsed LwM2M server URI components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedServerUri {
    pub scheme: String,
    pub host: String,
    pub port: u16,
}

impl FleetConfig {
    /// Load and validate configuration from a YAML file on disk.
    ///
    /// Relative paths (`log_dir`, `state_dir`, `certs_dir`, `control_socket`,
    /// `native_sim.binary`, `native_sim.queue_binary`) are resolved relative to
    /// the YAML file's parent directory and absolutized.
    pub fn load(path: &Path, target_override: Option<&str>) -> Result<Self, FleetSimError> {
        let content =
            std::fs::read_to_string(path).map_err(|source| FleetSimError::ConfigRead {
                path: path.to_path_buf(),
                source,
            })?;
        let abs_config = absolutize_from_cwd(path)?;
        let base_dir = abs_config
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        Self::from_yaml_str_with_base(&content, target_override, &base_dir)
    }

    /// Parse and validate configuration from a YAML string, resolving relative paths
    /// against the current working directory.
    pub fn from_yaml_str(yaml: &str, target_override: Option<&str>) -> Result<Self, FleetSimError> {
        let cwd = std::env::current_dir()?;
        Self::from_yaml_str_with_base(yaml, target_override, &cwd)
    }

    /// Parse and validate configuration from a YAML string, resolving relative paths
    /// against `base_dir`.
    pub fn from_yaml_str_with_base(
        yaml: &str,
        target_override: Option<&str>,
        base_dir: &Path,
    ) -> Result<Self, FleetSimError> {
        let raw: RawFleetConfig = serde_yaml::from_str(yaml)
            .map_err(|e| FleetSimError::Config(format!("failed to parse YAML: {e}")))?;
        Self::from_raw(raw, target_override, base_dir)
    }

    fn from_raw(
        raw: RawFleetConfig,
        target_override: Option<&str>,
        base_dir: &Path,
    ) -> Result<Self, FleetSimError> {
        let resolved_target = resolve_target(&raw, target_override)?;
        let parsed_uri = parse_server_uri(&resolved_target.server_uri)?;
        let tls_server_name = resolved_target
            .tls_server_name
            .or_else(|| raw.tls_server_name.clone())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        validate_coaps_policy(
            &resolved_target.server_uri,
            &parsed_uri,
            raw.certs_dir.as_ref(),
            tls_server_name.as_deref(),
        )?;

        let control_addr: SocketAddr = raw.control_addr.parse().map_err(|e| {
            FleetSimError::Config(format!("invalid control_addr '{}': {e}", raw.control_addr))
        })?;

        if raw.log_dir.as_os_str().is_empty() {
            return Err(FleetSimError::Config("log_dir must not be empty".into()));
        }
        if raw.state_dir.as_os_str().is_empty() {
            return Err(FleetSimError::Config("state_dir must not be empty".into()));
        }
        if raw.log_max_bytes == 0 {
            return Err(FleetSimError::Config("log_max_bytes must be >= 1".into()));
        }
        if raw.keep_runs == Some(0) {
            return Err(FleetSimError::Config("keep_runs must be >= 1".into()));
        }
        if raw.max_log_dir_bytes == Some(0) {
            return Err(FleetSimError::Config(
                "max_log_dir_bytes must be >= 1".into(),
            ));
        }
        if !raw.telemetry_interval_seconds.is_finite() || raw.telemetry_interval_seconds < 0.0 {
            return Err(FleetSimError::Config(
                "telemetry_interval_seconds must be >= 0".into(),
            ));
        }
        if !raw.status_interval_seconds.is_finite() || raw.status_interval_seconds < 0.1 {
            return Err(FleetSimError::Config(
                "status_interval_seconds must be >= 0.1".into(),
            ));
        }

        let ns = &raw.native_sim;
        if ns.endpoint_prefix.trim().is_empty() {
            return Err(FleetSimError::Config(
                "native_sim.endpoint_prefix must be non-empty".into(),
            ));
        }
        if ns.shell_prefix.trim().is_empty() {
            return Err(FleetSimError::Config(
                "native_sim.shell_prefix must be non-empty".into(),
            ));
        }
        if !ns.stagger_seconds.is_finite()
            || ns.stagger_seconds < 0.0
            || ns.stagger_seconds > MAX_DURATION_SECONDS
        {
            return Err(FleetSimError::Config(format!(
                "native_sim.stagger_seconds must be >= 0 and <= {MAX_DURATION_SECONDS}"
            )));
        }
        if ns.startup_concurrency == 0 {
            return Err(FleetSimError::Config(
                "native_sim.startup_concurrency must be >= 1".into(),
            ));
        }
        if let Some(rate) = ns.startup_rate_per_second {
            let spacing = 1.0 / rate;
            if !rate.is_finite()
                || rate <= 0.0
                || !spacing.is_finite()
                || spacing > MAX_DURATION_SECONDS
                || Duration::try_from_secs_f64(spacing).is_err()
            {
                return Err(FleetSimError::Config(format!(
                    "native_sim.startup_rate_per_second must be finite and produce a spacing <= {MAX_DURATION_SECONDS}s"
                )));
            }
        }
        if !ns.queue_wakeup_seconds.is_finite() || ns.queue_wakeup_seconds < 0.0 {
            return Err(FleetSimError::Config(
                "native_sim.queue_wakeup_seconds must be >= 0".into(),
            ));
        }
        if ns.churn.enabled {
            if !ns.churn.interval_seconds.is_finite() || ns.churn.interval_seconds <= 0.0 {
                return Err(FleetSimError::Config(
                    "native_sim.churn.interval_seconds must be > 0 when enabled".into(),
                ));
            }
            if !ns.churn.down_seconds.is_finite() || ns.churn.down_seconds <= 0.0 {
                return Err(FleetSimError::Config(
                    "native_sim.churn.down_seconds must be > 0 when enabled".into(),
                ));
            }
        }

        let mut seen_cohorts = HashSet::new();
        for cohort in &raw.cohorts {
            if cohort.name.trim().is_empty() {
                return Err(FleetSimError::Config(
                    "cohort name must be non-empty".into(),
                ));
            }
            if !seen_cohorts.insert(cohort.name.clone()) {
                return Err(FleetSimError::Config(format!(
                    "duplicate cohort name '{}'",
                    cohort.name
                )));
            }
            if let Some(prefix) = &cohort.endpoint_prefix {
                if prefix.trim().is_empty() {
                    return Err(FleetSimError::Config(format!(
                        "cohort '{}' endpoint_prefix must be non-empty",
                        cohort.name
                    )));
                }
            }
            if let Some(model) = &cohort.model_number {
                if model.trim().is_empty()
                    || model.len() > 63
                    || model.chars().any(char::is_control)
                {
                    return Err(FleetSimError::Config(format!(
                        "cohort '{}' model_number must be 1..=63 printable characters",
                        cohort.name
                    )));
                }
            }
            if let Some(hw) = &cohort.hw_version {
                if hw.trim().is_empty() || hw.len() > 31 || hw.chars().any(char::is_control) {
                    return Err(FleetSimError::Config(format!(
                        "cohort '{}' hw_version must be 1..=31 printable characters",
                        cohort.name
                    )));
                }
            }
        }

        let global_counts_explicit = ns.online_count.is_some() || ns.queue_count.is_some();
        let cohorts_with_counts = raw
            .cohorts
            .iter()
            .filter(|c| c.online_count.is_some() || c.queue_count.is_some())
            .count();
        let cohorts_without_counts = raw.cohorts.len() - cohorts_with_counts;

        if !raw.cohorts.is_empty() && cohorts_with_counts > 0 {
            if cohorts_without_counts == 0 && global_counts_explicit {
                return Err(FleetSimError::Config(
                    "cannot set both native_sim.online_count/queue_count and explicit counts on every cohort; remove one to avoid ambiguity".into(),
                ));
            }
            if cohorts_without_counts > 0 && !global_counts_explicit {
                return Err(FleetSimError::Config(
                    "some cohorts set explicit counts while others omit them and native_sim.online_count/queue_count are not set".into(),
                ));
            }
        }

        let resolved_online_count = if cohorts_with_counts > 0 && cohorts_without_counts == 0 {
            0
        } else {
            ns.online_count.unwrap_or(DEFAULT_ONLINE_COUNT)
        };
        let resolved_queue_count = if cohorts_with_counts > 0 && cohorts_without_counts == 0 {
            0
        } else {
            ns.queue_count.unwrap_or(DEFAULT_QUEUE_COUNT)
        };

        let abs_base = absolutize_from_cwd(base_dir)?;
        let log_dir = resolve_path(&abs_base, &raw.log_dir);
        let state_dir = resolve_path(&abs_base, &raw.state_dir);
        let control_socket = raw
            .control_socket
            .as_deref()
            .map(|p| resolve_path(&abs_base, p));
        let certs_dir = raw.certs_dir.as_deref().map(|p| resolve_path(&abs_base, p));

        // B26: Target-level binary overrides native_sim.binary; otherwise pick default by scheme.
        let explicit_online_bin = resolved_target.binary.or_else(|| ns.binary.clone());
        let explicit_queue_bin = resolved_target
            .queue_binary
            .or_else(|| ns.queue_binary.clone());
        let binary_explicit = explicit_online_bin.is_some();
        let queue_binary_explicit = explicit_queue_bin.is_some();

        let default_online = default_binary_for_scheme(&parsed_uri.scheme, false);
        let default_queue = default_binary_for_scheme(&parsed_uri.scheme, true);
        let binary = resolve_path(
            &abs_base,
            explicit_online_bin
                .as_deref()
                .unwrap_or_else(|| Path::new(default_online)),
        );
        let queue_binary = resolve_path(
            &abs_base,
            explicit_queue_bin
                .as_deref()
                .unwrap_or_else(|| Path::new(default_queue)),
        );

        let has_tick_clock = raw.telemetry_interval_seconds > 0.0 || ns.queue_wakeup_seconds > 0.0;
        let mut seen_fault_ids = HashSet::new();
        for fault in &raw.faults {
            fault.validate()?;
            // B52: Network faults require udp_proxy: true.
            if !raw.udp_proxy && fault.kind.requires_udp_proxy() {
                return Err(FleetSimError::Config(format!(
                    "network fault '{}' requires udp_proxy: true",
                    fault.kind.kind_name()
                )));
            }
            if !has_tick_clock && (fault.start_tick.is_some() || fault.duration_ticks.is_some()) {
                return Err(FleetSimError::Config(
                    "tick-scheduled faults require telemetry_interval_seconds > 0 or native_sim.queue_wakeup_seconds > 0".into(),
                ));
            }
            if let Some(ref id) = fault.id {
                if !seen_fault_ids.insert(id.clone()) {
                    return Err(FleetSimError::Config(format!(
                        "duplicate fault id '{id}' in configuration"
                    )));
                }
            }
        }

        let config = Self {
            base_dir: abs_base,
            target_name: resolved_target.name,
            server_uri: resolved_target.server_uri,
            tls_server_name,
            seed: raw.seed,
            control_addr,
            control_socket,
            certs_dir,
            log_dir,
            state_dir,
            log_max_bytes: raw.log_max_bytes,
            log_backup_count: raw.log_backup_count,
            compress_rotated_logs: raw.compress_rotated_logs,
            keep_runs: raw.keep_runs,
            max_log_dir_bytes: raw.max_log_dir_bytes,
            udp_proxy: raw.udp_proxy,
            telemetry_interval_seconds: raw.telemetry_interval_seconds,
            status_interval_seconds: raw.status_interval_seconds,
            cohorts: raw.cohorts,
            faults: raw.faults,
            native_sim: NativeSimConfig {
                online_count: resolved_online_count,
                queue_count: resolved_queue_count,
                endpoint_prefix: ns.endpoint_prefix.clone(),
                binary,
                queue_binary,
                binary_explicit,
                queue_binary_explicit,
                shell_prefix: ns.shell_prefix.clone(),
                stagger_seconds: ns.stagger_seconds,
                startup_concurrency: ns.startup_concurrency,
                startup_rate_per_second: ns.startup_rate_per_second,
                queue_wakeup_seconds: ns.queue_wakeup_seconds,
                churn: ns.churn.clone(),
            },
        };

        config.validate_specs()?;
        Ok(config)
    }

    /// Apply CLI runtime overrides (`--server`, `--online`, `--queue`) and re-validate.
    ///
    /// - B26: Updates default DTLS vs plain binaries when `--server` changes the scheme
    ///   and binaries were not explicitly set in YAML.
    /// - B28: `--online N` preserves configured `UQ` count, and `--queue M` preserves `U`.
    pub fn apply_overrides(
        &mut self,
        server: Option<&str>,
        online: Option<usize>,
        queue: Option<usize>,
    ) -> Result<(), FleetSimError> {
        if let Some(uri) = server {
            let parsed = parse_server_uri(uri)?;
            validate_coaps_policy(
                uri,
                &parsed,
                self.certs_dir.as_ref(),
                self.tls_server_name.as_deref(),
            )?;
            self.server_uri = uri.trim().to_string();
            if !self.native_sim.binary_explicit {
                self.native_sim.binary = resolve_path(
                    &self.base_dir,
                    Path::new(default_binary_for_scheme(&parsed.scheme, false)),
                );
            }
            if !self.native_sim.queue_binary_explicit {
                self.native_sim.queue_binary = resolve_path(
                    &self.base_dir,
                    Path::new(default_binary_for_scheme(&parsed.scheme, true)),
                );
            }
        }
        if online.is_some() || queue.is_some() {
            let (cur_u, cur_uq) = self.endpoint_counts();
            let new_u = online.unwrap_or(cur_u);
            let new_uq = queue.unwrap_or(cur_uq);
            for cohort in &mut self.cohorts {
                cohort.online_count = None;
                cohort.queue_count = None;
            }
            self.native_sim.online_count = new_u;
            self.native_sim.queue_count = new_uq;
        }
        self.validate_specs()
    }

    /// Validate that generated endpoint specs are non-empty, unique, and contain valid names.
    pub fn validate_specs(&self) -> Result<(), FleetSimError> {
        let specs = self.build_device_specs();
        if specs.is_empty() {
            return Err(FleetSimError::Config(
                "at least one simulated endpoint must be configured".into(),
            ));
        }

        let mut seen = HashSet::with_capacity(specs.len());
        for spec in &specs {
            validate_endpoint_name(&spec.endpoint)?;
            if !seen.insert(spec.endpoint.as_str()) {
                return Err(FleetSimError::Config(format!(
                    "duplicate endpoint name '{}' (check cohort endpoint_prefix settings)",
                    spec.endpoint
                )));
            }
        }
        Ok(())
    }

    /// Verify that required `native_sim` binaries exist, are executable, and support DTLS
    /// when `coaps://` is configured (B26).
    pub fn validate_binaries(&self) -> Result<(), FleetSimError> {
        let parsed = self.parsed_server_uri()?;
        let need_dtls = parsed.scheme == "coaps";
        let (u_count, uq_count) = self.endpoint_counts();
        let mut errors = Vec::new();
        if u_count > 0 {
            if let Err(msg) = check_executable(&self.native_sim.binary, "online (U)", need_dtls) {
                errors.push(msg);
            }
        }
        if uq_count > 0 {
            if let Err(msg) =
                check_executable(&self.native_sim.queue_binary, "queue (UQ)", need_dtls)
            {
                errors.push(msg);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(FleetSimError::Prerequisite(errors.join("; ")))
        }
    }

    /// When using `coaps://`, verify per-endpoint X.509 PEM credentials exist, parse cleanly,
    /// are not expired, and that `device.key` matches the leaf certificate in `device-chain.pem` (B27).
    pub fn validate_certs(&self) -> Result<(), FleetSimError> {
        let parsed = self.parsed_server_uri()?;
        if parsed.scheme != "coaps" {
            return Ok(());
        }
        let certs_dir = self
            .certs_dir
            .as_ref()
            .ok_or_else(|| FleetSimError::Config("coaps:// requires certs_dir".into()))?;
        let now = Asn1Time::days_from_now(0).map_err(|e| {
            FleetSimError::Config(format!("failed to obtain current ASN.1 time: {e}"))
        })?;

        let mut errors = Vec::new();
        for spec in self.build_device_specs() {
            let ep_dir = certs_dir.join(&spec.endpoint);
            if let Err(msg) = validate_endpoint_certs(&ep_dir, &now) {
                errors.push(format!("{}: {msg}", spec.endpoint));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(FleetSimError::Prerequisite(format!(
                "DTLS certificate validation failed: {}",
                errors.join("; ")
            )))
        }
    }

    /// Parse the configured `server_uri` into scheme, host, and port.
    pub fn parsed_server_uri(&self) -> Result<ParsedServerUri, FleetSimError> {
        parse_server_uri(&self.server_uri)
    }

    /// Deterministically expand cohorts and `native_sim` counts into device specs.
    pub fn build_device_specs(&self) -> Vec<DeviceSpec> {
        let mut rng = StdRng::seed_from_u64(self.seed);
        let mut specs = Vec::new();
        let mut global_idx: usize = 0;

        if self.cohorts.is_empty() {
            for i in 1..=self.native_sim.online_count {
                specs.push(make_spec(
                    format!("{}-{i:02}", self.native_sim.endpoint_prefix),
                    DeviceMode::U,
                    "default".to_string(),
                    BTreeMap::new(),
                    None,
                    None,
                    global_idx,
                    &mut rng,
                ));
                global_idx += 1;
            }
            for i in 1..=self.native_sim.queue_count {
                specs.push(make_spec(
                    format!("{}-q{i:02}", self.native_sim.endpoint_prefix),
                    DeviceMode::UQ,
                    "default".to_string(),
                    BTreeMap::new(),
                    None,
                    None,
                    global_idx,
                    &mut rng,
                ));
                global_idx += 1;
            }
            return specs;
        }

        let mut implicit_cohorts = Vec::new();
        for cohort in &self.cohorts {
            if cohort.online_count.is_some() || cohort.queue_count.is_some() {
                let prefix = cohort.endpoint_prefix.clone().unwrap_or_else(|| {
                    format!("{}-{}", self.native_sim.endpoint_prefix, cohort.name)
                });
                for i in 1..=cohort.online_count.unwrap_or(0) {
                    specs.push(make_spec(
                        format!("{prefix}-{i:02}"),
                        DeviceMode::U,
                        cohort.name.clone(),
                        cohort.tags.clone(),
                        cohort.model_number.clone(),
                        cohort.hw_version.clone(),
                        global_idx,
                        &mut rng,
                    ));
                    global_idx += 1;
                }
                for i in 1..=cohort.queue_count.unwrap_or(0) {
                    specs.push(make_spec(
                        format!("{prefix}-q{i:02}"),
                        DeviceMode::UQ,
                        cohort.name.clone(),
                        cohort.tags.clone(),
                        cohort.model_number.clone(),
                        cohort.hw_version.clone(),
                        global_idx,
                        &mut rng,
                    ));
                    global_idx += 1;
                }
            } else {
                implicit_cohorts.push(cohort);
            }
        }

        if !implicit_cohorts.is_empty() {
            let num_cohorts = implicit_cohorts.len();
            for i in 0..self.native_sim.online_count {
                let cohort = implicit_cohorts[i % num_cohorts];
                let num = i + 1;
                let prefix = cohort
                    .endpoint_prefix
                    .as_deref()
                    .unwrap_or(&self.native_sim.endpoint_prefix);
                specs.push(make_spec(
                    format!("{prefix}-{num:02}"),
                    DeviceMode::U,
                    cohort.name.clone(),
                    cohort.tags.clone(),
                    cohort.model_number.clone(),
                    cohort.hw_version.clone(),
                    global_idx,
                    &mut rng,
                ));
                global_idx += 1;
            }
            for i in 0..self.native_sim.queue_count {
                let cohort = implicit_cohorts[i % num_cohorts];
                let num = i + 1;
                let prefix = cohort
                    .endpoint_prefix
                    .as_deref()
                    .unwrap_or(&self.native_sim.endpoint_prefix);
                specs.push(make_spec(
                    format!("{prefix}-q{num:02}"),
                    DeviceMode::UQ,
                    cohort.name.clone(),
                    cohort.tags.clone(),
                    cohort.model_number.clone(),
                    cohort.hw_version.clone(),
                    global_idx,
                    &mut rng,
                ));
                global_idx += 1;
            }
        }

        specs
    }

    /// Count of online (`U`) and queue-mode (`UQ`) endpoints.
    pub fn endpoint_counts(&self) -> (usize, usize) {
        let specs = self.build_device_specs();
        let u = specs.iter().filter(|s| s.mode == DeviceMode::U).count();
        let uq = specs.iter().filter(|s| s.mode == DeviceMode::UQ).count();
        (u, uq)
    }

    /// Fixed-rate fleet tick period used by tick-scheduled faults (`start_tick` / `duration_ticks`).
    /// Uses `telemetry_interval_seconds` when enabled, otherwise `native_sim.queue_wakeup_seconds`.
    pub fn fleet_tick_period(&self) -> Option<Duration> {
        if self.telemetry_interval_seconds > 0.0 {
            Some(Duration::from_secs_f64(self.telemetry_interval_seconds))
        } else if self.native_sim.queue_wakeup_seconds > 0.0 {
            Some(Duration::from_secs_f64(
                self.native_sim.queue_wakeup_seconds,
            ))
        } else {
            None
        }
    }
}

/// Default short Unix domain socket path under `$XDG_RUNTIME_DIR` (B30),
/// falling back to `/tmp/fn_fleetsim-<uid>/<run_id>-<pid>-<seq>.sock`.
pub fn default_control_socket_path(run_id: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};

    static SOCK_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SOCK_SEQ.fetch_add(1, Ordering::Relaxed);
    let filename = format!("{run_id}-{}-{seq}.sock", std::process::id());
    if let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        if !runtime_dir.is_empty() {
            return PathBuf::from(runtime_dir)
                .join("fn_fleetsim")
                .join(filename);
        }
    }
    let uid = unsafe { libc::geteuid() };
    PathBuf::from(format!("/tmp/fn_fleetsim-{uid}")).join(filename)
}

fn default_binary_for_scheme(scheme: &str, queue: bool) -> &'static str {
    match (scheme == "coaps", queue) {
        (true, false) => DEFAULT_DTLS_ONLINE_BINARY,
        (true, true) => DEFAULT_DTLS_QUEUE_BINARY,
        (false, false) => DEFAULT_ONLINE_BINARY,
        (false, true) => DEFAULT_QUEUE_BINARY,
    }
}

fn validate_coaps_policy(
    server_uri: &str,
    parsed: &ParsedServerUri,
    certs_dir: Option<&PathBuf>,
    tls_server_name: Option<&str>,
) -> Result<(), FleetSimError> {
    if parsed.scheme != "coaps" {
        return Ok(());
    }
    if certs_dir.is_none() {
        return Err(FleetSimError::Config(format!(
            "server_uri '{server_uri}' uses coaps://, which requires certs_dir to be configured"
        )));
    }
    if parsed.host.parse::<IpAddr>().is_ok() && tls_server_name.is_none() {
        return Err(FleetSimError::Config(format!(
            "server_uri '{server_uri}' uses coaps:// with an IP address; use a hostname or set tls_server_name for DTLS server certificate verification"
        )));
    }
    Ok(())
}

fn validate_endpoint_certs(ep_dir: &Path, now: &Asn1Time) -> Result<(), String> {
    let ca_path = ep_dir.join("ca-root.pem");
    let chain_path = ep_dir.join("device-chain.pem");
    let key_path = ep_dir.join("device.key");

    let ca_bytes = std::fs::read(&ca_path)
        .map_err(|_| format!("missing or unreadable {}", ca_path.display()))?;
    let ca_certs = X509::stack_from_pem(&ca_bytes)
        .map_err(|e| format!("invalid PEM in {}: {e}", ca_path.display()))?;
    if ca_certs.is_empty() {
        return Err(format!("no certificates found in {}", ca_path.display()));
    }
    for cert in &ca_certs {
        check_cert_validity(cert, now, &ca_path)?;
    }

    let chain_bytes = std::fs::read(&chain_path)
        .map_err(|_| format!("missing or unreadable {}", chain_path.display()))?;
    let chain_certs = X509::stack_from_pem(&chain_bytes)
        .map_err(|e| format!("invalid PEM in {}: {e}", chain_path.display()))?;
    if chain_certs.is_empty() {
        return Err(format!("no certificates found in {}", chain_path.display()));
    }
    let leaf = &chain_certs[0];
    check_cert_validity(leaf, now, &chain_path)?;

    let key_bytes = std::fs::read(&key_path)
        .map_err(|_| format!("missing or unreadable {}", key_path.display()))?;
    let priv_key = PKey::private_key_from_pem(&key_bytes)
        .map_err(|e| format!("invalid private key PEM in {}: {e}", key_path.display()))?;

    let leaf_pub = leaf.public_key().map_err(|e| {
        format!(
            "failed to extract public key from {}: {e}",
            chain_path.display()
        )
    })?;
    if !leaf_pub.public_eq(&priv_key) {
        return Err(format!(
            "private key {} does not match leaf certificate {}",
            key_path.display(),
            chain_path.display()
        ));
    }

    Ok(())
}

fn check_cert_validity(cert: &X509, now: &Asn1Time, path: &Path) -> Result<(), String> {
    if cert.not_after() < now {
        return Err(format!("certificate {} is expired", path.display()));
    }
    if cert.not_before() > now {
        return Err(format!("certificate {} is not yet valid", path.display()));
    }
    Ok(())
}

fn validate_endpoint_name(name: &str) -> Result<(), FleetSimError> {
    if name.is_empty() {
        return Err(FleetSimError::Config(
            "endpoint name must not be empty".into(),
        ));
    }
    if name
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '/')
    {
        return Err(FleetSimError::Config(format!(
            "invalid endpoint name '{name}': must not contain whitespace, control characters, or '/'"
        )));
    }
    Ok(())
}

fn check_executable(path: &Path, label: &str, need_dtls: bool) -> Result<(), String> {
    if !path.is_file() {
        return Err(format!("{label} binary not found: {}", path.display()));
    }
    let meta = std::fs::metadata(path)
        .map_err(|e| format!("cannot stat {label} binary {}: {e}", path.display()))?;
    if meta.permissions().mode() & 0o111 == 0 {
        return Err(format!(
            "{label} binary is not executable: {}",
            path.display()
        ));
    }
    if need_dtls {
        let bytes = std::fs::read(path)
            .map_err(|e| format!("cannot read {label} binary {}: {e}", path.display()))?;
        let has_dtls = bytes
            .windows(DTLS_CAP_MARKER.len())
            .any(|w| w == DTLS_CAP_MARKER);
        if !has_dtls {
            return Err(format!(
                "{label} binary {} does not advertise DTLS support (missing {}); build with overlay-dtls.conf or set target binary",
                path.display(),
                String::from_utf8_lossy(DTLS_CAP_MARKER)
            ));
        }
    }
    Ok(())
}

fn absolutize_from_cwd(path: &Path) -> Result<PathBuf, FleetSimError> {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(normalize_path(&joined))
}

fn resolve_path(abs_base: &Path, path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        abs_base.join(path)
    };
    normalize_path(&joined)
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn make_spec(
    endpoint: String,
    mode: DeviceMode,
    cohort: String,
    tags: BTreeMap<String, String>,
    model_number: Option<String>,
    hw_version: Option<String>,
    idx: usize,
    rng: &mut StdRng,
) -> DeviceSpec {
    let phase = rng.gen_range(0.0..std::f64::consts::TAU);
    let seed = rng.gen::<u32>().max(1);
    let rng_skip = (((idx * 16) % 1024) + 1) as u32;
    DeviceSpec {
        endpoint,
        mode,
        cohort,
        tags,
        model_number,
        hw_version,
        seed,
        rng_skip,
        phase,
    }
}

struct ResolvedTarget {
    name: String,
    server_uri: String,
    tls_server_name: Option<String>,
    binary: Option<PathBuf>,
    queue_binary: Option<PathBuf>,
}

fn resolve_target(
    raw: &RawFleetConfig,
    target_override: Option<&str>,
) -> Result<ResolvedTarget, FleetSimError> {
    if let Some(targets) = &raw.targets {
        if targets.is_empty() {
            return Err(FleetSimError::Config("targets must not be empty".into()));
        }
        let selected = target_override
            .map(str::to_string)
            .or_else(|| raw.target.clone())
            .ok_or_else(|| {
                FleetSimError::Config("target must be specified when targets map is defined".into())
            })?;
        let target_cfg = targets.get(&selected).ok_or_else(|| {
            let available: Vec<&str> = targets.keys().map(String::as_str).collect();
            FleetSimError::Config(format!(
                "unknown target '{}' (available: {})",
                selected,
                available.join(", ")
            ))
        })?;
        Ok(ResolvedTarget {
            name: selected,
            server_uri: target_cfg.server_uri.clone(),
            tls_server_name: target_cfg.tls_server_name.clone(),
            binary: target_cfg.binary.clone(),
            queue_binary: target_cfg.queue_binary.clone(),
        })
    } else if let Some(selected) = target_override {
        Err(FleetSimError::Config(format!(
            "unknown target '{selected}' (no targets defined in config)"
        )))
    } else {
        let uri = raw
            .server_uri
            .clone()
            .unwrap_or_else(|| DEFAULT_SERVER_URI.to_string());
        Ok(ResolvedTarget {
            name: "default".to_string(),
            server_uri: uri,
            tls_server_name: None,
            binary: None,
            queue_binary: None,
        })
    }
}

/// Validate and parse a `coap://` or `coaps://` URI into scheme, host, and port.
pub fn parse_server_uri(uri: &str) -> Result<ParsedServerUri, FleetSimError> {
    let trimmed = uri.trim();
    let (scheme, rest) = trimmed.split_once("://").ok_or_else(|| {
        FleetSimError::Config(format!(
            "server_uri '{uri}' must include the coap:// or coaps:// scheme"
        ))
    })?;

    if scheme != "coap" && scheme != "coaps" {
        return Err(FleetSimError::Config(format!(
            "server_uri '{uri}' must use the coap:// or coaps:// scheme"
        )));
    }

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err(FleetSimError::Config(format!(
            "server_uri '{uri}' must include a hostname"
        )));
    }

    let default_port = if scheme == "coaps" { 5684 } else { 5683 };

    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (h, after) = bracketed.split_once(']').ok_or_else(|| {
            FleetSimError::Config(format!("server_uri '{uri}' has malformed IPv6 host"))
        })?;
        let port = if let Some(p_str) = after.strip_prefix(':') {
            parse_port(p_str, uri)?
        } else if after.is_empty() {
            default_port
        } else {
            return Err(FleetSimError::Config(format!(
                "server_uri '{uri}' has unexpected trailing characters"
            )));
        };
        (h.to_string(), port)
    } else if let Some((h, p_str)) = authority.rsplit_once(':') {
        if h.is_empty() {
            return Err(FleetSimError::Config(format!(
                "server_uri '{uri}' must include a hostname"
            )));
        }
        (h.to_string(), parse_port(p_str, uri)?)
    } else {
        (authority.to_string(), default_port)
    };

    if host.is_empty() {
        return Err(FleetSimError::Config(format!(
            "server_uri '{uri}' must include a hostname"
        )));
    }

    Ok(ParsedServerUri {
        scheme: scheme.to_string(),
        host,
        port,
    })
}

/// Parse a human-friendly duration string like `60`, `60s`, `5m`, `2h`, `500ms`.
pub fn parse_duration_arg(input: &str) -> Result<Duration, FleetSimError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(FleetSimError::Config("duration must not be empty".into()));
    }
    let (num_str, multiplier) = if let Some(v) = s.strip_suffix("ms") {
        (v, 0.001)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1.0)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60.0)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3600.0)
    } else {
        (s, 1.0)
    };

    let val: f64 = num_str
        .trim()
        .parse()
        .map_err(|_| FleetSimError::Config(format!("invalid duration '{input}'")))?;
    let secs = val * multiplier;
    if !secs.is_finite() || secs <= 0.0 || secs > MAX_DURATION_SECONDS {
        return Err(FleetSimError::Config(format!(
            "duration '{input}' must be finite, > 0, and <= {MAX_DURATION_SECONDS}s (365 days)"
        )));
    }
    Duration::try_from_secs_f64(secs)
        .map_err(|_| FleetSimError::Config(format!("invalid duration '{input}'")))
}

fn parse_port(p_str: &str, uri: &str) -> Result<u16, FleetSimError> {
    let port: u16 = p_str.parse().map_err(|_| {
        FleetSimError::Config(format!("server_uri '{uri}' has invalid port '{p_str}'"))
    })?;
    if port == 0 {
        return Err(FleetSimError::Config(format!(
            "server_uri '{uri}' port must be between 1 and 65535"
        )));
    }
    Ok(port)
}

fn default_seed() -> u64 {
    DEFAULT_SEED
}
fn default_control_addr() -> String {
    DEFAULT_CONTROL_ADDR.to_string()
}
fn default_log_dir() -> PathBuf {
    PathBuf::from(DEFAULT_LOG_DIR)
}
fn default_state_dir() -> PathBuf {
    PathBuf::from(DEFAULT_STATE_DIR)
}
fn default_log_max_bytes() -> u64 {
    DEFAULT_LOG_MAX_BYTES
}
fn default_log_backup_count() -> usize {
    DEFAULT_LOG_BACKUP_COUNT
}
fn default_compress_rotated_logs() -> bool {
    true
}
fn default_udp_proxy() -> bool {
    true
}
fn default_telemetry_interval() -> f64 {
    30.0
}
fn default_status_interval() -> f64 {
    60.0
}
fn default_endpoint_prefix() -> String {
    DEFAULT_ENDPOINT_PREFIX.to_string()
}
fn default_shell_prefix() -> String {
    DEFAULT_SHELL_PREFIX.to_string()
}
fn default_stagger_seconds() -> f64 {
    0.2
}
fn default_startup_concurrency() -> usize {
    16
}
fn default_queue_wakeup_seconds() -> f64 {
    120.0
}
fn default_churn_count() -> usize {
    2
}
fn default_churn_interval() -> f64 {
    120.0
}
fn default_churn_down() -> f64 {
    30.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_config_with_defaults() {
        let cfg = FleetConfig::from_yaml_str("{}", None).expect("minimal config");
        assert_eq!(cfg.target_name, "default");
        assert_eq!(cfg.server_uri, DEFAULT_SERVER_URI);
        assert_eq!(cfg.seed, DEFAULT_SEED);
        assert_eq!(cfg.control_addr.to_string(), DEFAULT_CONTROL_ADDR);
        assert!(cfg.compress_rotated_logs);
        assert!(cfg.log_dir.is_absolute());
        assert!(cfg.state_dir.is_absolute());
        assert!(cfg.native_sim.binary.is_absolute());
        assert_eq!(cfg.native_sim.shell_prefix, "sim");
        assert_eq!(cfg.endpoint_counts(), (6, 4));
    }

    #[test]
    fn parses_demo_yaml_resolving_paths_relative_to_config_file() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let demo = repo_root.join("examples/demo.yaml");
        let local = FleetConfig::load(&demo, Some("local")).expect("local target");
        assert_eq!(local.target_name, "local");
        assert_eq!(local.server_uri, "coap://127.0.0.1:5683");
        assert_eq!(local.endpoint_counts(), (6, 4));
        assert_eq!(local.log_dir, repo_root.join("logs"));
        assert_eq!(local.state_dir, repo_root.join("state"));
        assert_eq!(
            local.native_sim.binary,
            repo_root.join("firmware/zephyr-client/build/zephyr/zephyr.exe")
        );

        let fn_target = FleetConfig::load(&demo, Some("flownexus")).expect("flownexus target");
        assert_eq!(fn_target.target_name, "flownexus");
    }

    #[test]
    fn deterministic_specs_with_same_seed_and_unique_per_endpoint_seeds() {
        let yaml = r#"
seed: 12345
cohorts:
  - name: alpha
    tags: { site: eu }
  - name: beta
    tags: { site: us }
native_sim:
  online_count: 4
  queue_count: 2
"#;
        let cfg1 = FleetConfig::from_yaml_str(yaml, None).unwrap();
        let cfg2 = FleetConfig::from_yaml_str(yaml, None).unwrap();
        let specs1 = cfg1.build_device_specs();
        let specs2 = cfg2.build_device_specs();
        assert_eq!(specs1.len(), 6);
        let mut unique_seeds = HashSet::new();
        for (a, b) in specs1.iter().zip(specs2.iter()) {
            assert_eq!(a.endpoint, b.endpoint);
            assert_eq!(a.cohort, b.cohort);
            assert_eq!(a.phase, b.phase);
            assert_eq!(a.seed, b.seed);
            assert!(unique_seeds.insert(a.seed));
        }
    }

    #[test]
    fn rejects_invalid_scheme_coaps_ip_and_missing_certs() {
        assert!(FleetConfig::from_yaml_str("server_uri: http://127.0.0.1:5683", None).is_err());
        let coaps_no_certs = FleetConfig::from_yaml_str("server_uri: coaps://localhost:5684", None)
            .unwrap_err()
            .to_string();
        assert!(coaps_no_certs.contains("certs_dir"));

        // B19: IP address rejected for coaps:// unless tls_server_name is set.
        let coaps_ip = FleetConfig::from_yaml_str(
            "server_uri: coaps://127.0.0.1:5684\ncerts_dir: certs\n",
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(coaps_ip.contains("tls_server_name"));

        let coaps_ip_with_sni = FleetConfig::from_yaml_str(
            "server_uri: coaps://127.0.0.1:5684\ntls_server_name: localhost\ncerts_dir: certs\n",
            None,
        )
        .expect("coaps with IP + tls_server_name allowed");
        assert_eq!(
            coaps_ip_with_sni.tls_server_name.as_deref(),
            Some("localhost")
        );

        let coaps_host = FleetConfig::from_yaml_str(
            "server_uri: coaps://localhost:5684\ncerts_dir: certs\n",
            None,
        )
        .expect("coaps with hostname allowed");
        assert!(coaps_host
            .native_sim
            .binary
            .ends_with("build-dtls/zephyr/zephyr.exe"));
    }

    #[test]
    fn server_override_updates_default_dtls_binary_and_online_preserves_queue() {
        // B26 + B28
        let yaml = r#"
certs_dir: certs
cohorts:
  - name: a
    online_count: 2
    queue_count: 3
"#;
        let mut cfg = FleetConfig::from_yaml_str(yaml, None).unwrap();
        assert_eq!(cfg.endpoint_counts(), (2, 3));
        assert!(cfg.native_sim.binary.ends_with("build/zephyr/zephyr.exe"));

        cfg.apply_overrides(Some("coaps://localhost:5684"), Some(4), None)
            .unwrap();
        assert_eq!(cfg.endpoint_counts(), (4, 3));
        assert!(cfg
            .native_sim
            .binary
            .ends_with("build-dtls/zephyr/zephyr.exe"));
        assert!(cfg
            .native_sim
            .queue_binary
            .ends_with("build-dtls-queue/zephyr/zephyr.exe"));
    }

    #[test]
    fn rejects_duplicate_and_invalid_endpoint_names() {
        let dup_yaml = r#"
cohorts:
  - name: a
    endpoint_prefix: same
    online_count: 2
  - name: b
    endpoint_prefix: same
    online_count: 2
"#;
        assert!(FleetConfig::from_yaml_str(dup_yaml, None).is_err());

        let slash_yaml = r#"
native_sim:
  endpoint_prefix: "bad/name"
  online_count: 1
  queue_count: 0
"#;
        assert!(FleetConfig::from_yaml_str(slash_yaml, None).is_err());
    }

    #[test]
    fn rejects_ambiguous_cohort_and_global_counts() {
        let both_yaml = r#"
cohorts:
  - name: a
    online_count: 2
native_sim:
  online_count: 4
"#;
        assert!(FleetConfig::from_yaml_str(both_yaml, None).is_err());

        let partial_yaml = r#"
cohorts:
  - name: a
    online_count: 2
  - name: b
"#;
        assert!(FleetConfig::from_yaml_str(partial_yaml, None).is_err());

        let mixed_ok = r#"
cohorts:
  - name: a
    online_count: 2
  - name: b
native_sim:
  online_count: 3
  queue_count: 1
"#;
        let cfg = FleetConfig::from_yaml_str(mixed_ok, None).unwrap();
        assert_eq!(cfg.endpoint_counts(), (5, 1));
    }

    #[test]
    fn rejects_zero_endpoints() {
        let yaml = r#"
native_sim:
  online_count: 0
  queue_count: 0
"#;
        assert!(FleetConfig::from_yaml_str(yaml, None).is_err());
    }

    #[test]
    fn parses_duration_args() {
        assert_eq!(parse_duration_arg("60").unwrap(), Duration::from_secs(60));
        assert_eq!(parse_duration_arg("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_duration_arg("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse_duration_arg("2h").unwrap(), Duration::from_secs(7200));
        assert_eq!(
            parse_duration_arg("250ms").unwrap(),
            Duration::from_millis(250)
        );
        assert!(parse_duration_arg("0s").is_err());
        assert!(parse_duration_arg("abc").is_err());
    }
}
