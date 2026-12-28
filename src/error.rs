// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;
use thiserror::Error;

/// Top-level error type for `fn_fleetsim`.
#[derive(Debug, Error)]
pub enum FleetSimError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("prerequisite missing: {0}")]
    Prerequisite(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("backend error ({endpoint}): {message}")]
    Backend { endpoint: String, message: String },

    #[error("DNS resolution failed for host '{host}': {source}")]
    DnsResolution {
        host: String,
        #[source]
        source: std::io::Error,
    },

    #[error("control API error: {0}")]
    Control(String),

    #[error("failed to read configuration file {path}: {source}")]
    ConfigRead {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}
