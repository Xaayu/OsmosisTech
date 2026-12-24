//! Where Symbion keeps its files (certificates, tokens, database, worker credentials).

use std::path::PathBuf;

/// Windows: %LOCALAPPDATA%\symbion   Linux: ~/.local/share/symbion (or $XDG_DATA_HOME/symbion)
pub fn base_dir() -> PathBuf {
    let root = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("XDG_DATA_HOME").map(PathBuf::from))
        .or_else(|| {
            std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local").join("share"))
        })
        .unwrap_or_else(|| PathBuf::from("."));
    root.join("symbion")
}

pub fn coordinator_dir() -> PathBuf {
    base_dir().join("coordinator")
}

pub fn agent_dir() -> PathBuf {
    base_dir().join("agent")
}
