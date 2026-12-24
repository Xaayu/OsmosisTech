//! Packing job files into a .tar.gz and, more importantly, UNPACKING one safely.
//!
//! Unpacking runs on workers (job inputs) and on the admin's machine (fetched outputs),
//! and the archive may come from someone you do not fully trust. So unpacking refuses:
//! paths that escape the destination (`..`, absolute paths, drive letters), symlinks,
//! hard links and special files, and archives with too many files or too much data
//! (including decompression bombs).

use std::io::Read;
use std::path::{Component, Path};

use anyhow::{anyhow, bail, Context, Result};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;

/// Largest compressed archive that may be uploaded or downloaded.
pub const MAX_BLOB_BYTES: u64 = 50 * 1024 * 1024;
/// Largest total size of the files inside an archive.
pub const MAX_UNPACKED_BYTES: u64 = 200 * 1024 * 1024;
pub const MAX_ARCHIVE_FILES: usize = 20_000;

/// Folders skipped when shipping a project directory.
const DEFAULT_EXCLUDES: &[&str] = &[".git", "__pycache__", ".venv", "venv", "node_modules"];

#[derive(Default, Debug)]
pub struct PackSummary {
    pub files: usize,
    pub bytes: u64,
    /// Things left out on purpose (symlinks, excluded folders), for the user to see.
    pub skipped: Vec<String>,
}

#[derive(Default, Debug)]
pub struct UnpackSummary {
    pub files: usize,
    pub bytes: u64,
}

pub struct Packer {
    builder: tar::Builder<GzEncoder<Vec<u8>>>,
    summary: PackSummary,
}

impl Packer {
    pub fn new() -> Self {
        Packer {
            builder: tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default())),
            summary: PackSummary::default(),
        }
    }

    /// Add a file or folder (recursively) under the archive name `name`.
    /// Symlinks are never followed or stored.
    pub fn add(&mut self, src: &Path, name: &str, exclude_defaults: bool) -> Result<()> {
        let meta = std::fs::symlink_metadata(src)
            .with_context(|| format!("cannot read {}", src.display()))?;
        if meta.file_type().is_symlink() {
            self.summary.skipped.push(format!("{name} (symlink)"));
        } else if meta.is_dir() {
            let leaf = name.rsplit('/').next().unwrap_or(name);
            if exclude_defaults && DEFAULT_EXCLUDES.contains(&leaf) {
                self.summary.skipped.push(format!("{name}/ (excluded)"));
                return Ok(());
            }
            self.builder.append_dir(name, src)?;
            self.add_children(src, name, exclude_defaults)?;
        } else if meta.is_file() {
            self.summary.files += 1;
            self.summary.bytes += meta.len();
            if self.summary.files > MAX_ARCHIVE_FILES {
                bail!("too many files (limit {MAX_ARCHIVE_FILES})");
            }
            if self.summary.bytes > MAX_UNPACKED_BYTES {
                bail!("the files add up to more than {} MB", MAX_UNPACKED_BYTES / 1024 / 1024);
            }
            self.builder.append_path_with_name(src, name)?;
        } else {
            self.summary.skipped.push(format!("{name} (special file)"));
        }
        Ok(())
    }

    /// Add everything inside `dir`, with `prefix` ("" for the archive root).
    pub fn add_children(&mut self, dir: &Path, prefix: &str, exclude_defaults: bool) -> Result<()> {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .with_context(|| format!("cannot read folder {}", dir.display()))?
            .collect::<std::io::Result<_>>()?;
        entries.sort_by_key(|e| e.file_name());
        for e in entries {
            let child = e.file_name().to_string_lossy().into_owned();
            let name = if prefix.is_empty() { child } else { format!("{prefix}/{child}") };
            self.add(&e.path(), &name, exclude_defaults)?;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<(Vec<u8>, PackSummary)> {
        let Packer { builder, summary } = self;
        let data = builder.into_inner()?.finish()?;
        if data.len() as u64 > MAX_BLOB_BYTES {
            bail!(
                "the packed files are {} MB, over the {} MB limit",
                data.len() / 1024 / 1024,
                MAX_BLOB_BYTES / 1024 / 1024
            );
        }
        Ok((data, summary))
    }
}

impl Default for Packer {
    fn default() -> Self {
        Self::new()
    }
}

/// Pack what the user wants to ship: a folder's contents (at the archive root) or one file.
pub fn pack_input(path: &Path) -> Result<(Vec<u8>, PackSummary)> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("cannot read {}", path.display()))?;
    let mut p = Packer::new();
    if meta.is_dir() {
        p.add_children(path, "", true)?;
    } else {
        let name = path
            .file_name()
            .ok_or_else(|| anyhow!("bad path {}", path.display()))?
            .to_string_lossy()
            .into_owned();
        p.add(path, &name, false)?;
    }
    p.finish()
}

/// Validate a relative path given for an output ("results", "out/model.bin") and return
/// it normalised with forward slashes. Rejects absolute paths and `..`.
pub fn safe_rel(p: &str) -> Result<String> {
    let mut parts: Vec<String> = Vec::new();
    for c in Path::new(p).components() {
        match c {
            Component::Normal(s) => parts.push(s.to_string_lossy().into_owned()),
            Component::CurDir => {}
            _ => bail!(
                "'{p}' must be a relative path inside the job folder (no '..', no absolute paths)"
            ),
        }
    }
    if parts.is_empty() {
        bail!("empty output path");
    }
    Ok(parts.join("/"))
}

/// Pack the requested outputs found under `base`. Returns the archive, what was packed,
/// and the requested paths that did not exist.
pub fn pack_outputs(base: &Path, rels: &[String]) -> Result<(Vec<u8>, PackSummary, Vec<String>)> {
    let mut p = Packer::new();
    let mut missing = Vec::new();
    for rel in rels {
        let name = safe_rel(rel)?;
        let src = base.join(&name);
        if std::fs::symlink_metadata(&src).is_err() {
            missing.push(name);
            continue;
        }
        p.add(&src, &name, false)?;
    }
    let (data, summary) = p.finish()?;
    Ok((data, summary, missing))
}

/// Safely unpack a .tar.gz into `dest` (created if needed).
pub fn unpack(data: &[u8], dest: &Path) -> Result<UnpackSummary> {
    std::fs::create_dir_all(dest)
        .with_context(|| format!("cannot create {}", dest.display()))?;
    // Cap what decompression may produce (a small file can expand enormously).
    let limited = GzDecoder::new(data).take(MAX_UNPACKED_BYTES + 16 * 1024 * 1024);
    let mut archive = tar::Archive::new(limited);
    let mut sum = UnpackSummary::default();
    let mut entries = 0usize;

    for entry in archive.entries().context("this is not a valid archive")? {
        let mut entry = entry.context("the archive is corrupt or too large")?;
        let kind = entry.header().entry_type();
        if !(kind.is_file() || kind.is_dir()) {
            bail!("the archive contains a link or special file, which is not allowed");
        }
        entries += 1;
        if entries > MAX_ARCHIVE_FILES {
            bail!("the archive has too many entries (limit {MAX_ARCHIVE_FILES})");
        }
        let path = entry.path()?.into_owned();
        for c in path.components() {
            if !matches!(c, Component::Normal(_) | Component::CurDir) {
                bail!("unsafe path in archive: {}", path.display());
            }
        }
        sum.bytes += entry.header().size()?;
        if sum.bytes > MAX_UNPACKED_BYTES {
            bail!("the archive unpacks to more than {} MB", MAX_UNPACKED_BYTES / 1024 / 1024);
        }
        if !entry.unpack_in(dest)? {
            bail!("refused to unpack '{}'", path.display());
        }
        if kind.is_file() {
            sum.files += 1;
        }
    }
    Ok(sum)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("symbion-test-{tag}-{}", crate::security::random_hex(6)));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// Build an archive by hand, bypassing the tar crate's own path checks.
    fn evil(name: &str, kind: tar::EntryType, link_to: Option<&str>) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        let body: &[u8] = if kind == tar::EntryType::Regular { b"abc" } else { b"" };
        h.set_size(body.len() as u64);
        h.set_mode(0o644);
        h.set_entry_type(kind);
        let nb = name.as_bytes();
        h.as_old_mut().name[..nb.len()].copy_from_slice(nb);
        if let Some(t) = link_to {
            h.set_link_name(t).unwrap();
        }
        h.set_cksum();
        b.append(&h, body).unwrap();
        let tar_bytes = b.into_inner().unwrap();
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        std::io::Write::write_all(&mut gz, &tar_bytes).unwrap();
        gz.finish().unwrap()
    }

    #[test]
    fn roundtrip_keeps_files_and_skips_junk() {
        let src = tmp("src");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        std::fs::create_dir_all(src.join(".git")).unwrap();
        std::fs::write(src.join("a.txt"), "hello").unwrap();
        std::fs::write(src.join("sub/b.txt"), "world").unwrap();
        std::fs::write(src.join(".git/config"), "x").unwrap();
        let (data, sum) = pack_input(&src).unwrap();
        assert_eq!(sum.files, 2);
        assert!(sum.skipped.iter().any(|s| s.contains(".git")));
        let dst = tmp("dst");
        let u = unpack(&data, &dst).unwrap();
        assert_eq!(u.files, 2);
        assert_eq!(std::fs::read_to_string(dst.join("sub/b.txt")).unwrap(), "world");
        assert!(!dst.join(".git").exists());
    }

    #[test]
    fn path_traversal_is_refused() {
        let dst = tmp("trav");
        let data = evil("../escaped.txt", tar::EntryType::Regular, None);
        assert!(unpack(&data, &dst).is_err());
        assert!(!dst.parent().unwrap().join("escaped.txt").exists());
        let data = evil("/tmp/abs-escaped.txt", tar::EntryType::Regular, None);
        assert!(unpack(&data, &dst).is_err());
        assert!(!Path::new("/tmp/abs-escaped.txt").exists());
    }

    #[test]
    fn links_are_refused() {
        let dst = tmp("link");
        let data = evil("sneaky", tar::EntryType::Symlink, Some("/etc/passwd"));
        assert!(unpack(&data, &dst).is_err());
        let data = evil("hard", tar::EntryType::Link, Some("other"));
        assert!(unpack(&data, &dst).is_err());
    }

    #[test]
    fn garbage_is_refused() {
        assert!(unpack(b"this is not an archive", &tmp("garbage")).is_err());
    }

    #[test]
    fn output_paths_are_validated() {
        assert_eq!(safe_rel("results").unwrap(), "results");
        assert_eq!(safe_rel("./out/model.bin").unwrap(), "out/model.bin");
        assert!(safe_rel("../x").is_err());
        assert!(safe_rel("/etc/passwd").is_err());
        assert!(safe_rel("a/../../b").is_err());
        assert!(safe_rel("").is_err());
    }

    #[test]
    fn outputs_report_missing_paths() {
        let base = tmp("out");
        std::fs::create_dir_all(base.join("results")).unwrap();
        std::fs::write(base.join("results/r.txt"), "42").unwrap();
        let (data, sum, missing) =
            pack_outputs(&base, &["results".into(), "nope.txt".into()]).unwrap();
        assert_eq!(sum.files, 1);
        assert_eq!(missing, vec!["nope.txt".to_string()]);
        let dst = tmp("outdst");
        unpack(&data, &dst).unwrap();
        assert_eq!(std::fs::read_to_string(dst.join("results/r.txt")).unwrap(), "42");
    }
}
