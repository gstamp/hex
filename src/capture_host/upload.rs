//! Uploads a finished Annotate capture to a generic HTTP artifact server as
//! one zip of the whole bundle, and puts the returned URL in the message Hex
//! sends or pastes to an agent.
//!
//! Hex is only the producer: the server stores bytes under a flat ID
//! (`PUT /artifacts/{id}`) and the agent fetches the URL itself. The upload
//! runs on the capture-finish thread, after the bundle is written and before
//! it is copied or routed, so its URL is in the first message; it is bounded
//! to 20 s and never blocks capture or dictation. A failure leaves the local
//! capture and every existing handoff exactly as they were.
//!
//! The router and Scrawl's paste code take a plain function pointer, so a
//! per-capture URL travels in a small sidecar in the bundle rather than in
//! captured state. Scrawl's shared summary generator reads that sidecar, so
//! every handoff — paste, send, and routing — carries the URL; [`record_url`]
//! also appends it to `summary.md` for tools that read that file.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

/// The sidecar holding the artifact URL, inside the bundle.
const SIDECAR: &str = "artifact-url.txt";
const SUMMARY: &str = "summary.md";
const ZIP_SUFFIX: &str = ".artifact-upload.zip";
const ZIP_TEMP_SUFFIX: &str = ".artifact-upload.zip.tmp";

/// The upload finishes before a capture is copied or routed, so its URL is
/// in the first message; a slow or absent server must not hold a capture long.
const TIMEOUT: Duration = Duration::from_secs(20);
/// A bound on the bytes read into memory for one PUT (ZIP64 is not used).
const MAX_UPLOAD_BYTES: u64 = 1024 * 1024 * 1024;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// The URL this bundle was uploaded to, if the upload succeeded.
#[cfg(test)]
fn url_for(bundle_dir: &Path) -> Option<String> {
    fs::read_to_string(bundle_dir.join(SIDECAR))
        .ok()
        .map(|text| text.trim().to_owned())
        .filter(|text| !text.is_empty())
}

fn artifact_line(url: &str) -> String {
    format!("\nArtifact (full capture): {url}\n")
}

/// Writes the URL into the bundle so every handoff can find it: the sidecar
/// for the summary callback, and `summary.md` for the paths that read it.
fn record_url(bundle_dir: &Path, url: &str) -> Result<()> {
    fs::write(bundle_dir.join(SIDECAR), url)
        .with_context(|| format!("Could not write {}", SIDECAR))?;
    let path = bundle_dir.join(SUMMARY);
    if let Ok(existing) = fs::read_to_string(&path) {
        let line = artifact_line(url);
        if !existing.contains(url) {
            let mut updated = existing.trim_end().to_owned();
            updated.push_str(&line);
            fs::write(&path, updated)
                .with_context(|| format!("Could not write {}", path.display()))?;
        }
    }
    Ok(())
}

/// The server and token from settings, when this lab is on and configured.
fn config() -> Option<(String, Option<String>)> {
    if !crate::labs::artifact_upload() {
        return None;
    }
    let settings = crate::app_settings::capture_settings();
    let base = settings.artifact_server_url.as_deref()?.trim();
    if base.is_empty() {
        return None;
    }
    let token = settings
        .artifact_server_token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_owned);
    Some((base.trim_end_matches('/').to_owned(), token))
}

/// Uploads a written bundle before it is copied or routed, so the URL is in
/// the first message the agent sees. Called on the capture-finish thread;
/// bounded by [`TIMEOUT`] and best effort.
pub fn upload_finished(bundle_dir: &Path) {
    if config().is_none() {
        return;
    }
    if let Err(error) = upload(bundle_dir) {
        tracing::warn!(
            bundle = %bundle_dir.display(),
            error = format!("{error:#}"),
            "capture upload failed"
        );
    }
}

fn upload(bundle_dir: &Path) -> Result<()> {
    let Some((base, token)) = config() else {
        return Ok(());
    };
    // Re-check after waiting in the queue: the lab may have been turned off.
    let zip = zip_bundle(bundle_dir)?;
    let bytes = fs::read(&zip).with_context(|| format!("Could not read {}", zip.display()))?;
    ensure!(
        bytes.len() as u64 <= MAX_UPLOAD_BYTES,
        "capture is too large to upload"
    );

    let id = artifact_id(bundle_dir);
    let url = format!("{base}/artifacts/{id}");
    let agent = crate::net::agent(&url, |config| {
        config
            .http_status_as_error(false)
            .timeout_global(Some(TIMEOUT))
    });
    let mut request = ureq::http::Request::builder()
        .method("PUT")
        .uri(&url)
        .header("Content-Type", "application/zip");
    if let Some(token) = &token {
        let bearer = format!("Bearer {token}");
        request = request.header("Authorization", bearer.as_str());
    }
    let response = agent
        .run(
            request
                .body(bytes)
                .map_err(|error| anyhow::anyhow!("{error}"))?,
        )
        .map_err(|error| anyhow::anyhow!("{}", crate::net::reason(&error)))?;
    let status = response.status().as_u16();
    ensure!(
        (200..300).contains(&status),
        "artifact server answered HTTP {status}"
    );
    record_url(bundle_dir, &url)?;
    tracing::info!(bundle = %bundle_dir.display(), %url, "capture uploaded");
    Ok(())
}

/// A safe, flat ID: the server joins it straight onto its storage directory.
fn artifact_id(bundle_dir: &Path) -> String {
    let stem = bundle_dir
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("capture");
    let safe: String = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("hex-{safe}-{nonce}.zip")
}

// ---- One-file-per-entry ZIP of the whole bundle -------------------------------
// STORED (no compression: the media is already compressed), so it needs no
// archive dependency. The shapes below match Scrawl's `slim_zip`, but include
// every regular file rather than leaving out the heavy media.

struct Entry {
    name: String,
    path: PathBuf,
    size: u64,
    modified: SystemTime,
}

fn zip_bundle(bundle_dir: &Path) -> Result<PathBuf> {
    let mut entries = Vec::new();
    collect(bundle_dir, Path::new(""), &mut entries)?;
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    ensure!(!entries.is_empty(), "capture bundle has no files");
    ensure!(
        entries.len() < usize::from(u16::MAX),
        "too many files in capture"
    );

    let destination = bundle_dir.join(format!(
        "{}{ZIP_SUFFIX}",
        bundle_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("capture")
    ));
    let temp = bundle_dir.join(format!(
        "{}{ZIP_TEMP_SUFFIX}",
        bundle_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("capture")
    ));
    match write_zip(&temp, &entries) {
        Ok(()) => {
            fs::rename(&temp, &destination)
                .with_context(|| format!("Could not name {}", destination.display()))?;
            Ok(destination)
        }
        Err(error) => {
            let _ = fs::remove_file(&temp);
            Err(error)
        }
    }
}

fn collect(root: &Path, relative: &Path, out: &mut Vec<Entry>) -> Result<()> {
    for item in fs::read_dir(root).with_context(|| format!("Could not read {}", root.display()))? {
        let item = item?;
        let Some(name) = item.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name.ends_with(ZIP_SUFFIX) || name.ends_with(ZIP_TEMP_SUFFIX) || name == SIDECAR {
            continue;
        }
        let kind = item.file_type()?;
        if kind.is_symlink() {
            continue;
        }
        let relative = relative.join(&name);
        if kind.is_dir() {
            collect(&item.path(), &relative, out)?;
        } else if kind.is_file() {
            let meta = item.metadata()?;
            out.push(Entry {
                name: zip_name(&relative)?,
                path: item.path(),
                size: meta.len(),
                modified: meta.modified().unwrap_or(UNIX_EPOCH),
            });
        }
    }
    Ok(())
}

fn zip_name(path: &Path) -> Result<String> {
    let mut parts = Vec::new();
    for part in path.components() {
        match part {
            Component::Normal(name) => parts.push(name.to_str().context("File name is not UTF-8")?),
            _ => bail!("Invalid path in capture bundle: {}", path.display()),
        }
    }
    Ok(parts.join("/"))
}

const LOCAL_HEADER: u32 = 0x0403_4b50;
const CENTRAL_HEADER: u32 = 0x0201_4b50;
const END_OF_CENTRAL: u32 = 0x0605_4b50;
const UTF8_FLAG: u16 = 1 << 11;
const STORED: u16 = 0;
const VERSION: u16 = 20;
const MADE_BY: u16 = (3 << 8) | VERSION;
const FILE_MODE: u32 = 0o100_644;

fn write_zip(path: &Path, entries: &[Entry]) -> Result<()> {
    let total: u64 = entries.iter().map(|entry| entry.size).sum();
    ensure!(
        total < u64::from(u32::MAX),
        "capture is too large for one zip"
    );
    let mut file = File::create(path)?;
    let mut offset = 0_u64;
    let mut central = Vec::with_capacity(entries.len() * 64);
    for entry in entries {
        let name = entry.name.as_bytes();
        ensure!(
            name.len() < usize::from(u16::MAX),
            "a file name is too long"
        );
        let size = u32::try_from(entry.size)?;
        let crc = crc32_file(&entry.path)?;
        let (time, date) = dos_time(entry.modified);
        let mut head = Vec::with_capacity(30 + name.len());
        put_u32(&mut head, LOCAL_HEADER);
        put_u16(&mut head, VERSION);
        put_u16(&mut head, UTF8_FLAG);
        put_u16(&mut head, STORED);
        put_u16(&mut head, time);
        put_u16(&mut head, date);
        put_u32(&mut head, crc);
        put_u32(&mut head, size);
        put_u32(&mut head, size);
        put_u16(&mut head, name.len() as u16);
        put_u16(&mut head, 0);
        head.extend_from_slice(name);
        let at = u32::try_from(offset)?;
        file.write_all(&head)?;
        let mut source = File::open(&entry.path)?;
        let copied = std::io::copy(&mut source, &mut file)?;
        ensure!(
            copied == u64::from(size),
            "{} changed while zipping",
            entry.path.display()
        );
        central.extend_from_slice(&central_header(name, crc, size, time, date, at));
        offset += head.len() as u64 + u64::from(size);
    }
    let central_at = u32::try_from(offset)?;
    let central_size = u32::try_from(central.len())?;
    ensure!(
        (offset + central.len() as u64) < u64::from(u32::MAX),
        "capture is too large for one zip"
    );
    file.write_all(&central)?;
    let mut end = Vec::with_capacity(22);
    put_u32(&mut end, END_OF_CENTRAL);
    put_u16(&mut end, 0);
    put_u16(&mut end, 0);
    put_u16(&mut end, entries.len() as u16);
    put_u16(&mut end, entries.len() as u16);
    put_u32(&mut end, central_size);
    put_u32(&mut end, central_at);
    put_u16(&mut end, 0);
    file.write_all(&end)?;
    file.sync_all()?;
    Ok(())
}

fn central_header(name: &[u8], crc: u32, size: u32, time: u16, date: u16, at: u32) -> Vec<u8> {
    let mut head = Vec::with_capacity(46 + name.len());
    put_u32(&mut head, CENTRAL_HEADER);
    put_u16(&mut head, MADE_BY);
    put_u16(&mut head, VERSION);
    put_u16(&mut head, UTF8_FLAG);
    put_u16(&mut head, STORED);
    put_u16(&mut head, time);
    put_u16(&mut head, date);
    put_u32(&mut head, crc);
    put_u32(&mut head, size);
    put_u32(&mut head, size);
    put_u16(&mut head, name.len() as u16);
    for _ in 0..4 {
        put_u16(&mut head, 0);
    }
    put_u32(&mut head, FILE_MODE << 16);
    put_u32(&mut head, at);
    head.extend_from_slice(name);
    head
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn dos_time(time: SystemTime) -> (u16, u16) {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let days = (seconds / 86_400) as i64;
    let rest = seconds % 86_400;
    let (mut year, month, day) = civil_from_days(days);
    let hour = (rest / 3_600) as u16;
    let minute = ((rest % 3_600) / 60) as u16;
    let second = (rest % 60) as u16;
    year = year.clamp(1980, 2107);
    let date = (((year - 1980) as u16) << 9) | ((month as u16) << 5) | day as u16;
    ((hour << 11) | (minute << 5) | (second / 2), date)
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = (days - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_of_year = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_of_year + 2) / 5 + 1) as u32;
    let month = if month_of_year < 10 {
        month_of_year + 3
    } else {
        month_of_year - 9
    } as u32;
    (year + i64::from(month <= 2), month, day)
}

fn crc32_file(path: &Path) -> Result<u32> {
    let mut file = File::open(path)?;
    let mut crc = !0_u32;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        for &byte in &buffer[..read] {
            crc = CRC_TABLE[((crc ^ u32::from(byte)) & 0xff) as usize] ^ (crc >> 8);
        }
    }
    Ok(!crc)
}

const CRC_TABLE: [u32; 256] = crc_table();

const fn crc_table() -> [u32; 256] {
    let mut table = [0_u32; 256];
    let mut index = 0;
    while index < 256 {
        let mut value = index as u32;
        let mut bit = 0;
        while bit < 8 {
            value = if value & 1 != 0 {
                0xedb8_8320 ^ (value >> 1)
            } else {
                value >> 1
            };
            bit += 1;
        }
        table[index] = value;
        index += 1;
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_artifact_line_appears_only_with_a_url() {
        assert!(url_for(Path::new("/no/such/bundle")).is_none());
        let line = artifact_line("http://host/artifacts/x.zip");
        assert!(line.contains("http://host/artifacts/x.zip"));
    }

    #[test]
    fn a_bundle_zips_into_one_file_with_every_regular_file() {
        let root = std::env::temp_dir().join(format!("hex-upload-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let bundle = root.join("123.scrawl");
        fs::create_dir_all(bundle.join("frames")).unwrap();
        fs::write(bundle.join("scrawl.json"), "{}").unwrap();
        fs::write(bundle.join("frames/frame-01.png"), b"png").unwrap();
        fs::write(bundle.join("recording.mp4"), b"movie").unwrap();

        let zip = zip_bundle(&bundle).unwrap();
        let bytes = fs::read(&zip).unwrap();
        assert_eq!(&bytes[0..4], &LOCAL_HEADER.to_le_bytes());
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("scrawl.json"));
        assert!(text.contains("frames/frame-01.png"));
        assert!(text.contains("recording.mp4"));

        record_url(&bundle, "http://host/artifacts/x.zip").unwrap();
        assert_eq!(
            url_for(&bundle).as_deref(),
            Some("http://host/artifacts/x.zip")
        );
        let summary = bundle.join(SUMMARY);
        fs::write(&summary, "a summary").unwrap();
        record_url(&bundle, "http://host/artifacts/x.zip").unwrap();
        assert!(
            fs::read_to_string(&summary)
                .unwrap()
                .contains("Artifact (full capture)")
        );

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn ids_are_flat_and_safe() {
        let id = artifact_id(Path::new("/x/17 30.scrawl"));
        assert!(id.starts_with("hex-17_30.scrawl-"));
        assert!(id.ends_with(".zip"));
        assert!(!id.contains('/'));
        assert!(!id.contains(' '));
    }
}
