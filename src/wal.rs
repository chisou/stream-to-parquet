//! Write-ahead log: append-only segment files, one segment per UTC day.
//!
//! # File names
//!
//! A segment is named `seg-<seq>-<day>.wal.open` while it is being written
//! and `seg-<seq>-<day>.wal` once it is sealed.
//!
//! * `<seq>` is a zero-padded, strictly increasing number. It is the identity
//!   and the ordering of a segment. The clock is never used for ordering.
//! * `<day>` is the UTC date the segment was started, such as `2026-11-30`.
//!   Informational only. Older segments carry the UTC day number (days since
//!   1970-01-01) instead; both are read the same way.
//!
//! # Format (version 2)
//!
//! All integers are little-endian. All keys and values are UTF-8.
//!
//! ```text
//! segment     := header record*
//!
//! header      := "S2PW" version:u32 header_len:u32 header_body[header_len] header_crc:u32
//! header_body := static_count:u16 static{static_count} field_count:u8 field{field_count}
//! static      := key_len:u8 key value_len:u16 value      constant for the whole segment
//! field       := key_len:u8 key                          name of a per-record value
//!
//! record      := len:u32 crc:u32 body[len]
//! body        := received_ts_ms:u64 value{field_count} payload
//! value       := value_len:u16 value                     same order as the header's fields
//! ```
//!
//! * `header_crc` is CRC-32 over the `header_len` bytes and `header_body`.
//! * A record's `crc` is CRC-32 over its `len` bytes and `body`, so a corrupt
//!   length is detected too.
//! * The payload has no length of its own: it is whatever follows the values.
//! * Field names live only in the header. A record carries just the values,
//!   matched to names by position.
//! * A name appears at most once, either as a static or as a field. To look
//!   up a name for a record, check its fields, then the statics.
//!
//! # Durability
//!
//! `append` only buffers. `commit` flushes and fsyncs. Callers acknowledge a
//! message to the source only after the `commit` that covers it returned.
//!
//! # Crash recovery
//!
//! A crash can leave a half-written record at the end of an `.open` segment.
//! That record was never acknowledged, so `Wal::open` truncates the segment
//! after the last valid record and seals it.
//!
//! This makes a crash a valid way to stop the service: `kill -9`, an OOM kill,
//! `systemctl stop` (SIGTERM, which is not handled), and power loss are all
//! safe. No shutdown step is needed. Every acknowledged message was fsynced
//! before its ack, and every message that was not acknowledged is redelivered
//! by the source. The costs are a recovery log line on the next start, and a
//! possible duplicate: a message that was fsynced but not yet acknowledged when
//! the process died is delivered again.
//!
//! # Known limitations (planned for later iterations)
//!
//! * No disk-full handling: a failed write returns an error and the service
//!   exits; the next start recovers by truncating.
//! * The segment counter is kept in the `next-seq` file and, as a fallback, in
//!   the names of the segment files. If both are deleted, numbering restarts.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};

const MAGIC: &[u8; 4] = b"S2PW";
const VERSION: u32 = 2;
/// Magic, version and header_len: the part of the header before its body.
const HEADER_PREFIX_LEN: u64 = 12;
/// Upper bound for a header body. Protects against a corrupt `header_len`.
const MAX_HEADER_LEN: u32 = 64 * 1024;
/// Upper bound for one record body. Protects against a corrupt `len` making
/// us allocate gigabytes.
const MAX_BODY_LEN: u32 = 16 * 1024 * 1024;
const MS_PER_DAY: u64 = 86_400_000;
/// File in the WAL directory holding the next segment number, as decimal text.
const SEQ_FILE: &str = "next-seq";

/// UTC day number of a millisecond timestamp.
pub fn day_of(ts_ms: u64) -> u64 {
    ts_ms / MS_PER_DAY
}

/// A UTC day number as an ISO date, such as `2026-11-30`, for file names.
fn iso_date(day: u64) -> String {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid date");
    let date = epoch + chrono::Days::new(day);
    date.format("%Y-%m-%d").to_string()
}

/// An fsync failed. Always fatal (see `Wal::commit` and ADR 8); `main` maps it
/// to a dedicated exit code. Every fsync in this module goes through `fsync`,
/// `fsync_data` or `sync_dir`, so none can fail with a different error type.
///
/// The error is propagated with `?` up to `main`, never caught on the way, and
/// never turned into a panic (exit code 101, a backtrace meant for bugs) or an
/// abort (no destructors, a possible core dump). On the way out:
///
/// * Pending messages are never acked: acks follow only a successful commit.
/// * Dropping the `Wal` flushes its `BufWriter` to the OS without fsync. That
///   is harmless, because those records were never acked.
/// * The MQTT socket closes without DISCONNECT, so the broker keeps the
///   session and redelivers unacked messages. Acks still queued in rumqttc
///   for an earlier commit may be lost; those messages come back as duplicates.
#[derive(Debug)]
pub struct FsyncFailed {
    pub path: PathBuf,
    pub source: io::Error,
}

impl std::fmt::Display for FsyncFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The io::Error is reported as `source`, so error chains print it once.
        write!(f, "fsync of {} failed", self.path.display())
    }
}

impl std::error::Error for FsyncFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// fsync data and metadata of a file.
pub(crate) fn fsync(file: &File, path: &Path) -> Result<(), FsyncFailed> {
    file.sync_all().map_err(|source| FsyncFailed { path: path.to_owned(), source })
}

/// fsync the data of a file (and only the metadata needed to read it back).
fn fsync_data(file: &File, path: &Path) -> Result<(), FsyncFailed> {
    file.sync_data().map_err(|source| FsyncFailed { path: path.to_owned(), source })
}

/// fsync a directory, making renames and new entries in it durable.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    let handle = File::open(dir).with_context(|| format!("opening {}", dir.display()))?;
    fsync(&handle, dir)?;
    Ok(())
}

fn crc_of(len_bytes: &[u8; 4], body: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(len_bytes);
    h.update(body);
    h.finalize()
}

// ---------------------------------------------------------------------------
// Header
// ---------------------------------------------------------------------------

/// What a segment says about itself: constant values, and the names of the
/// values every record carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    pub statics: Vec<(String, String)>,
    pub fields: Vec<String>,
}

impl SegmentHeader {
    /// The complete header as written to disk, including magic and CRC.
    fn encode(&self) -> Result<Vec<u8>> {
        let mut names = HashSet::new();
        let all_names = self.statics.iter().map(|(k, _)| k).chain(&self.fields);
        for name in all_names {
            ensure!(!name.is_empty() && name.len() <= 255, "invalid header name {name:?}");
            ensure!(names.insert(name), "header name {name:?} is used twice");
        }
        let static_count = u16::try_from(self.statics.len()).context("too many statics")?;
        let field_count = u8::try_from(self.fields.len()).context("too many fields")?;

        let mut body = Vec::new();
        body.extend_from_slice(&static_count.to_le_bytes());
        for (key, value) in &self.statics {
            let value_len = u16::try_from(value.len())
                .with_context(|| format!("value of {key:?} is longer than 65535 bytes"))?;
            body.push(key.len() as u8);
            body.extend_from_slice(key.as_bytes());
            body.extend_from_slice(&value_len.to_le_bytes());
            body.extend_from_slice(value.as_bytes());
        }
        body.push(field_count);
        for name in &self.fields {
            body.push(name.len() as u8);
            body.extend_from_slice(name.as_bytes());
        }

        let header_len = u32::try_from(body.len()).ok().filter(|l| *l <= MAX_HEADER_LEN);
        let Some(header_len) = header_len else { bail!("segment header is too large") };
        let len_bytes = header_len.to_le_bytes();

        let mut out = Vec::with_capacity(body.len() + 16);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&len_bytes);
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc_of(&len_bytes, &body).to_le_bytes());
        Ok(out)
    }

    fn decode_body(body: &[u8]) -> Option<SegmentHeader> {
        let mut c = Cursor(body);
        let static_count = u16::from_le_bytes(c.take(2)?.try_into().ok()?);
        let mut statics = Vec::with_capacity(static_count as usize);
        for _ in 0..static_count {
            let key = c.str_u8()?;
            let value = c.str_u16()?;
            statics.push((key, value));
        }
        let field_count = c.take(1)?[0];
        let mut fields = Vec::with_capacity(field_count as usize);
        for _ in 0..field_count {
            fields.push(c.str_u8()?);
        }
        c.0.is_empty().then_some(SegmentHeader { statics, fields })
    }
}

/// Minimal reader over a byte slice. Every method returns `None` if the
/// slice is too short or the text is not UTF-8.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }
    fn str_u8(&mut self) -> Option<String> {
        let n = self.take(1)?[0] as usize;
        Some(std::str::from_utf8(self.take(n)?).ok()?.to_owned())
    }
    fn str_u16(&mut self) -> Option<String> {
        let n = u16::from_le_bytes(self.take(2)?.try_into().ok()?) as usize;
        Some(std::str::from_utf8(self.take(n)?).ok()?.to_owned())
    }
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

struct OpenSegment {
    writer: BufWriter<File>,
    open_path: PathBuf,
    sealed_path: PathBuf,
    day: u64,
}

pub struct Wal {
    dir: PathBuf,
    /// Encoded once, written at the start of every new segment.
    header_bytes: Vec<u8>,
    field_count: usize,
    next_seq: u64,
    current: Option<OpenSegment>,
    /// Reused for encoding record bodies, so `append` does not allocate.
    buf: Vec<u8>,
}

impl Wal {
    /// Open the WAL directory (creating it), recover leftovers from a previous
    /// run, and prepare to write segments with the given header. No segment
    /// file is created until the first `append`.
    pub fn open(dir: &Path, header: &SegmentHeader) -> Result<Wal> {
        let header_bytes = header.encode()?;
        fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;

        let mut max_seq: Option<u64> = None;
        let mut leftovers = Vec::new();
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
            let Some(seq) = parse_seq(name) else { continue };
            max_seq = Some(max_seq.map_or(seq, |m| m.max(seq)));
            if name.ends_with(".wal.open") {
                leftovers.push(path);
            }
        }

        leftovers.sort();
        for path in leftovers {
            recover_segment(&path)?;
        }
        if max_seq.is_some() {
            sync_dir(dir)?;
        }

        // The counter file survives the converter deleting every segment. The
        // files cover a lost counter file. Take the larger, so a number is
        // never reused unless both are gone.
        let from_files = max_seq.map_or(0, |m| m + 1);
        let next_seq = read_next_seq(dir)?.unwrap_or(0).max(from_files);

        Ok(Wal {
            dir: dir.to_owned(),
            header_bytes,
            field_count: header.fields.len(),
            next_seq,
            current: None,
            buf: Vec::new(),
        })
    }

    /// Buffer one record. `fields` must match the header's field names in
    /// number and order. Rotates first if `received_ts_ms` is on a later UTC
    /// day than the current segment. Not durable until `commit`.
    pub fn append(&mut self, received_ts_ms: u64, fields: &[&str], payload: &[u8]) -> Result<()> {
        ensure!(
            fields.len() == self.field_count,
            "record has {} field values, the header declares {}",
            fields.len(),
            self.field_count
        );

        self.buf.clear();
        self.buf.extend_from_slice(&received_ts_ms.to_le_bytes());
        for value in fields {
            let value_len = u16::try_from(value.len()).context("field value longer than 65535 bytes")?;
            self.buf.extend_from_slice(&value_len.to_le_bytes());
            self.buf.extend_from_slice(value.as_bytes());
        }
        self.buf.extend_from_slice(payload);
        let len = u32::try_from(self.buf.len()).ok().filter(|l| *l <= MAX_BODY_LEN);
        let Some(len) = len else { bail!("record of {} bytes exceeds the maximum", self.buf.len()) };

        self.rotate_if_needed(received_ts_ms)?;
        if self.current.is_none() {
            self.current = Some(self.create_segment(day_of(received_ts_ms))?);
        }
        let seg = self.current.as_mut().expect("segment was just created");
        let len_bytes = len.to_le_bytes();
        seg.writer.write_all(&len_bytes)?;
        seg.writer.write_all(&crc_of(&len_bytes, &self.buf).to_le_bytes())?;
        seg.writer.write_all(&self.buf)?;
        Ok(())
    }

    /// Make everything appended so far durable (flush + fsync).
    ///
    /// An error here is fatal: the caller must not ack anything and must not
    /// retry. After a failed fsync, Linux may mark the unwritten pages as
    /// clean, so a retry can "succeed" without the data ever reaching disk.
    /// Exiting is safe: nothing since the last successful commit was acked,
    /// so the source redelivers it, and recovery on the next start seals this
    /// segment and continues in a new one.
    pub fn commit(&mut self) -> Result<()> {
        if let Some(seg) = self.current.as_mut() {
            seg.writer.flush()?;
            fsync_data(seg.writer.get_ref(), &seg.open_path)?;
        }
        Ok(())
    }

    /// Seal the current segment if `now_ms` is on a later UTC day. Call this
    /// periodically too, so an idle service still hands over yesterday's file.
    pub fn rotate_if_needed(&mut self, now_ms: u64) -> Result<()> {
        let stale = self.current.as_ref().is_some_and(|seg| day_of(now_ms) > seg.day);
        if stale {
            self.seal_current()?;
        }
        Ok(())
    }

    /// Finish the current segment: fsync, rename `.wal.open` to `.wal`, fsync
    /// the directory. After this the file is immutable and ready for the converter.
    pub fn seal_current(&mut self) -> Result<()> {
        let Some(mut seg) = self.current.take() else { return Ok(()) };
        seg.writer.flush()?;
        fsync(seg.writer.get_ref(), &seg.open_path)?;
        fs::rename(&seg.open_path, &seg.sealed_path)?;
        sync_dir(&self.dir)?;
        Ok(())
    }

    fn create_segment(&mut self, day: u64) -> Result<OpenSegment> {
        let seq = self.next_seq;
        // Persist the counter before the file exists. A crash in between
        // leaves a gap in the numbers, never a number used twice. This runs
        // once per segment, so the extra fsync costs nothing noticeable.
        write_next_seq(&self.dir, seq + 1)?;
        self.next_seq = seq + 1;
        let date = iso_date(day);
        let open_path = self.dir.join(format!("seg-{seq:016}-{date}.wal.open"));
        let sealed_path = self.dir.join(format!("seg-{seq:016}-{date}.wal"));

        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&open_path)
            .with_context(|| format!("creating {}", open_path.display()))?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&self.header_bytes)?;
        writer.flush()?;
        // The header is durable before any record is written. So a segment
        // whose header is damaged can never contain acknowledged records.
        fsync(writer.get_ref(), &open_path)?;
        sync_dir(&self.dir)?; // make the new directory entry durable
        Ok(OpenSegment { writer, open_path, sealed_path, day })
    }
}

/// The persisted counter, or `None` if there is no counter file. A file that
/// is not a number is an error: guessing could reuse segment numbers.
fn read_next_seq(dir: &Path) -> Result<Option<u64>> {
    let path = dir.join(SEQ_FILE);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    let value = text.trim().parse().with_context(|| {
        format!("{} does not contain a number; delete it to derive the counter from the segment files", path.display())
    })?;
    Ok(Some(value))
}

/// Replace the counter file atomically: write a temporary file, fsync it,
/// rename it over the old one, fsync the directory.
fn write_next_seq(dir: &Path, value: u64) -> Result<()> {
    let tmp = dir.join(format!("{SEQ_FILE}.tmp"));
    let mut file = File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
    writeln!(file, "{value}")?;
    fsync(&file, &tmp)?;
    fs::rename(&tmp, dir.join(SEQ_FILE))?;
    sync_dir(dir)
}

/// Sequence number from a file name like `seg-0000000000000042-2026-11-30.wal`.
/// Only the part after `seg-` up to the first `-` counts, so older names with
/// a day number (`seg-0000000000000042-20409.wal`) are read the same way.
fn parse_seq(name: &str) -> Option<u64> {
    if !(name.ends_with(".wal") || name.ends_with(".wal.open")) {
        return None;
    }
    name.strip_prefix("seg-")?.split('-').next()?.parse().ok()
}

// ---------------------------------------------------------------------------
// Reading and recovery
// ---------------------------------------------------------------------------

/// One record as read back from a segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub received_ts_ms: u64,
    /// One value per header field, in header order.
    pub fields: Vec<String>,
    pub payload: Vec<u8>,
}

impl Record {
    fn decode_body(body: &[u8], field_count: usize) -> Option<Record> {
        let mut c = Cursor(body);
        let received_ts_ms = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        let mut fields = Vec::with_capacity(field_count);
        for _ in 0..field_count {
            fields.push(c.str_u16()?);
        }
        Some(Record { received_ts_ms, fields, payload: c.0.to_vec() })
    }
}

/// Result of scanning a segment.
#[derive(Debug)]
pub struct Scan {
    /// `None` if the header is missing, incomplete or damaged.
    pub header: Option<SegmentHeader>,
    /// Number of valid records.
    pub records: u64,
    /// Byte offset just after the last valid record (or after the header).
    pub valid_len: u64,
    /// `true` if the file ended exactly at a record boundary.
    pub clean: bool,
}

/// Read a segment from the start. Calls `on_header` once if the header is
/// valid, then `on_record` for every valid record, and stops at the first
/// damaged or incomplete one. An error from a callback ends the scan and is
/// returned.
///
/// Fails, instead of reporting damage, if the file is not a WAL segment or
/// has a format version this build does not know.
pub fn scan_segment(
    path: &Path,
    mut on_header: impl FnMut(&SegmentHeader) -> Result<()>,
    mut on_record: impl FnMut(Record) -> Result<()>,
) -> Result<Scan> {
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut r = BufReader::new(file);
    let mut scan = Scan { header: None, records: 0, valid_len: 0, clean: false };

    let mut prefix = [0u8; HEADER_PREFIX_LEN as usize];
    let n = read_full(&mut r, &mut prefix)?;
    if n >= 4 && &prefix[0..4] != MAGIC {
        bail!("{} is not a WAL segment", path.display());
    }
    if n < prefix.len() {
        return Ok(scan);
    }
    let version = u32::from_le_bytes(prefix[4..8].try_into().unwrap());
    ensure!(version == VERSION, "{}: unsupported WAL version {version}", path.display());

    let len_bytes: [u8; 4] = prefix[8..12].try_into().unwrap();
    let header_len = u32::from_le_bytes(len_bytes);
    if header_len > MAX_HEADER_LEN {
        return Ok(scan);
    }
    let mut body = vec![0u8; header_len as usize];
    let mut crc = [0u8; 4];
    if read_full(&mut r, &mut body)? < body.len()
        || read_full(&mut r, &mut crc)? < crc.len()
        || crc_of(&len_bytes, &body) != u32::from_le_bytes(crc)
    {
        return Ok(scan);
    }
    let Some(header) = SegmentHeader::decode_body(&body) else { return Ok(scan) };
    on_header(&header)?;
    let field_count = header.fields.len();
    scan.header = Some(header);
    scan.valid_len = HEADER_PREFIX_LEN + header_len as u64 + 4;

    loop {
        let mut frame = [0u8; 8];
        match read_full(&mut r, &mut frame)? {
            0 => {
                scan.clean = true; // ended exactly after a record
                return Ok(scan);
            }
            8 => {}
            _ => return Ok(scan), // torn frame header
        }
        let len_bytes: [u8; 4] = frame[0..4].try_into().unwrap();
        let len = u32::from_le_bytes(len_bytes);
        let crc = u32::from_le_bytes(frame[4..8].try_into().unwrap());
        if len > MAX_BODY_LEN {
            return Ok(scan);
        }
        let mut body = vec![0u8; len as usize];
        if read_full(&mut r, &mut body)? < body.len() || crc_of(&len_bytes, &body) != crc {
            return Ok(scan);
        }
        let Some(rec) = Record::decode_body(&body, field_count) else { return Ok(scan) };
        on_record(rec)?;
        scan.records += 1;
        scan.valid_len += 8 + len as u64;
    }
}

/// Like `read_exact`, but returns how many bytes were read instead of failing
/// at end of file. That lets us tell "no more records" from "half a record".
fn read_full(r: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// Fix up a segment left over from a crash: cut off the damaged tail and seal it.
fn recover_segment(open_path: &Path) -> Result<()> {
    let scan = scan_segment(open_path, |_| Ok(()), |_| Ok(()))?;
    let file = OpenOptions::new().write(true).open(open_path)?;
    let file_len = file.metadata()?.len();

    if scan.header.is_none() {
        // The header is fsynced before any record is written, so a damaged
        // header normally means we crashed while creating the segment and
        // nothing was acknowledged from it. Only then is deleting safe.
        if file_len <= header_end_upper_bound(open_path)? {
            eprintln!("wal: removing segment with incomplete header {}", open_path.display());
            drop(file);
            fs::remove_file(open_path)?;
            return Ok(());
        }
        bail!(
            "{} has a damaged header but contains data after it; \
             refusing to delete it. Move the file away to continue.",
            open_path.display()
        );
    }

    if file_len > scan.valid_len {
        eprintln!(
            "wal: truncating {} to {} bytes (dropping an unacknowledged partial record)",
            open_path.display(),
            scan.valid_len
        );
        file.set_len(scan.valid_len)?;
    }
    fsync(&file, open_path)?;

    let sealed = open_path.with_extension(""); // strips ".open", leaving ".wal"
    fs::rename(open_path, &sealed)?;
    eprintln!("wal: sealed recovered segment {} ({} records)", sealed.display(), scan.records);
    Ok(())
}

/// Where the header would end according to its (possibly damaged) length
/// field. Used to decide whether a damaged segment has data past its header.
fn header_end_upper_bound(path: &Path) -> Result<u64> {
    let mut prefix = [0u8; HEADER_PREFIX_LEN as usize];
    let n = read_full(&mut File::open(path)?, &mut prefix)?;
    if n < prefix.len() {
        return Ok(HEADER_PREFIX_LEN);
    }
    let header_len = u32::from_le_bytes(prefix[8..12].try_into().unwrap()).min(MAX_HEADER_LEN);
    Ok(HEADER_PREFIX_LEN + header_len as u64 + 4)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    const DAY1: u64 = MS_PER_DAY + 1_000;
    const DAY2: u64 = 2 * MS_PER_DAY + 1_000;

    fn header() -> SegmentHeader {
        SegmentHeader {
            statics: vec![("source".into(), "test".into())],
            fields: vec!["topic".into()],
        }
    }

    fn rec(ts: u64, n: u8) -> Record {
        Record { received_ts_ms: ts, fields: vec![format!("t/{n}")], payload: vec![n; 10 + n as usize] }
    }

    fn append(wal: &mut Wal, r: &Record) {
        let fields: Vec<&str> = r.fields.iter().map(String::as_str).collect();
        wal.append(r.received_ts_ms, &fields, &r.payload).unwrap();
    }

    fn read_all(path: &Path) -> (Vec<Record>, Scan) {
        let mut out = Vec::new();
        let scan = scan_segment(
            path,
            |_| Ok(()),
            |r| {
                out.push(r);
                Ok(())
            },
        )
        .unwrap();
        (out, scan)
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != SEQ_FILE)
            .collect();
        v.sort();
        v
    }

    #[test]
    fn file_names_carry_an_iso_date_and_old_names_still_parse() {
        assert_eq!(iso_date(0), "1970-01-01");
        assert_eq!(iso_date(20_787), "2026-11-30");
        assert_eq!(parse_seq("seg-0000000000000042-2026-11-30.wal"), Some(42));
        assert_eq!(parse_seq("seg-0000000000000042-2026-11-30.wal.open"), Some(42));
        assert_eq!(parse_seq("seg-0000000000000042-20787.wal"), Some(42));
    }

    #[test]
    fn roundtrip() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        for n in 0..3 {
            append(&mut wal, &rec(DAY1, n));
        }
        wal.commit().unwrap();
        wal.seal_current().unwrap();

        let files = names(dir.path());
        assert_eq!(files, vec!["seg-0000000000000000-1970-01-02.wal"]);
        let (records, scan) = read_all(&dir.path().join(&files[0]));
        assert_eq!(records, vec![rec(DAY1, 0), rec(DAY1, 1), rec(DAY1, 2)]);
        assert_eq!(scan.header, Some(header()));
        assert!(scan.clean);
    }

    #[test]
    fn records_without_fields_carry_only_timestamp_and_payload() {
        let dir = tempdir().unwrap();
        let static_only = SegmentHeader {
            statics: vec![("topic".into(), "sensors/a".into())],
            fields: vec![],
        };
        let mut wal = Wal::open(dir.path(), &static_only).unwrap();
        wal.append(DAY1, &[], b"2.5991238").unwrap();
        wal.commit().unwrap();
        wal.seal_current().unwrap();

        let path = dir.path().join("seg-0000000000000000-1970-01-02.wal");
        let header_len = static_only.encode().unwrap().len() as u64;
        // frame (len + crc) + timestamp + payload
        assert_eq!(fs::metadata(&path).unwrap().len(), header_len + 8 + 8 + 9);
        let (records, scan) = read_all(&path);
        assert_eq!(scan.header, Some(static_only));
        assert_eq!(records[0].payload, b"2.5991238");
        assert!(records[0].fields.is_empty());
    }

    #[test]
    fn wrong_number_of_field_values_is_rejected() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        assert!(wal.append(DAY1, &[], b"x").is_err());
        assert!(wal.append(DAY1, &["a", "b"], b"x").is_err());
    }

    #[test]
    fn duplicate_header_names_are_rejected() {
        let dir = tempdir().unwrap();
        let bad = SegmentHeader {
            statics: vec![("topic".into(), "a".into())],
            fields: vec!["topic".into()],
        };
        assert!(Wal::open(dir.path(), &bad).is_err());
    }

    #[test]
    fn rotates_when_the_day_changes() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        append(&mut wal, &rec(DAY1, 1));
        append(&mut wal, &rec(DAY2, 2));
        wal.commit().unwrap();

        assert_eq!(
            names(dir.path()),
            vec!["seg-0000000000000000-1970-01-02.wal", "seg-0000000000000001-1970-01-03.wal.open"]
        );
    }

    #[test]
    fn idle_rotation_seals_the_segment() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        append(&mut wal, &rec(DAY1, 1));
        wal.commit().unwrap();
        wal.rotate_if_needed(DAY1 + 1000).unwrap();
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal.open"]);
        wal.rotate_if_needed(DAY2).unwrap();
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal"]);
    }

    #[test]
    fn recovery_drops_a_torn_tail_and_seals() {
        let dir = tempdir().unwrap();
        {
            let mut wal = Wal::open(dir.path(), &header()).unwrap();
            append(&mut wal, &rec(DAY1, 1));
            append(&mut wal, &rec(DAY1, 2));
            wal.commit().unwrap();
            // simulate a crash in the middle of the third record
            append(&mut wal, &rec(DAY1, 3));
            wal.commit().unwrap();
            let path = dir.path().join("seg-0000000000000000-1970-01-02.wal.open");
            let len = fs::metadata(&path).unwrap().len();
            OpenOptions::new().write(true).open(&path).unwrap().set_len(len - 5).unwrap();
            std::mem::forget(wal); // no Drop-time flush, like a crash
        }

        let wal = Wal::open(dir.path(), &header()).unwrap();
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal"]);
        let (records, scan) = read_all(&dir.path().join("seg-0000000000000000-1970-01-02.wal"));
        assert_eq!(records, vec![rec(DAY1, 1), rec(DAY1, 2)]);
        assert!(scan.clean);
        assert_eq!(wal.next_seq, 1);
    }

    #[test]
    fn recovery_removes_a_segment_with_a_torn_header() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("seg-0000000000000000-1970-01-02.wal.open");
        let full = header().encode().unwrap();
        fs::write(&path, &full[..full.len() - 3]).unwrap();

        Wal::open(dir.path(), &header()).unwrap();
        assert!(names(dir.path()).is_empty());
    }

    #[test]
    fn recovery_refuses_a_damaged_header_with_data_after_it() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("seg-0000000000000000-1970-01-02.wal.open");
        let mut bytes = header().encode().unwrap();
        bytes[14] ^= 0xff; // inside the header body
        bytes.extend_from_slice(&[0u8; 40]); // looks like records follow
        fs::write(&path, bytes).unwrap();

        assert!(Wal::open(dir.path(), &header()).is_err());
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal.open"]);
    }

    #[test]
    fn unknown_version_is_an_error_not_damage() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("seg-0000000000000000-1970-01-02.wal.open");
        let mut bytes = header().encode().unwrap();
        bytes[4..8].copy_from_slice(&1u32.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        assert!(Wal::open(dir.path(), &header()).is_err());
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal.open"]);
    }

    #[test]
    fn corrupt_byte_stops_the_scan_at_that_record() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        for n in 0..3 {
            append(&mut wal, &rec(DAY1, n));
        }
        wal.commit().unwrap();
        wal.seal_current().unwrap();

        let path = dir.path().join("seg-0000000000000000-1970-01-02.wal");
        let mut bytes = fs::read(&path).unwrap();
        let header_len = header().encode().unwrap().len();
        let first_record_len = 8 + 8 + (2 + 3) + 10; // frame, ts, "t/0", payload
        bytes[header_len + first_record_len + 12] ^= 0xff;
        fs::write(&path, bytes).unwrap();

        let (records, scan) = read_all(&path);
        assert_eq!(records, vec![rec(DAY1, 0)]);
        assert!(!scan.clean);
    }

    /// Throughput benchmark, not a correctness test. Run with:
    /// `cargo test --release bench_append -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_append() {
        const N: u64 = 1_000_000;
        let payload = b"2.5991238, 1.29991921, 0.213319, 2026-12-22T00:01:11,222";
        let topic = "sensors/device-0042/telemetry";
        let static_topic = SegmentHeader { statics: vec![("topic".into(), topic.into())], fields: vec![] };
        let topic_field = SegmentHeader { statics: vec![], fields: vec!["topic".into()] };

        for (label, header, fields) in
            [("static topic", &static_topic, &[][..]), ("topic field", &topic_field, &[topic][..])]
        {
            for commit_every in [100, 1_000, N] {
                let dir = tempdir().unwrap();
                let mut wal = Wal::open(dir.path(), header).unwrap();
                let start = std::time::Instant::now();
                for i in 0..N {
                    wal.append(DAY1 + i, fields, payload).unwrap();
                    if (i + 1) % commit_every == 0 {
                        wal.commit().unwrap();
                    }
                }
                wal.commit().unwrap();
                let secs = start.elapsed().as_secs_f64();
                wal.seal_current().unwrap();
                let size: u64 = fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum();
                println!(
                    "{label:12} commit every {commit_every:>7}: {secs:6.2} s  {:>9.0} msg/s  {:>6.1} MB  {:>6} fsyncs",
                    N as f64 / secs,
                    size as f64 / 1e6,
                    N.div_ceil(commit_every)
                );
            }
        }
    }

    #[test]
    fn restart_continues_the_sequence() {
        let dir = tempdir().unwrap();
        {
            let mut wal = Wal::open(dir.path(), &header()).unwrap();
            append(&mut wal, &rec(DAY1, 1));
            wal.commit().unwrap();
            wal.seal_current().unwrap();
        }
        let mut wal = Wal::open(dir.path(), &header()).unwrap();
        append(&mut wal, &rec(DAY1, 2));
        wal.commit().unwrap();
        assert_eq!(
            names(dir.path()),
            vec!["seg-0000000000000000-1970-01-02.wal", "seg-0000000000000001-1970-01-02.wal.open"]
        );
    }

    fn write_one_sealed_segment(dir: &Path) {
        let mut wal = Wal::open(dir, &header()).unwrap();
        append(&mut wal, &rec(DAY1, 1));
        wal.commit().unwrap();
        wal.seal_current().unwrap();
    }

    #[test]
    fn numbering_continues_after_every_segment_was_deleted() {
        let dir = tempdir().unwrap();
        write_one_sealed_segment(dir.path());
        fs::remove_file(dir.path().join("seg-0000000000000000-1970-01-02.wal")).unwrap(); // like the converter
        write_one_sealed_segment(dir.path());
        assert_eq!(names(dir.path()), vec!["seg-0000000000000001-1970-01-02.wal"]);
    }

    #[test]
    fn numbering_continues_from_the_files_if_the_counter_file_is_lost() {
        let dir = tempdir().unwrap();
        write_one_sealed_segment(dir.path());
        fs::remove_file(dir.path().join(SEQ_FILE)).unwrap();
        write_one_sealed_segment(dir.path());
        assert_eq!(names(dir.path()), vec!["seg-0000000000000000-1970-01-02.wal", "seg-0000000000000001-1970-01-02.wal"]);
    }

    #[test]
    fn a_damaged_counter_file_is_an_error() {
        let dir = tempdir().unwrap();
        write_one_sealed_segment(dir.path());
        fs::write(dir.path().join(SEQ_FILE), "garbage").unwrap();
        assert!(Wal::open(dir.path(), &header()).is_err());
    }
}
