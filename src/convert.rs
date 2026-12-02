//! Converter: turns every sealed WAL segment into one Parquet file, with the
//! columns defined by `[csv.mapping]` or `[json.mapping]`.
//!
//! Each column takes its value from the payload (a CSV column number or a JSON
//! Pointer) or from the record and segment header (`$topic`, `$received_ts`,
//! ...) and has a fixed type. The header statics (`source`, `broker`, ...) also go into the
//! key-value metadata of the Parquet file, next to `s2p.segment` and
//! `s2p.segment_bytes`, which say which segment the file came from.
//!
//! # JSON and explode
//!
//! A JSON message is one row, or with `json.explode` one row per element of
//! the array at that pointer. Columns with an `@/...` source read from the
//! element, all others from the whole message (so a device id is repeated in
//! every row). An empty array gives no rows. If the pointer does not lead to
//! an array, the message gives one row in which the `@` columns are bad.
//!
//! # Values that do not fit
//!
//! All columns are nullable.
//!
//! * An empty value is null. That is normal data and is not reported. In JSON
//!   a missing key and `null` count as empty.
//! * A value that does not parse as its type, a message with too few values,
//!   or a payload that is not UTF-8 or not JSON is also null, but is counted. Per column
//!   and segment one line reports the count and the first example, so a wrong
//!   type in the config gives one line, not one per message. The share of bad
//!   values is counted in rows.
//! * The segment is deleted after conversion, so the original text would be
//!   gone. If more than half of the values of one column fail, the config is
//!   almost certainly wrong: the segment is then not converted and not
//!   deleted, and the run stops with an error.
//!
//! # Safety of the handover
//!
//! The converter only reads sealed `.wal` files, never the `.wal.open` file
//! that ingest is writing. For each segment it
//!
//! 1. writes `<name>.parquet.tmp` and fsyncs it,
//! 2. renames it to `<name>.parquet` and fsyncs the directory,
//! 3. deletes the segment and fsyncs the WAL directory.
//!
//! A crash at any point is safe. Before step 2 the segment is untouched and the
//! next run starts over. Between 2 and 3 the next run finds the finished file,
//! sees from its metadata that it came from this very segment, and only
//! deletes the segment. An existing file that came from a different segment is
//! never overwritten: that is an error, because it means segment numbers were
//! reused, and the existing file is somebody's data.
//!
//! A damaged segment (a record fails its checksum before the end of the file)
//! is not converted and not deleted. The run stops with an error, so nothing
//! is lost silently; an operator has to look at it (`dump` shows where it
//! ends).

use std::cell::RefCell;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use parquet::basic::{LogicalType, Repetition, TimeUnit, Type as PhysicalType};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DataType, DoubleType, Int64Type};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::types::{Type, TypePtr};

use crate::config::{Column, ColumnType, Compression, Config, Format, Source};
use crate::wal::{self, Record, SegmentHeader};

/// Rows buffered in memory before they are written as one Parquet row group.
/// Fixed, not configurable: it bounds the memory the converter needs.
const ROW_GROUP_ROWS: usize = 100_000;
/// A column where more than this fraction of the values fail makes the
/// segment fail (see the module docs).
const MAX_BAD_FRACTION: f64 = 0.5;
/// Metadata keys naming the segment a Parquet file came from.
const META_SEGMENT: &str = "s2p.segment";
const META_BYTES: &str = "s2p.segment_bytes";
/// Longest piece of a bad value quoted in a report.
const SAMPLE_LEN: usize = 40;

/// What the converter needs from the config: where to write, how to read a payload.
pub struct Settings {
    pub dir: PathBuf,
    pub format: Format,
    pub compression: Compression,
}

pub fn run(cfg: &Config) -> Result<()> {
    let (compression, is_default) = cfg.parquet.compression();
    eprintln!(
        "convert: compression = {}{}",
        compression.name(),
        if is_default { " (default)" } else { "" }
    );
    convert_dir(
        &cfg.wal.dir,
        &Settings { dir: cfg.parquet.dir.clone(), format: cfg.format(), compression },
    )
}

/// Convert every sealed segment in `wal_dir`, oldest first, into `cfg.dir`.
fn convert_dir(wal_dir: &Path, cfg: &Settings) -> Result<()> {
    let out_dir = cfg.dir.as_path();
    fs::create_dir_all(out_dir).with_context(|| format!("creating {}", out_dir.display()))?;
    remove_stale_tmp_files(out_dir)?;

    let mut segments = Vec::new();
    for entry in fs::read_dir(wal_dir).with_context(|| format!("reading {}", wal_dir.display()))? {
        let path = entry?.path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.starts_with("seg-") && name.ends_with(".wal") {
            segments.push(path);
        }
    }
    segments.sort(); // names start with the zero-padded sequence number

    for path in &segments {
        convert_segment(path, wal_dir, cfg)
            .with_context(|| format!("converting {}", path.display()))?;
    }
    eprintln!("convert: {} segment(s) handled", segments.len());
    Ok(())
}

/// A crash can leave a half-written `.parquet.tmp` behind. It is never
/// complete, so it is always safe to delete.
fn remove_stale_tmp_files(out_dir: &Path) -> Result<()> {
    for entry in fs::read_dir(out_dir)? {
        let path = entry?.path();
        if path.to_str().is_some_and(|p| p.ends_with(".parquet.tmp")) {
            fs::remove_file(&path)?;
        }
    }
    Ok(())
}

fn convert_segment(path: &Path, wal_dir: &Path, cfg: &Settings) -> Result<()> {
    let name = path.file_name().and_then(|n| n.to_str()).context("segment name is not UTF-8")?;
    let stem = name.strip_suffix(".wal").context("not a sealed segment")?;
    let tmp_path = cfg.dir.join(format!("{stem}.parquet.tmp"));
    let final_path = cfg.dir.join(format!("{stem}.parquet"));
    let segment_bytes = fs::metadata(path)?.len();

    let records = write_tmp(path, &tmp_path, name, segment_bytes, cfg)
        .inspect_err(|_| _ = fs::remove_file(&tmp_path))?;

    if records > 0 {
        publish(&tmp_path, &final_path, name, segment_bytes)
            .inspect_err(|_| _ = fs::remove_file(&tmp_path))?;
        wal::sync_dir(&cfg.dir)?;
    }
    // A segment without records (its only record was torn off by recovery)
    // has nothing to convert, so it is simply removed.
    fs::remove_file(path)?;
    wal::sync_dir(wal_dir)?;
    eprintln!("convert: {name}: {records} records");
    Ok(())
}

/// Read the segment and write all its records into `tmp_path`, fsynced.
/// Returns the number of records; with zero records no file is left behind.
fn write_tmp(
    path: &Path,
    tmp_path: &Path,
    name: &str,
    segment_bytes: u64,
    cfg: &Settings,
) -> Result<u64> {
    // Both callbacks use the output: the first creates it, the second fills it.
    let output: RefCell<Option<Output>> = RefCell::new(None);
    let scan = wal::scan_segment(
        path,
        |header| {
            *output.borrow_mut() = Some(Output::create(tmp_path, header, name, segment_bytes, cfg)?);
            Ok(())
        },
        |record| output.borrow_mut().as_mut().expect("the header comes first").push(record),
    )?;
    if scan.header.is_none() {
        bail!("the segment has no valid header");
    }
    if !scan.clean {
        bail!("the segment is damaged after {} valid records, not converting it", scan.records);
    }
    let output = output.into_inner().expect("a valid header was seen");
    if scan.records == 0 {
        drop(output);
        fs::remove_file(tmp_path)?;
        return Ok(0);
    }
    output.check_values(name)?;
    output.finish(tmp_path)?;
    Ok(scan.records)
}

/// Move the finished temporary file into place, never replacing a file from
/// another segment.
fn publish(tmp_path: &Path, final_path: &Path, name: &str, segment_bytes: u64) -> Result<()> {
    if final_path.exists() {
        if !is_output_of(final_path, name, segment_bytes)? {
            bail!(
                "{} already exists and was not written from this segment; refusing to overwrite it",
                final_path.display()
            );
        }
        // An earlier run finished this file but stopped before deleting the segment.
        fs::remove_file(tmp_path)?;
        return Ok(());
    }
    fs::rename(tmp_path, final_path)?;
    Ok(())
}

/// Does this Parquet file say it came from this segment?
fn is_output_of(parquet: &Path, name: &str, segment_bytes: u64) -> Result<bool> {
    let file = File::open(parquet)?;
    let reader = SerializedFileReader::new(file)
        .with_context(|| format!("{} is not a readable Parquet file", parquet.display()))?;
    let meta = reader.metadata().file_metadata().key_value_metadata();
    let get = |key: &str| {
        meta.and_then(|all| all.iter().find(|kv| kv.key == key)).and_then(|kv| kv.value.as_deref())
    };
    Ok(get(META_SEGMENT) == Some(name) && get(META_BYTES) == Some(segment_bytes.to_string().as_str()))
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// A mapping column with its source resolved against one segment header.
struct Planned {
    name: String,
    ty: ColumnType,
    source: Resolved,
}

enum Resolved {
    /// The CSV value at this position.
    CsvIndex(usize),
    /// A JSON Pointer into the whole message.
    JsonPointer(String),
    /// A JSON Pointer into the exploded element (empty: the element itself).
    JsonRelative(String),
    ReceivedTs,
    Payload,
    /// The record field at this position in the header's field list.
    Field(usize),
    /// A header static: the same for every record of the segment.
    Static(String),
}

/// Look up every `$name` in the segment header. Record fields come first,
/// then statics (ADR 3), then the built-ins. Done once per segment, so a
/// misspelled name fails before any record is read.
fn resolve(columns: &[Column], header: &SegmentHeader) -> Result<Vec<Planned>> {
    columns
        .iter()
        .map(|column| {
            let source = match &column.source {
                Source::Index(i) => Resolved::CsvIndex(*i),
                Source::Pointer(p) => Resolved::JsonPointer(p.clone()),
                Source::Relative(p) => Resolved::JsonRelative(p.clone()),
                Source::Name(name) => {
                    if let Some(i) = header.fields.iter().position(|f| f == name) {
                        Resolved::Field(i)
                    } else if let Some((_, value)) = header.statics.iter().find(|(k, _)| k == name) {
                        Resolved::Static(value.clone())
                    } else if name == "received_ts" {
                        Resolved::ReceivedTs
                    } else if name == "payload" {
                        Resolved::Payload
                    } else {
                        let known: Vec<&str> = header
                            .fields
                            .iter()
                            .chain(header.statics.iter().map(|(k, _)| k))
                            .map(String::as_str)
                            .chain(["received_ts", "payload"])
                            .collect();
                        bail!(
                            "mapping column {:?}: ${name} is not in this segment (available: ${})",
                            column.name,
                            known.join(", $")
                        );
                    }
                }
            };
            Ok(Planned { name: column.name.clone(), ty: column.ty, source })
        })
        .collect()
}

/// The raw input of one cell, before it is parsed as the column's type.
#[derive(Clone, Copy)]
enum Raw<'a> {
    Text(&'a str),
    /// `$received_ts`: already a number.
    Millis(u64),
}

/// One parsed value. The variant always matches the column's type.
enum Value {
    I64(i64),
    F64(f64),
    Bool(bool),
    Str(ByteArray),
}

/// `None` means the raw value does not fit the type.
fn parse(ty: ColumnType, raw: Raw) -> Option<Value> {
    match (ty, raw) {
        (ColumnType::String, Raw::Text(s)) => Some(Value::Str(ByteArray::from(s.as_bytes().to_vec()))),
        (ColumnType::String, Raw::Millis(ms)) => {
            Some(Value::Str(ByteArray::from(ms.to_string().into_bytes())))
        }
        (ColumnType::I64, Raw::Text(s)) => s.parse().ok().map(Value::I64),
        (ColumnType::I64 | ColumnType::TimestampMs, Raw::Millis(ms)) => i64::try_from(ms).ok().map(Value::I64),
        (ColumnType::F64, Raw::Text(s)) => s.parse().ok().map(Value::F64),
        (ColumnType::F64, Raw::Millis(ms)) => Some(Value::F64(ms as f64)),
        (ColumnType::Bool, Raw::Text(s)) => parse_bool(s).map(Value::Bool),
        (ColumnType::Bool, Raw::Millis(_)) => None,
        (ColumnType::TimestampMs, Raw::Text(s)) => parse_timestamp_ms(s).map(Value::I64),
    }
}

fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" => Some(true),
        "0" => Some(false),
        _ if s.eq_ignore_ascii_case("true") => Some(true),
        _ if s.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

/// Milliseconds since 1970 from either a plain integer or an ISO 8601 date
/// and time. A time without a zone is read as UTC. ISO 8601 allows a comma
/// before the fraction (`11,222`), which is accepted too.
fn parse_timestamp_ms(s: &str) -> Option<i64> {
    if let Ok(ms) = s.parse::<i64>() {
        return Some(ms);
    }
    let s = s.replace(',', ".");
    if let Ok(with_zone) = chrono::DateTime::parse_from_rfc3339(&s) {
        return Some(with_zone.timestamp_millis());
    }
    chrono::NaiveDateTime::parse_from_str(&s, "%Y-%m-%dT%H:%M:%S%.f")
        .ok()
        .map(|naive| naive.and_utc().timestamp_millis())
}

/// What the columns of one Parquet row read from. `Err` holds the reason why
/// something is not available, for the report of bad values.
struct Row<'a> {
    record: &'a Record,
    /// The payload as text, if it is UTF-8.
    text: Option<&'a str>,
    /// CSV only: the values of the message.
    cells: &'a [&'a str],
    /// JSON only: the whole message.
    json: Result<&'a serde_json::Value, &'a str>,
    /// JSON with explode only: the element of this row.
    element: Result<&'a serde_json::Value, &'a str>,
}

/// The raw input for a column from a JSON value. A missing key and `null`
/// are empty (so null in Parquet, as an empty CSV value). Numbers and bools
/// are read through their text, so `3` fits an `i64` column, `3.5` does not.
/// An object or array only fits a string column, as JSON text.
fn json_raw<'a>(
    value: Option<&'a serde_json::Value>,
    ty: ColumnType,
    scratch: &'a mut String,
) -> Result<Raw<'a>, &'static str> {
    use serde_json::Value as J;
    match value {
        None | Some(J::Null) => Ok(Raw::Text("")),
        Some(J::String(s)) => Ok(Raw::Text(s)),
        Some(J::Bool(b)) => Ok(Raw::Text(if *b { "true" } else { "false" })),
        Some(J::Number(n)) => {
            *scratch = n.to_string();
            Ok(Raw::Text(scratch))
        }
        Some(nested) if ty == ColumnType::String => {
            *scratch = nested.to_string();
            Ok(Raw::Text(scratch))
        }
        Some(_) => Err("an object or array, not a single value"),
    }
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

/// The values of one column in the current row group. `defs` has one entry
/// per row: 1 for a value, 0 for null. `data` only holds the values.
struct ColumnBuf {
    data: Data,
    defs: Vec<i16>,
    /// Values that failed to parse, over the whole segment.
    bad: u64,
    /// The first of them, for the report.
    first_bad: Option<String>,
}

enum Data {
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bool(Vec<bool>),
    Str(Vec<ByteArray>),
}

impl ColumnBuf {
    fn new(ty: ColumnType) -> ColumnBuf {
        let data = match ty {
            ColumnType::I64 | ColumnType::TimestampMs => Data::I64(Vec::new()),
            ColumnType::F64 => Data::F64(Vec::new()),
            ColumnType::Bool => Data::Bool(Vec::new()),
            ColumnType::String => Data::Str(Vec::new()),
        };
        ColumnBuf { data, defs: Vec::new(), bad: 0, first_bad: None }
    }

    fn push_value(&mut self, value: Value) {
        self.defs.push(1);
        match (&mut self.data, value) {
            (Data::I64(v), Value::I64(x)) => v.push(x),
            (Data::F64(v), Value::F64(x)) => v.push(x),
            (Data::Bool(v), Value::Bool(x)) => v.push(x),
            (Data::Str(v), Value::Str(x)) => v.push(x),
            _ => unreachable!("`parse` returns the type of the column"),
        }
    }

    fn push_null(&mut self) {
        self.defs.push(0);
    }

    /// A null that is counted, with the offending text for the first one.
    fn push_bad(&mut self, record_no: u64, shown: &str) {
        self.defs.push(0);
        self.bad += 1;
        if self.first_bad.is_none() {
            let shown: String = shown.chars().take(SAMPLE_LEN).collect();
            self.first_bad = Some(format!("record {record_no}: {shown:?}"));
        }
    }

    fn clear(&mut self) {
        self.defs.clear();
        match &mut self.data {
            Data::I64(v) => v.clear(),
            Data::F64(v) => v.clear(),
            Data::Bool(v) => v.clear(),
            Data::Str(v) => v.clear(),
        }
    }
}

/// A Parquet file being written, with the rows of the current row group
/// collected column by column.
struct Output {
    writer: SerializedFileWriter<File>,
    format: Format,
    plan: Vec<Planned>,
    buffers: Vec<ColumnBuf>,
    /// Records seen so far, rows written so far (more than the records if
    /// JSON messages are exploded), and rows in the current row group.
    record_no: u64,
    total_rows: u64,
    rows: usize,
}

impl Output {
    fn create(
        tmp_path: &Path,
        header: &SegmentHeader,
        segment: &str,
        segment_bytes: u64,
        cfg: &Settings,
    ) -> Result<Output> {
        let plan = resolve(cfg.format.mapping(), header)?;

        let mut fields: Vec<TypePtr> = Vec::new();
        for column in &plan {
            let (physical, logical) = match column.ty {
                ColumnType::String => (PhysicalType::BYTE_ARRAY, Some(LogicalType::String)),
                ColumnType::I64 => (PhysicalType::INT64, None),
                ColumnType::F64 => (PhysicalType::DOUBLE, None),
                ColumnType::Bool => (PhysicalType::BOOLEAN, None),
                ColumnType::TimestampMs => {
                    (PhysicalType::INT64, Some(LogicalType::timestamp(true, TimeUnit::MILLIS)))
                }
            };
            fields.push(Arc::new(
                Type::primitive_type_builder(&column.name, physical)
                    .with_repetition(Repetition::OPTIONAL)
                    .with_logical_type(logical)
                    .build()?,
            ));
        }
        let schema = Arc::new(Type::group_type_builder("wal_record").with_fields(fields).build()?);

        let mut metadata: Vec<KeyValue> =
            header.statics.iter().map(|(k, v)| KeyValue::new(k.clone(), v.clone())).collect();
        metadata.push(KeyValue::new(META_SEGMENT.to_owned(), segment.to_owned()));
        metadata.push(KeyValue::new(META_BYTES.to_owned(), segment_bytes.to_string()));
        let compression = match cfg.compression {
            Compression::None => parquet::basic::Compression::UNCOMPRESSED,
            Compression::Snappy => parquet::basic::Compression::SNAPPY,
            Compression::Zstd => parquet::basic::Compression::ZSTD(Default::default()),
        };
        let props = Arc::new(
            WriterProperties::builder()
                .set_key_value_metadata(Some(metadata))
                .set_compression(compression)
                .build(),
        );

        let file = File::create(tmp_path).with_context(|| format!("creating {}", tmp_path.display()))?;
        let buffers = plan.iter().map(|c| ColumnBuf::new(c.ty)).collect();
        Ok(Output {
            writer: SerializedFileWriter::new(file, schema, props)?,
            format: cfg.format.clone(),
            plan,
            buffers,
            record_no: 0,
            total_rows: 0,
            rows: 0,
        })
    }

    fn push(&mut self, record: Record) -> Result<()> {
        self.record_no += 1;
        let text = std::str::from_utf8(&record.payload).ok();

        match self.format.clone() {
            Format::Csv(csv) => {
                // The CSV values of the payload, if it is text. Messages are one line.
                let cells: Vec<&str> = match text {
                    Some(t) => t.trim_end_matches(['\r', '\n']).split(csv.delimiter).map(str::trim).collect(),
                    None => Vec::new(),
                };
                self.add_row(&Row { record: &record, text, cells: &cells, json: Err(""), element: Err("") })
            }
            Format::Json(json) => {
                // `Err` carries the reason that is reported if a column needs the JSON.
                let root: Result<serde_json::Value, &str> = match text {
                    Some(_) => serde_json::from_slice(&record.payload).map_err(|_| "payload is not valid JSON"),
                    None => Err("payload is not UTF-8"),
                };
                let Some(path) = &json.explode else {
                    let json = root.as_ref().map_err(|e| *e);
                    return self.add_row(&Row { record: &record, text, cells: &[], json, element: Err("") });
                };
                let json = root.as_ref().map_err(|e| *e);
                // An array gives one row per element (none for an empty array). Anything
                // else gives one row, where the columns that read the element are bad.
                match json.map(|root| root.pointer(path)) {
                    Ok(Some(serde_json::Value::Array(items))) => {
                        for item in items {
                            self.add_row(&Row { record: &record, text, cells: &[], json, element: Ok(item) })?;
                        }
                        Ok(())
                    }
                    Ok(_) => {
                        let element = Err("json.explode does not point to an array");
                        self.add_row(&Row { record: &record, text, cells: &[], json, element })
                    }
                    Err(why) => self.add_row(&Row { record: &record, text, cells: &[], json, element: Err(why) }),
                }
            }
        }
    }

    /// Add one row, one value per column.
    fn add_row(&mut self, row: &Row) -> Result<()> {
        let record_no = self.record_no;
        for (column, buffer) in self.plan.iter().zip(&mut self.buffers) {
            let mut scratch = String::new(); // owns the text of a JSON number
            // `Err` means there is nothing to read here; it is counted as a bad value.
            let raw: Result<Raw, &str> = match &column.source {
                Resolved::CsvIndex(i) => row.cells.get(*i).map(|c| Raw::Text(c)).ok_or_else(|| {
                    if row.text.is_none() { "payload is not UTF-8" } else { "no such value" }
                }),
                Resolved::JsonPointer(p) => {
                    row.json.and_then(|root| json_raw(root.pointer(p), column.ty, &mut scratch))
                }
                Resolved::JsonRelative(p) => {
                    row.element.and_then(|el| json_raw(el.pointer(p), column.ty, &mut scratch))
                }
                Resolved::ReceivedTs => Ok(Raw::Millis(row.record.received_ts_ms)),
                Resolved::Payload => row.text.map(Raw::Text).ok_or("payload is not UTF-8"),
                Resolved::Field(i) => Ok(Raw::Text(&row.record.fields[*i])),
                Resolved::Static(value) => Ok(Raw::Text(value)),
            };
            match raw {
                Err(why) => buffer.push_bad(record_no, why),
                Ok(Raw::Text("")) => buffer.push_null(),
                Ok(raw) => match parse(column.ty, raw) {
                    Some(value) => buffer.push_value(value),
                    None => {
                        let shown = match raw {
                            Raw::Text(s) => s.to_owned(),
                            Raw::Millis(ms) => ms.to_string(),
                        };
                        buffer.push_bad(record_no, &shown);
                    }
                },
            }
        }

        self.rows += 1;
        self.total_rows += 1;
        if self.rows >= ROW_GROUP_ROWS {
            self.write_row_group()?;
        }
        Ok(())
    }

    /// Report the values that did not fit (one line per column), and fail if
    /// a column is mostly bad: the config is probably wrong.
    fn check_values(&self, segment: &str) -> Result<()> {
        let rows = self.total_rows;
        let mut failed: Option<String> = None;
        for (column, buffer) in self.plan.iter().zip(&self.buffers) {
            let Some(first) = &buffer.first_bad else { continue };
            let line = format!(
                "column {:?}: {} of {rows} values do not fit {}, first at {first}",
                column.name,
                buffer.bad,
                column.ty.name()
            );
            eprintln!("convert: {segment}: {line}");
            if buffer.bad as f64 > rows as f64 * MAX_BAD_FRACTION && failed.is_none() {
                failed = Some(line);
            }
        }
        match failed {
            Some(line) => bail!(
                "more than half of the values of a column do not fit its type, so the mapping is \
                 probably wrong; the segment was not converted. {line}"
            ),
            None => Ok(()),
        }
    }

    /// Write the collected rows as one row group, columns in schema order.
    fn write_row_group(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let mut group = self.writer.next_row_group()?;
        for buffer in &self.buffers {
            match &buffer.data {
                Data::I64(values) => write_column::<Int64Type>(&mut group, values, &buffer.defs)?,
                Data::F64(values) => write_column::<DoubleType>(&mut group, values, &buffer.defs)?,
                Data::Bool(values) => write_column::<BoolType>(&mut group, values, &buffer.defs)?,
                Data::Str(values) => write_column::<ByteArrayType>(&mut group, values, &buffer.defs)?,
            }
        }
        group.close()?;

        self.buffers.iter_mut().for_each(ColumnBuf::clear);
        self.rows = 0;
        Ok(())
    }

    /// Write the last rows and the footer, then fsync the file.
    fn finish(mut self, tmp_path: &Path) -> Result<()> {
        self.write_row_group()?;
        let file = self.writer.into_inner()?; // writes the footer
        wal::fsync(&file, tmp_path)?;
        Ok(())
    }
}

fn write_column<T: DataType>(
    group: &mut SerializedRowGroupWriter<'_, File>,
    values: &[T::T],
    defs: &[i16],
) -> Result<()> {
    let mut column = group.next_column()?.context("fewer columns in the file than expected")?;
    column.typed::<T>().write_batch(values, Some(defs), None)?;
    column.close()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::Wal;
    use parquet::record::{Row, RowAccessor};
    use crate::config::{CsvConfig, JsonConfig};
    use tempfile::tempdir;

    const TS: u64 = 86_400_000 + 5_000;
    const NAME: &str = "seg-0000000000000000-1970-01-02.wal";
    const PARQUET: &str = "seg-0000000000000000-1970-01-02.parquet";

    fn header(fields: &[&str]) -> SegmentHeader {
        SegmentHeader {
            statics: vec![("source".into(), "test".into())],
            fields: fields.iter().map(|f| f.to_string()).collect(),
        }
    }

    /// Shorthand for tests: `"0, f64"` or `"$topic, string"`.
    fn column(name: &str, spec: &str) -> Column {
        let (source, ty) = spec.rsplit_once(',').unwrap();
        let source = source.trim();
        let source = if let Some(n) = source.strip_prefix('$') {
            Source::Name(n.to_owned())
        } else if let Some(rest) = source.strip_prefix('@') {
            Source::Relative(rest.to_owned())
        } else if source.starts_with('/') {
            Source::Pointer(source.to_owned())
        } else {
            Source::Index(source.parse().unwrap())
        };
        Column { name: name.to_owned(), source, ty: ColumnType::parse(ty.trim()).unwrap() }
    }

    fn config(out_dir: &Path, mapping: &[(&str, &str)]) -> Settings {
        Settings {
            dir: out_dir.to_owned(),
            format: Format::Csv(CsvConfig {
                delimiter: ',',
                mapping: mapping.iter().map(|(n, s)| column(n, s)).collect(),
            }),
            compression: Compression::None,
        }
    }

    /// received, topic, value (first CSV value as f64), label (second as string)
    const MAPPING: [(&str, &str); 4] = [
        ("received", "$received_ts, timestamp_ms"),
        ("topic", "$topic, string"),
        ("value", "0, f64"),
        ("label", "1, string"),
    ];

    /// Write one segment with the given payloads (field `topic` = "t/1") and seal it.
    fn write_segment(dir: &Path, payloads: &[String]) {
        let mut wal = Wal::open(dir, &header(&["topic"])).unwrap();
        for (i, payload) in payloads.iter().enumerate() {
            wal.append(TS + i as u64, &["t/1"], payload.as_bytes()).unwrap();
        }
        wal.commit().unwrap();
        wal.seal_current().unwrap();
    }

    fn payloads(texts: &[&str]) -> Vec<String> {
        texts.iter().map(|t| t.to_string()).collect()
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "next-seq")
            .collect();
        v.sort();
        v
    }

    fn open_parquet(out_dir: &Path) -> SerializedFileReader<File> {
        SerializedFileReader::new(File::open(out_dir.join(PARQUET)).unwrap()).unwrap()
    }

    fn rows(out_dir: &Path) -> Vec<Row> {
        open_parquet(out_dir).get_row_iter(None).unwrap().map(|r| r.unwrap()).collect()
    }

    #[test]
    fn converts_a_segment_and_removes_it() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a", "2.5, b", "3.5, c"]));
        convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap();

        assert!(names(wal_dir.path()).is_empty());
        assert_eq!(names(out_dir.path()), vec![PARQUET]);

        let reader = open_parquet(out_dir.path());
        assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
        let meta = reader.metadata().file_metadata().key_value_metadata().unwrap();
        assert!(meta.iter().any(|kv| kv.key == "source" && kv.value.as_deref() == Some("test")));

        let rows = rows(out_dir.path());
        assert_eq!(rows[1].get_timestamp_millis(0).unwrap(), (TS + 1) as i64);
        assert_eq!(rows[1].get_string(1).unwrap(), "t/1");
        assert_eq!(*rows[1].get_double(2).as_ref().unwrap(), 2.5);
        assert_eq!(rows[1].get_string(3).unwrap(), "b");
    }

    #[test]
    fn columns_follow_the_order_of_the_mapping() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a"]));
        convert_dir(wal_dir.path(), &config(out_dir.path(), &[("z", "1, string"), ("a", "0, f64")])).unwrap();

        let reader = open_parquet(out_dir.path());
        let schema = reader.metadata().file_metadata().schema_descr();
        let names: Vec<_> = schema.columns().iter().map(|c| c.name().to_owned()).collect();
        assert_eq!(names, ["z", "a"]);
    }

    #[test]
    fn large_segments_become_several_row_groups() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &vec!["1.5, a".to_string(); ROW_GROUP_ROWS + 5]);
        convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap();

        let reader = open_parquet(out_dir.path());
        assert_eq!(reader.metadata().num_row_groups(), 2);
        assert_eq!(reader.metadata().file_metadata().num_rows(), ROW_GROUP_ROWS as i64 + 5);
    }

    #[test]
    fn empty_and_bad_values_become_null() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        // fine, empty value, not a number, too few values, fine
        write_segment(wal_dir.path(), &payloads(&["1.5, a", ", b", "abc, c", "4.5", "5.5, e"]));
        convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap();

        let rows = rows(out_dir.path());
        assert_eq!(rows.len(), 5);
        assert!(rows[0].get_double(2).is_ok());
        assert!(rows[1].get_double(2).is_err()); // empty: null
        assert!(rows[2].get_double(2).is_err()); // not a number: null
        assert!(rows[3].get_string(3).is_err()); // second value missing: null
        assert_eq!(rows[4].get_string(3).unwrap(), "e");
        assert_eq!(rows[2].get_string(3).unwrap(), "c"); // other columns of that row are fine
    }

    #[test]
    fn a_column_that_mostly_fails_stops_the_conversion() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["x, a", "y, b", "z, c", "1.5, d"]));
        let err = convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap_err();
        assert!(format!("{err:#}").contains("more than half"), "{err:#}");
        assert!(format!("{err:#}").contains("\"value\""), "{err:#}");
        assert_eq!(names(wal_dir.path()), vec![NAME]); // still there
        assert!(names(out_dir.path()).is_empty()); // no file, no .tmp
    }

    #[test]
    fn a_payload_that_is_not_text_counts_as_bad() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        let mut wal = Wal::open(wal_dir.path(), &header(&["topic"])).unwrap();
        for i in 0..4u64 {
            let payload: &[u8] = if i == 2 { &[0xFF, 0xFE] } else { b"1.5, a" };
            wal.append(TS + i, &["t/1"], payload).unwrap();
        }
        wal.commit().unwrap();
        wal.seal_current().unwrap();

        convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap();
        let rows = rows(out_dir.path());
        assert!(rows[2].get_double(2).is_err());
        assert_eq!(rows[2].get_string(1).unwrap(), "t/1"); // $topic does not need the payload
    }

    #[test]
    fn a_name_that_is_not_in_the_segment_is_an_error() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a"]));
        let cfg = config(out_dir.path(), &[("x", "$tpoic, string")]);
        let err = convert_dir(wal_dir.path(), &cfg).unwrap_err();
        assert!(format!("{err:#}").contains("$tpoic is not in this segment"), "{err:#}");
        assert_eq!(names(wal_dir.path()), vec![NAME]);
        assert!(names(out_dir.path()).is_empty());
    }

    #[test]
    fn statics_and_the_payload_can_be_used_as_sources() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a"]));
        let cfg = config(out_dir.path(), &[("src", "$source, string"), ("raw", "$payload, string")]);
        convert_dir(wal_dir.path(), &cfg).unwrap();
        let rows = rows(out_dir.path());
        assert_eq!(rows[0].get_string(0).unwrap(), "test");
        assert_eq!(rows[0].get_string(1).unwrap(), "1.5, a");
    }

    #[test]
    fn running_again_after_a_crash_before_the_delete_is_harmless() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a", "2.5, b"]));
        let cfg = config(out_dir.path(), &MAPPING);
        let segment = wal_dir.path().join(NAME);
        let copy = fs::read(&segment).unwrap();
        convert_dir(wal_dir.path(), &cfg).unwrap();

        fs::write(&segment, copy).unwrap(); // as if the delete had not happened
        convert_dir(wal_dir.path(), &cfg).unwrap();
        assert!(names(wal_dir.path()).is_empty());
        assert_eq!(names(out_dir.path()), vec![PARQUET]);
    }

    #[test]
    fn a_file_from_another_segment_is_never_overwritten() {
        let (wal_dir, out_dir, other_dir) = (tempdir().unwrap(), tempdir().unwrap(), tempdir().unwrap());
        let cfg = config(out_dir.path(), &MAPPING);
        write_segment(wal_dir.path(), &payloads(&["1.5, a", "2.5, b"]));
        convert_dir(wal_dir.path(), &cfg).unwrap();

        // A different segment that ends up with the same name (numbers were reused).
        write_segment(other_dir.path(), &payloads(&["1.5, a", "2.5, b", "3.5, c", "4.5, d", "5.5, e"]));
        fs::copy(other_dir.path().join(NAME), wal_dir.path().join(NAME)).unwrap();

        let err = convert_dir(wal_dir.path(), &cfg).unwrap_err();
        assert!(format!("{err:#}").contains("refusing to overwrite"), "{err:#}");
        assert_eq!(names(wal_dir.path()), vec![NAME]); // still there
        assert_eq!(names(out_dir.path()), vec![PARQUET]); // no .tmp left
    }

    #[test]
    fn a_damaged_segment_is_left_alone() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&["1.5, a", "2.5, b", "3.5, c"]));
        let segment = wal_dir.path().join(NAME);
        let mut bytes = fs::read(&segment).unwrap();
        let last = bytes.len() - 5;
        bytes[last] ^= 0xFF; // corrupt the last record
        fs::write(&segment, bytes).unwrap();

        assert!(convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).is_err());
        assert_eq!(names(wal_dir.path()), vec![NAME]);
        assert!(names(out_dir.path()).is_empty());
    }

    #[test]
    fn a_segment_without_records_is_removed_without_output() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        {
            let mut wal = Wal::open(wal_dir.path(), &header(&["topic"])).unwrap();
            wal.append(TS, &["t/1"], b"1.5, a").unwrap();
            wal.commit().unwrap();
            std::mem::forget(wal); // like a crash: the segment stays `.open`
        }
        let open = wal_dir.path().join("seg-0000000000000000-1970-01-02.wal.open");
        let len = fs::metadata(&open).unwrap().len();
        fs::OpenOptions::new().write(true).open(&open).unwrap().set_len(len - 3).unwrap(); // torn record
        drop(Wal::open(wal_dir.path(), &header(&["topic"])).unwrap()); // recovery seals it

        convert_dir(wal_dir.path(), &config(out_dir.path(), &MAPPING)).unwrap();
        assert!(names(wal_dir.path()).is_empty());
        assert!(names(out_dir.path()).is_empty());
    }

    #[test]
    fn timestamps_accept_numbers_and_iso_8601() {
        let expected = Some(1_797_897_671_222); // 2026-12-22T00:01:11.222Z
        assert_eq!(parse_timestamp_ms("1797897671222"), expected);
        assert_eq!(parse_timestamp_ms("2026-12-22T00:01:11.222Z"), expected);
        assert_eq!(parse_timestamp_ms("2026-12-22T00:01:11,222Z"), expected);
        assert_eq!(parse_timestamp_ms("2026-12-22T01:01:11.222+01:00"), expected);
        assert_eq!(parse_timestamp_ms("2026-12-22T00:01:11.222"), expected); // no zone: UTC
        assert_eq!(parse_timestamp_ms("2026-12-22T00:01:11,222"), expected);
        assert_eq!(parse_timestamp_ms("2026-12-22T00:01:11"), Some(1_797_897_671_000));
        assert_eq!(parse_timestamp_ms("yesterday"), None);
        assert_eq!(parse_timestamp_ms("2026-13-45T00:00:00"), None);
    }

    #[test]
    fn values_are_parsed_as_their_column_type() {
        assert!(matches!(parse(ColumnType::I64, Raw::Text("-7")), Some(Value::I64(-7))));
        assert!(parse(ColumnType::I64, Raw::Text("7.5")).is_none());
        assert!(matches!(parse(ColumnType::F64, Raw::Text("1e3")), Some(Value::F64(f)) if f == 1000.0));
        assert!(parse(ColumnType::F64, Raw::Text("1,5")).is_none());
        for (text, expected) in [("true", true), ("FALSE", false), ("1", true), ("0", false)] {
            assert!(matches!(parse(ColumnType::Bool, Raw::Text(text)), Some(Value::Bool(b)) if b == expected));
        }
        assert!(parse(ColumnType::Bool, Raw::Text("yes")).is_none());
    }

    #[test]
    fn every_compression_gives_a_readable_file() {
        for compression in [Compression::None, Compression::Snappy, Compression::Zstd] {
            let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
            write_segment(wal_dir.path(), &vec!["1.5, abc".to_string(); 1000]);
            let mut cfg = config(out_dir.path(), &MAPPING);
            cfg.compression = compression;
            convert_dir(wal_dir.path(), &cfg).unwrap();

            let reader = open_parquet(out_dir.path());
            assert_eq!(reader.metadata().file_metadata().num_rows(), 1000);
            let used = reader.metadata().row_group(0).column(2).compression();
            let expected = match compression {
                Compression::None => parquet::basic::Compression::UNCOMPRESSED,
                Compression::Snappy => parquet::basic::Compression::SNAPPY,
                Compression::Zstd => parquet::basic::Compression::ZSTD(Default::default()),
            };
            assert_eq!(used, expected);
            assert_eq!(*rows(out_dir.path())[999].get_double(2).as_ref().unwrap(), 1.5);
        }
    }

    fn json_config(out_dir: &Path, explode: Option<&str>, mapping: &[(&str, &str)]) -> Settings {
        Settings {
            dir: out_dir.to_owned(),
            format: Format::Json(JsonConfig {
                explode: explode.map(str::to_owned),
                mapping: mapping.iter().map(|(n, s)| column(n, s)).collect(),
            }),
            compression: Compression::None,
        }
    }

    #[test]
    fn json_messages_become_rows() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(
            wal_dir.path(),
            &payloads(&[
                r#"{"device": {"id": "d1"}, "temp": 21.5, "n": 3, "ok": true, "t": "2026-12-22T00:01:11,222"}"#,
                r#"{"device": {"id": "d2"}, "temp": null, "n": 4}"#,
            ]),
        );
        let mapping = [
            ("device", "/device/id, string"),
            ("temp", "/temp, f64"),
            ("n", "/n, i64"),
            ("ok", "/ok, bool"),
            ("t", "/t, timestamp_ms"),
            ("topic", "$topic, string"),
        ];
        convert_dir(wal_dir.path(), &json_config(out_dir.path(), None, &mapping)).unwrap();

        let rows = rows(out_dir.path());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_string(0).unwrap(), "d1");
        assert_eq!(*rows[0].get_double(1).as_ref().unwrap(), 21.5);
        assert_eq!(*rows[0].get_long(2).as_ref().unwrap(), 3);
        assert!(*rows[0].get_bool(3).as_ref().unwrap());
        assert_eq!(rows[0].get_timestamp_millis(4).unwrap(), 1_797_897_671_222);
        assert_eq!(rows[0].get_string(5).unwrap(), "t/1");
        // null, and a missing key, are null without a report
        assert!(rows[1].get_double(1).is_err());
        assert!(rows[1].get_bool(3).is_err());
        assert!(rows[1].get_timestamp_millis(4).is_err());
    }

    #[test]
    fn explode_gives_one_row_per_element() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(
            wal_dir.path(),
            &payloads(&[
                r#"{"device": "d1", "readings": [{"temp": 1.5}, {"temp": 2.5}, {}]}"#,
                r#"{"device": "d2", "readings": []}"#,
                r#"{"device": "d3", "readings": [{"temp": 3.5}]}"#,
            ]),
        );
        let mapping = [("device", "/device, string"), ("temp", "@/temp, f64"), ("topic", "$topic, string")];
        convert_dir(wal_dir.path(), &json_config(out_dir.path(), Some("/readings"), &mapping)).unwrap();

        let rows = rows(out_dir.path());
        assert_eq!(rows.len(), 4); // 3 + 0 + 1
        let got: Vec<(String, Option<f64>)> = rows
            .iter()
            .map(|r| (r.get_string(0).unwrap().clone(), r.get_double(1).ok()))
            .collect();
        assert_eq!(
            got,
            [("d1".into(), Some(1.5)), ("d1".into(), Some(2.5)), ("d1".into(), None), ("d3".into(), Some(3.5))]
        );
        assert_eq!(rows[3].get_string(2).unwrap(), "t/1");
    }

    #[test]
    fn explode_elements_can_be_plain_values() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(wal_dir.path(), &payloads(&[r#"{"values": [1.5, 2.5]}"#]));
        let cfg = json_config(out_dir.path(), Some("/values"), &[("v", "@, f64")]);
        convert_dir(wal_dir.path(), &cfg).unwrap();
        let rows = rows(out_dir.path());
        assert_eq!(rows.len(), 2);
        assert_eq!(*rows[1].get_double(0).as_ref().unwrap(), 2.5);
    }

    #[test]
    fn a_message_without_the_array_gives_one_row_with_bad_element_columns() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        // 1 fine message with 3 elements, 1 message without the array: 1 bad row of 4
        write_segment(
            wal_dir.path(),
            &payloads(&[r#"{"device": "d1", "readings": [{"t": 1}, {"t": 2}, {"t": 3}]}"#, r#"{"device": "d2"}"#]),
        );
        let mapping = [("device", "/device, string"), ("t", "@/t, i64")];
        convert_dir(wal_dir.path(), &json_config(out_dir.path(), Some("/readings"), &mapping)).unwrap();
        let rows = rows(out_dir.path());
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[3].get_string(0).unwrap(), "d2");
        assert!(rows[3].get_long(1).is_err());
    }

    #[test]
    fn json_that_does_not_fit_stops_the_conversion() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        // not JSON at all, and 3 of 4 payloads are
        write_segment(wal_dir.path(), &payloads(&["not json", "also not", "{\"a\": 1}", "again not"]));
        let cfg = json_config(out_dir.path(), None, &[("a", "/a, i64"), ("topic", "$topic, string")]);
        let err = convert_dir(wal_dir.path(), &cfg).unwrap_err();
        assert!(format!("{err:#}").contains("more than half"), "{err:#}");
        assert_eq!(names(wal_dir.path()), vec![NAME]);
    }

    #[test]
    fn objects_fit_only_string_columns_as_json_text() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        write_segment(
            wal_dir.path(),
            &payloads(&[r#"{"o": {"x": 1}, "n": 1}"#, r#"{"o": {"x": 2}, "n": 2}"#, r#"{"o": {"x": 3}, "n": 3}"#]),
        );
        // `o` as a string keeps the JSON text, `o` as a number is bad in every row
        let cfg = json_config(out_dir.path(), None, &[("s", "/o, string"), ("bad", "/o, f64"), ("n", "/n, i64")]);
        let err = convert_dir(wal_dir.path(), &cfg).unwrap_err();
        assert!(format!("{err:#}").contains("3 of 3 values do not fit f64"), "{err:#}");

        let cfg = json_config(out_dir.path(), None, &[("s", "/o, string"), ("n", "/n, i64")]);
        convert_dir(wal_dir.path(), &cfg).unwrap();
        let rows = rows(out_dir.path());
        assert_eq!(rows[0].get_string(0).unwrap(), r#"{"x":1}"#);
    }

    #[test]
    fn exploded_rows_can_fill_several_row_groups() {
        let (wal_dir, out_dir) = (tempdir().unwrap(), tempdir().unwrap());
        let items = vec!["{\"v\": 1}"; ROW_GROUP_ROWS / 2 + 1].join(",");
        write_segment(wal_dir.path(), &[format!("{{\"items\": [{items}]}}"), format!("{{\"items\": [{items}]}}")]);
        let cfg = json_config(out_dir.path(), Some("/items"), &[("v", "@/v, i64")]);
        convert_dir(wal_dir.path(), &cfg).unwrap();
        let reader = open_parquet(out_dir.path());
        assert_eq!(reader.metadata().num_row_groups(), 2);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2 * (ROW_GROUP_ROWS as i64 / 2 + 1));
    }
}
