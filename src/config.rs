//! TOML configuration. One file per service instance.
//!
//! Deliberately small: every field here is something that really differs
//! between deployments. Everything else (QoS 1, record format, rotation by day)
//! is fixed in code.
//!
//! Two kinds of settings:
//!
//! * Settings that describe the deployment (paths, hosts, topics, the
//!   mapping) have no default: they must be written in the config file. A
//!   few are optional where leaving them out has its own meaning: no MQTT
//!   credentials means "no authentication", no `json.explode` means "one row
//!   per message".
//! * Tuning settings (`parquet.compression`) are optional with a documented
//!   default, which is resolved in one place in code. `configuration.md`
//!   documents every setting, and `convert` logs the values it uses.
//!
//! Exactly one of `[csv]` and `[json]` must be present, like one input table
//! (`[mqtt]`) selects the transport.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)] // a typo in the config should fail loudly, not be ignored
pub struct Config {
    pub wal: WalConfig,
    pub mqtt: MqttConfig,
    /// The payload format: exactly one of `csv` and `json` is set (checked in
    /// `validate`). Use `Config::format` to get it.
    pub csv: Option<CsvConfig>,
    pub json: Option<JsonConfig>,
    pub parquet: ParquetConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalConfig {
    /// Directory holding the WAL segments. Created if missing.
    pub dir: PathBuf,
    /// Group commit: the most messages covered by one fsync (and then acked
    /// together). A commit also happens as soon as the stream pauses for 1 ms,
    /// so under a steady stream a batch takes at most about `max_batch` ms.
    pub max_batch: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetConfig {
    /// Where `convert` writes one Parquet file per sealed WAL segment.
    /// Created if missing. Must differ from `wal.dir`.
    pub dir: PathBuf,
    /// Tuning: how Parquet pages are compressed. Optional, see
    /// `DEFAULT_COMPRESSION`; use `ParquetConfig::compression`.
    compression: Option<Compression>,
}

/// What `parquet.compression` means when it is left out.
pub const DEFAULT_COMPRESSION: Compression = Compression::Zstd;

/// The compression of the Parquet pages. All of them are decoded by every
/// common Parquet reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    /// Largest files, least CPU.
    None,
    /// Fast, moderate savings.
    Snappy,
    /// Smaller files than snappy for a little more CPU (default level).
    Zstd,
}

impl Compression {
    pub fn name(self) -> &'static str {
        match self {
            Compression::None => "none",
            Compression::Snappy => "snappy",
            Compression::Zstd => "zstd",
        }
    }
}

impl ParquetConfig {
    /// The compression to use, and whether it is the default.
    pub fn compression(&self) -> (Compression, bool) {
        match self.compression {
            Some(c) => (c, false),
            None => (DEFAULT_COMPRESSION, true),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CsvConfig {
    /// Separates the values of one message. Messages are single lines.
    pub delimiter: char,
    /// The Parquet columns, in the order they appear in the config file.
    /// Each is a source (here: a CSV value position or a `$name`) and a type.
    #[serde(deserialize_with = "deserialize_mapping")]
    pub mapping: Vec<Column>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonConfig {
    /// JSON Pointer to an array in the message (e.g. `/readings`): every
    /// element becomes one row. Columns with an `@/...` source read from the
    /// element, all others from the whole message. Without it, one message
    /// is one row.
    pub explode: Option<String>,
    /// The Parquet columns, in the order they appear in the config file.
    #[serde(deserialize_with = "deserialize_mapping")]
    pub mapping: Vec<Column>,
}

/// The payload format of this instance, with its mapping.
#[derive(Debug, Clone)]
pub enum Format {
    Csv(CsvConfig),
    Json(JsonConfig),
}

impl Format {
    pub fn mapping(&self) -> &[Column] {
        match self {
            Format::Csv(csv) => &csv.mapping,
            Format::Json(json) => &json.mapping,
        }
    }
}

/// One Parquet column: `name = { source = ..., type = "..." }` in the config file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub source: Source,
    pub ty: ColumnType,
}

/// Where a column's value comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// A number: the CSV value at that position, counting from 0.
    Index(usize),
    /// `"/sensor/temp"`: a JSON Pointer into the whole message.
    Pointer(String),
    /// `"@/temp"`: a JSON Pointer relative to the exploded element. The
    /// string is what follows the `@`: empty (the element itself) or `/...`.
    Relative(String),
    /// `$name`: a record field or segment header static (e.g. `$topic`), or
    /// one of the built-ins `$received_ts` and `$payload`.
    Name(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    String,
    I64,
    F64,
    Bool,
    /// Milliseconds since 1970 (UTC), stored as a Parquet timestamp.
    TimestampMs,
}

impl ColumnType {
    pub fn name(self) -> &'static str {
        match self {
            ColumnType::String => "string",
            ColumnType::I64 => "i64",
            ColumnType::F64 => "f64",
            ColumnType::Bool => "bool",
            ColumnType::TimestampMs => "timestamp_ms",
        }
    }

    pub fn parse(text: &str) -> Result<ColumnType, String> {
        [ColumnType::String, ColumnType::I64, ColumnType::F64, ColumnType::Bool, ColumnType::TimestampMs]
            .into_iter()
            .find(|t| t.name() == text)
            .ok_or_else(|| {
                format!("unknown type {text:?}, use string, i64, f64, bool or timestamp_ms")
            })
    }
}

/// One mapping line as written in the file: `{ source = 0, type = "f64" }`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawColumn {
    source: RawSource,
    #[serde(rename = "type")]
    ty: String,
}

/// A number or a `"$name"` text.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawSource {
    Index(usize),
    Text(String),
}

impl RawColumn {
    fn into_column(self, name: String) -> Result<Column, String> {
        let source = match self.source {
            RawSource::Index(i) => Source::Index(i),
            RawSource::Text(text) => {
                if let Some(name) = text.strip_prefix('$') {
                    if name.is_empty() {
                        return Err("`$` must be followed by a name".into());
                    }
                    Source::Name(name.to_owned())
                } else if text.starts_with('/') {
                    Source::Pointer(text)
                } else if let Some(rest) = text.strip_prefix('@') {
                    if !rest.is_empty() && !rest.starts_with('/') {
                        return Err(format!("source {text:?}: `@` must be followed by `/` or nothing"));
                    }
                    Source::Relative(rest.to_owned())
                } else {
                    return Err(format!(
                        "source {text:?} is not valid: write a number, \"$name\", \"/pointer\" or \"@/pointer\""
                    ));
                }
            }
        };
        Ok(Column { name, source, ty: ColumnType::parse(&self.ty)? })
    }
}

/// Reads the mapping table into a list, keeping the order of the file.
fn deserialize_mapping<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Column>, D::Error> {
    struct Lines;
    impl<'de> Visitor<'de> for Lines {
        type Value = Vec<Column>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a table of lines like name = { source = 0, type = \"f64\" }")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Vec<Column>, A::Error> {
            let mut columns = Vec::new();
            while let Some((name, raw)) = map.next_entry::<String, RawColumn>()? {
                let column = raw
                    .into_column(name.clone())
                    .map_err(|e| de::Error::custom(format!("mapping column {name:?}: {e}")))?;
                columns.push(column);
            }
            Ok(columns)
        }
    }
    deserializer.deserialize_map(Lines)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    /// Must be stable and unique per instance: the broker keeps the session
    /// (and un-acked messages) under this ID, so we can survive reconnects.
    pub client_id: String,
    /// Topic filters to subscribe to, e.g. ["sensors/#"].
    pub topics: Vec<String>,
    /// Optional: set both or neither.
    pub username: Option<String>,
    pub password: Option<String>,
    pub keep_alive_secs: u64,
}

impl Config {
    /// The payload format. `validate` guarantees that exactly one is set.
    pub fn format(&self) -> Format {
        match (&self.csv, &self.json) {
            (Some(csv), None) => Format::Csv(csv.clone()),
            (None, Some(json)) => Format::Json(json.clone()),
            _ => unreachable!("validate checks that exactly one of csv and json is set"),
        }
    }

    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Config::parse(&text).with_context(|| format!("in config {}", path.display()))
    }

    fn parse(text: &str) -> Result<Config> {
        let cfg: Config = toml::from_str(text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        if self.mqtt.client_id.is_empty() {
            bail!("mqtt.client_id must not be empty (needed for a persistent session)");
        }
        if self.mqtt.topics.is_empty() {
            bail!("mqtt.topics must contain at least one topic filter");
        }
        for filter in &self.mqtt.topics {
            if !rumqttc::valid_filter(filter) {
                bail!("mqtt.topics: {filter:?} is not a valid MQTT topic filter");
            }
        }
        if self.mqtt.username.is_some() != self.mqtt.password.is_some() {
            bail!("mqtt.username and mqtt.password must be set together or not at all");
        }
        if self.parquet.dir == self.wal.dir {
            bail!("parquet.dir must differ from wal.dir");
        }
        let (table, mapping, json) = match (&self.csv, &self.json) {
            (Some(csv), None) => ("csv", &csv.mapping, None),
            (None, Some(json)) => ("json", &json.mapping, Some(json)),
            _ => bail!("set exactly one payload format: [csv] or [json]"),
        };
        if mapping.is_empty() {
            bail!("{table}.mapping must contain at least one column");
        }
        if let Some(json) = json {
            if let Some(path) = &json.explode {
                if !path.starts_with('/') {
                    bail!("json.explode: {path:?} must be a JSON Pointer starting with `/`");
                }
            }
        }
        for column in mapping {
            let name = &column.name;
            if name.is_empty() {
                bail!("{table}.mapping: a column name must not be empty");
            }
            match (&column.source, json) {
                (Source::Index(_), Some(_)) => {
                    bail!("json.mapping column {name:?}: a column number only applies to CSV; use \"/pointer\"")
                }
                (Source::Pointer(_) | Source::Relative(_), None) => {
                    bail!("csv.mapping column {name:?}: a JSON Pointer only applies to [json]; use a column number")
                }
                (Source::Relative(_), Some(json)) if json.explode.is_none() => {
                    bail!("json.mapping column {name:?}: an \"@\" source needs json.explode")
                }
                _ => {}
            }
        }
        if self.wal.max_batch == 0 {
            bail!("wal.max_batch must be at least 1");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC: &str = include_str!("../docs/configuration.md");

    /// The `toml` code blocks of `configuration.md`, each a complete config.
    fn doc_examples() -> Vec<&'static str> {
        DOC.split("```toml\n").skip(1).map(|block| block.split("```").next().unwrap()).collect()
    }

    /// The first example of `configuration.md` (CSV). The tests below derive
    /// their variants from it.
    fn example() -> &'static str {
        doc_examples()[0]
    }

    #[test]
    fn the_documented_examples_are_valid() {
        let examples = doc_examples();
        assert_eq!(examples.len(), 2, "expected a CSV and a JSON example");
        for text in examples {
            Config::parse(text).unwrap_or_else(|e| panic!("{e:#}\n{text}"));
        }
    }

    #[test]
    fn every_setting_is_documented() {
        // Each setting appears as `name` in a table of configuration.md.
        for name in [
            "dir", "max_batch", "host", "port", "client_id", "topics", "keep_alive_secs",
            "username", "password", "compression", "csv.delimiter", "json.explode",
        ] {
            assert!(DOC.contains(&format!("`{name}`")), "{name} is not documented");
        }
    }

    #[test]
    fn every_setting_is_required() {
        // Removing any non-optional line from the example must fail. The
        // lines of the mapping are columns, not settings: any one can go.
        let mut in_mapping = false;
        for line in example().lines() {
            let line = line.trim();
            if line.starts_with('[') {
                in_mapping = line == "[csv.mapping]";
            }
            if line.is_empty() || line.starts_with('#') || line.starts_with('[') || in_mapping {
                continue;
            }
            let without: String =
                example().lines().filter(|l| l.trim() != line).map(|l| format!("{l}\n")).collect();
            assert!(Config::parse(&without).is_err(), "config without `{line}` was accepted");
        }
    }

    #[test]
    fn compression_is_optional_and_checked() {
        let cfg = Config::parse(example()).unwrap();
        assert_eq!(cfg.parquet.compression(), (DEFAULT_COMPRESSION, true));
        for (name, expected) in
            [("none", Compression::None), ("snappy", Compression::Snappy), ("zstd", Compression::Zstd)]
        {
            let text = example().replace("# compression =", "compression =").replace("\"zstd\"", &format!("\"{name}\""));
            let cfg = Config::parse(&text).unwrap();
            assert_eq!(cfg.parquet.compression(), (expected, false), "{name}");
        }
        let bad = example().replace("# compression =", "compression =").replace("\"zstd\"", "\"gzip\"");
        assert!(Config::parse(&bad).is_err());
    }

    #[test]
    fn credentials_must_come_in_pairs() {
        let only_user = example().replace("# username", "username");
        assert!(Config::parse(&only_user).is_err());
        let both = only_user.replace("# password", "password");
        Config::parse(&both).unwrap();
    }

    /// The example config with its mapping replaced by `lines`.
    fn with_mapping(lines: &str) -> String {
        let start = example().find("[csv.mapping]").unwrap();
        let end = example().find("[parquet]").unwrap();
        format!("{}[csv.mapping]\n{lines}\n\n{}", &example()[..start], &example()[end..])
    }

    #[test]
    fn mapping_keeps_the_order_of_the_file() {
        let cfg = Config::parse(&with_mapping(
            "zeta = { source = 0, type = \"f64\" }\n\
             alpha = { source = 1, type = \"i64\" }\n\
             mid = { source = \"$topic\", type = \"string\" }",
        ))
        .unwrap();
        let mapping = cfg.csv.unwrap().mapping;
        let names: Vec<_> = mapping.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["zeta", "alpha", "mid"]);
        assert_eq!(mapping[0].source, Source::Index(0));
        assert_eq!(mapping[2].source, Source::Name("topic".into()));
        assert_eq!(mapping[1].ty, ColumnType::I64);
    }

    #[test]
    fn mapping_lines_are_checked() {
        for bad in [
            "x = { source = 0 }",                                // no type
            "x = { type = \"f64\" }",                            // no source
            "x = { source = 0, type = \"f65\" }",                // unknown type
            "x = { source = \"abc\", type = \"f64\" }",          // text without $
            "x = { source = \"$\", type = \"string\" }",         // empty name
            "x = { source = -1, type = \"f64\" }",               // negative column
            "x = { source = 0, type = \"f64\", extra = 1 }",     // unknown key
            "x = \"0, f64\"",                                    // the old text form
        ] {
            assert!(Config::parse(&with_mapping(bad)).is_err(), "accepted {bad:?}");
        }
    }

    /// The example config with its `[csv]` part replaced by `json`.
    fn with_json(json: &str) -> String {
        let start = example().find("\n[csv]\n").unwrap() + 1;
        let end = example().find("[parquet]").unwrap();
        format!("{}{json}\n\n{}", &example()[..start], &example()[end..])
    }

    #[test]
    fn json_sources_and_explode() {
        let cfg = Config::parse(&with_json(
            "[json]\nexplode = \"/readings\"\n[json.mapping]\n\
             device = { source = \"/device/id\", type = \"string\" }\n\
             temp = { source = \"@/temp\", type = \"f64\" }\n\
             item = { source = \"@\", type = \"f64\" }\n\
             topic = { source = \"$topic\", type = \"string\" }",
        ))
        .unwrap();
        let Format::Json(json) = cfg.format() else { panic!("expected JSON") };
        assert_eq!(json.explode.as_deref(), Some("/readings"));
        assert_eq!(json.mapping[0].source, Source::Pointer("/device/id".into()));
        assert_eq!(json.mapping[1].source, Source::Relative("/temp".into()));
        assert_eq!(json.mapping[2].source, Source::Relative(String::new()));
        assert_eq!(json.mapping[3].source, Source::Name("topic".into()));
    }

    #[test]
    fn json_without_explode_is_one_row_per_message() {
        let cfg = Config::parse(&with_json(
            "[json]\n[json.mapping]\nt = { source = \"/t\", type = \"f64\" }",
        ))
        .unwrap();
        let Format::Json(json) = cfg.format() else { panic!("expected JSON") };
        assert_eq!(json.explode, None);
    }

    #[test]
    fn exactly_one_payload_format() {
        let both = format!(
            "{}\n[json]\n[json.mapping]\nt = {{ source = \"/t\", type = \"f64\" }}\n",
            example()
        );
        assert!(Config::parse(&both).is_err());
        let start = example().find("\n[csv]\n").unwrap() + 1;
        let end = example().find("[parquet]").unwrap();
        let neither = format!("{}{}", &example()[..start], &example()[end..]);
        assert!(Config::parse(&neither).is_err());
    }

    #[test]
    fn json_mapping_lines_are_checked() {
        for (explode, line) in [
            ("", "x = { source = 0, type = \"f64\" }"),                       // column number in JSON
            ("", "x = { source = \"@/a\", type = \"f64\" }"),                 // @ without explode
            ("explode = \"readings\"", "x = { source = \"/a\", type = \"f64\" }"), // explode is no pointer
            ("", "x = { source = \"@a\", type = \"f64\" }"),                  // @ must be followed by /
        ] {
            let text = format!("[json]\n{explode}\n[json.mapping]\n{line}");
            assert!(Config::parse(&with_json(&text)).is_err(), "accepted {explode} {line}");
        }
        // and a JSON Pointer is no CSV source
        assert!(
            Config::parse(&with_mapping("x = { source = \"/a\", type = \"f64\" }")).is_err()
        );
    }

    #[test]
    fn the_delimiter_is_one_character() {
        assert!(Config::parse(&example().replace("delimiter = \",\"", "delimiter = \";;\"")).is_err());
        assert!(Config::parse(&example().replace("delimiter = \",\"", "delimiter = \"\"")).is_err());
        Config::parse(&example().replace("delimiter = \",\"", "delimiter = \";\"")).unwrap();
    }
}
