mod config;
mod convert;
mod mqtt;
mod wal;

use std::path::Path;
use std::process::ExitCode;

use anyhow::Result;

const USAGE: &str = "usage:
  stream-to-parquet ingest <config.toml>  write MQTT messages to the WAL
  stream-to-parquet convert <config.toml> turn sealed WAL segments into Parquet files
  stream-to-parquet dump <segment-file>   print the records of a WAL segment";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["ingest", config] => config::Config::load(Path::new(config)).and_then(|c| mqtt::run(&c)),
        ["convert", config] => config::Config::load(Path::new(config)).and_then(|c| convert::run(&c)),
        ["dump", segment] => dump(Path::new(segment)),
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e:#}");
            let code = exit_code_for(&e);
            if code == EX_IOERR {
                eprintln!(
                    "error: WAL fsync failed. Messages since the last successful commit \
                     were not acknowledged; the source will deliver them again."
                );
            }
            ExitCode::from(code)
        }
    }
}

/// Exit code for a failed fsync (`EX_IOERR` from sysexits.h), so monitoring
/// can tell a disk problem from a config or network problem. See ADR 8.
const EX_IOERR: u8 = 74;

fn exit_code_for(e: &anyhow::Error) -> u8 {
    // Search the whole chain: callers may have added context on top.
    if e.chain().any(|cause| cause.is::<wal::FsyncFailed>()) { EX_IOERR } else { 1 }
}

/// Debug helper: show what is inside a segment, and whether it is intact.
fn dump(path: &Path) -> Result<()> {
    // Both callbacks need the field names: the first sets them, the second reads them.
    let field_names = std::cell::RefCell::new(Vec::new());
    let scan = wal::scan_segment(
        path,
        |header| {
            for (key, value) in &header.statics {
                println!("static {key} = {value}");
            }
            println!("fields [{}]", header.fields.join(", "));
            *field_names.borrow_mut() = header.fields.clone();
            Ok(())
        },
        |r| {
            let names = field_names.borrow();
            let fields: Vec<String> =
                names.iter().zip(&r.fields).map(|(n, v)| format!("{n}={v}")).collect();
            println!(
                "{} {} {}",
                r.received_ts_ms,
                fields.join(" "),
                String::from_utf8_lossy(&r.payload).escape_debug()
            );
            Ok(())
        },
    )?;
    let state = match (&scan.header, scan.clean) {
        (None, _) => "MISSING OR DAMAGED HEADER",
        (Some(_), true) => "clean end",
        (Some(_), false) => "DAMAGED OR INCOMPLETE TAIL",
    };
    eprintln!("{} records, {} valid bytes, {state}", scan.records, scan.valid_len);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;

    fn fsync_error() -> wal::FsyncFailed {
        wal::FsyncFailed { path: "seg.wal".into(), source: std::io::Error::other("EIO") }
    }

    #[test]
    fn fsync_failure_maps_to_ex_ioerr_even_under_context() {
        let plain = anyhow::Error::new(fsync_error());
        let wrapped = Err::<(), _>(fsync_error()).context("committing").unwrap_err();
        assert_eq!(exit_code_for(&plain), EX_IOERR);
        assert_eq!(exit_code_for(&wrapped), EX_IOERR);
    }

    #[test]
    fn other_errors_map_to_1() {
        let io = anyhow::Error::new(std::io::Error::other("disk full")).context("writing");
        assert_eq!(exit_code_for(&io), 1);
        assert_eq!(exit_code_for(&anyhow::anyhow!("bad config")), 1);
    }
}
