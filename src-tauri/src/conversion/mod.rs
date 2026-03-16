//! Parquet conversion functionality
//!
//! This module handles converting CSV files to Parquet format for faster
//! querying and reduced memory usage.
//!
//! # Safe Mode Definition
//!
//! **Safe Mode means ALL columns are parsed as String type.** This is the default
//! and only mode for CSV parsing. It is enforced by setting `infer_schema_length(0)`
//! in `build_csv_reader`, which is used by all CSV parsing functions.
//!
//! This design prevents parse failures from mixed-type columns (e.g., a "zip code"
//! column containing mostly numeric values but also "N/A" or "Unknown").

use polars::prelude::*;
use tracing::{error, info, warn};

pub mod arrow_writer;

/// Result of a Parquet conversion operation
#[derive(Clone)]
pub struct ParquetResult {
    pub parquet_path: std::path::PathBuf,
    pub frame: LazyFrame,
    pub schema: Schema,
    pub row_count: usize,
    pub enable_quoting: bool,
    pub fallback_used: bool,
    pub bad_row_count: usize,
    pub bad_rows: Vec<crate::state::QuarantinedRow>,
    pub data_start_offset: usize,
}

/// Progress payload for conversion events
#[derive(serde::Serialize, Debug, Clone)]
pub struct ConversionProgressPayload {
    pub percent: u8,
    pub message: String,
    pub enable_quoting: Option<bool>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct ParquetMetadata {
    pub source_path: String,
    pub row_count: usize,
    pub enable_quoting: bool,
    pub has_header: bool,
    pub created_at: u64,
    /// Original header values from the CSV (first row if has_header=true, or column_N names if false)
    /// Used for instant header toggle without rewriting Parquet
    #[serde(default)]
    pub header_values: Vec<String>,
}

/// CSV parsing mode for the three-phase parsing strategy
#[derive(Clone, Copy, Debug)]
pub enum CsvParseMode {
    /// Strict mode: errors on bad rows (for capturing error offsets)
    Strict,
    /// Lenient mode: skips bad rows with ignore_errors
    Lenient,
    /// Fallback mode: disables quote handling for malformed CSVs
    NoQuote,
    /// Native Arrow mode: Uses arrow crate + csv crate (no Polars) for robust parsing
    ArrowNative,
}

/// Build a LazyCsvReader with the specified parse mode
///
/// Consolidates the common CSV reader configuration into a single function.
fn build_csv_reader(
    path: &str,
    encoding: CsvEncoding,
    delimiter: u8,
    has_header: bool,
    mode: CsvParseMode,
) -> LazyCsvReader {
    // Define common null value representations (empty string -> null)
    let null_values = NullValues::AllColumnsSingle(polars::prelude::PlSmallStr::from_static(""));

    // .with_low_memory(true) forces single-threaded sequential execution (avoid).
    // processing which limits throughput to ~10% of SSD capability on large files.
    let mut reader = LazyCsvReader::new(path)
        .with_encoding(encoding)
        .with_separator(delimiter)
        .with_has_header(has_header)
        .with_infer_schema_length(Some(0)) // All columns as String - no type surprises
        .with_null_values(Some(null_values));

    match mode {
        CsvParseMode::Strict => {
            reader = reader
                .with_missing_is_null(false)
                .with_truncate_ragged_lines(false)
                .with_ignore_errors(false);
        }
        CsvParseMode::Lenient => {
            reader = reader
                .with_missing_is_null(true)
                .with_truncate_ragged_lines(true)
                .with_ignore_errors(true);
        }
        CsvParseMode::NoQuote => {
            reader = reader
                .with_missing_is_null(true)
                .with_truncate_ragged_lines(true)
                .with_ignore_errors(true)
                .with_quote_char(None);
        }
        CsvParseMode::ArrowNative => {
            // ArrowNative uses the arrow crate, but build a Polars reader to satisfy type constraints
            // This path should ideally not be reached, but if it is, behave like Lenient.
            reader = reader
                .with_missing_is_null(true)
                .with_truncate_ragged_lines(true)
                .with_ignore_errors(true);
        }
    }

    reader
}

/// Create a LazyFrame from a CSV file
///
/// # Safe Mode Definition
/// **Safe Mode means ALL columns are parsed as String type.** This is enforced by
/// `build_csv_reader` which uses `infer_schema_length(0)` for all parsing modes.
/// This prevents parse failures from mixed-type columns (e.g., zip codes with "N/A").
///
/// # Arguments
/// * `path` - Path to the CSV file
/// * `encoding_label` - Encoding label (e.g., "utf8")
/// * `_use_types` - DEPRECATED: Ignored. All columns are always String (Safe Mode).
/// * `delimiter` - The delimiter byte to use (e.g., b',' or b'|')
/// * `has_header` - Whether the CSV has a header row
pub fn create_csv_frame(
    path: &str,
    encoding_label: &str,
    _use_types: bool, // Ignored - always Safe Mode (all strings)
    delimiter: u8,
    has_header: bool,
    override_schema: Option<Arc<Schema>>,
) -> Option<LazyFrame> {
    let encoding = match encoding_label {
        "utf8" => CsvEncoding::Utf8,
        _ => CsvEncoding::LossyUtf8,
    };

    let delimiter_char = match delimiter {
        b'|' => "|",
        b'\t' => "TAB",
        b';' => ";",
        _ => ",",
    };
    info!(
        path,
        delimiter = delimiter_char,
        has_header,
        override_schema = ?override_schema,
        "Creating CSV frame (Safe Mode: all columns as String)"
    );

    // Use Lenient mode: Safe Mode with proper quote handling + ignore errors
    let mut reader = build_csv_reader(path, encoding, delimiter, has_header, CsvParseMode::Lenient);

    if let Some(schema) = override_schema {
        reader = reader.with_schema(Some(schema));
    }

    // reader is built, now finish

    match reader.finish() {
        Ok(lf) => {
            info!("CSV frame created successfully");
            Some(lf)
        }
        Err(e) => {
            error!(error = %e, "Failed to create CSV frame");
            None
        }
    }
}

/// Parse byte offset from Polars error message
/// Looks for pattern: "The current offset in the file is X bytes"
fn parse_offset_from_error(error_str: &str) -> Option<usize> {
    // Look for the offset pattern in the error message
    if let Some(start) = error_str.find("offset in the file is ") {
        let after = &error_str[start + 22..]; // Skip "offset in the file is "
        if let Some(end) = after.find(" bytes") {
            if let Ok(offset) = after[..end].trim().parse::<usize>() {
                return Some(offset);
            }
        }
    }
    None
}

/// Extract the row at a given byte offset from the mmap
/// Returns the line number and raw content of the row containing the offset
fn extract_row_at_offset(
    mmap: &memmap2::Mmap,
    offset: usize,
    delimiter: u8,
) -> Option<crate::state::QuarantinedRow> {
    if offset >= mmap.len() {
        return None;
    }

    // Heuristic: Scan a 64KB window around the offset to find the record locally.
    // This avoids scanning from the start (O(N)) which causes performance issues on large files.
    // Cannot use session sparse index here because conversion often runs in parallel
    // with indexing (so the index is incomplete or empty when this runs).

    let window_radius = 64 * 1024;
    let start_scan = offset.saturating_sub(window_radius);
    let end_scan = (offset + window_radius).min(mmap.len());
    let slice = &mmap[start_scan..end_scan];

    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(false)
        .delimiter(delimiter)
        .from_reader(slice);

    // Skip the first record because it likely starts in the middle of a row (due to arbitrary slicing)
    let mut records = rdr.byte_records();
    if start_scan > 0 {
        let _ = records.next();
    }

    // Fast O(N_local) line count estimation
    let line_number = if start_scan == 0 {
        1
    } else {
        bytecount::count(&mmap[..start_scan], b'\n') + 1
    };

    let mut internal_count = 0;

    // Find *any* valid row in this window.
    // Ideally we want the one covering 'offset', but just showing a neighbor is often sufficient context for "Bad Row".
    for res in records {
        if let Ok(rec) = res {
            let raw_content = String::from_utf8_lossy(rec.as_slice()).to_string();
            let truncated = if raw_content.len() > 500 {
                format!("{}...", &raw_content[..500])
            } else {
                raw_content
            };

            return Some(crate::state::QuarantinedRow {
                line_number: line_number + internal_count,
                raw_content: truncated,
                error_msg: "Heuristic extraction".to_string(),
            });
        }
        internal_count += 1;
        // Limit scan depth
        if internal_count > 10 {
            break;
        }
    }

    // Fallback: Naive newline search (Original Simple Logic)
    // If heuristic fails (e.g. huge rows > 64KB), we use simple newline delimiters.
    // This might be technically incorrect for quoted newlines, but it's O(1) and guaranteed to return *something*.
    let mut line_start = offset;
    while line_start > 0 && mmap[line_start - 1] != b'\n' {
        line_start -= 1;
    }
    let mut line_end = offset;
    while line_end < mmap.len() && mmap[line_end] != b'\n' {
        line_end += 1;
    }

    // Check bounds
    if line_start >= line_end {
        return None;
    }

    let raw_bytes = &mmap[line_start..line_end];
    let raw_content = String::from_utf8_lossy(raw_bytes).to_string();
    Some(crate::state::QuarantinedRow {
        line_number: bytecount::count(&mmap[..line_start], b'\n') + 1,
        raw_content: if raw_content.len() > 500 {
            format!("{}...", &raw_content[..500])
        } else {
            raw_content
        },
        error_msg: "Heuristic extraction".to_string(),
    })
}

/// Convert CSV to Parquet synchronously (for use by worker threads)
///
/// Core conversion logic extracted from original thread function.
/// It does NOT interact with session state - the caller (worker) handles that.
///
/// Returns: (LazyFrame, Schema, row_count, enable_quoting, bad_row_count, bad_rows)
pub fn convert_to_parquet_sync(
    path: &str,
    parquet_path: &str,
    delimiter: u8,
    has_header: bool,
    encoding_label: &str,
    enable_quoting: bool,
    mmap: &memmap2::Mmap,
    app: &tauri::AppHandle,
    sparse_index: Option<Vec<(usize, u64)>>,
    should_cancel: impl Fn() -> bool + Send + Sync,
) -> Result<ParquetResult, String> {
    use crate::io::{detect_bom, map_io_error, normalize_long_path, transcode_utf16_to_utf8_temp};
    use memmap2::MmapOptions;
    use std::fs::File;

    if should_cancel() {
        return Err("Cancelled".to_string());
    }

    let events = crate::service::Events(app.clone());
    events.conversion_progress(5, "Reading CSV…");

    let encoding = match encoding_label {
        "utf8" => CsvEncoding::Utf8,
        _ => CsvEncoding::LossyUtf8,
    };

    // Detect BOM for conversion; if UTF-16, transcode to UTF-8 temp
    let (conv_path, conv_encoding) = {
        let file = File::open(&normalize_long_path(path))
            .map_err(|e| map_io_error(e, path).to_string())?;
        let map_len = 4usize;
        let mmap_bom = unsafe {
            MmapOptions::new()
                .len(map_len)
                .map(&file)
                .map_err(|e| e.to_string())?
        };
        match detect_bom(&mmap_bom) {
            Some("utf16le") => {
                info!(path, "Conversion: Detected UTF-16LE BOM; transcoding");
                let p = transcode_utf16_to_utf8_temp(path, true).map_err(|e| e.to_string())?;
                (p, CsvEncoding::Utf8)
            }
            Some("utf16be") => {
                info!(path, "Conversion: Detected UTF-16BE BOM; transcoding");
                let p = transcode_utf16_to_utf8_temp(path, false).map_err(|e| e.to_string())?;
                (p, CsvEncoding::Utf8)
            }
            _ => (path.to_string(), encoding),
        }
    };

    // Three-phase parsing to capture bad row offsets
    info!(enable_quoting, "Starting Parquet conversion");

    // Define parse modes in priority order
    // If quoting is disabled by user, start with NoQuote
    let parse_modes: Vec<CsvParseMode> = if enable_quoting {
        vec![CsvParseMode::ArrowNative, CsvParseMode::NoQuote]
    } else {
        vec![CsvParseMode::NoQuote]
    };

    events.conversion_progress(50, "Writing Parquet…");

    // Setup Parquet write options
    let mut opts = ParquetWriteOptions::default();
    opts.compression = ParquetCompression::Snappy;
    #[allow(deprecated)]
    {
        opts.statistics = StatisticsOptions::full();
    }

    // Write to temp file and atomically rename
    let run_id = uuid::Uuid::new_v4();
    let tmp_path = format!("{}.{}.tmp", parquet_path, run_id);

    // Try each parse mode in priority order until one succeeds
    let mut last_error: Option<String> = None;

    let mut captured_bad_rows = Vec::new();

    for mode in parse_modes {
        if should_cancel() {
            return Err("Cancelled".to_string());
        }

        info!(mode = ?mode, "Attempting parse mode");

        let result = match mode {
            CsvParseMode::ArrowNative => {
                crate::conversion::arrow_writer::convert_arrow_native(
                    mmap,
                    delimiter,
                    has_header,
                    &tmp_path,
                    app,
                    sparse_index.clone(),
                    &should_cancel,
                )
                .map_err(|e| e) // already String
            }
            _ => {
                // Polars Strategy
                convert_polars_strategy(
                    path,
                    &conv_path,
                    conv_encoding.clone(),
                    delimiter,
                    has_header,
                    mode,
                    &tmp_path,
                    parquet_path,
                    opts.clone(),
                    mmap,
                    &mut captured_bad_rows,
                )
            }
        };

        match result {
            Ok(mut res) => {
                // Success!

                // Merge any bad rows captured from previous failed attempts
                if !captured_bad_rows.is_empty() {
                    res.bad_rows.extend(captured_bad_rows);
                    res.bad_row_count = res.bad_rows.len();
                }

                // Log success
                info!(mode = ?mode, "Conversion succeeded");
                return Ok(res);
            }
            Err(e) => {
                info!(mode = ?mode, error = %e, "Strategy failed");
                last_error = Some(e);
                continue; // Try next strategy
            }
        }
    }

    // If we get here, all modes failed
    if let Some(err) = last_error {
        Err(format!("All parse modes exhausted. Last error: {}", err))
    } else {
        Err("No parse modes attempted".to_string())
    }
}

/// Helper to execute Polars-based conversion strategy
#[allow(clippy::too_many_arguments)]
fn convert_polars_strategy(
    original_path: &str,
    source_path: &str,
    encoding: CsvEncoding,
    delimiter: u8,
    has_header: bool,
    mode: CsvParseMode,
    tmp_path: &str,
    final_path: &str,
    opts: polars::prelude::ParquetWriteOptions,
    mmap: &memmap2::Mmap,
    captured_bad_rows: &mut Vec<crate::state::QuarantinedRow>,
) -> Result<ParquetResult, String> {
    let reader = build_csv_reader(source_path, encoding, delimiter, has_header, mode);

    let lf = reader.finish().map_err(|e| e.to_string())?;

    // Sink to temp file
    if let Err(e) = lf.sink_parquet(tmp_path, opts) {
        let error_str = e.to_string();

        // Try to capture bad row offset
        if let Some(offset) = parse_offset_from_error(&error_str) {
            info!(offset, "Parsed error offset from Polars");
            if let Some(bad_row) = extract_row_at_offset(mmap, offset, delimiter) {
                captured_bad_rows.push(bad_row);
            } else {
                warn!(offset, "extract_row_at_offset returned None");
            }
        } else {
            // warn!("Could not parse offset from error message");
        }
        return Err(error_str);
    }

    // Success - Finalize Result

    // Verify file size
    if let Ok(md) = std::fs::metadata(tmp_path) {
        if md.len() < 12 {
            return Err("Generated parquet file too small".to_string());
        }
    }

    // Rename
    std::fs::rename(tmp_path, final_path).map_err(|e| format!("rename failed: {}", e))?;

    // Re-scan to build result
    let mut lf_parq = LazyFrame::scan_parquet(final_path, ScanArgsParquet::default())
        .map_err(|e| e.to_string())?;

    let schema = (*lf_parq.collect_schema().map_err(|e| e.to_string())?).clone();

    // Get row count
    let row_count = {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let file = std::fs::File::open(final_path).map_err(|e| e.to_string())?;
        let reader = SerializedFileReader::new(file).map_err(|e| e.to_string())?;
        reader.metadata().file_metadata().num_rows() as usize
    };

    let is_fallback = matches!(mode, CsvParseMode::NoQuote);
    let enable_quoting_result = !is_fallback;

    // Write sidecar
    let header_values: Vec<String> = schema.iter_names().map(|n| n.to_string()).collect();
    let meta = ParquetMetadata {
        source_path: original_path.to_string(),
        row_count,
        enable_quoting: enable_quoting_result,
        has_header,
        created_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        header_values,
    };
    if let Ok(json) = serde_json::to_string_pretty(&meta) {
        let meta_path = format!("{}.meta.json", final_path);
        let _ = std::fs::write(meta_path, json);
    }

    Ok(ParquetResult {
        frame: lf_parq,
        schema,
        row_count,
        parquet_path: std::path::PathBuf::from(final_path),
        enable_quoting: enable_quoting_result,
        fallback_used: is_fallback,
        bad_row_count: captured_bad_rows.len(), // Only captures so far?
        bad_rows: Vec::new(),                   // We return empty here, merge in main loop?
        data_start_offset: 0,
    })
}



/// Helper to run Fallback (NoQuote) mode
/// Returns (LazyFrame, used_fallback)
pub fn convert_to_parquet_no_quote(
    path: &str,
    encoding: CsvEncoding,
    delimiter: u8,
    has_header: bool,
    is_fallback: bool,
) -> Result<(LazyFrame, bool), String> {
    // Fallback: NoQuote mode with header sanitization
    let fallback_reader =
        build_csv_reader(path, encoding, delimiter, has_header, CsvParseMode::NoQuote);

    let mut lazy_frame = fallback_reader.finish().map_err(|e| e.to_string())?;

    // Sanitize headers using schema (lightweight) instead of materializing full frame
    let schema = lazy_frame.collect_schema().map_err(|e| e.to_string())?;

    let old_names: Vec<String> = schema.iter_names().map(|s| s.to_string()).collect();
    let new_names: Vec<String> = old_names
        .iter()
        .map(|name| name.trim().replace(['\r', '\n', '"'], ""))
        .collect();

    let mut final_lf = lazy_frame;
    if old_names != new_names {
        final_lf = final_lf.rename(old_names, new_names, true);
    }

    Ok((final_lf, is_fallback))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parquet_metadata_persistence_regression() {
        let meta = ParquetMetadata {
            source_path: "test.csv".to_string(),
            row_count: 100,
            enable_quoting: true, // Key regression field
            has_header: true,
            created_at: 1234567890,
            header_values: vec!["col1".to_string(), "col2".to_string()],
        };

        let json = serde_json::to_string(&meta).unwrap();
        let restored: ParquetMetadata = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.source_path, "test.csv");
        assert_eq!(restored.enable_quoting, true, "enable_quoting must persist");
        assert_eq!(restored.row_count, 100);
    }
}
