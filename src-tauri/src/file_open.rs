//! File opening helper functions
//!
//! Extracted from open_file to simplify the main command and improve testability.

use crate::conversion::create_csv_frame;
use crate::io::{map_io_error, normalize_long_path};
use parquet::file::reader::{FileReader, SerializedFileReader};
use polars::prelude::*;
use std::fs::File;
use std::path::Path;
use tauri::Emitter;
use tracing::{info, warn};

/// Result of attempting to attach a Parquet cache
pub struct ParquetAttachResult {
    pub attached: bool,
    pub parquet_path: Option<String>,
    pub frame: Option<LazyFrame>,
    pub schema: Option<Schema>,
    pub row_count: Option<usize>,
    pub enable_quoting: Option<bool>,
    pub has_header: Option<bool>,
}

/// Try to attach an existing Parquet cache to the session
///
/// Returns struct with attachment status, path, frame, schema, and row count.
/// Does NOT mutate session - caller should apply changes.
pub async fn try_attach_parquet_cache(source_path: &str) -> ParquetAttachResult {
    let parquet_path_buf = match crate::cache::get_parquet_path(source_path) {
        Some(p) => p,
        None => {
            info!("Could not determine cache path.");
            return ParquetAttachResult {
                attached: false,
                parquet_path: None,
                frame: None,
                schema: None,
                row_count: None,
                enable_quoting: None,
                has_header: None,
            };
        }
    };

    let parquet_candidate = parquet_path_buf.to_string_lossy().to_string();

    if !parquet_path_buf.exists() {
        info!("Parquet cache missing for current file version.");
        return ParquetAttachResult {
            attached: false,
            parquet_path: Some(parquet_candidate),
            frame: None,
            schema: None,
            row_count: None,
            enable_quoting: None,
            has_header: None,
        };
    }

    info!(path = %parquet_candidate, "Found valid Parquet cache");

    // Try to attach with retries (file might still be writing)
    let mut attached_frame: Option<LazyFrame> = None;
    let mut attached_schema: Option<Schema> = None;
    let mut row_count: usize = 0;

    for attempt in 0..3 {
        // 1. Try to scan with Polars
        if let Ok(mut lf_parq) =
            LazyFrame::scan_parquet(&parquet_candidate, ScanArgsParquet::default())
        {
            if let Ok(schema_ref) = lf_parq.collect_schema() {
                // 2. Try to read metadata for exact row count
                // This is also a good integrity check
                let path_clone = parquet_candidate.clone();
                let meta_res = tokio::task::spawn_blocking(move || {
                    let file = File::open(Path::new(&path_clone)).ok()?;
                    let reader = SerializedFileReader::new(file).ok()?;
                    Some(reader.metadata().file_metadata().num_rows() as usize)
                })
                .await
                .unwrap_or(None);

                if let Some(rc) = meta_res {
                    attached_frame = Some(lf_parq);
                    attached_schema = Some((*schema_ref).clone());
                    row_count = rc;
                    break;
                } else {
                    warn!("Scanned Parquet but failed to read metadata (integrity check failed)");
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(150 * (attempt + 1))).await;
    }

    // Try to read sidecar metadata
    let mut enable_quoting = None;
    let mut has_header = None;
    if attached_frame.is_some() {
        let meta_path = format!("{}.meta.json", parquet_candidate);
        if std::path::Path::new(&meta_path).exists() {
            if let Ok(content) = std::fs::read_to_string(&meta_path) {
                // Use a minimal struct to parse just what we need, or reference the full type if available.
                // Assuming crate::conversion::ParquetMetadata is available and has enable_quoting.
                // We need to verify if crate::conversion::ParquetMetadata is public.
                // Based on previous code, it seemed to be used via serde_json.
                if let Ok(meta) =
                    serde_json::from_str::<crate::conversion::ParquetMetadata>(&content)
                {
                    enable_quoting = Some(meta.enable_quoting);
                    has_header = Some(meta.has_header);
                    info!(
                        enable_quoting = meta.enable_quoting,
                        has_header = meta.has_header,
                        "Restored metadata from sidecar"
                    );
                }
            }
        }
    }

    if let (Some(frame), Some(schema)) = (attached_frame, attached_schema) {
        ParquetAttachResult {
            attached: true,
            parquet_path: Some(parquet_candidate),
            frame: Some(frame),
            schema: Some(schema),
            row_count: Some(row_count),
            enable_quoting,
            has_header,
        }
    } else {
        warn!(path = %parquet_candidate, "Failed to attach Parquet cache after retries; corrupted?");
        // Fallback: Delete bad file so next run triggers conversion?
        if let Err(e) = std::fs::remove_file(&parquet_candidate) {
            warn!("Failed to delete corrupted parquet file: {}", e);
        }

        ParquetAttachResult {
            attached: false,
            parquet_path: Some(parquet_candidate),
            frame: None,
            schema: None,
            row_count: None,
            enable_quoting: None,
            has_header: None,
        }
    }
}

/// Determine how to handle row indexing based on file size and encoding
pub enum IndexingStrategy {
    /// File is small enough to index synchronously
    Sync,
    /// File is large, spawn background indexing
    Background,
    /// Skip indexing (parquet available or encoding unsupported)
    Skip,
}

/// Determine the indexing strategy for a file
pub fn determine_indexing_strategy(
    file_size: u64,
    encoding_label: &str,
    parquet_exists: bool,
    sync_threshold: u64,
) -> IndexingStrategy {
    if parquet_exists {
        info!("Parquet cache present; skipping CSV indexing");
        return IndexingStrategy::Skip;
    }

    if file_size < sync_threshold {
        info!("Small file detected. Indexing synchronously.");
        return IndexingStrategy::Sync;
    }

    if crate::indexing::is_fast_scan_supported(encoding_label) {
        info!("Large file detected. Background indexing.");
        IndexingStrategy::Background
    } else {
        info!("Large file with unsupported encoding; skipping indexing");
        IndexingStrategy::Skip
    }
}

/// Calculate the header width from a memory-mapped CSV file
pub fn calculate_header_byte_width(mmap: &[u8], delimiter: u8) -> usize {
    use csv::{ByteRecord, ReaderBuilder};
    use std::io::Cursor;

    let mut rdr = ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .double_quote(true)
        .delimiter(delimiter)
        .from_reader(Cursor::new(mmap));
    let mut rec = ByteRecord::new();
    let _ = rdr.read_byte_record(&mut rec);
    rdr.position().byte() as usize
}

/// Count the number of columns in the first row
pub fn count_columns(mmap: &[u8], delimiter: u8) -> usize {
    use csv::{ByteRecord, ReaderBuilder};
    use std::io::Cursor;

    let mut rdr = ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(delimiter)
        .from_reader(Cursor::new(mmap));
    let mut rec = ByteRecord::new();
    if rdr.read_byte_record(&mut rec).unwrap_or(false) {
        rec.len()
    } else {
        0
    }
}

/// Detect the maximum number of columns in the first N rows
pub fn detect_max_columns(mmap: &[u8], delimiter: u8, limit: usize) -> usize {
    use csv::ReaderBuilder;
    use std::io::Cursor;

    let mut rdr = ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(delimiter)
        .from_reader(Cursor::new(mmap));

    let mut max_cols = 0;
    let mut count = 0;
    let mut rec = csv::ByteRecord::new();

    while rdr.read_byte_record(&mut rec).unwrap_or(false) {
        max_cols = std::cmp::max(max_cols, rec.len());
        count += 1;
        if count >= limit {
            break;
        }
    }

    max_cols
}

/// Generate a unique session ID based on timestamp
pub fn generate_session_id() -> String {
    format!(
        "{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    )
}

/// Create a Safe Mode (String-only) LazyFrame by parsing headers manually.
///
/// This ensures the file can be opened even if Polars type inference fails.
pub fn create_safe_mode_frame(
    path: &str,
    delimiter: u8,
    encoding_label: &str,
    has_header: bool,
    override_schema: Option<std::sync::Arc<Schema>>,
) -> Result<(Option<LazyFrame>, Option<Schema>, usize), String> {
    if let Some(lf) = create_csv_frame(
        path,
        encoding_label,
        false,
        delimiter,
        has_header,
        override_schema.clone(),
    ) {
        // For Safe Mode, create schema directly from header (instant, no Polars scan)
        info!("Reading header directly for instant schema...");
        let schema = {
            let file = std::fs::File::open(&normalize_long_path(path))
                .map_err(|e| map_io_error(e, path).to_string())?;
            let reader = std::io::BufReader::new(file);

            // Use csv crate to properly parse quoted headers
            let mut csv_reader = csv::ReaderBuilder::new()
                .has_headers(has_header)
                .flexible(true)
                .delimiter(delimiter)
                .from_reader(reader);

            let headers: Vec<String> = if has_header {
                match csv_reader.headers() {
                    Ok(h) => h.iter().map(|s| s.to_string()).collect(),
                    Err(e) => {
                        warn!("Failed to parse headers with csv crate: {}", e);
                        // Fallback to naive parsing if csv crate fails
                        let file2 = std::fs::File::open(&normalize_long_path(path))
                            .map_err(|e| map_io_error(e, path).to_string())?;

                        let mut rdr = csv::ReaderBuilder::new()
                            .has_headers(false)
                            .delimiter(delimiter)
                            .from_reader(file2);

                        match rdr.headers() {
                            Ok(h) => h.iter().map(|s| s.to_string()).collect(),
                            Err(_) => Vec::new(),
                        }
                    }
                }
            } else {
                // No header: Read first record size and generate Column_1, Column_2...
                let mut rec = csv::ByteRecord::new();
                if csv_reader.read_byte_record(&mut rec).unwrap_or(false) {
                    (0..rec.len())
                        .map(|i| format!("column_{}", i + 1))
                        .collect()
                } else {
                    Vec::new() // Empty file
                }
            };

            let fields: Vec<polars::prelude::Field> = headers
                .iter()
                .map(|h| {
                    polars::prelude::Field::new(
                        h.as_str().into(),
                        polars::prelude::DataType::String,
                    )
                })
                .collect();
            polars::prelude::Schema::from_iter(fields)
        };
        info!(columns = schema.len(), "Fast schema from header");
        let width = schema.len();
        Ok((Some(lf), Some(schema), width))
    } else {
        Err("Failed to open file (even in Safe Mode).".to_string())
    }
}

/// Context for opening a file, gathering all necessary metadata and resources.
pub struct FileContext {
    pub path: String,
    pub read_path: String,
    pub delimiter: u8,
    pub encoding_label: String,
    pub estimated_rows: usize,
    pub file_size: u64,         // Original file size (for display/metadata)
    pub logical_file_size: u64, // Actual size to read/index (might be transcoded)
    pub active_frame: Option<LazyFrame>,
    pub active_schema: Option<Schema>,
    pub header_byte_width: usize,
    pub num_columns: usize,
    pub mmap: std::sync::Arc<memmap2::Mmap>,
}

/// Prepare all necessary context for opening a file.
///
/// This handles:
/// 1. Path resolution (transcoding if needed)
/// 2. Row count estimation
/// 3. Safe Mode frame creation
/// 4. Memory mapping
pub fn prepare_file_context(
    path: String,
    has_header: bool,
    app: &tauri::AppHandle,
) -> Result<FileContext, String> {
    use crate::indexing::estimate_row_count;
    use crate::io::{map_io_error, normalize_long_path, resolve_read_path};
    use memmap2::MmapOptions;
    use serde_json::json;
    use std::fs::File;
    use std::sync::Arc;
    use std::time::Instant;

    // 1. Resolve path/encoding/delimiter
    let resolved = resolve_read_path(&path).map_err(|e| e.to_string())?;
    let read_path = resolved.read_path.clone();
    let file_size_used = resolved.file_size; // Used for Logic
    let delimiter = resolved.delimiter;
    let encoding_label = resolved.encoding_label.clone();

    let delimiter_name = match delimiter {
        b'|' => "pipe",
        b'\t' => "tab",
        b';' => "semicolon",
        _ => "comma",
    };
    info!(encoding = %encoding_label, delimiter = delimiter_name, "Detected encoding and delimiter");

    // 2. Estimate rows
    let t_est = Instant::now();
    let estimated_rows =
        estimate_row_count(&read_path, file_size_used, delimiter).map_err(|e| e.to_string())?;
    info!(
        estimated_rows,
        file_size = file_size_used,
        elapsed = ?t_est.elapsed(),
        "Estimated rows calculated"
    );

    // 3. Emit Safe Mode event (UI Feedback)
    info!("Defaulting to Safe Mode (Strings) for instant open");
    let _ = app.emit(
        "safe-mode-activated",
        json!({
            "encoding": encoding_label,
            "reason": "Default View"
        }),
    );

    // 4. Create Mmap (Moved earlier for ragged column detection)
    let file = File::open(&normalize_long_path(&read_path))
        .map_err(|e| map_io_error(e, &read_path).to_string())?;
    let mmap = unsafe { MmapOptions::new().map(&file).map_err(|e| e.to_string())? };
    let mmap_arc = Arc::new(mmap);

    // Calculate header width (byte offset) for Safe Mode
    let header_byte_width = if has_header {
        calculate_header_byte_width(&mmap_arc, delimiter)
    } else {
        0
    };

    // Ragged Column Fix: Detect max columns vs header columns
    let num_columns_first_row = count_columns(&mmap_arc, delimiter);
    let max_ragged_columns = detect_max_columns(&mmap_arc, delimiter, 100);

    // If the file uses headers, but we found more columns in data than in header,
    // we must manually construct a schema to prevent Polars from truncating data.
    let override_schema = if max_ragged_columns > num_columns_first_row {
        info!(
            max_ragged = max_ragged_columns,
            first_row = num_columns_first_row,
            "Ragged CSV detected. Forcing schema override."
        );

        // Generate column names
        let mut fields = Vec::with_capacity(max_ragged_columns);

        // Try to read actual header names first
        if has_header {
            let mut rdr = csv::ReaderBuilder::new()
                .has_headers(false) // We read header as a record to be safe
                .flexible(true)
                .delimiter(delimiter)
                .from_reader(std::io::Cursor::new(mmap_arc.as_ref()));

            if let Some(Ok(rec)) = rdr.byte_records().next() {
                let header_lossy: Vec<String> = rec
                    .iter()
                    .map(|b| String::from_utf8_lossy(b).to_string())
                    .collect();

                for (_i, name) in header_lossy.into_iter().enumerate() {
                    fields.push(Field::new(name.into(), DataType::String));
                }

                // Fill the rest with Column_N
                for i in fields.len()..max_ragged_columns {
                    fields.push(Field::new(
                        format!("Column_{}", i + 1).into(),
                        DataType::String,
                    ));
                }
            }
        }

        // Fallback if no header or header read failed (shouldn't happen if has_header is false, logic handles it)
        if fields.is_empty() {
            for i in 0..max_ragged_columns {
                fields.push(Field::new(
                    format!("Column_{}", i + 1).into(),
                    DataType::String,
                ));
            }
        }

        Some(Arc::new(Schema::from_iter(fields)))
    } else {
        None
    };

    // 5. Create Safe Mode Frame
    let t_frame = Instant::now();
    let (active_frame, active_schema, _) = create_safe_mode_frame(
        &read_path,
        delimiter,
        &encoding_label,
        has_header,
        override_schema,
    )?;

    info!(elapsed = ?t_frame.elapsed(), "Finished creating Safe Mode LazyFrame");

    // num_columns logic: Use max detected
    let num_columns = max_ragged_columns;

    // Get original file size for display/metadata
    let original_size = std::fs::metadata(&normalize_long_path(&path))
        .map(|m| m.len())
        .unwrap_or(file_size_used);

    Ok(FileContext {
        path,
        read_path,
        delimiter,
        encoding_label,
        estimated_rows,
        file_size: original_size,
        logical_file_size: file_size_used,
        active_frame,
        active_schema,
        header_byte_width,
        num_columns,
        mmap: mmap_arc,
    })
}
