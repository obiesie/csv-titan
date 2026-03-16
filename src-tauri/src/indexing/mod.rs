//! CSV row counting and indexing functionality
//!
//! This module contains functions for parallel CSV row counting, building sparse
//! indexes for large files, and background indexing operations.

mod cursor;
pub mod random_access;

use csv::ByteRecord;
use memmap2::MmapOptions;
use std::fs::File;
use std::io::Cursor;
use tracing::info;

use crate::error::AppResult;
use crate::io::{csv_reader_builder, map_io_error, normalize_long_path};

pub use cursor::MultiSliceCursor;

/// Chunk size for indexing (32MB)
pub const CHUNK_SIZE: u64 = 4 * 1024 * 1024;

/// Threshold for background indexing (50MB)
pub const SYNC_INDEX_THRESHOLD: u64 = 50 * 1024 * 1024;

/// Result of an indexing operation
#[derive(Debug, Clone, serde::Serialize)]
pub struct IndexResult {
    pub total_rows: usize,
    pub sparse_index: Vec<(usize, u64)>,
}

/// Threshold for background indexing in lines (internal constant)

/// Check if encoding supports fast scanning (UTF-8 or ASCII)
#[inline]
pub fn is_fast_scan_supported(encoding_label: &str) -> bool {
    let enc = encoding_label.trim().to_ascii_lowercase();
    matches!(enc.as_str(), "utf-8" | "utf8" | "us-ascii" | "ascii" | "")
}



/// Perform smart indexing with retry strategy
/// Tries strategies in priority order until one succeeds.
///
/// With quoting enabled:  Strict → Lenient → Naive
/// With quoting disabled: NoQuote → Naive
pub fn smart_indexing(
    path: &str,
    chunk_size: usize,
    delimiter: u8,
    enable_quoting: bool,
    has_header: bool,
    cancellation_token: Option<&std::sync::atomic::AtomicBool>,
) -> AppResult<(usize, Vec<(usize, u64)>)> {
    info!(enable_quoting, "Starting smart indexing");

    // Define indexing strategies in priority order
    // Each tuple is: (name, lenient, quoting, use_naive)
    let strategies: Vec<(&str, bool, bool, bool)> = if enable_quoting {
        vec![
            ("Strict", false, true, false),
            ("Lenient", true, true, false),
            ("Naive", true, true, true),
        ]
    } else {
        vec![
            ("NoQuote", true, false, false),
            ("Naive", true, false, true),
        ]
    };

    let mut last_error: Option<String> = None;
    let mut result: Option<(usize, Vec<(usize, u64)>)> = None;

    for (name, lenient, quoting, use_naive) in strategies {
        info!(strategy = name, "Attempting indexing strategy");

        let attempt = if use_naive {
            naive_newline_indexing(path, chunk_size, has_header)
        } else {
            index_csv_iterative(
                path,
                chunk_size,
                delimiter,
                lenient,
                quoting,
                cancellation_token,
            )
        };

        match attempt {
            Ok(res) => {
                info!(strategy = name, "Indexing succeeded");
                result = Some(res);
                break;
            }
            Err(e) => {
                info!(strategy = name, error = %e, "Indexing failed, trying next strategy");
                last_error = Some(e.to_string());
            }
        }
    }

    let (total_records, index) = match result {
        Some(r) => r,
        None => {
            return Err(crate::error::AppError::Msg(format!(
                "All indexing strategies exhausted. Last error: {}",
                last_error.unwrap_or_default()
            )));
        }
    };

    let data_rows = if has_header {
        total_records.saturating_sub(1)
    } else {
        total_records
    };

    Ok((data_rows, index))
}

/// Index by iterating records (respects quotes).
/// Can be strict or lenient (ignore_errors).
fn index_csv_iterative(
    path: &str,
    snapshot_interval_bytes: usize,
    delimiter: u8,
    lenient: bool,
    enable_quoting: bool,
    cancellation_token: Option<&std::sync::atomic::AtomicBool>,
) -> AppResult<(usize, Vec<(usize, u64)>)> {
    let file = File::open(&normalize_long_path(path)).map_err(|e| map_io_error(e, path))?;
    // Buffered reader for performance
    let buf_reader = std::io::BufReader::with_capacity(512 * 1024, file);

    // START PHYSICAL INDEXING
    // Treat the file as a sequence of physical rows (including header).
    // This aligns with Naive indexing and simplifies Random Access.
    // So we use has_headers(false) to read the header as Row 0.
    let mut rdr = csv_reader_builder(delimiter, enable_quoting, false).from_reader(buf_reader);

    let mut index = Vec::new();
    let mut current_row: u64 = 0;
    // Anchor 0 -> Row 0
    index.push((0, 0));

    let mut next_snapshot = snapshot_interval_bytes as u64;
    let mut rec = ByteRecord::new();

    loop {
        // Check cancellation every 1024 rows
        if current_row % 1024 == 0 {
            if let Some(token) = cancellation_token {
                if token.load(std::sync::atomic::Ordering::Relaxed) {
                    return Err(crate::error::AppError::Msg("Indexing cancelled".into()));
                }
            }
        }

        match rdr.read_byte_record(&mut rec) {
            Ok(true) => {
                current_row += 1;
                let pos = rdr.position().byte();

                if pos >= next_snapshot {
                    index.push((pos as usize, current_row));
                    next_snapshot = pos + snapshot_interval_bytes as u64;
                }
            }
            Ok(false) => break, // EOF
            Err(e) => {
                if !lenient {
                    return Err(crate::error::AppError::Msg(e.to_string()));
                }
                // If lenient, skip row? Or count it?
                // Continue assuming it was a row
                current_row += 1; // Assume it was a row
            }
        }
    }

    Ok((current_row as usize, index))
}

/// Fallback Naive Indexing (uses bytecount on chunks)
/// Returns (total_rows, sparse_index)
fn naive_newline_indexing(
    path: &str,
    chunk_size: usize,
    has_header: bool,
) -> AppResult<(usize, Vec<(usize, u64)>)> {
    let file = File::open(&normalize_long_path(path)).map_err(|e| map_io_error(e, path))?;
    // Use mmap for speed in fallback
    let mmap = unsafe { MmapOptions::new().map(&file).map_err(|e| e)? };

    if mmap.is_empty() {
        return Ok((0, vec![]));
    }

    info!("Starting naive sequential CSV indexing (NoQuote)...");

    let mut index = Vec::new();
    let mut current_row: u64 = 0;
    let mut current_byte: usize = 0;

    // First chunk starts at 0, row 0
    // But our index format is (ByteOffset, RowIndex).
    // chunks loop:
    for chunk in mmap.chunks(chunk_size) {
        index.push((current_byte, current_row));

        let count = bytecount::count(chunk, b'\n');
        current_row += count as u64;
        current_byte += chunk.len();
    }

    // Adjust for header row
    let data_rows = if has_header && current_row > 0 {
        current_row - 1
    } else {
        current_row
    };
    Ok((data_rows as usize, index))
}



/// Advance the csv reader by `count` records and return the byte offset
pub fn advance_records_from_offset(data: &[u8], count: usize, delimiter: u8) -> usize {
    // Use centralized builder with: quoting=true, lenient=true
    let mut rdr = csv_reader_builder(delimiter, true, true).from_reader(Cursor::new(data));
    let mut rec = ByteRecord::new();
    let mut read_bytes = 0usize;
    for _ in 0..count {
        if !rdr.read_byte_record(&mut rec).unwrap_or(false) {
            break;
        }
        read_bytes = rdr.position().byte() as usize;
    }
    read_bytes
}



/// Estimate the row count of a CSV file by sampling
pub fn estimate_row_count(path: &str, file_size: u64, delimiter: u8) -> AppResult<usize> {
    let sample_bytes: usize = 8 * 1024 * 1024;
    let read_size = std::cmp::min(file_size as usize, sample_bytes);
    if read_size == 0 {
        return Ok(0);
    }
    let file = File::open(&normalize_long_path(path)).map_err(|e| map_io_error(e, path))?;
    let mmap = unsafe {
        MmapOptions::new()
            .len(read_size)
            .map(&file)
            .map_err(|e| e)?
    };

    // Use centralized builder with: quoting=true, lenient=true
    // Manual header skip below requires has_headers(false) in builder
    let mut rdr = csv_reader_builder(delimiter, true, true).from_reader(Cursor::new(&mmap[..]));
    let mut rec = ByteRecord::new();
    // Skip header row
    let _ = rdr.read_byte_record(&mut rec);
    let mut sample_rows: usize = 0;
    while rdr.read_byte_record(&mut rec).unwrap_or(false) {
        sample_rows += 1;
    }
    let est = ((sample_rows as u64) * (file_size as u64) / (read_size as u64)) as usize;
    Ok(est)
}

/// Verify if a seek operation is safe (index granularity check).
///
/// Prevents O(N) scanning if the index is missing or too sparse.
/// Returns error if seek distance > 100,000 bytes/rows.
pub fn check_seek_safety(target: u64, anchor: u64) -> AppResult<()> {
    let distance = target.saturating_sub(anchor);
    if distance > 10_000_000 {
        return Err(crate::error::AppError::Msg(format!(
            "Index incomplete (seek distance {}). Waiting for indexing...",
            distance
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_check_seek_safety() {
        // Safe cases
        assert!(check_seek_safety(100, 0).is_ok());
        assert!(check_seek_safety(10_000_000, 0).is_ok());

        // Unsafe cases
        assert!(check_seek_safety(10_000_001, 0).is_err());
        assert!(check_seek_safety(50_000_000, 100).is_err());
    }

    #[test]
    fn test_pipe_delimited_with_stray_quotes() {
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        // Malicious content: Row 2 has a field starting with " which causes row swallowing in Strict mode
        let content = "id|name|description
1|Alice|Normal row
2|Bob|\"Starts with quote and has newline
3|Charlie|Swallowed row?
4|Dave|End quote\"
5|Eve|Another normal row
";
        write!(tmpfile, "{}", content).unwrap();
        let path = tmpfile.path().to_str().unwrap().to_string();

        // With quoting disabled (false), we should get 5 data rows (6 lines - 1 header)
        // Original test expected 6 (assuming total lines or no header subtraction).
        // But smart_indexing subtracts 1 for header.
        let (rows, _) = smart_indexing(&path, 1024, b"|"[0], false, true, None).unwrap();
        assert_eq!(
            rows, 5,
            "Expected 5 rows (stray quotes handling), got {}",
            rows
        );
    }

    #[test]
    fn test_valid_multiline_csv() {
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        // Valid content: Row 2 has a REAL multiline field.
        // Strict mode (Quoting=True) should be preferred.
        let content = "id,name,description
1,Alice,Normal row
2,Bob,\"This is a 
multiline field\"
3,Charlie,Normal row
";
        write!(tmpfile, "{}", content).unwrap();
        let path = tmpfile.path().to_str().unwrap().to_string();

        // With quoting enabled (true), we should get 3 data rows
        let (rows, _) = smart_indexing(&path, 1024, b","[0], true, true, None).unwrap();

        // Correct row count: 3 (1, 2, 3). Header excluded.
        assert_eq!(
            rows, 3,
            "Expected 3 rows (valid multiline handling), got {}",
            rows
        );
    }
}
