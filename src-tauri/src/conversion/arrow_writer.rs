use crate::conversion::ParquetResult;
use crate::state::QuarantinedRow;
use crate::util::{check_row_quality, RowQuality};
use arrow::array::{Array, StringBuilder, UInt64Builder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use csv::ByteRecord;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;
use std::fs::File;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
// use tauri::Emitter; // Not needed in this file
use tracing::info;

/// Process a specific chunk of the file strictly from start to end (exclusive).
/// Assumes the chunk is perfectly aligned to row boundaries.
fn process_chunk(
    chunk_bytes: &[u8],
    arrow_schema: Arc<Schema>,
    num_columns: usize,
    _chunk_global_offset: usize, // The byte offset where this chunk starts (for reporting line numbers)
    delimiter: u8,
    start_line_number: usize,
) -> Result<(RecordBatch, Vec<QuarantinedRow>, usize, usize), String> {
    // Setup Reader for this memory slice
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false) // We are reading a body chunk
        .delimiter(delimiter)
        .flexible(true)
        .from_reader(chunk_bytes);

    // Pre-allocate builders
    // Reverted to original 'generous' allocation (len/50 * 32) to avoid reallocations.
    // The 'optimized' (len/cols * 1.2) strategy caused too many reallocs for uneven columns.
    // Adjusted to len/100 (avg 100 bytes/row) to avoid massive over-allocation on wide files.
    let estimated_rows = chunk_bytes.len() / 100;

    let mut builders: Vec<StringBuilder> = (0..num_columns)
        .map(|_| StringBuilder::with_capacity(estimated_rows, estimated_rows * 128)) // 128 bytes per cell avg
        .collect();

    let mut record = ByteRecord::new();
    let mut bad_rows = Vec::new();
    let mut local_bad_count = 0;
    let mut current_line = 0;
    let mut valid_count = 0;

    // Builder for _row_id column (physical row number for efficient indexing)
    let mut row_id_builder = UInt64Builder::with_capacity(estimated_rows);
    let mut empty_count = 0;

    // Reuse the record to avoid allocation
    loop {
        match reader.read_byte_record(&mut record) {
            Ok(true) => {}
            Ok(false) => break, // EOF
            Err(e) => {
                // Parse errors are bad rows
                local_bad_count += 1;
                if bad_rows.len() < 100 {
                    bad_rows.push(QuarantinedRow {
                        line_number: start_line_number + current_line,
                        raw_content: format!("Parse error: {}", e),
                        error_msg: format!("CSV Parse Error: {}", e),
                    });
                }
                current_line += 1;
                continue;
            }
        }
        let global_line = start_line_number + current_line;
        current_line += 1;

        match check_row_quality(&record, num_columns) {
            RowQuality::Valid => {
                valid_count += 1;
                // Append physical row ID for this valid row
                // Use 1-indexed row numbers to match the sparse index
                // (start_line_number is line count BEFORE this chunk, current_line is 1-indexed after increment)
                row_id_builder.append_value((start_line_number + current_line) as u64);
                // Optimization: zip iterator
                for (builder, field_bytes) in builders.iter_mut().zip(record.iter()) {
                    // Check for null values: empty fields or common null representations
                    if field_bytes.is_empty() {
                        builder.append_null();
                    } else {
                        // Check for common null string representations
                        let is_null_value = match field_bytes {
                            b"NA" | b"N/A" | b"n/a" | b"NULL" | b"null" | b"Null" | b"None"
                            | b"none" | b"NONE" | b"NIL" | b"nil" | b"NaN" | b"nan" | b"NAN"
                            | b"#N/A" | b"#NA" | b"-" | b"." => true,
                            _ => false,
                        };

                        if is_null_value {
                            builder.append_null();
                        } else {
                            // Fast path for UTF-8
                            match std::str::from_utf8(field_bytes) {
                                Ok(s) => builder.append_value(s),
                                Err(_) => {
                                    builder.append_value(String::from_utf8_lossy(field_bytes))
                                }
                            }
                        }
                    }
                }
                // Handle missing columns if any (though Valid check should prevent this)
                for _ in record.len()..builders.len() {
                    builders[record.len()].append_null();
                }
            }
            RowQuality::Empty => {
                empty_count += 1;
            }
            RowQuality::Ragged(actual) => {
                local_bad_count += 1;
                if bad_rows.len() < 100 {
                    // Cap bad rows per chunk
                    // Capture exact raw bytes from chunk using position info
                    let start_byte = record.position().map(|p| p.byte()).unwrap_or(0) as usize;
                    let end_byte = reader.position().byte() as usize;
                    let raw_bytes =
                        if start_byte < chunk_bytes.len() && end_byte <= chunk_bytes.len() {
                            &chunk_bytes[start_byte..end_byte]
                        } else {
                            // Fallback if positions are weird (shouldn't happen with valid reader)
                            record.as_slice()
                        };
                    let raw = String::from_utf8_lossy(raw_bytes).to_string();

                    bad_rows.push(QuarantinedRow {
                        line_number: global_line,
                        raw_content: raw.chars().take(200).collect::<String>(),
                        error_msg: format!("Expected {} columns, found {}", num_columns, actual),
                    });
                }
                // Fill nulls to keep row count synced?
                // NO, existing logic drops bad rows from the output Parquet but records them in bad_rows.
                // Do NOT add to builders.
            }
        }
    }

    let total_rows_in_chunk = valid_count + empty_count + local_bad_count;

    // Build _row_id array first, then data columns
    let row_id_array: Arc<dyn Array> = Arc::new(row_id_builder.finish());

    let mut arrays: Vec<Arc<dyn Array>> = vec![row_id_array];
    arrays.extend(
        builders
            .iter_mut()
            .map(|b| Arc::new(b.finish()) as Arc<dyn Array>),
    );

    let batch = RecordBatch::try_new(arrow_schema, arrays).map_err(|e| e.to_string())?;
    // Return total rows processed (for accurate counting)
    Ok((batch, bad_rows, local_bad_count, total_rows_in_chunk))
}

/// Scans the buffer to find safe row boundaries.
/// Returns (chunks, total_line_count) where chunks is (start_byte, end_byte, start_line_number).
fn scan_chunk_boundaries(
    data: &[u8],
    chunk_size: usize,
    quote_byte: u8,
    delimiter: u8,
) -> (Vec<(usize, usize, usize)>, usize) {
    use memchr::memchr3;

    let mut chunks = Vec::new();
    let mut loop_start = 0;
    let mut current_pos = 0;
    let mut last_record_end = 0;
    let mut in_quote = false;
    let mut line_count = 0;
    let mut chunk_start_line = 0;

    // Iterate records to find split points.
    while current_pos < data.len() {
        let next_interesting = if !in_quote {
            // Check for Quote, Newline, or Delimiter
            // Ignore \r for speed - assuming most files are \n or \r\n
            memchr3(quote_byte, b'\n', delimiter, &data[current_pos..])
        } else {
            // Inside quotes: only look for quote
            memchr::memchr(quote_byte, &data[current_pos..])
        };

        match next_interesting {
            Some(offset) => {
                let match_pos = current_pos + offset;
                let b = data[match_pos];
                current_pos = match_pos + 1;

                if b == quote_byte {
                    if in_quote {
                        // Check for escaped quote ("")
                        if current_pos < data.len() && data[current_pos] == quote_byte {
                            current_pos += 1;
                        } else {
                            in_quote = false;
                        }
                    } else {
                        // Enter quote mode ONLY if at field start
                        let is_field_start = if match_pos == 0 {
                            true
                        } else {
                            let prev_byte = data[match_pos - 1];
                            prev_byte == delimiter || prev_byte == b'\n' || prev_byte == b'\r'
                        };

                        if is_field_start {
                            in_quote = true;
                        }
                    }
                } else if b == b'\n' {
                    // Check if line is empty (consecutive newlines or just \r\n)
                    // Standard CSV reader skips empty lines, so we shouldn't count them as records
                    let len = match_pos - last_record_end;
                    let is_empty_line = len == 0 || (len == 1 && data[match_pos - 1] == b'\r');

                    last_record_end = current_pos;

                    if !is_empty_line {
                        line_count += 1;
                    }

                    if (match_pos - loop_start) >= chunk_size {
                        chunks.push((loop_start, current_pos, chunk_start_line));
                        loop_start = current_pos;
                        chunk_start_line = line_count;
                    }
                }
                // Delimiter matches just advance headers
            }
            None => {
                break;
            }
        }
    }

    // Add final chunk
    if loop_start < data.len() {
        chunks.push((loop_start, data.len(), chunk_start_line));
    }

    (chunks, line_count)
}

pub fn convert_arrow_native<F: Fn() -> bool + Send + Sync>(
    mmap: &memmap2::Mmap,
    delimiter: u8,
    has_header: bool,
    parquet_path: &str,
    app: &tauri::AppHandle,
    sparse_index: Option<Vec<(usize, u64)>>,
    should_cancel: F,
) -> Result<ParquetResult, String> {
    info!("Starting Parallel Native Conversion...");
    let start_time = std::time::Instant::now();

    // 1. Initial Setup using CSV Reader for Header
    // Read the first line(s) to get schema.
    let mut reader_builder = csv::ReaderBuilder::new();
    reader_builder
        .has_headers(has_header)
        .delimiter(delimiter)
        .flexible(true);

    let cursor = std::io::Cursor::new(mmap.as_ref());
    let mut csv_reader = reader_builder.from_reader(cursor);

    // Get column names: either from header row or generate synthetic names
    let headers: Vec<String> = if has_header {
        csv_reader
            .headers()
            .map_err(|e| e.to_string())?
            .iter()
            .map(|s| s.to_string())
            .collect()
    } else {
        // Read first record to count columns, then generate synthetic names
        let mut rec = csv::ByteRecord::new();
        if csv_reader
            .read_byte_record(&mut rec)
            .map_err(|e| e.to_string())?
        {
            (0..rec.len())
                .map(|i| format!("column_{}", i + 1))
                .collect()
        } else {
            return Err("Empty file".to_string());
        }
    };
    let num_columns = headers.len();

    // Build schema with _row_id as first column for efficient filtered pagination
    let mut arrow_fields: Vec<Field> = vec![Field::new("_row_id", DataType::UInt64, false)];
    arrow_fields.extend(
        headers
            .iter()
            .map(|name| Field::new(name, DataType::Utf8, true)),
    );
    let arrow_schema = Arc::new(Schema::new(arrow_fields));

    // Determine where data starts
    let data_start_offset = if has_header {
        csv_reader.position().byte() as usize
    } else {
        0
    };

    info!(
        "Processing {} bytes of data (header: {} bytes)",
        mmap.len() - data_start_offset,
        data_start_offset
    );

    // 2. Writer Thread
    // Reduced buffer from 48 to 16 to save ~500MB RAM. Disk IO is usually the bottleneck anyway.
    let (tx, rx) = mpsc::sync_channel::<RecordBatch>(16);
    let parquet_path_buf = std::path::PathBuf::from(parquet_path);
    let arrow_schema_clone = arrow_schema.clone();

    let writer_handle = thread::spawn(move || -> Result<(), String> {
        let file = File::create(&parquet_path_buf).map_err(|e| e.to_string())?;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false) // Disable dictionary for faster write speed
            .set_write_batch_size(100_000) // Larger batches for better throughput
            .build();
        let mut writer = ArrowWriter::try_new(file, arrow_schema_clone, Some(props))
            .map_err(|e| e.to_string())?;

        while let Ok(batch) = rx.recv() {
            writer.write(&batch).map_err(|e| e.to_string())?;
        }
        writer.close().map_err(|e| e.to_string())?;
        Ok(())
    });

    // 3. Scan & Partition
    // Target ~16MB chunks for good parallelism/cache usage
    let chunk_size = 16 * 1024 * 1024;
    let data_slice = &mmap[data_start_offset..];

    info!("Scanning for chunk boundaries...");

    let (boundaries, _) = if let Some(idx) = sparse_index {
        info!("Reuse sparse index for partitioning (Instant Start)");
        // Convert sparse index (Absolute Offset, Absolute Row) to Chunk Boundaries (Relative Offset, Relative Start Line)
        let mut chunks = Vec::new();
        let mut start_rel = 0;
        let mut start_line_rel = 0;
        let mut last_split_abs = data_start_offset;

        // Skip index points that are technically before the data start (e.g. Header)
        // And pick points roughly chunk_size apart
        // Sparse index path: abs_row is already "Physical Rows Preceding"
        for (abs_offset, abs_row) in idx {
            if abs_offset <= data_start_offset {
                continue;
            }
            if abs_offset >= mmap.len() {
                break;
            }

            if (abs_offset - last_split_abs) >= chunk_size {
                let end_rel = abs_offset - data_start_offset;
                chunks.push((start_rel, end_rel, start_line_rel));

                start_rel = end_rel;
                // abs_row is physical rows preceding the split point.
                // Pass this directly as start_line for the next chunk.
                start_line_rel = abs_row as usize;
                last_split_abs = abs_offset;
            }
        }
        // Final chunk
        chunks.push((start_rel, data_slice.len(), start_line_rel));
        // Return tuple matching scan_chunk_boundaries return type (chunks, total_lines)
        (chunks, 0) // total_lines unused by caller
    } else {
        // Fallback path: returns relative data lines.
        // Shift them to be Physical Rows Preceding.
        let (mut chunks, _) = scan_chunk_boundaries(data_slice, chunk_size, b'"', delimiter);
        let shift = if has_header { 1 } else { 0 };
        for chunk in &mut chunks {
            chunk.2 += shift;
        }
        (chunks, 0)
    };

    info!("Found {} chunks for parallel processing.", boundaries.len());

    // 4. Parallel Processing
    // Process chunks in parallel and send to writer
    let processed_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let total_bytes = data_slice.len();
    let events = crate::service::Events(app.clone());
    let last_decile = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let processed_results: Vec<Result<(usize, Vec<QuarantinedRow>, usize, usize), String>> =
        boundaries
            .par_iter()
            .map(|(start, end, start_line)| {
                if should_cancel() {
                    return Err("Cancelled".to_string());
                }

                // Update Progress
                // Track bytes processed.
                let chunk_len = end - start;
                let current = processed_bytes
                    .fetch_add(chunk_len, std::sync::atomic::Ordering::Relaxed)
                    + chunk_len;

                // Calculate decile (0 to 10)
                let decile = (current * 10) / total_bytes;
                let last = last_decile.load(std::sync::atomic::Ordering::Relaxed);

                if decile > last {
                    // Try to advance last_decile (CAS to avoid spamming events)
                    // Emit on success. Failure means another thread updated it.
                    if last_decile
                        .compare_exchange(
                            last,
                            decile,
                            std::sync::atomic::Ordering::Relaxed,
                            std::sync::atomic::Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        let percent = (decile * 10) as u8;
                        if percent > 0 {
                            events.conversion_progress(percent, "Writing Parquet…");
                        }
                    }
                }

                // Adjust line number: global_start_line is now ALWAYS "Physical Rows Preceding".
                // row_id = global_start_line + current_line
                // Example: Header (Row 1). Data starts. global_start=1.
                // First read -> current=1. row_id = 1+1 = 2 (First Data Row). Correct.
                let global_start_line = (*start_line) as u64;

                let chunk_data = &data_slice[*start..*end];
                let (batch, bad_rows, bad_count, total_rows_in_chunk) = process_chunk(
                    chunk_data,
                    arrow_schema.clone(),
                    num_columns,
                    data_start_offset + start,
                    delimiter,
                    global_start_line as usize,
                )?;

                let rows_in_batch = batch.num_rows();
                if rows_in_batch > 0 {
                    tx.send(batch)
                        .map_err(|_| "Writer disconnected".to_string())?;
                }
                Ok((rows_in_batch, bad_rows, bad_count, total_rows_in_chunk))
            })
            .collect();

    // Close writer channel
    drop(tx);

    // Wait for writer
    writer_handle
        .join()
        .map_err(|_| "Writer thread panicked".to_string())??;

    // Aggregation
    let mut total_rows = 0;
    let mut total_bad_count = 0;
    let mut total_source_rows = 0;
    let mut all_bad_rows = Vec::new();

    for res in processed_results {
        match res {
            Ok((rows, bad_rows, bad_count, source_rows)) => {
                total_rows += rows;
                total_bad_count += bad_count;
                total_source_rows += source_rows;
                if all_bad_rows.len() < 1000 {
                    all_bad_rows.extend(bad_rows);
                    all_bad_rows.truncate(1000);
                }
            }
            Err(e) => return Err(e),
        }
    }

    let duration = start_time.elapsed();
    info!(
        "Conversion complete in {:?}. Parquet Rows: {}, Source Rows: {}, Bad: {}",
        duration, total_rows, total_source_rows, total_bad_count
    );

    // Final Polars Scan (Metadata)
    let mut lf = polars::prelude::LazyFrame::scan_parquet(
        parquet_path,
        polars::prelude::ScanArgsParquet::default(),
    )
    .map_err(|e| e.to_string())?;

    let polars_schema = lf.collect_schema().map_err(|e| e.to_string())?;

    Ok(ParquetResult {
        frame: lf,
        schema: (*polars_schema).clone(),
        row_count: total_rows,
        parquet_path: std::path::PathBuf::from(parquet_path),
        enable_quoting: true,
        fallback_used: false,
        bad_row_count: total_bad_count,
        bad_rows: all_bad_rows,
        data_start_offset,
    })
}
