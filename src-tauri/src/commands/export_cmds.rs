use crate::filter::Filter;
use crate::service::DataService;
use crate::state::AppState;

use tauri::State;
use tracing::{info, warn};

pub async fn export_to_excel(
    save_path: String,
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let state_cloned = state.inner().clone();
    let msg = DataService::run_blocking_with_timing(
        "export_to_excel",
        move || -> Result<String, String> {
            crate::service::DataService::export_data(
                &save_path,
                filters,
                &state_cloned,
                crate::service::ExportFormat::Excel,
            )
        },
    )
    .await?;
    Ok(msg)
}

pub async fn export_to_csv(
    save_path: String,
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let state_cloned = state.inner().clone();
    let msg = DataService::run_blocking_with_timing(
        "export_to_csv",
        move || -> Result<String, String> {
            crate::service::DataService::export_data(
                &save_path,
                filters,
                &state_cloned,
                crate::service::ExportFormat::Csv,
            )
        },
    )
    .await?;
    Ok(msg)
}


pub async fn export_bad_rows(
    output_path: String,
    state: State<'_, AppState>,
) -> Result<usize, String> {
    let (input_path, delimiter, _encoding_label, num_columns) = {
        let guard = state.session.read();
        if let Some(session) = guard.as_ref() {
            (
                session.file_path.clone(),
                session.delimiter,
                session.detected_encoding.clone(),
                session.num_columns,
            )
        } else {
            return Ok(0);
        }
    };

    if num_columns == 0 {
        return Err("Cannot export bad rows: Column count unknown.".to_string());
    }

    info!(
        input_path = %input_path,
        output_path = %output_path,
        "Starting full scan for bad row export"
    );

    use std::io::Write;
    let mut output_file = std::fs::File::create(&output_path)
        .map_err(|e| format!("Failed to create output file: {}", e))?;

    // Write header
    writeln!(output_file, "line_number,raw_content").map_err(|e| format!("Write failed: {}", e))?;

    let file = std::fs::File::open(&crate::io::normalize_long_path(&input_path))
        .map_err(|e| format!("Failed to open input file: {}", e))?;

    // Use ByteRecord iterator to handle any encoding basically as bytes first

    let mut bad_count = 0;
    let mut line_number = 1; // Header is line 1

    let mut raw_rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .delimiter(delimiter)
        .flexible(true)
        .from_reader(file);

    for result in raw_rdr.byte_records() {
        line_number += 1;

        match result {
            Ok(record) => {
                match crate::util::check_row_quality(&record, num_columns) {
                    crate::util::RowQuality::Empty => continue,
                    crate::util::RowQuality::Valid => {
                        // Valid row
                    }
                    crate::util::RowQuality::Ragged(actual_len) => {
                        bad_count += 1;

                        let fields: Vec<String> = record
                            .iter()
                            .map(|f| String::from_utf8_lossy(f).to_string())
                            .collect();
                        let raw = fields.join("|");

                        let msg = format!(
                            "Line {} has incorrect field count (expected {}, got {}). Content: {}",
                            line_number, num_columns, actual_len, raw
                        );
                        if let Err(e) = writeln!(output_file, "{},\"{}\"", line_number, msg) {
                            warn!("Failed to write bad row to export file: {}", e);
                        }
                    }
                }
            }
            Err(e) => {
                bad_count += 1;
                let msg = format!("Line {} Parse Error: {}", line_number, e);
                if let Err(e) = writeln!(output_file, "{},\"{}\"", line_number, msg) {
                    warn!("Failed to write bad row to export file: {}", e);
                }
            }
        }


    }

    info!(path = %output_path, count = bad_count, "Exported bad rows");
    Ok(bad_count)
}
