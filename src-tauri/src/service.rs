use crate::filter::{apply_filters, Filter};
use crate::state::{AppState, SessionState};
use polars::prelude::*;
use std::time::Instant;
use tauri::async_runtime::spawn_blocking;
use tauri::Emitter;
use tracing::info;

pub struct DataService;

// Unified export format lives at module scope for reuse
#[derive(Clone, Copy, Debug)]
pub enum ExportFormat {
    Csv,
    Excel,
}

impl DataService {
    #[inline]
    pub fn active_filtered_lf(
        state: &AppState,
        filters: &[Filter],
    ) -> Result<(LazyFrame, Schema), String> {
        let active = crate::state::get_active_data(state)?;
        let lf = apply_filters(active.lf, filters, &active.schema);
        Ok((lf, active.schema))
    }

    #[inline]
    pub fn collect_filtered_count(lf: &LazyFrame) -> Result<usize, String> {
        let count_df = lf
            .clone()
            .select([len()])
            .collect()
            .map_err(|e| e.to_string())?;

        let total_rows = count_df
            .column("len")
            .map_err(|e| e.to_string())?
            .u32()
            .map_err(|e| e.to_string())?
            .get(0)
            .unwrap_or(0) as usize;
        Ok(total_rows)
    }

    // Centralized session access helpers to reduce lock boilerplate
    pub fn with_session_read<T, F>(state: &AppState, f: F) -> Result<T, String>
    where
        F: FnOnce(&SessionState) -> Result<T, String>,
    {
        let guard = state.session.read();
        let session = guard.as_ref().ok_or("No file loaded")?;
        f(session)
    }

    pub fn with_session_write<T, F>(state: &AppState, f: F) -> Result<T, String>
    where
        F: FnOnce(&mut SessionState) -> Result<T, String>,
    {
        let mut guard = state.session.write();
        let session = guard.as_mut().ok_or("No file loaded")?;
        f(session)
    }

    #[inline]
    pub fn schema_headers(schema: &Schema) -> Vec<String> {
        schema.iter_names().map(|s| s.to_string()).collect()
    }

    pub fn write_rows_to_xlsx(
        save_path: &str,
        lf: LazyFrame,
        schema: &Schema,
    ) -> Result<String, String> {
        // Enforce Excel row limit
        let total_rows = Self::collect_filtered_count(&lf)?;
        if total_rows > 1_048_575 {
            return Err(format!(
                "Export failed: Result has {} rows, but Excel's limit is 1,048,576.\n\nPlease filter your data down further.",
                total_rows
            ));
        }

        let mut workbook = rust_xlsxwriter::Workbook::new();
        let worksheet = workbook.add_worksheet();

        // Headers
        let headers = Self::schema_headers(schema);
        for (c, name) in headers.iter().enumerate() {
            worksheet
                .write_string(0, c as u16, name)
                .map_err(|e| e.to_string())?;
        }

        // Chunked materialization
        let chunk_size = 50_000usize;
        let mut written: usize = 0;
        while written < total_rows {
            let df_chunk = lf
                .clone()
                .slice(written as i64, chunk_size as u32)
                .collect()
                .map_err(|e| e.to_string())?;
            let h = df_chunk.height();
            if h == 0 {
                break;
            }
            for r in 0..h {
                let row = df_chunk.get_row(r).map_err(|e| e.to_string())?;
                for (c, val) in row.0.iter().enumerate() {
                    let row_idx = (written + r + 1) as u32; // +1 header
                    let col_idx = c as u16;
                    match val {
                        AnyValue::Int32(v) => worksheet.write_number(row_idx, col_idx, *v as f64),
                        AnyValue::Int64(v) => worksheet.write_number(row_idx, col_idx, *v as f64),
                        AnyValue::UInt32(v) => worksheet.write_number(row_idx, col_idx, *v as f64),
                        AnyValue::UInt64(v) => worksheet.write_number(row_idx, col_idx, *v as f64),
                        AnyValue::Float32(v) => worksheet.write_number(row_idx, col_idx, *v as f64),
                        AnyValue::Float64(v) => worksheet.write_number(row_idx, col_idx, *v),
                        AnyValue::String(v) => worksheet.write_string(row_idx, col_idx, *v),
                        AnyValue::Null => Ok(&mut *worksheet),
                        _ => worksheet.write_string(row_idx, col_idx, &val.to_string()),
                    }
                    .map_err(|e| e.to_string())?;
                }
            }
            written += h;
        }

        let normalized = crate::io::normalize_long_path(save_path);
        workbook.save(&normalized).map_err(|e| e.to_string())?;
        Ok(format!("Successfully exported {} rows", total_rows))
    }

    // Convenience wrapper for consistent spawn_blocking usage
    pub async fn run_blocking<T, F>(op_name: &'static str, f: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        let _ = op_name; // reserved for future structured logging
        spawn_blocking(f).await.map_err(|e| e.to_string())?
    }

    // Wrapper with timing logs to standardize diagnostics across commands
    pub async fn run_blocking_with_timing<T, F>(op_name: &'static str, f: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        info!(operation = op_name, "Starting");
        let t0 = Instant::now();
        let res = Self::run_blocking(op_name, f).await;
        info!(operation = op_name, elapsed = ?t0.elapsed(), "Finished");
        res
    }

    // Unified export helper that writes filtered data to the given format
    pub fn export_data(
        save_path: &str,
        filters: Vec<Filter>,
        state: &AppState,
        format: ExportFormat,
    ) -> Result<String, String> {
        let (lf, schema) = Self::active_filtered_lf(state, &filters)?;
        match format {
            ExportFormat::Csv => {
                let normalized = crate::io::normalize_long_path(save_path);
                lf.sink_csv(&normalized, CsvWriterOptions::default())
                    .map_err(|e| e.to_string())?;
                Ok("Successfully exported to CSV".to_string())
            }
            ExportFormat::Excel => Self::write_rows_to_xlsx(save_path, lf, &schema),
        }
    }

    // Unified row counting and optional sparse index computation
    // Uses smart indexing (Strict -> Lenient -> NoQuote) via indexing module.
    pub async fn compute_row_count_and_index(
        path: String,
        delimiter: u8,
    ) -> Result<(usize, Vec<(usize, u64)>), String> {
        Self::run_blocking_with_timing("compute_row_count_and_index", move || {
            // Thresholds mirrored from commands.rs constants
            const INDEXING_CHUNK_SIZE: usize = 10 * 1024 * 1024;

            // Use smart_indexing for all encoding/sizes for robustness
            // smart_indexing uses ByteRecord so it's encoding-safe (mostly)
            // and falls back to bytecount if needed.

            crate::indexing::smart_indexing(&path, INDEXING_CHUNK_SIZE, delimiter, true, true, None)
                .map_err(|e| e.to_string())
        })
        .await
    }
}

#[derive(Clone)]
pub struct Events(pub tauri::AppHandle);

impl Events {
    pub fn conversion_progress(&self, percent: u8, message: &str) {
        let _ = self.0.emit(
            "conversion-progress",
            serde_json::json!({ "percent": percent, "message": message }),
        );
    }

    pub fn indexing_started(&self) {
        let _ = self.0.emit("indexing-started", "{}");
    }

    pub fn indexing_finished(&self, rows: usize) {
        let _ = self
            .0
            .emit("indexing-finished", serde_json::json!({"rows": rows}));
    }

    // Engine switch
    pub fn engine_switched(&self, engine: &str) {
        let _ = self.0.emit("engine-switched", engine);
    }

    // File status payloads, e.g. { safeMode: bool }
    pub fn file_status_safe_mode(&self, safe: bool) {
        let _ = self
            .0
            .emit("file-status", serde_json::json!({ "safeMode": safe }));
    }

    // Conversion lifecycle wrappers
    pub fn conversion_started(&self) {
        let _ = self.0.emit("conversion-started", ());
    }

    pub fn conversion_finished(&self, parquet_path: &str) {
        let _ = self.0.emit("conversion-finished", parquet_path);
    }

    // Filter job lifecycle
    pub fn filter_job_started(&self, job_id: &str) {
        let _ = self
            .0
            .emit("filter-job-started", serde_json::json!({"id": job_id}));
    }

    pub fn filter_job_finished(&self, job_id: &str, count: usize) {
        let _ = self.0.emit(
            "filter-job-finished",
            serde_json::json!({"id": job_id, "count": count}),
        );
    }
}
