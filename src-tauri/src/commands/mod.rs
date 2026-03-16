use crate::filter::Filter;
use crate::parquet_stats::ColumnStats;
use crate::state::{AppState, QuarantinedRow};
use tauri::{AppHandle, State};

pub mod export_cmds;
pub mod helpers;

pub use helpers::*;
pub mod io_cmds;
pub mod query_cmds;
pub mod stats_cmds;

// --- IO COMMANDS ---

#[tauri::command]
#[tracing::instrument(skip(state, app))]
pub async fn open_file(
    path: String,
    has_header: bool,
    state: State<'_, AppState>,
    app: AppHandle,
) -> Result<usize, String> {
    io_cmds::open_file(path, has_header, state, app).await
}

#[tauri::command]
pub async fn get_initial_rows(state: State<'_, AppState>) -> Result<String, String> {
    io_cmds::get_initial_rows(state).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub fn get_file_size(state: State<'_, AppState>) -> Result<u64, String> {
    io_cmds::get_file_size(state)
}

#[tauri::command]
#[tracing::instrument(skip(state, app))]
pub async fn set_enable_quoting(
    enable: bool,
    state: State<'_, AppState>,
    app: AppHandle,
) -> Result<bool, String> {
    io_cmds::set_enable_quoting(enable, state, app).await
}

#[tauri::command]
pub async fn open_file_dialog(app: AppHandle) -> Result<Option<String>, String> {
    io_cmds::open_file_dialog(app).await
}

// --- EXPORT COMMANDS ---

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn export_to_excel(
    save_path: String,
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    export_cmds::export_to_excel(save_path, filters, state).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn export_to_csv(
    save_path: String,
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    export_cmds::export_to_csv(save_path, filters, state).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn export_bad_rows(
    output_path: String,
    state: State<'_, AppState>,
) -> Result<usize, String> {
    export_cmds::export_bad_rows(output_path, state).await
}

// --- QUERY COMMANDS ---

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn get_rows(
    start: u32,
    limit: u32,
    filters: Vec<Filter>,
    columns: Option<Vec<String>>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    query_cmds::get_rows(start, limit, filters, columns, state).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn get_filtered_row_count(
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<usize, String> {
    query_cmds::get_filtered_row_count(filters, state).await
}

#[tauri::command]
pub fn get_columns(state: State<'_, AppState>) -> Result<Vec<String>, String> {
    query_cmds::get_columns(state)
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn explain_filters(
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    query_cmds::explain_filters(filters, state).await
}

// --- STATS COMMANDS ---

#[tauri::command]
#[tracing::instrument(skip(state, app))]
pub async fn detect_types(state: State<'_, AppState>, app: AppHandle) -> Result<String, String> {
    stats_cmds::detect_types(state, app).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn get_column_stats(
    col_name: String,
    state: State<'_, AppState>,
) -> Result<ColumnStats, String> {
    stats_cmds::get_column_stats(col_name, state).await
}

#[tauri::command]
pub async fn get_bad_row_count(state: State<'_, AppState>) -> Result<usize, String> {
    stats_cmds::get_bad_row_count(state).await
}

#[tauri::command]
#[tracing::instrument(skip(state))]
pub async fn get_bad_rows(
    start: usize,
    limit: usize,
    state: State<'_, AppState>,
) -> Result<Vec<QuarantinedRow>, String> {
    stats_cmds::get_bad_rows(start, limit, state).await
}
