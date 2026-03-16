extern crate core;

pub mod cache;
pub mod commands;
pub mod conversion;
pub mod error;
pub mod file_open;
pub mod filter;
pub mod indexing;
pub mod io;

pub mod parquet_stats;
pub mod service;
pub mod state;
pub mod task;
pub mod types;
pub mod util;
pub mod worker;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    use std::path::PathBuf;
    use tracing_subscriber::{fmt, prelude::*, EnvFilter};

    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new("info")) // Default level info
        .unwrap();

    // Determine log directory (e.g., ~/.local/share/csvtitan/logs or %LOCALAPPDATA%\csvtitan\logs)
    let log_dir = dirs::data_local_dir()
        .or_else(|| dirs::config_dir())
        .unwrap_or_else(|| PathBuf::from("."))
        .join("csvtitan")
        .join("logs");

    // Ensure log directory exists
    std::fs::create_dir_all(&log_dir).expect("Failed to create log directory");

    // Daily rolling log file (app.log.YYYY-MM-DD)
    let file_appender = tracing_appender::rolling::daily(&log_dir, "app.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    tracing_subscriber::registry()
        .with(filter)
        .with(
            fmt::layer()
                .with_target(true)
                .with_thread_ids(false)
                .with_level(true)
                .with_writer(std::io::stdout), // Console layer
        )
        .with(
            fmt::layer()
                .with_target(true)
                .with_thread_ids(true) // Include thread IDs in file logs for easier debugging
                .with_level(true)
                .with_ansi(false) // No colors in file
                .with_writer(non_blocking), // File layer
        )
        .init();

    tracing::info!("Logging initialized. Logs writing to: {:?}", log_dir);

    std::thread::spawn(|| {
        tracing::info!("starting background cache cleanup thread");
        cache::clean_cache();
    });

    let mut builder = tauri::Builder::default();

    #[cfg(desktop)]
    {
        builder = builder.plugin(tauri_plugin_updater::Builder::new().build());
    }

    use tauri::Manager;
    builder
        .plugin(tauri_plugin_process::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {

            let app_state = crate::state::AppState::new();
            app.manage(app_state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::open_file,
            commands::get_rows,
            commands::get_columns,
            commands::get_filtered_row_count,
            commands::set_enable_quoting,
            commands::get_initial_rows,
            commands::detect_types,
            commands::explain_filters,
            commands::export_to_excel,
            commands::export_to_csv,
            commands::get_column_stats,
            commands::get_bad_row_count,
            commands::get_bad_rows,
            commands::export_bad_rows,
            commands::get_file_size,
            commands::open_file_dialog
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
