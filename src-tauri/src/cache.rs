use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;
use tracing::{debug, info, instrument, warn};

const CACHE_DIR_NAME: &str = "csvtitan";

#[instrument(level = "debug")]
pub fn get_cache_dir() -> PathBuf {
    let base_dir = dirs::cache_dir().unwrap_or_else(|| std::env::temp_dir());
    let app_cache_dir = base_dir.join(CACHE_DIR_NAME);
    if !app_cache_dir.exists() {
        let _ = fs::create_dir_all(&app_cache_dir);
    }
    debug!(path = %app_cache_dir.display(), "resolved cache dir");
    app_cache_dir
}

#[instrument(level = "debug", skip(source_path))]
pub fn get_cache_key(source_path: &Path) -> Result<String, String> {
    let metadata = fs::metadata(source_path).map_err(|e| e.to_string())?;
    let len = metadata.len();
    let modified = metadata
        .modified()
        .unwrap_or(UNIX_EPOCH)
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let input = format!("{}:{}:{}", source_path.to_string_lossy(), len, modified);

    let mut hasher = Sha256::new();
    hasher.update(input);
    let result = hasher.finalize();

    let key = format!("{:x}", result);
    debug!(%key, size = len, modified_secs = modified, path = %source_path.display(), "generated cache key");
    Ok(key)
}

#[instrument(level = "debug")]
pub fn get_parquet_path(source_path: &str) -> Option<PathBuf> {
    let path = Path::new(source_path);
    if !path.exists() {
        return None;
    }

    match get_cache_key(path) {
        Ok(key) => {
            let filename = format!("{}.parquet", key);
            Some(get_cache_dir().join(filename))
        }
        Err(err) => {
            warn!(error = %err, "failed to compute cache key for parquet path");
            None
        }
    }
}

/// Clears all cached Parquet files on startup.
/// Cache is session-only - files are regenerated each time the app opens.
#[instrument(level = "info")]
pub fn clean_cache() {
    let dir = get_cache_dir();
    if !dir.exists() {
        return;
    }

    info!(path = %dir.display(), "clearing cache (session-only mode)");

    let mut deleted_count = 0u64;
    let mut deleted_bytes = 0u64;

    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }

            if let Ok(meta) = fs::metadata(&path) {
                let file_size = meta.len();
                if fs::remove_file(&path).is_ok() {
                    deleted_count += 1;
                    deleted_bytes += file_size;
                    debug!(file = %path.display(), "deleted cache file");
                }
            }
        }
    }

    info!(
        deleted_files = deleted_count,
        deleted_bytes = deleted_bytes,
        "cache cleared"
    );
}
