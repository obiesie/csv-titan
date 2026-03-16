
use polars::prelude::*;

pub fn df_page_to_json(df: &mut DataFrame) -> Result<String, String> {
    let mut buf = Vec::new();
    JsonWriter::new(&mut buf)
        .with_json_format(JsonFormat::Json)
        .finish(df)
        .map_err(|e| e.to_string())?;
    String::from_utf8(buf).map_err(|e| e.to_string())
}

pub fn log_disk_scan(source: impl std::fmt::Debug, start: u32, limit: u32) {
    tracing::info!(
        ?source,
        "Scanning disk for rows {} to {}",
        start,
        start + limit
    );
}

pub fn log_end_of_data(source: impl std::fmt::Debug, start: u32, limit: u32) {
    tracing::info!(
        ?source,
        "End of data reached during scan {} to {}",
        start,
        start + limit
    );
}
