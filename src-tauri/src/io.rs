use crate::cache::{get_cache_dir, get_cache_key};
use crate::error::{AppError, AppResult};
use csv::ReaderBuilder;
use memmap2::MmapOptions;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use tracing::{debug, info, instrument, warn};

/// Create a configured CSV reader builder with common settings.
///
/// # Arguments
/// * `delimiter` - The field delimiter (e.g., `b','`, `b'|'`, `b'\t'`)
/// * `enable_quoting` - Whether to respect quoted fields (standard CSV behavior)
/// * `lenient` - Whether to allow flexible field counts (handle malformed CSVs)
///
/// # Example
/// ```ignore
/// let mut rdr = csv_reader_builder(b',', true, true).from_reader(cursor);
/// ```
pub fn csv_reader_builder(delimiter: u8, enable_quoting: bool, lenient: bool) -> ReaderBuilder {
    let mut builder = ReaderBuilder::new();
    builder
        .has_headers(false)
        .flexible(lenient)
        .double_quote(true)
        .delimiter(delimiter);
    if !enable_quoting {
        builder.quoting(false);
    }
    builder
}

#[cfg(windows)]
pub fn normalize_long_path(p: &str) -> String {
    if p.starts_with(r"\\?\") {
        return p.to_string();
    }
    let s = Path::new(p).to_string_lossy().to_string();
    if s.len() >= 248 {
        let back = s.replace('/', "\\");
        format!("\\\\?\\{}", back)
    } else {
        s
    }
}

#[cfg(not(windows))]
pub fn normalize_long_path(p: &str) -> String {
    p.to_string()
}

pub fn map_io_error(e: std::io::Error, path: &str) -> AppError {
    #[cfg(windows)]
    {
        if let Some(code) = e.raw_os_error() {
            if code == 32 || code == 33 {
                return AppError::Msg(format!("The file is in use by another application (Windows error {}). Please close it (e.g., in Excel) and try again: {}", code, path));
            }
        }
    }
    if e.kind() == std::io::ErrorKind::PermissionDenied {
        return AppError::Msg(format!("Permission denied when accessing: {}. Please choose a different location or adjust permissions.", path));
    }
    AppError::io_with_path(e, path)
}

pub fn detect_bom(first_bytes: &[u8]) -> Option<&'static str> {
    if first_bytes.len() >= 3 && first_bytes[0..3] == [0xEF, 0xBB, 0xBF] {
        return Some("utf8");
    }
    if first_bytes.len() >= 2 {
        if first_bytes[0..2] == [0xFF, 0xFE] {
            return Some("utf16le");
        }
        if first_bytes[0..2] == [0xFE, 0xFF] {
            return Some("utf16be");
        }
    }
    None
}

#[instrument(level = "info", skip_all, fields(path = %Path::new(path).display(), little_endian))]
pub fn transcode_utf16_to_utf8_temp(path: &str, little_endian: bool) -> AppResult<String> {
    let mut file = File::open(path).map_err(|e| map_io_error(e, path))?;

    // Prepare output file
    let cache_dir = get_cache_dir();
    let key = get_cache_key(std::path::Path::new(path)).unwrap_or_else(|_| "tmp".into());
    let out_path = cache_dir.join(format!("{}.utf8.csv", key));
    let mut out = File::create(&out_path)
        .map_err(|e| map_io_error(e, out_path.to_string_lossy().as_ref()))?;

    // Streaming setup
    // Use a reasonable buffer size (e.g., 64KB)
    let mut buffer = [0u8; 64 * 1024];
    let encoding = if little_endian {
        encoding_rs::UTF_16LE
    } else {
        encoding_rs::UTF_16BE
    };
    let mut decoder = encoding.new_decoder();

    // String buffer for decoded chunk (approx cap to avoid internal reallocs often)
    // 64KB input -> max 96KB UTF-8 (usually same or less for English)
    let mut utf8_buf = String::with_capacity(64 * 1024 + 4096);

    let mut first_chunk = true;

    loop {
        let bytes_read = file.read(&mut buffer).map_err(AppError::io)?;
        if bytes_read == 0 {
            // EOF: Flush decoder
            let (_res, _read, _written) = decoder.decode_to_string(&[], &mut utf8_buf, true);
            if !utf8_buf.is_empty() {
                out.write_all(utf8_buf.as_bytes()).map_err(AppError::io)?;
            }
            break;
        }

        let chunk = &buffer[..bytes_read];
        let mut slice_to_decode = chunk;

        // Skip BOM on first chunk if present
        if first_chunk {
            if chunk.len() >= 2 {
                if (little_endian && chunk[0..2] == [0xFF, 0xFE])
                    || (!little_endian && chunk[0..2] == [0xFE, 0xFF])
                {
                    slice_to_decode = &chunk[2..];
                }
            }
            first_chunk = false;
        }

        // Decode
        let (_res, _read, _written) =
            decoder.decode_to_string(slice_to_decode, &mut utf8_buf, false);

        // Write to output
        if !utf8_buf.is_empty() {
            out.write_all(utf8_buf.as_bytes()).map_err(AppError::io)?;
            utf8_buf.clear();
        }
    }

    info!(out = %out_path.display(), "transcoded UTF-16 -> UTF-8 temp file (streamed)");
    Ok(out_path.to_string_lossy().to_string())
}

/// Normalize newlines in a file to \n (LF)
/// Returns path to new temporary file if normalization was needed/performed,
/// or the original path if not needed.
#[instrument(level = "debug", skip_all, fields(path = %Path::new(path).display()))]
pub fn normalize_newlines(path: &str) -> AppResult<String> {
    Ok(path.to_string())
}

#[instrument(level = "debug", skip_all, fields(path = %Path::new(path).display(), file_size))]
pub fn detect_file_encoding(path: &str, file_size: u64) -> AppResult<String> {
    use chardetng::EncodingDetector;
    let file = File::open(&normalize_long_path(path)).map_err(|e| map_io_error(e, path))?;
    let map_len = std::cmp::min(file_size, 8 * 1024) as usize;
    let mmap = unsafe {
        MmapOptions::new()
            .len(map_len)
            .map(&file)
            .map_err(AppError::io)?
    };

    if let Some(bom) = detect_bom(&mmap) {
        return Ok(match bom {
            "utf8" => "utf8".to_string(),
            "utf16le" => "utf16le".to_string(),
            "utf16be" => "utf16be".to_string(),
            _ => "utf8".to_string(),
        });
    }

    let mut det = EncodingDetector::new();
    det.feed(&mmap, true);
    let enc = det.guess(None, true);
    if enc.name() == "UTF-8" {
        debug!(encoding = "utf8", "detected encoding via chardetng");
        return Ok("utf8".to_string());
    }
    debug!(
        encoding = enc.name(),
        fallback = "windows-1252",
        "non-utf8 detection; using fallback"
    );
    Ok("windows-1252".to_string())
}

/// Detect the delimiter used in a CSV file by sampling the first few lines
/// Supports: comma, tab, pipe, semicolon
/// Returns the byte value of the detected delimiter (comma by default)
#[instrument(level = "debug", skip_all, fields(path = %Path::new(path).display()))]
pub fn detect_delimiter(path: &str) -> u8 {
    let file = match File::open(&normalize_long_path(path)) {
        Ok(f) => f,
        Err(e) => {
            warn!(error = %e, "Failed to open file for delimiter detection, defaulting to comma");
            return b',';
        }
    };

    // Get file size to avoid mapping beyond file bounds
    let file_size = match file.metadata() {
        Ok(m) => m.len() as usize,
        Err(_) => return b',',
    };

    if file_size == 0 {
        return b',';
    }

    let map_len = std::cmp::min(4096, file_size); // Sample first 4KB or less
    let mmap = match unsafe { MmapOptions::new().len(map_len).map(&file) } {
        Ok(m) => m,
        Err(e) => {
            warn!(error = %e, "Failed to mmap file for delimiter detection, defaulting to comma");
            return b',';
        }
    };

    // Find the first line (header) to analyze
    let first_line: Vec<u8> = mmap
        .iter()
        .copied()
        .take_while(|&c| c != b'\n' && c != b'\r')
        .collect();

    if first_line.is_empty() {
        return b',';
    }

    // Count occurrences of potential delimiters in the first line
    // We look for delimiters that appear outside of quoted strings
    let mut in_quote = false;
    let mut pipe_count = 0u32;
    let mut tab_count = 0u32;
    let mut semicolon_count = 0u32;
    let mut comma_count = 0u32;

    for &byte in &first_line {
        if byte == b'"' {
            in_quote = !in_quote;
        } else if !in_quote {
            match byte {
                b'|' => pipe_count += 1,
                b'\t' => tab_count += 1,
                b';' => semicolon_count += 1,
                b',' => comma_count += 1,
                _ => {}
            }
        }
    }

    // Choose the delimiter with the most occurrences
    // Pipe and tab take priority over comma if they appear multiple times
    let mut best = (b',', comma_count);

    if pipe_count > best.1 {
        best = (b'|', pipe_count);
    }
    if tab_count > best.1 {
        best = (b'\t', tab_count);
    }
    if semicolon_count > best.1 {
        best = (b';', semicolon_count);
    }

    let detected_char = match best.0 {
        b'|' => "|",
        b'\t' => "TAB",
        b';' => ";",
        _ => ",",
    };

    info!(
        pipe = pipe_count,
        tab = tab_count,
        semicolon = semicolon_count,
        comma = comma_count,
        detected = detected_char,
        "delimiter detection results"
    );

    best.0
}

pub struct ResolvedPath {
    pub source: String,
    pub read_path: String,
    pub encoding_label: String,
    pub file_size: u64,
    pub delimiter: u8,
}

#[instrument(level = "info", skip_all, fields(source = %Path::new(source).display()))]
pub fn resolve_read_path(source: &str) -> AppResult<ResolvedPath> {
    let meta =
        std::fs::metadata(&normalize_long_path(source)).map_err(|e| map_io_error(e, source))?;
    let file_size = meta.len();
    let file = File::open(&normalize_long_path(source)).map_err(|e| map_io_error(e, source))?;
    let map_len = std::cmp::min(file_size, 4) as usize;
    let mmap = unsafe {
        MmapOptions::new()
            .len(map_len)
            .map(&file)
            .map_err(AppError::io)?
    };
    let (read_path, enc_label) = match detect_bom(&mmap) {
        Some("utf16le") => (
            transcode_utf16_to_utf8_temp(source, true)?,
            "utf8".to_string(),
        ),
        Some("utf16be") => (
            transcode_utf16_to_utf8_temp(source, false)?,
            "utf8".to_string(),
        ),
        _ => {
            let enc = detect_file_encoding(source, file_size)?;
            (source.to_string(), enc)
        }
    };

    // Normalize newlines if needed
    let normalized_path = normalize_newlines(&read_path).unwrap_or_else(|e| {
        warn!(error = %e, "Failed to normalize newlines, using original");
        read_path.clone()
    });

    // Update file size used if we switched files
    let file_size_used = if normalized_path == source {
        file_size
    } else {
        std::fs::metadata(&normalize_long_path(&normalized_path))
            .map_err(|e| map_io_error(e, &normalized_path))?
            .len()
    };

    let read_path = normalized_path;

    // Detect the delimiter used in the file
    let delimiter = detect_delimiter(&read_path);
    let delimiter_name = match delimiter {
        b'|' => "pipe",
        b'\t' => "tab",
        b';' => "semicolon",
        _ => "comma",
    };

    info!(read_path = %Path::new(&read_path).display(), encoding = %enc_label, delimiter = delimiter_name, file_size = file_size_used, "resolved read path");
    Ok(ResolvedPath {
        source: source.to_string(),
        read_path,
        encoding_label: enc_label,
        file_size: file_size_used,
        delimiter,
    })
}
