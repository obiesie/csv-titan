//! Multi-slice cursor for reading from multiple byte slices as a single stream
//!
//! Used for efficient reading from memory-mapped file chunks without allocation.

use polars::io::mmap::MmapBytesReader;
use std::io::{Read, Seek, SeekFrom};

/// A cursor that reads across multiple byte slices as if they were one contiguous buffer
pub struct MultiSliceCursor<'a> {
    slices: Vec<&'a [u8]>,
    position: u64,
    total_len: u64,
}

impl<'a> MultiSliceCursor<'a> {
    pub fn new(slices: Vec<&'a [u8]>) -> Self {
        let total_len = slices.iter().map(|s| s.len() as u64).sum();
        Self {
            slices,
            position: 0,
            total_len,
        }
    }
}

impl<'a> Read for MultiSliceCursor<'a> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.position >= self.total_len {
            return Ok(0);
        }

        let mut current_pos = 0;
        let mut bytes_read = 0;
        let mut buf_offset = 0;

        for slice in &self.slices {
            let slice_len = slice.len() as u64;
            if self.position < current_pos + slice_len {
                let offset_in_slice = (self.position - current_pos) as usize;
                let available = slice.len() - offset_in_slice;
                let to_read = std::cmp::min(buf.len() - buf_offset, available);

                buf[buf_offset..buf_offset + to_read]
                    .copy_from_slice(&slice[offset_in_slice..offset_in_slice + to_read]);

                bytes_read += to_read;
                buf_offset += to_read;
                self.position += to_read as u64;

                if buf_offset == buf.len() {
                    break;
                }
            }
            current_pos += slice_len;
        }

        Ok(bytes_read)
    }
}

impl<'a> Seek for MultiSliceCursor<'a> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let new_pos = match pos {
            SeekFrom::Start(p) => p as i64,
            SeekFrom::End(p) => self.total_len as i64 + p,
            SeekFrom::Current(p) => self.position as i64 + p,
        };

        if new_pos < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Invalid seek",
            ));
        }

        self.position = std::cmp::min(new_pos as u64, self.total_len);
        Ok(self.position)
    }
}

impl<'a> MmapBytesReader for MultiSliceCursor<'a> {}
