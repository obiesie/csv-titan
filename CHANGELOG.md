# Changelog

All notable changes to CSV Titan will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-03-15

### Changed

- Open sourced under MIT License
- Removed commercial license/trial system

## [0.1.1] - 2026-01-04

### Fixed

- Fixed "failed to determine supertype" error during file conversion fallback
- Fixed Bad Row Badge layout to prevent text wrapping
- Fixed Progress Bar regression where progress could appear to go backward

## [0.1.0] - 2024-12-28

### Changed

- Removed debug logging
- Improved status bar messages during optimization

### Fixed

- Fixed an issue where CSV files with quoted column headers displayed as blank tables
- Fixed an issue where optimization might not trigger when switching files

## [0.1.0-alpha.1] - 2024-12-27

### Added

- Initial alpha release
- CSV file loading with memory-mapped I/O for fast performance
- Virtual scrolling grid for smooth navigation through large datasets
- Column statistics panel (min, max, null count, unique estimate)
- Type detection for numeric columns
- Filtering with contains, equals, greater than, less than operators
- Export to CSV and Excel formats
- Cross-platform support (macOS, Windows, Linux)
- Update notification banner (checks GitHub releases)

### Known Issues

- Unsigned binaries cause OS security warnings
- Performance may degrade with 100+ columns
