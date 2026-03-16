# CSV Titan

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A fast, lightweight desktop application for exploring and analyzing large CSV files. Built with [Tauri](https://tauri.app/) (Rust + React).

<!-- TODO: Add screenshot here -->
<!-- ![CSV Titan Screenshot](docs/screenshot.png) -->

## Features

- **Fast** — Opens large CSV files using memory-mapped I/O
- **Virtual Scrolling** — Smoothly browse millions of rows
- **Column Statistics** — Min, max, null count, and unique estimates per column
- **Filtering & Export** — Filter data and export results to CSV or Excel
- **Cross-Platform** — macOS, Windows, and Linux

## Getting Started

### Prerequisites

- [Node.js](https://nodejs.org/) (v20+)
- [Rust](https://rustup.rs/) (stable toolchain)
- [Tauri CLI prerequisites](https://v2.tauri.app/start/prerequisites/) for your platform

### Development Setup

```bash
# Clone the repository
git clone https://github.com/obiesie/csv-titan.git
cd csv-titan

# Install frontend dependencies
npm install

# Run in development mode (opens the app with hot-reload)
npm run tauri dev
```

### Building for Production

```bash
# Build optimized release binary
npm run tauri build
```

The built application will be in `src-tauri/target/release/bundle/`.

## Project Structure

```
csv-titan/
├── src/                    # React frontend
│   ├── components/         # UI components (VirtualGrid, Sidebar, etc.)
│   ├── hooks/              # React hooks (useVersionCheck, useData)
│   ├── App.tsx             # Main application component
│   └── config.ts           # App configuration
├── src-tauri/              # Rust backend
│   ├── src/
│   │   ├── commands/       # Tauri command handlers
│   │   ├── conversion/     # CSV → Parquet conversion
│   │   ├── filter/         # Filter engine
│   │   ├── indexing/       # CSV indexing for fast random access
│   │   ├── io.rs           # File I/O operations
│   │   ├── state.rs        # Application state management
│   │   └── worker.rs       # Background worker threads
│   ├── Cargo.toml          # Rust dependencies
│   └── tauri.conf.json     # Tauri configuration
├── package.json            # Node.js dependencies
└── LICENSE                 # MIT License
```

## System Requirements

- **macOS**: 10.15 (Catalina) or later
- **Windows**: Windows 10 or later
- **Linux**: Ubuntu 20.04+ or equivalent
- **RAM**: 4GB minimum, 8GB+ recommended

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
