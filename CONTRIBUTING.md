# Contributing to CSV Titan

Thank you for your interest in contributing to CSV Titan! We welcome bug reports, feature requests, and code contributions.

## Getting Started

1. **Fork** the repository on GitHub
2. **Clone** your fork locally:
   ```bash
   git clone https://github.com/YOUR_USERNAME/csv-titan.git
   cd csv-titan
   ```
3. **Create a branch** for your changes:
   ```bash
   git checkout -b feature/your-feature-name
   ```
4. **Set up the dev environment** — see [README.md](README.md) for prerequisites

## Development Workflow

```bash
# Install frontend dependencies
npm install

# Start the app in dev mode (with hot-reload)
npm run tauri dev

# Run Rust tests
cd src-tauri && cargo test

# Build the frontend (check for TypeScript errors)
npm run build
```

## Submitting Changes

1. Make sure your changes compile and existing tests pass
2. Add tests for new functionality where appropriate
3. Commit with clear, descriptive messages
4. Push to your fork and open a Pull Request

### PR Guidelines

- Keep PRs focused — one feature or fix per PR
- Describe **what** changed and **why**
- Reference any related issues (e.g., `Fixes #42`)

## Bug Reports

When reporting bugs, please include:

1. **OS and version** (macOS, Windows, Linux)
2. **Steps to reproduce**
3. **Expected vs. actual behavior**
4. **Sample file** if the bug relates to a specific CSV (no sensitive data please)

## Feature Requests

Open a GitHub Issue with:

- Clear description of the feature
- Use case — why is this useful?
- Examples from other tools, if applicable

## Code Style

- **Rust**: Follow standard `rustfmt` formatting (`cargo fmt`)
- **TypeScript/React**: Use consistent patterns with existing code
- **Commits**: Use clear, imperative-mood messages (e.g., "Add column sorting")

## Questions?

Open a GitHub Issue or Discussion — we're happy to help!
