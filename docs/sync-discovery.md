### Sync discovery notes

- **App type**: Tauri desktop app with React/Vite frontend; Rust backend drives database and system integrations via `src-tauri`.
- **SQLite usage**: Database created in `Database::init()` (`src-tauri/src/database/mod.rs`) at `~/.cc-switch/cc-switch.db`, guarded by `config::atomic_write` helpers and migrations/exports in `database/backup.rs`.
- **Startup flow**: `cc_switch_lib::run()` (`src-tauri/src/lib.rs`) initializes config/migration, then opens the database and mounts services before Tauri window/tray setup.
- **Config handling**: Device-level settings live in `~/.cc-switch/settings.json` (`settings.rs`), while legacy/shared configs use `~/.cc-switch/config.json` (`config.rs`, `app_config.rs`). Path overrides use `app_store` + Tauri store.
- **Current sync**: No sync mechanism exists; database is strictly local with optional SQL export/import helpers in `database/backup.rs`.
