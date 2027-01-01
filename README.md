<p align="center">
  <img src="assets/icon.svg" alt="TeleMount Logo" width="88" height="88" />
</p>

<h1 align="center">TeleMount</h1>

<p align="center">
  <strong>Encrypted Telegram-backed cloud drive and backup desktop app for Windows 10/11</strong><br />
  Built with Rust (Edition 2024), Tauri v2, Windows Cloud Filter API (<code>CfApi</code>), <code>grammers</code>, and Svelte 5.
</p>

<p align="center">
  <a href="https://github.com/h2yq2a2g/TeleMount/releases/latest">Latest Release (v1.0.0)</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#build-from-source">Build from Source</a> ·
  <a href="#security--recovery">Security &amp; Recovery</a>
</p>

---

## Highlights

- **Native Windows Explorer Integration (`tm-cfapi`):** Uses the built-in Windows Cloud Filter API (`CfApi`) with sparse on-demand placeholders, partial hydration, Explorer Navigation Pane sidebar pinning, native sync status icons, *"Always keep on this device"*, *"Free up space"*, and automatic LRU cache dehydration — with no third-party filesystem driver or C++ shell extension DLL.
- **Zero Bloat on `C:`:** Only a `< 1 KB` `bootstrap.json` pointer is stored under `%LocalAppData%\TeleMount\`. Place both your NTFS **Sync Root** (e.g. `D:\TeleMount`) and **Data / Cache Directory** (e.g. `D:\TeleMountData`) on any local NTFS drive.
- **Lightweight Tray Daemon (`tm-app`):** Native Tauri v2 desktop app with no local HTTP server or login prompt. Launches cleanly into the system tray with `--minimized` (zero WebView2 process) and destroys WebView2 on window close for ~15–30 MB idle RAM.
- **Zero-Knowledge End-to-End Encryption (`tm-crypto`):** All file contents and synced metadata are encrypted locally before leaving your device using **Argon2id** (`64 MiB`, `t=3`, `p=4`), **BLAKE3** key derivation and keyed deduplication hashes, and **AES-256-GCM** `256 KiB` random-seek blocks (`O(1)` range decryption). Local master keys and Telegram sessions are protected with Windows DPAPI (`CurrentUser`).
- **Unified SQLite Catalog & UUIDv7 Sync (`tm-db`, `tm-engine`):** A single WAL-mode SQLite database (`telemount.db`) cleanly separates synced catalog tables from machine-local state, powering:
  - **Keyed BLAKE3 Deduplication** — identical files upload `0` bytes.
  - **Hybrid Pack & Compactor** — small files are encrypted directly into append-only pack blobs with dead-ratio compaction and mirror-safe relocation; large files stream in `1 GiB` parts with bounded memory and resumable checkpoints.
  - **Multi-Account Backup Mirroring** — server-side `forwardMessages(drop_author=true)` replication to backup Telegram accounts with automatic read failover and zero-reupload primary promotion.
  - **Multi-Device Sync** — encrypted UUIDv7 OpLog envelopes (`tm2-op-*`) plus consistent checkpoint snapshots (`.tm2db`) with deterministic conflict copies and in-app conflict resolution.
  - **Event-Driven Local Folder Sync (`tm-localsync`)** — watches any local folder via `ReadDirectoryChangesW` with one-way backup and two-way sync modes, global/per-pair ignore globs, and loop protection.
  - **File Version History & Single Trash** — instant zero-byte version restore, historical version export, retention pruning, temp/junk bypass rules, and automatic Trash expiration.
- **Networking, Localization & Updates:** Built-in **SOCKS5 / SOCKS5h** proxy support with live reconnect, bandwidth rate limits, full **English / Tiếng Việt** UI and system tray localization, and **signed GitHub Releases auto-updates** verified via Ed25519/minisign.

## Workspace Layout

```text
Cargo.toml              # Rust Edition 2024 workspace (v1.0.0)
crates/
  tm-core/              # Typed UUIDv7 IDs, TM2B constants, domain/sync/IPC DTOs, IgnoreMatcher, errors
  tm-crypto/            # Argon2id, BLAKE3 KDF/dedup, AES-256-GCM TM2B framing, Windows DPAPI
  tm-db/                # Single SQLite WAL catalog, migrations, .tm2db Zstd+AES snapshot export/import
  tm-tg/                # grammers MTProto client, QR/Phone/2FA auth, DC pool, SOCKS5 proxy, throttling
  tm-engine/            # Upload pipeline, packer/compactor, versions, trash, mirroring, multi-device sync
  tm-cfapi/             # Win32 Cloud Filter API, sparse hydration, LRU dehydrator, Explorer sidebar
  tm-localsync/         # Event-driven folder sync (ReadDirectoryChangesW via notify)
  tm-app/               # Tauri v2 desktop shell, tray daemon, 63 IPC commands, updater, NSIS hooks
ui/                     # Svelte 5 + TypeScript + Vite + Tailwind v4 frontend (EN/VI)
assets/                 # Shared application icons (icon.ico, icon.svg)
```

## Quick Start

1. Download the latest Windows x64 installer (`TeleMount_1.0.0_x64-setup.exe`) from [GitHub Releases](https://github.com/h2yq2a2g/TeleMount/releases/latest) and run it.
2. Complete the 3-step onboarding wizard:
   - **Storage:** Choose a local NTFS **Sync Root** folder and a separate **Data Directory** (plus optional local cache limit).
   - **Telegram:** Sign in via QR code or Phone/OTP (+ 2FA if enabled) using your Telegram API ID and API Hash, then create or select a private storage channel.
   - **Encryption Vault:** Generate and save a strong vault passphrase (or restore from an existing `.tm2db` checkpoint snapshot in your channel).
3. Files placed in your Sync Root sync automatically with Windows Explorer. Closing the window minimizes TeleMount to the system tray; use **Quit TeleMount** from the tray menu to stop the daemon cleanly.

> Uninstalling via Windows Settings runs `telemount.exe --uninstall-cleanup` automatically to remove the Explorer sidebar entry, `CfApi` Sync Root registration, and Windows startup entry.

## Build from Source

### Prerequisites

- Windows 10/11 x64 with a local NTFS drive for testing Sync Root features
- [Rust](https://rustup.rs/) toolchain (Edition 2024 support)
- [Node.js](https://nodejs.org/) 22+ and `npm`
- WebView2 Runtime (preinstalled on Windows 11)

### Development & Verification

```powershell
# Frontend type-check and production build
npm --prefix ui ci
npm --prefix ui run check
npm --prefix ui run build

# Rust lint and full workspace test suite
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Build standalone release executable (embeds ui/dist via custom-protocol)
cargo build --release -p tm-app
```

The standalone binary is written to `target\release\telemount.exe`. To build the NSIS installer locally:

```powershell
npx --yes @tauri-apps/cli@2.13.1 build --config crates/tm-app/tauri.conf.json --bundles nsis
```

## Security & Recovery

- **Keep your vault passphrase offline.** TeleMount cannot recover forgotten passphrases; without it, encrypted data and `.tm2db` snapshots on Telegram cannot be decrypted.
- **No plaintext secrets on disk.** Vault master keys, API hashes, and Telegram MTProto sessions are sealed with Windows DPAPI (`CurrentUser`) inside `telemount.db`. Zero plaintext session files are written to disk.
- **Signed updates.** Official releases are signed with an Ed25519/minisign keypair (`bundle.createUpdaterArtifacts: true`). The app verifies signatures against the embedded public key before applying updates and flushes pending uploads, outbox ops, and SQLite WAL cleanly prior to restart.

## License

MIT
