# luna-engines

Prebuilt engine binaries that the Luna Download Assistant downloads when you press **Update** in its options.
This repository holds nothing else: no application code, no media, no extensions or sources.

| File | What it is | License |
| --- | --- | --- |
| `luna-torrent.exe` | Torrent engine, a thin JSON-lines wrapper over [librqbit](https://github.com/ikatson/rqbit) | Apache-2.0 |
| `luna-mornye.exe` | Wrapper over the [Mornye](https://github.com/mornyeapp/Mornye) backend (pinned release) | LGPL-3.0-only |
| `engines.json` | Manifest: build number, version, size, SHA-256 and download address of each engine | none |

Each release carries the exes and `engines.json`. Luna checks the SHA-256 of every download before it uses it.

## Source and rebuilding

The wrapper source of both engines is in [`source/`](source). The Mornye backend is not copied here: it comes from
<https://github.com/mornyeapp/Mornye> at the commit named in `source/Cargo.toml` (`rev = ...`). To rebuild `luna-mornye.exe`
(LGPL-3.0 section 4: you may replace it with your own build), install Rust 1.100 and the Visual Studio Build Tools (C++ x64),
then run `cargo build --release` in `source/`, and the same in `source/torrent/` for `luna-torrent.exe`.
Luna uses a replacement engine when you put it in `%APPDATA%\Luna\engines\` and name it in `state.json`, or when you replace the file next to `Luna.exe`.

Licenses: [LGPL-3.0](LICENSE-LGPL-3.0.txt), [Apache-2.0](LICENSE-Apache-2.0.txt).
Other crates linked into the binaries keep their own licenses; their list is in each `Cargo.lock`.
