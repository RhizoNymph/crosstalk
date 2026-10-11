# Vendored crates

## sqlx-core 0.9.0 (patched)

Upstream sqlx-core 0.9.0, unchanged except `src/net/socket/mod.rs`
`connect_tcp`, which sets `TCP_NODELAY` on the tokio TCP stream again.

sqlx-core 0.8.x set it (upstream #3055); 0.9.0 lost it. Without it, a
message larger than one TCP segment (about 1.4 KB) is split, Nagle holds
back its tail until the server acknowledges the head, and the server delays
that ACK (about 40 ms) while it waits for the rest of the message. The
stores' JSON rows are that large. Against node0 (2 ms round trip), an 8 KB
statement took a median 212 ms unpatched and 14 ms patched; statements that
fit in one segment were unaffected. Seeding the conformance world, which
writes thousands of such rows, ran at about 18 transactions a second.

Wired in by `[patch.crates-io]` in the workspace `Cargo.toml`, and excluded
from the workspace. Remove both, and this directory, once a sqlx release
sets `TCP_NODELAY` again. `crates/store/tests/postgres/nodelay.rs` fails without it.
Its `Cargo.toml` also allows `deprecated`: a path dependency's lints are not
capped, and 0.9.0 uses an atomic method the toolchain has since renamed.
