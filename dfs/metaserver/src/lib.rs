pub mod dfs {
    include!(concat!(env!("OUT_DIR"), "/dfs.rs"));
}

pub mod meta;

/// Whether the conformance tests run with their models' full bounds
/// (CONFORMANCE_FULL=1, as formal/check.sh does in a release build) or
/// with smaller ones that keep `cargo test` fast.
#[cfg(test)]
fn conformance_full() -> bool {
    std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1")
}
