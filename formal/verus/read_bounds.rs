// Verify the same Rust function compiled into dfs-chunkserver. Assertions in
// the function state the properties checked by Verus for every u64 input.
use vstd::prelude::*;
#[path = "../../dfs/chunkserver/src/read_bounds.rs"]
mod read_bounds;
fn main() {}
