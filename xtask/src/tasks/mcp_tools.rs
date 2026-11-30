use std::path::{Path, PathBuf};

use xshell::Shell;

pub fn run(sh: &Shell) -> xshell::Result<()> {
    sh.write_file(snapshot(), klens::app::mcp::tool_list())
}

fn snapshot() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../src/app/mcp/tools.json")
}

#[cfg(test)]
mod tests;
