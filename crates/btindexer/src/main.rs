#![forbid(unsafe_code)]

use std::io::Write as _;
use std::process::ExitCode;

use btindexer::Cli;
use clap::Parser as _;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut out = std::io::stdout();
    match btindexer::run_cli(cli, &mut out).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) if err.exit_code_u8() == 0 => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(std::io::stderr(), "error: {err}");
            err.exit_code()
        }
    }
}
