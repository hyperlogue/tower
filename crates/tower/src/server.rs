use clap::{Parser, Subcommand};
use std::{process::ExitCode, sync::Arc};
use tower_pal::Paths;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(version = tower_protocol::VERSION, about = "Tower local agent server")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    /// Run the server in the foreground, or detach from the terminal.
    Run {
        #[arg(long)]
        detach: bool,
    },
}
fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
}
fn execute(command: Command) -> Result<()> {
    let paths = Paths::discover()?;
    match command {
        Command::Run { detach } => {
            if detach {
                tower_pal::detach(&paths)?;
            }
            let startup = if detach {
                "detached; caller cgroup may apply"
            } else {
                "foreground"
            };
            runtime()?.block_on(tower_server::run(
                paths.clone(),
                startup,
                |database| async move {
                    let terminal = Arc::new(tower_terminal::TerminalBackend::new(paths.clone()));
                    let execution =
                        tower_runtime::Runtime::open(paths, database, terminal.clone()).await?;
                    Ok(tower_sessions::Backends::new(
                        "terminal",
                        vec![
                            Arc::new(tower_runtime::TerminalBackend::new(
                                terminal,
                                execution.clone(),
                            )),
                            Arc::new(tower_runtime::Backend::new(execution.clone())),
                        ],
                    )?
                    .with_execution(execution)
                    .with_delivery(Arc::new(tower_agents::delivery::NativeDelivery)))
                },
            ))?;
        }
    }
    Ok(())
}
fn main() -> ExitCode {
    match execute(
        Cli::parse()
            .command
            .unwrap_or(Command::Run { detach: false }),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("tower: {error}");
            ExitCode::FAILURE
        }
    }
}
