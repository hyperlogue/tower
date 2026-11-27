use crate::{Result, print_json};
use clap::{Subcommand, ValueEnum};
use serde_json::{Value, json};
use tower_client::Handle;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Auth {
    Host,
    SshAgent,
}
async fn authentication(client: &Handle, auth: Auth) -> Result<Value> {
    if matches!(auth, Auth::Host) {
        return Ok(json!({"kind":"host"}));
    }
    let hello = serde_json::to_value(
        client
            .call(
                "hello",
                &json!({"protocol_version":tower_protocol::PROTOCOL_VERSION}),
            )
            .await?,
    )?;
    if !hello["capabilities"]
        .as_array()
        .is_some_and(|caps| caps.iter().any(|c| c == "vcs.ssh-agent.v1"))
    {
        return Err("The server does not support per-operation SSH agents".into());
    }
    let socket = std::env::var("SSH_AUTH_SOCK")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or("SSH_AUTH_SOCK is unavailable; open a connection with agent forwarding")?;
    Ok(json!({"kind":"ssh_agent","socket":tower_protocol::Secret(socket)}))
}

#[derive(Subcommand)]
pub(crate) enum CheckoutCommand {
    List {
        #[arg(long)]
        repository: Option<String>,
    },
    Get {
        id: String,
    },
    Register {
        directory: String,
        #[arg(long)]
        repository: Option<String>,
        #[arg(
            long,
            help = "JSON options to prepare the first worktree, including for bare storage"
        )]
        create: Option<String>,
    },
    Bind {
        id: String,
        repository: String,
    },
    Unbind {
        id: String,
    },
    Forget {
        id: String,
    },
}
#[derive(Subcommand)]
pub(crate) enum VcsCommand {
    Status {
        checkout: String,
    },
    Prepare {
        checkout: String,
        #[arg(value_parser=["push","pull","checkout.create","checkout.move","checkout.remove","checkout.repair"])]
        operation: String,
        #[arg(long, default_value = "{}")]
        options: String,
        #[arg(long, value_enum, default_value = "host")]
        auth: Auth,
    },
    Execute {
        plan: String,
        #[arg(long, value_enum)]
        auth: Option<Auth>,
    },
    Operation {
        plan: String,
    },
    /// Release an uncertain operation reservation after inspecting native state.
    Release {
        plan: String,
        #[arg(long)]
        yes: bool,
    },
}
pub(crate) async fn checkout(client: &Handle, command: CheckoutCommand) -> Result<()> {
    let (method, params) = match command {
        CheckoutCommand::List { repository } => {
            ("checkout.list", json!({"repository_id":repository}))
        }
        CheckoutCommand::Get { id } => ("checkout.get", json!({"checkout_id":id})),
        CheckoutCommand::Register {
            directory,
            repository,
            create,
        } => (
            "checkout.register",
            json!({
                "directory": directory,
                "repository_id": repository,
                "create": create.map(|c| serde_json::from_str::<Value>(&c)).transpose()?,
            }),
        ),
        CheckoutCommand::Bind { id, repository } => (
            "checkout.bind",
            json!({"checkout_id":id,"repository_id":repository}),
        ),
        CheckoutCommand::Unbind { id } => (
            "checkout.bind",
            json!({"checkout_id":id,"repository_id":null}),
        ),
        CheckoutCommand::Forget { id } => ("checkout.forget", json!({"checkout_id":id})),
    };
    print_json(&client.call(method, &params).await?)
}
pub(crate) async fn vcs(client: &Handle, command: VcsCommand) -> Result<()> {
    let (method, params) = match command {
        VcsCommand::Status { checkout } => ("vcs.status", json!({"checkout_id":checkout})),
        VcsCommand::Prepare {
            checkout,
            operation,
            options,
            auth,
        } => (
            "vcs.prepare",
            json!({
                "checkout_id": checkout,
                "operation": operation,
                "options": serde_json::from_str::<Value>(&options)?,
                "auth": authentication(client, auth).await?,
            }),
        ),
        VcsCommand::Execute { plan, auth } => {
            let op = serde_json::to_value(
                client
                    .call("vcs.operation", &json!({"plan_id":plan}))
                    .await?,
            )?;
            let selected = auth.unwrap_or(if op["review"]["authentication"] == "ssh_agent" {
                Auth::SshAgent
            } else {
                Auth::Host
            });
            let mut params = json!({"plan_id":plan});
            if op["state"] == "prepared" {
                params["auth"] = authentication(client, selected).await?;
            }
            ("vcs.execute", params)
        }
        VcsCommand::Operation { plan } => ("vcs.operation", json!({"plan_id":plan})),
        VcsCommand::Release { plan, yes } => ("vcs.release", json!({"plan_id":plan,"confirm":yes})),
    };
    let result = serde_json::to_value(client.call(method, &params).await?)?;
    print_json(&result)?;
    if method == "vcs.execute" && matches!(result["state"].as_str(), Some("failed" | "unknown")) {
        return Err("VCS operation did not complete successfully; inspect its receipt".into());
    }
    if method == "vcs.execute" && result["state"] == "running" {
        return Err("VCS operation is still running; query its operation receipt".into());
    }
    Ok(())
}
