mod api;
mod cluster;
mod join;
mod keys;
mod mirrors;
mod node;
mod plugins;
mod s3;
mod storage;
mod uffd;

use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "scraperack")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Controller {
        /// Public API; every request needs an API key.
        #[arg(long, default_value = "0.0.0.0:7070")]
        listen: SocketAddr,
        /// GUI and key management, without keys; keep it on a private address.
        #[arg(
            long,
            env = "SCRAPERACK_ADMIN_LISTEN",
            default_value = "127.0.0.1:7071"
        )]
        admin_listen: SocketAddr,
        #[arg(long, default_value = "data/controller")]
        data_dir: PathBuf,
        /// Allow installing plugins through the API and GUI.
        #[arg(
            long,
            env = "SCRAPERACK_ALLOW_PLUGIN_INSTALL",
            default_value_t = true,
            action = clap::ArgAction::Set
        )]
        allow_plugin_install: bool,
    },
    Node {
        #[arg(long)]
        controller: String,
        #[arg(long)]
        name: String,
        /// Provider the node belongs to.
        #[arg(long, env = "SCRAPERACK_NODE_PROVIDER", default_value = "on-prem")]
        provider: String,
        #[arg(long, default_value_t = 8000)]
        cpu_millis: u32,
        #[arg(long, default_value_t = 16384)]
        memory_mib: u32,
        #[arg(long)]
        vm_start_concurrency: Option<usize>,
        #[arg(long, default_value = "data/node")]
        data_dir: PathBuf,
        #[arg(long, default_value = "/usr/local/bin/firecracker")]
        firecracker: PathBuf,
        #[arg(long, default_value = "/var/lib/scraperack-node/vmlinux")]
        kernel: PathBuf,
        #[arg(long)]
        advertise_address: Option<IpAddr>,
    },
    Join {
        #[arg(long)]
        controller: String,
        #[arg(long)]
        token: String,
        #[arg(long)]
        name: Option<String>,
        /// Provider the node belongs to; keeps the configured provider when left out.
        #[arg(long)]
        provider: Option<String>,
        #[arg(long, default_value = "/etc/scraperack/node.env")]
        config: PathBuf,
        #[arg(long, default_value = "/var/lib/scraperack-node")]
        data_dir: PathBuf,
        #[arg(long, default_value = "/var/lib/scraperack-controller")]
        controller_data_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    match Cli::parse().command {
        Command::Controller {
            listen,
            admin_listen,
            data_dir,
            allow_plugin_install,
        } => api::serve(listen, admin_listen, data_dir, allow_plugin_install).await,
        Command::Node {
            controller,
            name,
            provider,
            cpu_millis,
            memory_mib,
            vm_start_concurrency,
            data_dir,
            firecracker,
            kernel,
            advertise_address,
        } => {
            node::run(
                controller,
                name,
                provider,
                cpu_millis,
                memory_mib,
                vm_start_concurrency,
                data_dir,
                firecracker,
                kernel,
                advertise_address,
                std::env::var("SCRAPERACK_NODE_CREDENTIAL").ok(),
            )
            .await
        }
        Command::Join {
            controller,
            token,
            name,
            provider,
            config,
            data_dir,
            controller_data_dir,
        } => {
            join::run(
                controller,
                token,
                name,
                provider,
                config,
                data_dir,
                controller_data_dir,
            )
            .await
        }
    }
}
