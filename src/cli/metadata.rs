use std::io::Write;

use anyhow::Result;

use super::{GlobalArgs, resolve_client_options, table, with_timeout};
use crate::kafka::Client;

pub async fn run(g: &GlobalArgs) -> Result<()> {
    let client = Client::new(&resolve_client_options(g)?)?;
    let mut md = with_timeout(g, client.metadata(Some(&[]))).await?;
    md.brokers.sort_by_key(|b| b.node_id);

    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "Cluster:    {}",
        md.cluster_id.as_deref().unwrap_or("")
    )?;
    writeln!(out, "Controller: {}\n", md.controller)?;
    let mut tw = table(&mut out);
    writeln!(tw, "BROKER\tHOST\tPORT\tRACK")?;
    for b in &md.brokers {
        writeln!(
            tw,
            "{}\t{}\t{}\t{}",
            b.node_id,
            b.host,
            b.port,
            b.rack.as_deref().unwrap_or("")
        )?;
    }
    tw.flush()?;
    Ok(())
}
