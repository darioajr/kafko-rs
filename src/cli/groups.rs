use std::io::Write;

use anyhow::Result;
use clap::Subcommand;

use super::{GlobalArgs, resolve_client_options, table, with_timeout};
use crate::kafka::Client;

#[derive(Debug, Subcommand)]
pub enum GroupsCommand {
    /// List consumer groups
    #[command(visible_alias = "ls")]
    List,
    /// Describe a consumer group
    Describe { group: String },
}

pub async fn run(g: &GlobalArgs, cmd: GroupsCommand) -> Result<()> {
    let client = Client::new(&resolve_client_options(g)?)?;
    let mut out = std::io::stdout().lock();
    match cmd {
        GroupsCommand::List => {
            let groups = with_timeout(g, client.list_groups()).await?;
            let mut tw = table(&mut out);
            writeln!(tw, "GROUP\tSTATE\tPROTOCOL")?;
            for gr in groups {
                writeln!(tw, "{}\t{}\t{}", gr.group, gr.state, gr.protocol_type)?;
            }
            tw.flush()?;
        }
        GroupsCommand::Describe { group } => {
            let d = with_timeout(g, client.describe_group(&group)).await?;
            writeln!(out, "Group:    {}", d.group)?;
            writeln!(out, "State:    {}", d.state)?;
            writeln!(out, "Protocol: {}/{}", d.protocol_type, d.protocol)?;
            writeln!(out, "Members:  {}\n", d.members.len())?;
            let mut tw = table(&mut out);
            writeln!(tw, "MEMBER\tCLIENT-ID\tHOST")?;
            for m in d.members {
                writeln!(tw, "{}\t{}\t{}", m.member_id, m.client_id, m.client_host)?;
            }
            tw.flush()?;
            if !d.offsets.is_empty() {
                writeln!(
                    tw,
                    "\nTOPIC\tPARTITION\tCURRENT-OFFSET\tLOG-END-OFFSET\tLAG"
                )?;
                let display = |n: Option<i64>| n.map_or_else(|| "-".into(), |v| v.to_string());
                for ((t, p), row) in d.offsets {
                    writeln!(
                        tw,
                        "{t}\t{p}\t{}\t{}\t{}",
                        display(row.committed),
                        display(row.log_end),
                        display(row.lag())
                    )?;
                }
                tw.flush()?;
            }
        }
    }
    Ok(())
}
