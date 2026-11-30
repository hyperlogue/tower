use serde::{Deserialize, Serialize};

pub const HOST_RECENT_DIRS_CAPABILITY: &str = "host.recent-dirs.v1";

#[derive(Debug, Deserialize, Serialize)]
pub struct HostRecentDirectories {
    pub cwds: Vec<String>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecentDirParams {
    pub cwd: String,
}
#[derive(Debug, Deserialize, Serialize)]
pub struct HostDirectoryChange {
    pub ok: bool,
}
