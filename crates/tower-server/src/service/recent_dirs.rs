use super::*;

type RpcResult<T> = std::result::Result<T, RpcError>;

impl Service {
    pub(crate) fn recent_dirs(&self, request: &Request, peer: Peer) -> RpcResult<Value> {
        require(&self.actor(&request.context, peer)?, "admin")?;
        match request.method.as_str() {
            "host.recent_dirs" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Empty {}
                let _: Empty = params(&request.params)?;
                value(HostRecentDirectories {
                    cwds: self.store.recent_directories().map_err(storage)?,
                })
            }
            "host.record_recent_dir" | "host.forget_recent_dir" => {
                let p: HostRecentDirParams = params(&request.params)?;
                if p.cwd.is_empty() || p.cwd.len() > 4096 || p.cwd.chars().any(char::is_control) {
                    return Err(invalid("Invalid recent directory"));
                }
                let path = if p.cwd == "~" || p.cwd.starts_with("~/") || p.cwd.starts_with('/') {
                    p.cwd
                } else {
                    format!("~/{}", p.cwd)
                };
                let cwd = self
                    .paths
                    .display_cwd(&path)
                    .map_err(|_| invalid("Invalid directory"))?;
                let ok = if request.method == "host.record_recent_dir" {
                    self.store.record_recent_directory(&cwd).map_err(storage)?;
                    true
                } else {
                    self.store.forget_recent_directory(&cwd).map_err(storage)?
                };
                value(HostDirectoryChange { ok })
            }
            _ => Err(RpcError::protocol(
                -32601,
                "method_not_found",
                "Unknown recent-directory operation",
            )),
        }
    }
}
