use super::*;

type RpcResult<T> = std::result::Result<T, RpcError>;

impl Service {
    /// Authorizes a backfill and reads the epoch milliseconds it starts
    /// from; none means the configured lookback.
    pub(crate) fn transcripts_backfill(
        &self,
        request: &Request,
        peer: Peer,
    ) -> RpcResult<Option<u64>> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            since: Option<String>,
            #[serde(default)]
            all: bool,
        }
        require(&self.actor(&request.context, peer)?, "admin")?;
        let p: Params = params(&request.params)?;
        let Some(date) = p.since else {
            return Ok(p.all.then_some(0));
        };
        let date = time::Date::parse(&date, &time::format_description::well_known::Iso8601::DATE)
            .ok()
            .filter(|_| !p.all)
            .ok_or_else(|| invalid("Give either all or since as a YYYY-MM-DD date"))?;
        let seconds = date.midnight().assume_utc().unix_timestamp();
        Ok(Some(
            u64::try_from(seconds).unwrap_or(0).saturating_mul(1000),
        ))
    }
    pub(crate) fn transcripts_status(
        &self,
        request: &Request,
        peer: Peer,
        connected: bool,
    ) -> RpcResult<Value> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}
        require(&self.actor(&request.context, peer)?, "admin")?;
        let _: Empty = params(&request.params)?;
        let (remote, counts) = self.store.transcript_counts().map_err(storage)?;
        value(serde_json::json!({
            "enabled": self.allgather_config.transcripts.enabled,
            "connected": connected,
            "remote": remote,
            "tracked": counts.tracked,
            "pending_files": counts.pending_files,
            "pending_bytes": counts.pending_bytes,
            "skipped": counts.skipped,
            "deleted": counts.deleted,
        }))
    }
}
