//! One terminal inventory for all dashboards. Discovery never starts a harness.
use super::{ManagedBackend, Result, TerminalBackend, error};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};
use tower_agents::Harness;
use tower_protocol::{HarnessLaunchOptions, SessionOpenParams};

#[derive(Default)]
pub(super) struct Cache(Mutex<Option<(Instant, Vec<HarnessLaunchOptions>)>>);

impl Cache {
    pub(super) fn get(&self, backend: &TerminalBackend) -> Vec<HarnessLaunchOptions> {
        let mut cache = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((at, entries)) = &*cache
            && at.elapsed() < Duration::from_secs(300)
        {
            return entries.clone();
        }
        let entries: Vec<_> = backend
            .harnesses()
            .into_iter()
            .filter(|h| h.available)
            .map(|h| {
                let models = Harness::parse(&h.harness)
                    .map_or_default(|h| h.definition().launch_models(&backend.paths));
                // The default may be project-specific. Don't infer its effort levels.
                HarnessLaunchOptions {
                    harness: h.harness,
                    models,
                    default_efforts: Vec::new(),
                }
            })
            .collect();
        *cache = Some((Instant::now(), entries.clone()));
        entries
    }
}

impl TerminalBackend {
    pub(super) fn launch_args(
        &self,
        harness: Harness,
        p: &SessionOpenParams,
    ) -> Result<Vec<String>> {
        if p.model.is_none() && p.effort.is_none() {
            return Ok(p.args.clone());
        }
        if p.args.iter().any(|s| {
            matches!(s.split('=').next(), Some("--model" | "-m" | "--effort"))
                || s.starts_with("model=")
                || s.starts_with("model_reasoning_effort=")
        }) {
            return Err(error("invalid_params", "Pass model and effort only once"));
        }
        let catalog = self
            .launch_options()
            .into_iter()
            .find(|entry| entry.harness == harness.id())
            .ok_or_else(|| error("invalid_params", "Harness unavailable"))?;
        let mut args = Vec::new();
        let efforts = if let Some(id) = &p.model {
            let model = catalog
                .models
                .iter()
                .find(|m| &m.id == id)
                .ok_or_else(|| error("invalid_params", "Model unavailable for this harness"))?;
            args.extend(["--model".into(), model.id.clone()]);
            &model.efforts
        } else {
            &catalog.default_efforts
        };
        if let Some(level) = &p.effort {
            if !efforts.contains(level) {
                return Err(error("invalid_params", "Effort unavailable for this model"));
            }
            args.extend(
                harness.definition().effort_args(level).ok_or_else(|| {
                    error("invalid_params", "Effort unavailable for this harness")
                })?,
            );
        }
        args.extend_from_slice(&p.args);
        Ok(args)
    }
}
