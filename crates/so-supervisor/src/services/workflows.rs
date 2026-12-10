//! Saved workflows listing (`/api/v1/workflows`).

use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use so_core::Paths;
use so_workflow::{SavedSource, SavedWorkflows};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowSummary {
    pub name: String,
    pub path: String,
    /// `project` or `config`.
    pub source: String,
}

/// Lists saved workflows visible from `cwd` and the supervisor config dir.
pub fn list_saved(paths: &Paths, cwd: &Path) -> Vec<WorkflowSummary> {
    SavedWorkflows::new(paths.workflows_dir(), cwd)
        .list()
        .into_iter()
        .map(|w| WorkflowSummary {
            name: w.name,
            path: w.path.display().to_string(),
            source: match w.source {
                SavedSource::Project => "project",
                SavedSource::Config => "config",
            }
            .to_string(),
        })
        .collect()
}
