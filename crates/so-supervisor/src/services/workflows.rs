//! Saved workflows listing (`/api/v1/workflows`).

use std::path::Path;

use so_core::Paths;
use so_workflow::{SavedSource, SavedWorkflows};

/// Metadata of a saved workflow file.
#[derive(Debug, Clone)]
pub struct SavedWorkflowSummary {
    pub name: String,
    pub path: String,
    pub source: &'static str,
}

/// Lists saved workflows visible from `cwd` and the supervisor config dir.
pub fn list_saved(paths: &Paths, cwd: &Path) -> Vec<SavedWorkflowSummary> {
    SavedWorkflows::new(paths.workflows_dir(), cwd)
        .list()
        .into_iter()
        .map(|w| SavedWorkflowSummary {
            name: w.name,
            path: w.path.display().to_string(),
            source: match w.source {
                SavedSource::Project => "project",
                SavedSource::Config => "config",
            },
        })
        .collect()
}
