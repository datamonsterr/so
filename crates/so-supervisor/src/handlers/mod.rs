//! Method handlers registered on the supervisor's router.

pub(crate) mod accounts;
mod agents;
mod harnesses;
pub mod route;

pub use agents::agents_view;
pub use harnesses::harnesses_view;
pub(crate) use harnesses::sign_in_state_of;

use std::sync::Arc;

use crate::server::SupervisorState;

/// Registers every handler that ships with the supervisor. The CLI daemon and the tests
/// both start from this; later tasks add their methods here.
pub fn default_handlers(state: &Arc<SupervisorState>) {
    harnesses::register_harnesses(state);
    agents::register_agents(state);
    route::register_route(state);
    crate::runs::register(state);
}
