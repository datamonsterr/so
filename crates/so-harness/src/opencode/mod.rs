//! opencode v2 driver and wire protocol.

mod driver;
mod protocol;

pub use driver::{OpencodeControl, OpencodeDriver};
pub use protocol::EventMapper;
