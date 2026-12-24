use super::Policy;
use std::sync::Arc;

/// Register additional trusted implementations at build time.
pub(super) fn resolve(_name: &str) -> Result<Arc<dyn Policy>, &'static str> {
    Err("unregistered routing plugin")
}
