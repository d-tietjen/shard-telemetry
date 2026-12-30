//! A common source identity for in-memory and durable log measurements.
use serde::Serialize;

#[derive(Serialize)]
pub(crate) struct Event {
    pub(crate) ordinal: usize,
    pub(crate) time: u64,
    pub(crate) route: &'static str,
    pub(crate) status: u64,
    pub(crate) request: u64,
}

impl Event {
    pub(crate) fn new(i: usize) -> Self {
        Self {
            ordinal: i,
            time: 1_785_700_000_000_000_000 + 10_000 * i as u64,
            route: ["/checkout", "/cart", "/products", "/payment"][i & 3],
            status: [200, 200, 200, 400, 404, 500, 502, 503][i & 7],
            request: (i as u64).wrapping_mul(0x9e3779b97f4a7c15).rotate_right(17),
        }
    }

    pub(crate) fn render(&self) -> String {
        format!(
            "completed POST {} status={} request_id={:016x}",
            self.route, self.status, self.request
        )
    }
}
