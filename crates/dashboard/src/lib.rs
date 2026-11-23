//! # ferrokv-dashboard
//!
//! A small live view of a local cluster, served by axum (M9). One static page
//! subscribes to `/events` with server-sent events and shows each node's role,
//! term, commit index and log length. Buttons call `POST /nodes/{id}/kill`,
//! `POST /nodes/{id}/restart` and `POST /partition`, which drive the chaos
//! harness. It binds to localhost only; see docs/ARCHITECTURE.md (Security).
//!
//! Status: M0 scaffold. Only the static page exists; it is embedded in the
//! binary at compile time so the dashboard ships as one file.

/// The dashboard page.
pub const INDEX_HTML: &str = include_str!("../static/index.html");

/// The server-sent events endpoint the page subscribes to.
pub const EVENTS_PATH: &str = "/events";

/// The header every mutating request must carry. Browsers will not attach a
/// custom header to a cross-site form post, so requiring it blocks drive-by
/// requests from other pages (a CSRF guard for a localhost tool).
pub const CONTROL_HEADER: &str = "x-ferrokv-dashboard";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_subscribes_to_the_event_stream() {
        assert!(INDEX_HTML.contains(&format!("new EventSource(\"{EVENTS_PATH}\")")));
    }

    #[test]
    fn page_sends_the_control_header_on_mutations() {
        assert!(INDEX_HTML.contains(CONTROL_HEADER));
    }

    #[test]
    fn page_does_not_load_remote_scripts() {
        assert!(!INDEX_HTML.contains("<script src="));
    }
}
