//! # ferrokv-dashboard
//!
//! A small live view of a local cluster, served by axum. One static page
//! subscribes to [`EVENTS_PATH`] with server-sent events and shows each node's
//! role, term and log position four times a second. Its buttons kill, restart
//! and partition nodes through the chaos harness.
//!
//! | Request | Effect |
//! |---|---|
//! | `GET /` | the page (`/app.js` and `/style.css` belong to it) |
//! | `GET /events` | server-sent events, one JSON [`Snapshot`] each |
//! | `POST /nodes/{id}/kill` | kill the process outright |
//! | `POST /nodes/{id}/restart` | start it again with its old data |
//! | `POST /partition` | cut links; the body is a JSON [`PartitionRequest`] |
//! | `POST /heal` | restore every link |
//!
//! It can kill processes, so it listens on loopback only and [`guard`]s every
//! request; see docs/ARCHITECTURE.md (Security).

pub mod cluster;
pub mod control;
pub mod guard;
pub mod server;

pub use cluster::ClusterControl;
pub use control::{Control, ControlError, NodeSnapshot, PartitionRequest, Snapshot};

/// The dashboard page.
pub const INDEX_HTML: &str = include_str!("../static/index.html");

/// The page's script.
pub const APP_JS: &str = include_str!("../static/app.js");

/// The page's styles.
pub const STYLE_CSS: &str = include_str!("../static/style.css");

/// The server-sent events endpoint the page subscribes to.
pub const EVENTS_PATH: &str = "/events";

/// The header every mutating request must carry. A page on another origin
/// cannot send a custom header without a CORS preflight, which this server
/// never approves, so requiring it blocks drive-by requests (a CSRF guard for
/// a localhost tool).
pub const CONTROL_HEADER: &str = "x-ferrokv-dashboard";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_subscribes_to_the_event_stream() {
        assert!(APP_JS.contains(&format!("new EventSource(\"{EVENTS_PATH}\")")));
    }

    #[test]
    fn page_sends_the_control_header_on_mutations() {
        assert!(APP_JS.contains(&format!("\"{CONTROL_HEADER}\": \"1\"")));
        assert_eq!(APP_JS.matches("fetch(").count(), 1, "one place that posts");
    }

    #[test]
    fn page_has_only_its_own_script_and_no_inline_code() {
        assert_eq!(INDEX_HTML.matches("<script").count(), 1);
        assert!(INDEX_HTML.contains("<script src=\"/app.js\" defer></script>"));
        for banned in [
            "<style",
            "style=",
            "onclick=",
            "onload=",
            "javascript:",
            "//",
        ] {
            assert!(!INDEX_HTML.contains(banned), "{banned}");
        }
    }

    #[test]
    fn script_never_builds_markup_or_code_from_strings() {
        for banned in [
            "innerHTML",
            "outerHTML",
            "insertAdjacentHTML",
            "document.write",
            "eval(",
            "new Function",
            "import(",
            "http:",
            "https:",
        ] {
            assert!(!APP_JS.contains(banned), "{banned}");
        }
        assert!(APP_JS.contains("textContent"));
    }
}
