//! Picking loopback ports for the nodes.
//!
//! A node must come back on the same ports after a kill, so the harness cannot
//! let each node bind port 0. Ports come from below every common ephemeral
//! range (Linux starts at 32768, macOS and Windows at 49152); otherwise an
//! outgoing connection could be given a dead node's port and block its restart.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU16, Ordering};

use crate::process::pause_spawns;

const FIRST: u16 = 20_000;
const COUNT: u16 = 12_000;

/// Offset of the next port to try, shared so that clusters started by one
/// process never race for the same port.
static NEXT: AtomicU16 = AtomicU16::new(0);

/// Finds `count` loopback ports that are free right now.
///
/// Another program could still take one before the node binds it; the node
/// then fails to start, which the harness reports.
///
/// # Errors
///
/// Returns an error if the whole range is in use.
pub fn free_loopback_addrs(count: usize) -> io::Result<Vec<SocketAddr>> {
    let _no_spawns = pause_spawns();
    // Different harness processes start in different places.
    let base = u32::from(FIRST) + std::process::id().wrapping_mul(97) % u32::from(COUNT);
    let mut found = Vec::with_capacity(count);
    for _ in 0..COUNT {
        if found.len() == count {
            break;
        }
        let offset = u32::from(NEXT.fetch_add(1, Ordering::Relaxed));
        let port = u32::from(FIRST) + (base - u32::from(FIRST) + offset) % u32::from(COUNT);
        let port = u16::try_from(port).map_err(io::Error::other)?;
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        if TcpListener::bind(addr).is_ok() {
            found.push(addr);
        }
    }
    if found.len() < count {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "no free loopback ports left for the cluster",
        ));
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn ports_are_distinct_bindable_and_below_the_ephemeral_range() {
        let mut addrs = free_loopback_addrs(6).unwrap();
        addrs.extend(free_loopback_addrs(6).unwrap());
        let distinct: BTreeSet<_> = addrs.iter().collect();
        assert_eq!(distinct.len(), 12);
        for addr in &addrs {
            assert!(addr.ip().is_loopback());
            assert!((FIRST..FIRST + COUNT).contains(&addr.port()));
        }
    }
}
