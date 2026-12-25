use std::collections::BTreeMap;

use proptest::prelude::*;

use super::*;

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn set(key: &str, value: &str, expires_at_ms: Option<u64>) -> KvCommand {
    KvCommand::Set {
        key: b(key),
        value: b(value),
        expires_at_ms,
        condition: SetCondition::None,
        get: false,
    }
}

fn set_if(key: &str, value: &str, condition: SetCondition, get: bool) -> KvCommand {
    KvCommand::Set {
        key: b(key),
        value: b(value),
        expires_at_ms: None,
        condition,
        get,
    }
}

fn incr(key: &str, delta: i64) -> KvCommand {
    KvCommand::IncrBy { key: b(key), delta }
}

fn expire(key: &str, expires_at_ms: Option<u64>) -> KvCommand {
    KvCommand::Expire {
        key: b(key),
        expires_at_ms,
    }
}

fn get(store: &KvStore, key: &str, now_ms: u64) -> Reply {
    store.query(&KvQuery::Get { key: b(key) }, now_ms)
}

fn ttl(store: &KvStore, key: &str, millis: bool, now_ms: u64) -> Reply {
    let key = b(key);
    store.query(&KvQuery::Ttl { key, millis }, now_ms)
}

fn value(s: &str) -> Reply {
    Reply::Value(b(s))
}

#[test]
fn set_conditions_and_get() {
    let mut kv = KvStore::new();
    assert_eq!(
        kv.apply(set_if("k", "1", SetCondition::Xx, false), 0),
        Reply::Nil
    );
    assert_eq!(
        kv.apply(set_if("k", "1", SetCondition::Nx, true), 0),
        Reply::Nil
    );
    assert_eq!(get(&kv, "k", 0), value("1"));
    assert_eq!(
        kv.apply(set_if("k", "2", SetCondition::Nx, false), 0),
        Reply::Nil
    );
    assert_eq!(
        kv.apply(set_if("k", "2", SetCondition::Nx, true), 0),
        value("1")
    );
    assert_eq!(
        kv.apply(set_if("k", "3", SetCondition::Xx, false), 0),
        Reply::Ok
    );
    assert_eq!(
        kv.apply(set_if("k", "4", SetCondition::None, true), 0),
        value("3")
    );
    assert_eq!(get(&kv, "k", 0), value("4"));
}

#[test]
fn keys_live_exactly_until_their_deadline() {
    let mut kv = KvStore::new();
    kv.apply(set("k", "v", Some(2_000)), 0);
    assert_eq!(get(&kv, "k", 1_999), value("v"));
    assert_eq!(ttl(&kv, "k", true, 1_999), Reply::Integer(1));
    assert_eq!(ttl(&kv, "k", false, 600), Reply::Integer(1));
    assert_eq!(ttl(&kv, "k", false, 500), Reply::Integer(2));
    assert_eq!(get(&kv, "k", 2_000), Reply::Nil);
    assert_eq!(ttl(&kv, "k", true, 2_000), Reply::Integer(-2));
    // The read did not remove it.
    assert_eq!(kv.len(), 1);
}

#[test]
fn an_expired_key_counts_as_missing_for_every_write() {
    let expired = || {
        let mut kv = KvStore::new();
        kv.apply(set("k", "5", Some(100)), 0);
        kv
    };
    let nx = set_if("k", "new", SetCondition::Nx, false);
    let xx = set_if("k", "new", SetCondition::Xx, false);
    assert_eq!(expired().apply(nx.clone(), 99), Reply::Nil);
    assert_eq!(expired().apply(nx, 100), Reply::Ok);
    assert_eq!(expired().apply(xx.clone(), 99), Reply::Ok);
    assert_eq!(expired().apply(xx, 100), Reply::Nil);
    assert_eq!(expired().apply(incr("k", 1), 99), Reply::Integer(6));
    assert_eq!(expired().apply(incr("k", 1), 100), Reply::Integer(1));
    let del = KvCommand::Del { keys: vec![b("k")] };
    assert_eq!(expired().apply(del.clone(), 99), Reply::Integer(1));
    assert_eq!(expired().apply(del, 100), Reply::Integer(0));
    assert_eq!(expired().apply(expire("k", None), 99), Reply::Integer(1));
    assert_eq!(expired().apply(expire("k", None), 100), Reply::Integer(0));
}

#[test]
fn incr_keeps_the_deadline_and_reports_errors() {
    let mut kv = KvStore::new();
    kv.apply(set("n", "9223372036854775806", Some(1_000)), 0);
    assert_eq!(kv.apply(incr("n", 1), 0), Reply::Integer(i64::MAX));
    assert_eq!(kv.apply(incr("n", 1), 0), Reply::Error(KvError::Overflow));
    assert_eq!(ttl(&kv, "n", true, 0), Reply::Integer(1_000));
    kv.apply(set("s", "01", None), 0);
    assert_eq!(
        kv.apply(incr("s", 1), 0),
        Reply::Error(KvError::NotAnInteger)
    );
    assert_eq!(get(&kv, "s", 0), value("01"));
}

#[test]
fn expire_and_persist() {
    let mut kv = KvStore::new();
    assert_eq!(kv.apply(expire("k", Some(10)), 0), Reply::Integer(0));
    kv.apply(set("k", "v", None), 0);
    assert_eq!(ttl(&kv, "k", true, 0), Reply::Integer(-1));
    assert_eq!(kv.apply(expire("k", None), 0), Reply::Integer(0));
    assert_eq!(kv.apply(expire("k", Some(10)), 0), Reply::Integer(1));
    assert_eq!(kv.apply(expire("k", None), 0), Reply::Integer(1));
    assert_eq!(kv.expiring_len(), 0);
    // A deadline in the past deletes the key and still replies 1.
    assert_eq!(kv.apply(expire("k", Some(3)), 5), Reply::Integer(1));
    assert!(kv.is_empty());
}

#[test]
fn a_plain_set_and_mset_clear_the_deadline() {
    let mut kv = KvStore::new();
    kv.apply(set("a", "1", Some(10)), 0);
    kv.apply(set("b", "1", Some(10)), 0);
    kv.apply(set("a", "2", None), 0);
    let pairs = vec![(b("b"), b("2")), (b("b"), b("3"))];
    kv.apply(KvCommand::MSet { pairs }, 0);
    assert_eq!(kv.expiring_len(), 0);
    assert_eq!(get(&kv, "a", 50), value("2"));
    assert_eq!(get(&kv, "b", 50), value("3"));
}

#[test]
fn expire_due_is_bounded_and_spares_refreshed_keys() {
    let mut kv = KvStore::new();
    for (key, at) in [("a", 10), ("b", 20), ("c", 30), ("d", 99)] {
        kv.apply(set(key, "v", Some(at)), 0);
    }
    assert_eq!(kv.due_keys(50, 2, 99), [b("a"), b("b")]);
    let keys = kv.due_keys(50, 10, 99);
    assert_eq!(keys, [b("a"), b("b"), b("c")]);
    // Bytes are bounded too, but one key always fits.
    assert_eq!(kv.due_keys(50, 10, 2), [b("a"), b("b")]);
    assert_eq!(kv.due_keys(50, 10, 0), [b("a")]);
    // `b` gets a new deadline between the scan and the apply.
    kv.apply(set("b", "new", Some(200)), 5);
    assert_eq!(
        kv.apply(KvCommand::ExpireDue { keys }, 50),
        Reply::Integer(2)
    );
    assert_eq!(kv.len(), 2);
    assert_eq!(get(&kv, "b", 50), value("new"));
}

#[test]
fn the_logical_clock_never_goes_back() {
    let mut kv = KvStore::new();
    kv.apply(set("k", "v", Some(100)), 0);
    kv.apply(set("other", "x", None), 150);
    // A new leader with a slow clock: `k` must stay expired.
    assert_eq!(get(&kv, "k", 50), Reply::Nil);
    assert_eq!(
        kv.apply(set_if("k", "w", SetCondition::Nx, false), 50),
        Reply::Ok
    );
    assert_eq!(kv.clock_ms(), 150);
}

#[test]
fn encoding_is_exact() {
    let command = StampedCommand {
        now_ms: 5,
        command: set("k", "v", Some(1)),
    };
    let mut bytes = command.encode().unwrap();
    // Pinned: these bytes live in write-ahead logs. now=5, variant 0, key,
    // value, Some(1), no condition, no get.
    assert_eq!(bytes, [5, 0, 1, b'k', 1, b'v', 1, 1, 0, 0]);
    assert_eq!(StampedCommand::decode(&bytes).unwrap(), command);
    for cut in 0..bytes.len() {
        assert!(StampedCommand::decode(&bytes[..cut]).is_err());
    }
    bytes.push(0);
    assert!(matches!(
        StampedCommand::decode(&bytes),
        Err(KvCodecError::TrailingBytes(1))
    ));
}

#[test]
fn bad_snapshots_are_rejected() {
    let mut kv = KvStore::new();
    kv.apply(set("k", "v", Some(9)), 1);
    let bytes = kv.encode_snapshot().unwrap();
    for cut in 0..bytes.len() {
        assert!(KvStore::from_snapshot(&bytes[..cut]).is_err());
    }
    let mut future = bytes.clone();
    future[0] = 2;
    assert!(matches!(
        KvStore::from_snapshot(&future),
        Err(KvCodecError::UnsupportedVersion(2))
    ));
    let mut long = bytes;
    long.push(0);
    assert!(KvStore::from_snapshot(&long).is_err());
}

/// The reference model: a sorted map that forgets expired keys eagerly, with
/// no index and no laziness.
#[derive(Default)]
struct Model {
    keys: BTreeMap<Bytes, (Bytes, Option<u64>)>,
    clock: u64,
}

impl Model {
    fn advance(&mut self, now: u64) {
        self.clock = self.clock.max(now);
        let clock = self.clock;
        self.keys
            .retain(|_, (_, at)| at.is_none_or(|at| at > clock));
    }

    fn apply(&mut self, command: &KvCommand, now: u64) -> Reply {
        self.advance(now);
        let reply = match command.clone() {
            KvCommand::Set {
                key,
                value,
                expires_at_ms,
                condition,
                get,
            } => {
                let old = self.keys.get(&key).map(|(v, _)| v.clone());
                let write = condition == SetCondition::None
                    || (condition == SetCondition::Nx) == old.is_none();
                if write {
                    self.keys.insert(key, (value, expires_at_ms));
                }
                if get {
                    old.map_or(Reply::Nil, Reply::Value)
                } else if write {
                    Reply::Ok
                } else {
                    Reply::Nil
                }
            }
            KvCommand::Del { keys } => {
                let before = self.keys.len();
                self.keys.retain(|k, _| !keys.contains(k));
                Reply::Integer((before - self.keys.len()) as i64)
            }
            KvCommand::IncrBy { key, delta } => {
                let entry = self.keys.get(&key).cloned();
                let (text, at) = entry.unwrap_or((b("0"), None));
                let n = String::from_utf8_lossy(&text).parse::<i64>();
                match n.map(|n| n.checked_add(delta)) {
                    Err(_) => Reply::Error(KvError::NotAnInteger),
                    Ok(None) => Reply::Error(KvError::Overflow),
                    Ok(Some(n)) => {
                        self.keys.insert(key, (b(&n.to_string()), at));
                        Reply::Integer(n)
                    }
                }
            }
            KvCommand::MSet { pairs } => {
                self.keys
                    .extend(pairs.into_iter().map(|(k, v)| (k, (v, None))));
                Reply::Ok
            }
            KvCommand::Expire { key, expires_at_ms } => match self.keys.get_mut(&key) {
                Some((_, at)) if at.is_some() || expires_at_ms.is_some() => {
                    *at = expires_at_ms;
                    Reply::Integer(1)
                }
                _ => Reply::Integer(0),
            },
            // The model has already dropped them, so the count is not compared.
            KvCommand::ExpireDue { .. } => Reply::Ok,
        };
        self.advance(now);
        reply
    }
}

fn arb_key() -> impl Strategy<Value = Bytes> {
    prop_oneof![Just(b("a")), Just(b("b")), Just(b("c")), Just(b(""))]
}

fn arb_value() -> impl Strategy<Value = Bytes> {
    prop_oneof![
        Just(b("7")),
        Just(b(&i64::MAX.to_string())),
        Just(b(&i64::MIN.to_string())),
        proptest::collection::vec(any::<u8>(), 0..4).prop_map(|mut v| {
            // Keep the model's lenient integer parser out of trouble.
            v.insert(0, b'x');
            v.into()
        }),
    ]
}

fn arb_command() -> impl Strategy<Value = KvCommand> {
    let deadline = || proptest::option::of(0u64..200);
    let condition = prop_oneof![
        Just(SetCondition::None),
        Just(SetCondition::Nx),
        Just(SetCondition::Xx)
    ];
    let keys = || proptest::collection::vec(arb_key(), 1..4);
    prop_oneof![
        4 => (arb_key(), arb_value(), deadline(), condition, any::<bool>()).prop_map(
            |(key, value, expires_at_ms, condition, get)| KvCommand::Set {
                key, value, expires_at_ms, condition, get
            }
        ),
        1 => keys().prop_map(|keys| KvCommand::Del { keys }),
        2 => (arb_key(), prop_oneof![-3i64..4, any::<i64>()])
            .prop_map(|(key, delta)| KvCommand::IncrBy { key, delta }),
        1 => proptest::collection::vec((arb_key(), arb_value()), 1..4)
            .prop_map(|pairs| KvCommand::MSet { pairs }),
        2 => (arb_key(), deadline())
            .prop_map(|(key, expires_at_ms)| KvCommand::Expire { key, expires_at_ms }),
        1 => keys().prop_map(|keys| KvCommand::ExpireDue { keys }),
    ]
}

/// Commands with leader times that mostly advance and sometimes step back.
fn arb_log() -> impl Strategy<Value = Vec<StampedCommand>> {
    proptest::collection::vec((arb_command(), -10i64..20), 0..60).prop_map(|steps| {
        let mut now_ms = 0u64;
        steps
            .into_iter()
            .map(|(command, step)| {
                now_ms = now_ms.saturating_add_signed(step);
                StampedCommand { now_ms, command }
            })
            .collect()
    })
}

proptest! {
    #[test]
    fn matches_the_reference_model(log in arb_log(), read_ahead in 0u64..30) {
        let mut kv = KvStore::new();
        let mut model = Model::default();
        for StampedCommand { now_ms, command } in log {
            let expected = model.apply(&command, now_ms);
            let sweep = matches!(command, KvCommand::ExpireDue { .. });
            let got = kv.apply(command, now_ms);
            prop_assert!(sweep || got == expected, "{got:?} != {expected:?}");

            // The deadline index mirrors the entries exactly.
            let index: BTreeSet<_> = kv.entries.iter()
                .filter_map(|(k, v)| v.expires_at_ms.map(|at| (at, k.clone())))
                .collect();
            prop_assert_eq!(&index, &kv.deadlines);

            let now = now_ms + read_ahead;
            let at = now.max(model.clock);
            let live: BTreeMap<_, _> = model.keys.iter()
                .filter(|(_, (_, exp))| exp.is_none_or(|exp| exp > at))
                .collect();
            let keys = vec![b("a"), b("b"), b("c"), b(""), b("a")];
            for key in &keys {
                let expected = match live.get(key) {
                    None => -2,
                    Some((_, None)) => -1,
                    Some((_, Some(exp))) => (exp - at) as i64,
                };
                let query = KvQuery::Ttl { key: key.clone(), millis: true };
                prop_assert_eq!(kv.query(&query, now), Reply::Integer(expected));
            }
            let values: Vec<_> = keys.iter().map(|k| live.get(k).map(|(v, _)| v.clone())).collect();
            let count = values.iter().flatten().count() as i64;
            prop_assert_eq!(kv.query(&KvQuery::MGet { keys: keys.clone() }, now), Reply::Values(values));
            prop_assert_eq!(kv.query(&KvQuery::Exists { keys }, now), Reply::Integer(count));
        }
        let due = kv.due_keys(u64::MAX, usize::MAX, usize::MAX);
        kv.apply(KvCommand::ExpireDue { keys: due }, u64::MAX);
        prop_assert_eq!(kv.expiring_len(), 0);
    }

    /// Replicas that decode the same log agree byte for byte, whatever reads
    /// they served meanwhile, and whether they replayed the whole log or
    /// started from a snapshot at any point.
    #[test]
    fn replicas_agree_with_or_without_a_snapshot(log in arb_log(), cut in any::<prop::sample::Index>()) {
        let cut = cut.index(log.len() + 1);
        let mut leader = KvStore::new();
        let mut replica = KvStore::new();
        let mut frozen = None;
        for (i, entry) in log.iter().enumerate() {
            if i == cut {
                frozen = Some((leader.freeze(), leader.encode_snapshot().unwrap()));
                replica = KvStore::from_snapshot(&replica.encode_snapshot().unwrap()).unwrap();
            }
            let entry = StampedCommand::decode(&entry.encode().unwrap()).unwrap();
            let _ = replica.query(&KvQuery::Get { key: b("a") }, u64::MAX);
            let a = leader.apply(entry.command.clone(), entry.now_ms);
            prop_assert_eq!(a, replica.apply(entry.command, entry.now_ms));
        }
        // Later writes do not show in what was frozen before them.
        if let Some((frozen, bytes)) = frozen {
            prop_assert_eq!(frozen.encode().unwrap(), bytes);
        }
        let bytes = leader.encode_snapshot().unwrap();
        prop_assert_eq!(&bytes, &replica.encode_snapshot().unwrap());
        prop_assert_eq!(KvStore::from_snapshot(&bytes).unwrap(), leader);
    }

    #[test]
    fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..64)) {
        let _ = StampedCommand::decode(&bytes);
        let _ = KvStore::from_snapshot(&bytes);
    }
}
