//! Random operations, checked against a `BTreeMap`.

mod common;

use std::ops::Bound;

use common::{Map, contents, open, tiny};
use dorradb::vfs::SimFs;
use dorradb::{Db, Outcome};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Op {
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    /// Several writes, then commit or roll back.
    Tx(Vec<(Vec<u8>, Option<Vec<u8>>)>, bool),
    Get(Vec<u8>),
    Range(Bound<Vec<u8>>, Bound<Vec<u8>>),
    Prefix(Vec<u8>),
    Compact,
    Reopen,
}

fn key() -> impl Strategy<Value = Vec<u8>> {
    // Few distinct keys, with shared prefixes and different lengths.
    prop::collection::vec(prop::sample::select(vec![0, b'a', b'b', 0xFF]), 1..5)
}

fn value() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        8 => prop::collection::vec(any::<u8>(), 0..30),
        1 => prop::collection::vec(any::<u8>(), 900..1000),
    ]
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        key().prop_map(Bound::Included),
        key().prop_map(Bound::Excluded),
        Just(Bound::Unbounded),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    let writes = prop::collection::vec((key(), prop::option::weighted(0.7, value())), 0..8);
    prop_oneof![
        12 => (key(), value()).prop_map(|(k, v)| Op::Set(k, v)),
        5 => key().prop_map(Op::Delete),
        4 => (writes, prop::bool::weighted(0.8)).prop_map(|(w, commit)| Op::Tx(w, commit)),
        6 => key().prop_map(Op::Get),
        3 => (bound(), bound()).prop_map(|(a, b)| Op::Range(a, b)),
        2 => prop::collection::vec(prop::sample::select(vec![b'a', 0xFF]), 0..3).prop_map(Op::Prefix),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
    ]
}

/// `BTreeMap::range` panics on backwards ranges, so filter instead.
fn slice_of(map: &Map, from: &Bound<Vec<u8>>, to: &Bound<Vec<u8>>) -> Map {
    use std::ops::RangeBounds;
    let range = (from.clone(), to.clone());
    map.iter()
        .filter(|(k, _)| RangeBounds::<Vec<u8>>::contains(&range, *k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn write(map: &mut Map, key: &[u8], value: &Option<Vec<u8>>) {
    match value {
        Some(v) => map.insert(key.to_vec(), v.clone()),
        None => map.remove(key),
    };
}

fn check(ops: Vec<Op>) {
    let fs = SimFs::new();
    let mut db: Db = open(&fs, tiny()).unwrap();
    let mut map = Map::new();
    for op in ops {
        match op {
            Op::Set(k, v) => {
                db.set(&k, &v).unwrap();
                map.insert(k, v);
            }
            Op::Delete(k) => {
                db.delete(&k).unwrap();
                map.remove(&k);
            }
            Op::Tx(writes, commit) => {
                let before = db.begin_read();
                let mut tx = db.begin_write().unwrap();
                let mut next = map.clone();
                for (k, v) in &writes {
                    match v {
                        Some(v) => tx.set(k, v).unwrap(),
                        None => tx.delete(k).unwrap(),
                    }
                    write(&mut next, k, v);
                    assert_eq!(tx.get(k).unwrap(), next.get(k).cloned());
                }
                assert_eq!(tx.iter().map(Result::unwrap).collect::<Map>(), next);
                if commit {
                    tx.commit().unwrap();
                    let old: Map = before.iter().map(Result::unwrap).collect();
                    assert_eq!(old, map, "snapshot changed");
                    map = next;
                }
            }
            Op::Get(k) => {
                assert_eq!(db.get(&k).unwrap(), map.get(&k).cloned());
                assert_eq!(db.contains(&k).unwrap(), map.contains_key(&k));
                let (value, probes) = db.begin_read().explain(&k).unwrap();
                assert_eq!(value.as_ref(), map.get(&k));
                let found = matches!(probes.last().unwrap().outcome, Outcome::Found);
                assert_eq!(found, value.is_some());
            }
            Op::Range(from, to) => {
                let tx = db.begin_read();
                let got: Vec<_> = tx
                    .range((from.clone(), to.clone()))
                    .map(Result::unwrap)
                    .collect();
                let want: Vec<_> = slice_of(&map, &from, &to).into_iter().collect();
                assert_eq!(got, want);
            }
            Op::Prefix(p) => {
                let tx = db.begin_read();
                let got: Map = tx.prefix(&p).map(Result::unwrap).collect();
                let mut want = map.clone();
                want.retain(|k, _| k.starts_with(&p));
                assert_eq!(got, want);
            }
            Op::Compact => db.compact().unwrap(),
            Op::Reopen => {
                db.close().unwrap();
                db = open(&fs, tiny()).unwrap();
            }
        }
    }
    assert_eq!(contents(&db), map);
    db.compact().unwrap();
    assert_eq!(contents(&db), map);
    db.verify().unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 300, failure_persistence: None, ..Default::default() })]

    #[test]
    fn matches_a_btreemap(ops in prop::collection::vec(op(), 1..400)) {
        check(ops);
    }
}
