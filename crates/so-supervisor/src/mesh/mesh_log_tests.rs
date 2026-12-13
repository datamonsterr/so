use super::*;

#[test]
fn signatures_and_author_membership_are_required() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    let tampered = Signed::new(&a, 2, joined(&b, "b"))
        .map(|mut entry| {
            entry.data.body = left(a.public());
            entry
        })
        .unwrap();
    let outsider = Signed::new(&b, 2, left(a.public())).unwrap();
    assert!(history.merge(vec![tampered]).is_err());
    // An entry by a Machine nobody introduced is not stored at all.
    assert!(!history.merge(vec![outsider]).unwrap());
    assert_eq!(history.entries.len(), 1);
}

#[test]
fn old_history_cannot_undo_a_tombstone() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    history.append(&a, joined(&b, "b")).unwrap();
    let old = history.entries.clone();
    history.append(&a, left(b.public())).unwrap();
    assert!(!history.merge(old).unwrap());
    assert!(!history.replay().unwrap().members.contains_key(&b.public()));
}

#[test]
fn order_and_field_resolution_are_independent_of_delivery() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "box")).unwrap();
    history.append(&a, joined(&b, "box")).unwrap();
    let replayed = history.replay().unwrap();
    assert_eq!(replayed.members[&a.public()].name, "box");
    assert_eq!(replayed.members[&b.public()].name, "box-2");
    let set = |key: &SecretKey, cap| {
        Signed::new(
            key,
            3,
            Body::MachineSet {
                endpoint_id: b.public(),
                field: Field::Cap(cap),
            },
        )
        .unwrap()
    };
    let entries = vec![set(&a, 2), set(&b, 3)];
    let mut reversed = history.clone();
    history.merge(entries.clone()).unwrap();
    reversed.merge(entries.into_iter().rev().collect()).unwrap();
    assert_eq!(
        history.replay().unwrap().fields,
        reversed.replay().unwrap().fields
    );
    let fields = history.replay().unwrap().fields;
    assert!(
        fields
            .values()
            .any(|field| *field == Field::Cap(if a.public() > b.public() { 2 } else { 3 }))
    );
}

fn joined(key: &SecretKey, name: &str) -> Body {
    Body::Joined {
        name: name.into(),
        address: super::super::Address {
            endpoint_id: key.public(),
            relay_url: None,
            direct_addrs: vec![],
        },
        version: "1".into(),
        legacy: false,
    }
}

#[test]
fn revocation_catches_up_with_a_partitioned_authors_later_write() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let c = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    history.append(&a, joined(&b, "b")).unwrap();
    let mut before = history.clone();
    let late = Signed::new(&b, 4, joined(&c, "c")).unwrap();
    before.merge(vec![late.clone()]).unwrap();

    history.append(&a, left(b.public())).unwrap();
    merge_rejected(&mut history, late.clone());
    before.merge(history.entries.clone()).unwrap();
    let view = before.replay().unwrap();
    assert_eq!(
        view.members.keys().copied().collect::<Vec<_>>(),
        [a.public()]
    );
    // The replica that stored `late` while b was a member drops it once the revocation
    // reaches it, so both hold the same set.
    assert_eq!(before.digest().unwrap(), history.digest().unwrap());
    assert!(!before.ids().unwrap().contains(&late.id().unwrap()));
}

fn left(endpoint_id: EndpointId) -> Body {
    Body::Left {
        endpoint_id,
        known: vec![],
    }
}

fn set(key: &SecretKey, lamport: u64, target: &SecretKey, field: Field) -> Signed {
    Signed::new(
        key,
        lamport,
        Body::MachineSet {
            endpoint_id: target.public(),
            field,
        },
    )
    .unwrap()
}

/// `a` (root) introduces `b` and signs two more entries so lamports 3 and 4 are free
/// for backdating; returns the history before any revocation.
fn mesh_with_b(a: &SecretKey, b: &SecretKey) -> History {
    let mut history = History::new(a.public());
    history.append(a, joined(a, "a")).unwrap();
    history.append(a, joined(b, "b")).unwrap();
    history
        .append(
            a,
            Body::MachineSet {
                endpoint_id: a.public(),
                field: Field::Cap(1),
            },
        )
        .unwrap();
    history
}

fn members_of(history: &History) -> Vec<EndpointId> {
    history.replay().unwrap().members.keys().copied().collect()
}

#[test]
fn backdated_joined_by_a_revoked_member_is_rejected() {
    let (a, b, sybil) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut history = mesh_with_b(&a, &b);
    history.append(&a, left(b.public())).unwrap();
    // Lamport 3 is below the Left, and b was a member then.
    let backdated = Signed::new(&b, 3, joined(&sybil, "sybil")).unwrap();
    merge_rejected(&mut history, backdated.clone());
    // The sybil is only introduced by the barred entry, so it cannot author anything.
    let by_sybil = Signed::new(&sybil, 5, joined(&sybil, "sybil")).unwrap();
    merge_rejected(&mut history, by_sybil);
    assert_eq!(members_of(&history), [a.public()]);
    // Delivered together, the barred entry takes the sybil's entry with it.
    let mut together = history.clone();
    let by_sybil = Signed::new(&sybil, 6, joined(&sybil, "sybil")).unwrap();
    together.merge(vec![by_sybil, backdated]).unwrap();
    assert_eq!(together.digest().unwrap(), history.digest().unwrap());
}

#[test]
fn backdated_left_by_a_revoked_member_is_rejected() {
    let (a, b, c) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut history = mesh_with_b(&a, &b);
    history.append(&a, joined(&c, "c")).unwrap();
    history.append(&a, left(b.public())).unwrap();
    let kick_honest = Signed::new(&b, 3, left(c.public())).unwrap();
    let rename = set(&b, 3, &c, Field::Cap(9));
    merge_rejected(&mut history, kick_honest.clone());
    merge_rejected(&mut history, rename.clone());
    assert_eq!(members_of(&history).len(), 2);
    let mut stored = history.clone();
    stored.entries.extend([kick_honest, rename]);
    let view = stored.replay().unwrap();
    assert_eq!(view.members.len(), 2);
    assert!(!view.fields.contains_key(&(c.public(), "cap")));
}

#[test]
fn entries_signed_before_revocation_still_count() {
    let (a, b, c) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut history = mesh_with_b(&a, &b);
    let honest = Signed::new(&b, 4, joined(&c, "c")).unwrap();
    assert!(history.merge(vec![honest]).unwrap());
    history.append(&a, left(b.public())).unwrap();
    let view = history.replay().unwrap();
    assert!(view.rejected.is_empty());
    assert!(view.members.contains_key(&c.public()));
    assert!(!view.members.contains_key(&b.public()));
}

#[test]
fn revocation_outcome_is_the_same_in_any_delivery_order() {
    let (a, b, sybil, c) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let base = mesh_with_b(&a, &b);
    let mut revoker = base.clone();
    revoker.append(&a, left(b.public())).unwrap();
    let revocation = revoker.entries.last().unwrap().clone();
    let backdated = Signed::new(&b, 3, joined(&sybil, "sybil")).unwrap();
    let honest = Signed::new(&b, 4, joined(&c, "c")).unwrap();
    // The revoker saw `honest` before signing, so only that entry is in the snapshot.
    let mut revoker = base.clone();
    revoker.merge(vec![honest.clone()]).unwrap();
    revoker.append(&a, left(b.public())).unwrap();
    let revocation_with_honest = revoker.entries.last().unwrap().clone();
    let _ = revocation;
    let orders: [Vec<Signed>; 3] = [
        vec![
            backdated.clone(),
            honest.clone(),
            revocation_with_honest.clone(),
        ],
        vec![
            revocation_with_honest.clone(),
            honest.clone(),
            backdated.clone(),
        ],
        vec![
            honest.clone(),
            revocation_with_honest.clone(),
            backdated.clone(),
        ],
    ];
    let mut digests = Vec::new();
    for order in orders {
        let mut replica = base.clone();
        for entry in order {
            let _ = replica.merge(vec![entry]);
        }
        let view = replica.replay().unwrap();
        assert!(view.members.contains_key(&c.public()));
        assert!(!view.members.contains_key(&sybil.public()));
        assert!(!view.members.contains_key(&b.public()));
        digests.push(replica.shareable(&view).unwrap().digest().unwrap());
    }
    assert!(digests.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn several_revocations_union_their_known_entries() {
    let (a, b, c, d) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut base = mesh_with_b(&a, &b);
    base.append(&a, joined(&c, "c")).unwrap();
    let one = Signed::new(&b, 4, joined(&d, "d")).unwrap();
    let mut first = base.clone();
    first.merge(vec![one.clone()]).unwrap();
    first.append(&a, left(b.public())).unwrap();
    let mut second = base.clone();
    second.append(&c, left(b.public())).unwrap();
    let mut merged = first.clone();
    merged.merge(second.entries.clone()).unwrap();
    // The second revoker never saw the entry, but the first did.
    assert!(merged.replay().unwrap().members.contains_key(&d.public()));
    let mut reversed = second.clone();
    reversed.merge(first.entries.clone()).unwrap();
    assert_eq!(
        merged.replay().unwrap().members.keys().collect::<Vec<_>>(),
        reversed
            .replay()
            .unwrap()
            .members
            .keys()
            .collect::<Vec<_>>()
    );
}

#[test]
fn lamport_above_the_bound_is_rejected_and_appends_keep_working() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let mut history = mesh_with_b(&a, &b);
    let huge = Signed::new(&b, u64::MAX, joined(&b, "b")).unwrap();
    assert!(history.merge(vec![huge]).is_err());
    let above = Signed::new(&b, MAX_LAMPORT + 1, joined(&b, "b")).unwrap();
    assert!(history.merge(vec![above]).is_err());
    history.append(&a, joined(&a, "a")).unwrap();
    // Only a Left may sit at the bound; the highest other entry is one below it.
    assert!(
        history
            .merge(vec![set(&b, MAX_LAMPORT, &b, Field::Cap(3))])
            .is_err()
    );
    let top = set(&b, MAX_LAMPORT - 1, &b, Field::Cap(3));
    assert!(history.merge(vec![top]).unwrap());
    history.append(&a, left(b.public())).unwrap();
    assert!(!members_of(&history).contains(&b.public()));
}

#[test]
fn vouching_for_a_foreign_history_with_a_huge_lamport_leaves_the_log_untouched() {
    let (a, f) = (SecretKey::generate(), SecretKey::generate());
    let mut history = mesh_with_b(&a, &SecretKey::generate());
    let before = history.digest().unwrap();
    let mut foreign = History::new(f.public());
    foreign.append(&f, joined(&f, "f")).unwrap();
    foreign
        .entries
        .push(Signed::new(&f, u64::MAX, joined(&f, "f")).unwrap());
    assert!(history.vouch(&a, foreign).is_err());
    assert_eq!(history.digest().unwrap(), before);
}

/// A root `a` with twelve members and a log filled with `MachineSet` entries up to the
/// soft limit. The entries are stored directly: building them through `merge` is slow.
fn full_log(a: &SecretKey, keys: &[SecretKey]) -> History {
    let mut history = History::new(a.public());
    history.append(a, joined(a, "a")).unwrap();
    for (index, key) in keys.iter().enumerate() {
        history
            .append(a, joined(key, &format!("m{index}")))
            .unwrap();
    }
    let mut lamport = 100;
    'fill: for author in keys.iter().chain([a]) {
        for target in keys {
            for field in [
                Field::Cap(1),
                Field::Priority(1),
                Field::Enabled(true),
                Field::Description("x".into()),
                Field::Name("n".into()),
            ] {
                if history.entries.len() >= SOFT_ENTRIES {
                    break 'fill;
                }
                lamport += 1;
                history.entries.push(set(author, lamport, target, field));
            }
        }
    }
    history
}

#[test]
fn leave_succeeds_on_a_log_full_of_machine_set_entries() {
    let a = SecretKey::generate();
    let keys: Vec<_> = (0..12).map(|_| SecretKey::generate()).collect();
    let mut history = full_log(&a, &keys);
    assert_eq!(history.entries.len(), SOFT_ENTRIES);
    // Sync cannot fill the log past the reserve, and a new Joined is refused.
    assert!(
        history
            .append(&a, joined(&SecretKey::generate(), "z"))
            .is_err()
    );
    history.append(&a, left(keys[3].public())).unwrap();
    history.append(&a, left(a.public())).unwrap();
    assert!(!members_of(&history).contains(&keys[3].public()));
}

#[test]
fn a_superseded_machine_set_is_dropped_and_cannot_return() {
    let (a, b) = (SecretKey::generate(), SecretKey::generate());
    let mut history = mesh_with_b(&a, &b);
    let old = set(&a, 10, &b, Field::Cap(1));
    let new = set(&a, 11, &b, Field::Cap(2));
    history.merge(vec![old.clone()]).unwrap();
    history.merge(vec![new]).unwrap();
    assert_eq!(history.entries.len(), 4);
    assert!(!history.merge(vec![old]).unwrap());
    assert_eq!(
        history.replay().unwrap().fields[&(b.public(), "cap")],
        Field::Cap(2)
    );
}

#[test]
fn a_failed_vouch_does_not_mutate_the_history() {
    let (a, f) = (SecretKey::generate(), SecretKey::generate());
    let mut history = mesh_with_b(&a, &SecretKey::generate());
    let before = history.entries.len();
    let mut foreign = History::new(f.public());
    foreign.append(&f, joined(&f, "f")).unwrap();
    // A foreign entry with a bad signature fails inside merge, after Merge entries exist.
    let mut bad = foreign.entries[0].clone();
    bad.data.lamport = 2;
    foreign.entries = vec![bad];
    assert!(history.vouch(&a, foreign).is_err());
    assert_eq!(history.entries.len(), before);
}

#[test]
fn concurrent_mutual_revocation_is_decided_by_the_total_order() {
    let (a, b) = (SecretKey::generate(), SecretKey::generate());
    let base = mesh_with_b(&a, &b);
    let mut by_a = base.clone();
    let of_b: Vec<String> = by_a
        .entries
        .iter()
        .filter(|e| e.data.author == b.public())
        .map(id_of)
        .collect();
    by_a.entries.push(left_listing(&a, 9, &b, of_b));
    // b signs a revocation of a that lists nothing, at a lower Lamport than a's. The
    // Left that comes first in the total order wins, whoever signed it.
    let seen: Vec<String> = by_a
        .entries
        .iter()
        .filter(|e| e.data.author == a.public() && !e.is_left())
        .map(id_of)
        .collect();
    let forged = left_listing(&b, 3, &a, seen);
    let mut entries = by_a.entries.clone();
    entries.push(forged);
    // b's forged Left comes first, so a's own Left is the entry its snapshot bars. This is
    // the compromised-member case, which the log does not defend against: it only has to
    // end the same way on every replica.
    let barred = entries[entries.len() - 2].clone();
    assert_converges(&a, &entries, &[&barred]);
    let replica = delivered(&a, &entries, 9, 2);
    assert_eq!(members_of(&replica), [b.public()]);
}

/// A replica that receives `entries` in a shuffled order and in batches of `batch`, and
/// then gets them again until nothing changes, as sync would resend what it dropped
/// because the Machine that introduced the author had not arrived yet.
fn delivered(root: &SecretKey, entries: &[Signed], seed: u64, batch: usize) -> History {
    let mut shuffled = entries.to_vec();
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for index in (1..shuffled.len()).rev() {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        shuffled.swap(index, (state >> 33) as usize % (index + 1));
    }
    let mut replica = History::new(root.public());
    for _ in 0..20 {
        let start = replica.digest().unwrap();
        for chunk in shuffled.chunks(batch) {
            replica.merge(chunk.to_vec()).unwrap();
        }
        if replica.digest().unwrap() == start {
            return replica;
        }
    }
    panic!(
        "delivery did not settle: seed {seed} batch {batch} of {}",
        entries.len()
    );
}

/// Every delivery of `entries` ends with the same stored set, which is `entries` less the
/// `dropped` ones, and the same accepted state.
fn assert_converges(root: &SecretKey, entries: &[Signed], dropped: &[&Signed]) -> History {
    converges(root, entries, Some(dropped))
}

/// `assert_converges`, with `dropped` unknown when it depends on how keys sort.
fn converges(root: &SecretKey, entries: &[Signed], dropped: Option<&[&Signed]>) -> History {
    let reference = delivered(root, entries, 0, entries.len());
    if let Some(dropped) = dropped {
        let expected: BTreeSet<Id> = entries
            .iter()
            .filter(|entry| {
                !dropped
                    .iter()
                    .any(|gone| gone.id().unwrap() == entry.id().unwrap())
            })
            .map(|entry| entry.id().unwrap())
            .collect();
        assert_eq!(reference.ids().unwrap(), expected);
    }
    let view = reference.replay().unwrap();
    let digest = reference.digest().unwrap();
    for (seed, batch) in [(1, 1), (2, 1), (3, 2), (4, 3), (5, 7), (6, 16), (7, 1000)] {
        let replica = delivered(root, entries, seed, batch);
        assert_eq!(
            replica.digest().unwrap(),
            digest,
            "seed {seed} batch {batch}"
        );
        let other = replica.replay().unwrap();
        assert_eq!(
            other.members.keys().collect::<Vec<_>>(),
            view.members.keys().collect::<Vec<_>>()
        );
        assert_eq!(other.rejected, view.rejected);
        assert_eq!(other.fields, view.fields);
    }
    reference
}

#[test]
fn replicas_converge_by_union_whatever_the_batches_and_order() {
    let (a, b, d, x) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let base = mesh_with_b(&a, &b);
    // The backdated trace: a revoked member signs a Left of its revoker below the revocation.
    let mut trace = base.clone();
    trace.append(&a, left(b.public())).unwrap();
    let saw = known_of(&trace, &a);
    trace.entries.push(left_listing(&b, 3, &a, saw));
    // b's Left comes first, so a's own Left of b is the entry its snapshot bars.
    let barred = trace.entries[base.entries.len()].clone();
    assert_converges(&a, &trace.entries, &[&barred]);
    // Concurrent revocation of each other, neither listing the other.
    let mut concurrent = base.clone();
    let of_a = known_of(&concurrent, &a);
    concurrent.entries.push(left_listing(&a, 7, &b, vec![]));
    concurrent.entries.push(left_listing(&b, 7, &a, of_a));
    let reference = converges(&a, &concurrent.entries, None);
    assert!(reference.ids().unwrap().len() < concurrent.entries.len());
    // Retaliation: b signs a Left of a that lists a's revocation.
    let mut retaliation = base.clone();
    retaliation.append(&a, left(b.public())).unwrap();
    let seen = id_of(retaliation.entries.last().unwrap());
    retaliation
        .entries
        .push(left_listing(&b, 3, &a, vec![seen]));
    let retaliating = retaliation.entries.last().unwrap().clone();
    assert_converges(&a, &retaliation.entries, &[&retaliating]);
    // A Left by a Machine nobody introduced, vouched for by a Merge that cannot count.
    let mut stranger = base.clone();
    let foreign = left_listing(&d, 3, &b, vec![]);
    let merge = Signed::signed_by(
        &b,
        10,
        Body::Merge {
            entries: vec![id_of(&foreign)],
        },
    )
    .unwrap();
    stranger.entries.extend([foreign, merge]);
    assert_converges(&a, &stranger.entries, &[]);
    // A chain where each vouched Machine vouches for the next.
    assert_converges(&a, &vouch_chain(&a, &b, &x, 8).0, &[]);
    // The entry that one replica rejects and another has not met: s revokes x before x
    // signs `late`, and r lists `late` in a Left that x answers.
    let (r, s) = (SecretKey::generate(), SecretKey::generate());
    let mut listed = mesh_with_b(&a, &x);
    listed.append(&a, joined(&r, "r")).unwrap();
    listed.append(&a, joined(&s, "s")).unwrap();
    let late = set(&x, 1_000, &x, Field::Cap(4));
    listed.entries.extend([
        left_listing(&s, 5, &x, vec![]),
        left_listing(&r, 20, &x, vec![id_of(&late)]),
        left_listing(&x, 500, &r, vec![]),
        late.clone(),
    ]);
    let answer = listed.entries[listed.entries.len() - 2].clone();
    assert_converges(&a, &listed.entries, &[&answer]);
    assert!(
        delivered(&a, &listed.entries, 1, 1)
            .ids()
            .unwrap()
            .contains(&late.id().unwrap())
    );
    // A member-cap rejection: the 65th Joined is stored but never accepted.
    let mut crowded = History::new(a.public());
    crowded.append(&a, joined(&a, "a")).unwrap();
    for index in 1..=MAX_MEMBERS {
        crowded
            .append(&a, joined(&SecretKey::generate(), &format!("m{index}")))
            .unwrap_or(());
    }
    let extra = Signed::new(&a, 900, joined(&SecretKey::generate(), "extra")).unwrap();
    crowded.entries.push(extra.clone());
    assert_converges(&a, &crowded.entries, &[]);
    let replica = delivered(&a, &crowded.entries, 3, 5);
    assert_eq!(members_of(&replica).len(), MAX_MEMBERS);
    assert!(
        replica
            .replay()
            .unwrap()
            .rejected
            .contains_key(&extra.id().unwrap())
    );
}

/// `b` vouches for `depth` sybils, each of which vouches for the next. The `Joined` entries
/// are signed by `author`, who is not a member.
fn vouch_chain(
    a: &SecretKey,
    b: &SecretKey,
    author: &SecretKey,
    depth: usize,
) -> (Vec<Signed>, Vec<SecretKey>) {
    let mut history = mesh_with_b(a, b);
    let sybils: Vec<_> = (0..depth).map(|_| SecretKey::generate()).collect();
    let mut previous = b.clone();
    for (index, sybil) in sybils.iter().enumerate() {
        let joined = Signed::signed_by(author, 5, joined(sybil, &format!("s{index}"))).unwrap();
        let merge = Signed::signed_by(
            &previous,
            100 + index as u64,
            Body::Merge {
                entries: vec![id_of(&joined)],
            },
        )
        .unwrap();
        history.entries.extend([joined, merge]);
        previous = sybil.clone();
    }
    (history.entries, sybils)
}

#[test]
fn a_deep_vouch_chain_does_not_wedge_later_merges() {
    let (a, b, x) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let (entries, sybils) = vouch_chain(&a, &b, &x, 60);
    let mut history = History::new(a.public());
    assert!(history.merge(entries).unwrap());
    assert_eq!(members_of(&history).len(), 2 + sybils.len());
    let view = history.replay().unwrap();
    assert!(view.passes <= 3, "{} passes", view.passes);
    // A later honest revocation still lands.
    history.append(&a, left(b.public())).unwrap();
    let view = history.replay().unwrap();
    assert!(!view.members.contains_key(&b.public()));
    assert!(view.passes <= 3, "{} passes", view.passes);
    assert!(
        history
            .merge(vec![left_listing(&a, 900, &sybils[0], vec![])])
            .unwrap()
    );
}

#[test]
fn only_a_left_may_sit_at_the_top_lamport_and_it_sorts_last() {
    let (a, y, w) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut r = SecretKey::generate();
    while r.public() >= y.public() {
        r = SecretKey::generate();
    }
    let x = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    for (key, name) in [(&y, "y"), (&r, "r"), (&x, "x"), (&w, "w")] {
        history.append(&a, joined(key, name)).unwrap();
    }
    // y's Joined of x sits at MAX - 1, and r's key sorts before y's.
    let readd = Signed::signed_by(&y, MAX_LAMPORT - 1, joined(&x, "x")).unwrap();
    assert!(history.merge(vec![readd]).unwrap());
    let top = left_listing(&r, MAX_LAMPORT, &x, vec![]);
    // A second Left at the same Lamport, from another author, ties with the first.
    let tie = left_listing(&y, MAX_LAMPORT, &w, vec![]);
    assert!(history.merge(vec![top, tie]).unwrap());
    let members = members_of(&history);
    assert!(!members.contains(&x.public()));
    assert!(!members.contains(&w.public()));
    // Appends keep working at the cap.
    history.append(&a, left(y.public())).unwrap();
}

#[test]
fn one_author_may_spend_only_32_kib_on_left_entries() {
    let a = SecretKey::generate();
    let keys: Vec<_> = (0..9).map(|_| SecretKey::generate()).collect();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    for (index, key) in keys.iter().enumerate() {
        history
            .append(&a, joined(key, &format!("m{index}")))
            .unwrap();
    }
    let f = &keys[0];
    let known: Vec<String> = (0..MAX_KNOWN as u64)
        .map(|n| data_encoding::BASE32_NOPAD.encode(&[(n % 251) as u8 + 1; 32]))
        .collect();
    let floods: Vec<Signed> = keys[1..]
        .iter()
        .enumerate()
        .map(|(index, target)| left_listing(f, 50 + index as u64, target, known.clone()))
        .collect();
    let size = serde_json::to_vec(&floods[0]).unwrap().len();
    let mut stored = history.clone();
    stored.entries.extend(floods.clone());
    let view = stored.replay().unwrap();
    let accepted = floods
        .iter()
        .filter(|entry| !view.rejected.contains_key(&entry.id().unwrap()))
        .count();
    assert!(accepted >= 1 && accepted < floods.len(), "{accepted}");
    assert!(
        accepted * size <= MAX_LEFT_TOTAL_BYTES + accepted * 64,
        "{accepted}"
    );
    assert!(
        (accepted + 1) * (size - 64) > MAX_LEFT_TOTAL_BYTES,
        "{accepted}"
    );
}

#[test]
fn active_members_are_capped_on_every_replica() {
    let a = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    for index in 1..MAX_MEMBERS {
        history
            .append(&a, joined(&SecretKey::generate(), &format!("m{index}")))
            .unwrap();
    }
    assert_eq!(members_of(&history).len(), MAX_MEMBERS);
    let extra = SecretKey::generate();
    assert!(history.append(&a, joined(&extra, "extra")).is_err());
    // A replica that is handed the entry anyway never activates the 65th member.
    let signed = Signed::new(&a, history.next_lamport(false), joined(&extra, "extra")).unwrap();
    let mut stored = history.clone();
    stored.entries.push(signed.clone());
    assert_eq!(members_of(&stored).len(), MAX_MEMBERS);
    merge_kept_rejected(&mut history, signed);
    // Leaving frees a slot.
    let first = history
        .replay()
        .unwrap()
        .members
        .keys()
        .nth(1)
        .copied()
        .unwrap();
    history.append(&a, left(first)).unwrap();
    history.append(&a, joined(&extra, "extra")).unwrap();
}

fn id_of(entry: &Signed) -> String {
    data_encoding::BASE32_NOPAD.encode(&entry.id().unwrap())
}

fn left_listing(key: &SecretKey, lamport: u64, target: &SecretKey, known: Vec<String>) -> Signed {
    Signed::signed_by(
        key,
        lamport,
        Body::Left {
            endpoint_id: target.public(),
            known,
        },
    )
    .unwrap()
}

#[test]
fn a_revoked_earlier_joiner_cannot_retaliate_against_its_revoker() {
    let (a, x, r) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    history.append(&a, joined(&x, "x")).unwrap();
    history.append(&a, joined(&r, "r")).unwrap();
    history.append(&r, left(x.public())).unwrap();
    let revocation = history.entries.last().unwrap().clone();
    // x has seen r's revocation and signs a Left of r anyway, with a low Lamport.
    let retaliation = left_listing(&x, 4, &r, vec![id_of(&revocation)]);
    let mut stored = history.clone();
    stored.entries.push(retaliation.clone());
    assert_eq!(members_of(&stored).len(), 2);
    assert!(members_of(&stored).contains(&r.public()));
    assert!(!members_of(&stored).contains(&x.public()));
    merge_rejected(&mut history, retaliation.clone());
    // The other delivery order gives the same answer.
    let mut other = History::new(a.public());
    other.entries = vec![retaliation];
    other.entries.extend(history.entries.clone());
    assert!(members_of(&other).contains(&r.public()));
    assert!(!members_of(&other).contains(&x.public()));
}

#[test]
fn a_saturated_log_cannot_undo_a_revocation_through_a_lamport_tie() {
    let (a, y) = (SecretKey::generate(), SecretKey::generate());
    let mut r = SecretKey::generate();
    // The revoker's key sorts before the other member's, so at equal Lamport its Left
    // used to be replayed first.
    while r.public() >= y.public() {
        r = SecretKey::generate();
    }
    let x = SecretKey::generate();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    history.append(&a, joined(&y, "y")).unwrap();
    history.append(&a, joined(&r, "r")).unwrap();
    history.append(&a, joined(&x, "x")).unwrap();
    let readd = Signed::signed_by(&y, MAX_LAMPORT, joined(&x, "x")).unwrap();
    let _ = history.merge(vec![readd.clone()]);
    history.append(&r, left(x.public())).unwrap();
    assert!(!members_of(&history).contains(&x.public()));
    let mut stored = history.clone();
    stored.entries.push(readd);
    assert!(!members_of(&stored).contains(&x.public()));
}

#[test]
fn a_newer_own_setting_never_loses_to_an_older_one_at_the_lamport_cap() {
    let (a, b) = (SecretKey::generate(), SecretKey::generate());
    let mut history = mesh_with_b(&a, &b);
    let old = set(&a, MAX_LAMPORT - 1, &b, Field::Cap(1));
    let _ = history.merge(vec![old]);
    // A newer own entry could not outrank the older one, so it is refused.
    assert!(
        history
            .append(
                &a,
                Body::MachineSet {
                    endpoint_id: b.public(),
                    field: Field::Cap(2),
                },
            )
            .is_err()
    );
}

#[test]
fn one_left_per_author_and_target_and_only_for_members() {
    let a = SecretKey::generate();
    // Targets must be members, and a second Left for the same pair is ignored.
    let (c, d) = (SecretKey::generate(), SecretKey::generate());
    let mut history = mesh_with_b(&a, &c);
    history.append(&a, joined(&d, "d")).unwrap();
    let first = left_listing(&c, 9, &d, vec![]);
    let second = left_listing(&c, 10, &d, vec![id_of(&first)]);
    let mut stored = history.clone();
    stored.entries.extend([first, second.clone()]);
    assert!(
        stored
            .replay()
            .unwrap()
            .rejected
            .contains_key(&second.id().unwrap())
    );
}

#[test]
fn a_batch_that_overflows_the_log_still_lands_its_left_entry() {
    let a = SecretKey::generate();
    let keys: Vec<_> = (0..12).map(|_| SecretKey::generate()).collect();
    let mut history = full_log(&a, &keys);
    history.entries.truncate(SOFT_ENTRIES - 100);
    let mut incoming = Vec::new();
    for (index, target) in keys.iter().enumerate() {
        for field in [Field::Cap(2), Field::Priority(2), Field::Enabled(false)] {
            incoming.push(set(
                &keys[(index + 1) % 12],
                5_000 + incoming.len() as u64,
                target,
                field,
            ));
        }
    }
    for target in keys.iter().take(4) {
        for field in [Field::Description("y".into()), Field::Name("m".into())] {
            incoming.push(set(&keys[11], 6_000 + incoming.len() as u64, target, field));
        }
    }
    // More than fits under the soft limit, with the revocation last in the batch.
    for author in &keys {
        for target in &keys {
            for field in [Field::Cap(9), Field::Description("z".into())] {
                incoming.push(set(author, 7_000 + incoming.len() as u64, target, field));
            }
        }
    }
    incoming.push(Signed::signed_by(&a, 9_000, left(keys[0].public())).unwrap());
    assert!(history.merge(incoming).unwrap());
    assert!(!members_of(&history).contains(&keys[0].public()));
}

#[test]
fn a_vouched_left_cannot_make_the_replay_oscillate() {
    let (a, b, d) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut history = mesh_with_b(&a, &b);
    let foreign_left = left_listing(&d, 3, &b, vec![]);
    let merge = Signed::signed_by(
        &b,
        10,
        Body::Merge {
            entries: vec![id_of(&foreign_left)],
        },
    )
    .unwrap();
    history.entries.extend([foreign_left, merge]);
    let view = history.replay().unwrap();
    assert!(view.passes <= 4, "{} passes", view.passes);
    assert!(view.members.contains_key(&b.public()));
    let mut reversed = history.clone();
    reversed.entries.reverse();
    let other = reversed.replay().unwrap();
    assert_eq!(
        view.members.keys().collect::<Vec<_>>(),
        other.members.keys().collect::<Vec<_>>()
    );
    assert_eq!(view.rejected, other.rejected);
}

/// Delivers `entry` to `history`: it is not stored, because its author was revoked or was
/// never introduced.
fn merge_rejected(history: &mut History, entry: Signed) {
    let id = entry.id().unwrap();
    history.merge(vec![entry]).unwrap();
    assert!(!history.ids().unwrap().contains(&id));
}

/// Ids of `author`'s entries other than `Left`s, as a revoker that saw them would list them.
fn known_of(history: &History, author: &SecretKey) -> Vec<String> {
    history
        .entries
        .iter()
        .filter(|entry| entry.data.author == author.public() && !entry.is_left())
        .map(id_of)
        .collect()
}

/// Delivers `entry` to `history`: it is stored, but replay rejects it.
fn merge_kept_rejected(history: &mut History, entry: Signed) {
    let id = entry.id().unwrap();
    history.merge(vec![entry]).unwrap();
    assert!(history.replay().unwrap().rejected.contains_key(&id));
}

#[test]
fn a_superseded_setting_is_dropped_the_same_way_on_every_replica() {
    let (a, b) = (SecretKey::generate(), SecretKey::generate());
    let mut entries = mesh_with_b(&a, &b).entries;
    let older: Vec<Signed> = (1..=3)
        .map(|n| set(&a, 10 + n, &b, Field::Cap(n as u32)))
        .collect();
    entries.extend(older.clone());
    let kept = assert_converges(&a, &entries, &[&older[0], &older[1]]);
    assert_eq!(
        kept.replay().unwrap().fields[&(b.public(), "cap")],
        Field::Cap(3)
    );
}

/// Two replicas that each hold part of the log reach the same set by exchanging what the
/// other lacks, as sync does.
fn sync(x: &mut History, y: &mut History) {
    for _ in 0..10 {
        let to_x = y.missing_from(&x.entry_ids().unwrap()).unwrap();
        let to_y = x.missing_from(&y.entry_ids().unwrap()).unwrap();
        let moved = x.merge(to_x).unwrap() | y.merge(to_y).unwrap();
        if !moved {
            return;
        }
    }
    panic!("sync did not settle");
}

#[test]
fn partial_replicas_converge_by_syncing_what_the_other_lacks() {
    let (a, b, x, r) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut log = mesh_with_b(&a, &x);
    log.append(&a, joined(&b, "b")).unwrap();
    log.append(&a, joined(&r, "r")).unwrap();
    let common = log.entries.len();
    // x sets b's cap, is revoked with that setting listed, and then signs more.
    let listed = set(&x, 20, &b, Field::Cap(1));
    let newer = set(&x, 21, &b, Field::Cap(5));
    let revoke = left_listing(&a, 40, &x, vec![id_of(&listed)]);
    let after = set(&x, 50, &r, Field::Cap(9));
    let sybil = Signed::new(&x, 51, joined(&SecretKey::generate(), "sybil")).unwrap();
    let by_b = set(&b, 60, &r, Field::Cap(3));
    log.entries
        .extend([listed.clone(), newer, revoke, after, sybil, by_b]);
    let reference = delivered(&a, &log.entries, 0, log.entries.len());
    assert!(reference.ids().unwrap().contains(&listed.id().unwrap()));
    assert_eq!(reference.entries.len(), common + 3);
    for split in common..=log.entries.len() {
        // One replica saw the beginning, the other the end plus the common start.
        let mut first = History::new(a.public());
        first.merge(log.entries[..split].to_vec()).unwrap();
        let mut second = History::new(a.public());
        second.merge(log.entries[..common].to_vec()).unwrap();
        // The revoker holds what its revocation lists.
        second.merge(vec![listed.clone()]).unwrap();
        second.merge(log.entries[split..].to_vec()).unwrap();
        sync(&mut first, &mut second);
        assert_eq!(first.ids().unwrap(), second.ids().unwrap(), "split {split}");
        assert_eq!(
            first.ids().unwrap(),
            reference.ids().unwrap(),
            "split {split}"
        );
    }
}

#[test]
fn a_removed_members_later_setting_cannot_supersede_a_listed_one() {
    let (a, m, x) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut base = History::new(a.public());
    for (key, name) in [(&a, "a"), (&m, "m"), (&x, "x")] {
        base.append(&a, joined(key, name)).unwrap();
    }
    let m1 = set(&m, 5, &x, Field::Cap(1));
    let revoke = left_listing(&a, 8, &m, vec![id_of(&m1)]);
    let m2 = set(&m, 9, &x, Field::Cap(9));
    // A lagging replica sees both settings before the revocation, so it compacts m1.
    let mut lagging = base.clone();
    lagging.merge(vec![m1.clone(), m2.clone()]).unwrap();
    assert!(!lagging.ids().unwrap().contains(&m1.id().unwrap()));
    lagging.merge(vec![revoke.clone()]).unwrap();
    assert!(!lagging.ids().unwrap().contains(&m2.id().unwrap()));
    // The revoker never accepts m2 at all.
    let mut revoker = base.clone();
    revoker.merge(vec![m1.clone(), revoke]).unwrap();
    revoker.merge(vec![m2.clone()]).unwrap();
    assert!(!revoker.ids().unwrap().contains(&m2.id().unwrap()));
    // Syncing brings m1 back, and every replica ends with the same set.
    sync(&mut lagging, &mut revoker);
    assert_eq!(lagging.ids().unwrap(), revoker.ids().unwrap());
    assert!(lagging.ids().unwrap().contains(&m1.id().unwrap()));
    assert_eq!(
        lagging.replay().unwrap().fields[&(x.public(), "cap")],
        Field::Cap(1)
    );
}

#[test]
fn a_removed_members_flood_is_pruned_everywhere_and_joins_still_work() {
    let (a, r) = (SecretKey::generate(), SecretKey::generate());
    let mut base = History::new(a.public());
    for (key, name) in [(&a, "a"), (&r, "r")] {
        base.append(&a, joined(key, name)).unwrap();
    }
    // r signs sybil Joined entries, the sybils sign more, and r sets unlisted fields.
    let sybils: Vec<SecretKey> = (0..110).map(|_| SecretKey::generate()).collect();
    let mut flood = Vec::new();
    for (index, sybil) in sybils.iter().enumerate() {
        let lamport = 10 + index as u64;
        flood.push(Signed::new(&r, lamport, joined(sybil, "s")).unwrap());
        flood.push(Signed::new(sybil, lamport, joined(&SecretKey::generate(), "t")).unwrap());
        flood.push(set(&r, lamport, sybil, Field::Cap(2)));
        flood.push(set(sybil, lamport, sybil, Field::Priority(2)));
    }
    assert!(flood.len() >= 440);
    let revoke = left_listing(&a, 1_000, &r, vec![]);
    // One replica took the flood while r was still a member, another hears of the
    // revocation first, a third gets the revocation in the same batch.
    let mut early = base.clone();
    for chunk in flood.chunks(100) {
        early.merge(chunk.to_vec()).unwrap();
    }
    assert!(early.entries.len() > 400);
    early.merge(vec![revoke.clone()]).unwrap();
    let mut late = base.clone();
    late.merge(vec![revoke.clone()]).unwrap();
    for chunk in flood.chunks(100) {
        late.merge(chunk.to_vec()).unwrap();
    }
    let mut batch = base.clone();
    let mut together = flood.clone();
    together.push(revoke);
    together.truncate(MAX_ENTRIES);
    batch.merge(together).unwrap();
    for replica in [&early, &late, &batch] {
        assert_eq!(replica.entries.len(), base.entries.len() + 1);
        assert_eq!(replica.ids().unwrap(), early.ids().unwrap());
    }
    // The budget is free again: a new machine can join.
    early
        .append(&a, joined(&SecretKey::generate(), "new"))
        .unwrap();
    assert_eq!(members_of(&early).len(), 2);
}

/// A removed member's backdated `Left` of a bystander, sorted before the revocation that
/// removed it: the revocation bars it, so it must bar nothing.
#[test]
fn a_barred_left_bars_nothing() {
    let (a, r, q, z) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut log = History::new(a.public());
    for (key, name) in [(&a, "a"), (&r, "r"), (&q, "q")] {
        log.append(&a, joined(key, name)).unwrap();
    }
    // q sets a field and introduces z, both between its own join and the backdated Left.
    let q_set = set(&q, 5, &q, Field::Cap(7));
    let q_intro = Signed::new(&q, 6, joined(&z, "z")).unwrap();
    let left_r = left_listing(&r, 10, &q, vec![]);
    let left_a = left_listing(&a, 20, &r, vec![]);
    let entries: Vec<Signed> = log
        .entries
        .iter()
        .cloned()
        .chain([
            q_set.clone(),
            q_intro.clone(),
            left_r.clone(),
            left_a.clone(),
        ])
        .collect();
    // However the entries arrive, q and z stay and the backdated Left does not.
    let reference = assert_converges(&a, &entries, &[&left_r]);
    let view = reference.replay().unwrap();
    assert!(view.members.contains_key(&q.public()));
    assert!(view.members.contains_key(&z.public()));
    assert!(!view.members.contains_key(&r.public()));
    assert_eq!(view.fields[&(q.public(), "cap")], Field::Cap(7));
    // The orders that matter, delivered in full and then synced.
    let base = log.entries.clone();
    for order in [
        vec![vec![left_a.clone()], vec![left_r.clone()]],
        vec![vec![left_r.clone()], vec![left_a.clone()]],
        vec![vec![left_r.clone(), left_a.clone()]],
        vec![vec![left_a.clone(), left_r.clone()]],
    ] {
        let mut replica = History::new(a.public());
        replica.merge(base.clone()).unwrap();
        replica.merge(vec![q_set.clone(), q_intro.clone()]).unwrap();
        for batch in order {
            replica.merge(batch).unwrap();
        }
        let mut peer = delivered(&a, &entries, 3, 2);
        sync(&mut replica, &mut peer);
        assert_eq!(replica.ids().unwrap(), reference.ids().unwrap());
        assert_eq!(peer.ids().unwrap(), reference.ids().unwrap());
    }
}

/// The backdated `Left` of a removed member bars a bystander's honest `Left` for a pass.
/// Only the backdated one is banned: the honest one is evaluated again and counts.
#[test]
fn a_barred_left_does_not_take_the_honest_left_it_barred_with_it() {
    let (a, q, p, r) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut log = History::new(a.public());
    for (key, name) in [(&a, "a"), (&q, "q"), (&p, "p"), (&r, "r")] {
        log.append(&a, joined(key, name)).unwrap();
    }
    let honest = left_listing(&q, 5, &p, vec![]);
    let backdated = left_listing(&r, 10, &q, vec![]);
    let revoke = left_listing(&a, 20, &r, vec![]);
    let entries: Vec<Signed> = log
        .entries
        .iter()
        .cloned()
        .chain([honest.clone(), backdated.clone(), revoke.clone()])
        .collect();
    // Replaying the entries as they are, before anything is pruned from storage.
    let raw = History {
        root: a.public(),
        entries: entries.clone(),
    };
    let raw_view = raw.replay().unwrap();
    assert!(!raw_view.members.contains_key(&p.public()));
    assert!(raw_view.members.contains_key(&q.public()));
    assert!(!raw_view.rejected.contains_key(&honest.id().unwrap()));
    assert!(raw_view.rejected.contains_key(&backdated.id().unwrap()));
    let reference = assert_converges(&a, &entries, &[&backdated]);
    let view = reference.replay().unwrap();
    assert_eq!(view.members.len(), 2);
    assert!(view.members.contains_key(&a.public()));
    assert!(view.members.contains_key(&q.public()));
    assert!(!view.rejected.contains_key(&honest.id().unwrap()));
    for order in [
        vec![
            vec![revoke.clone()],
            vec![backdated.clone()],
            vec![honest.clone()],
        ],
        vec![
            vec![backdated.clone()],
            vec![honest.clone()],
            vec![revoke.clone()],
        ],
        vec![vec![honest.clone(), backdated.clone(), revoke.clone()]],
        vec![
            vec![revoke.clone(), backdated.clone()],
            vec![honest.clone()],
        ],
    ] {
        let mut replica = History::new(a.public());
        replica.merge(log.entries.clone()).unwrap();
        for batch in order {
            replica.merge(batch).unwrap();
        }
        let mut peer = delivered(&a, &entries, 5, 2);
        sync(&mut replica, &mut peer);
        assert_eq!(replica.ids().unwrap(), reference.ids().unwrap());
        assert_eq!(members_of(&replica), members_of(&reference));
    }
}

/// A sockpuppet: removed member S backdates the introduction of R, and R then signs a
/// `Left` of the honest Q that bars Q's own `Left` of P. The revocation of S bars the
/// introduction, which leaves R a non-member and its `Left` rejected without being barred
/// itself, so a raw replay keeps what that `Left` barred. The merge pruner drops the
/// introduction and then R's `Left`, so the stored set is right.
#[test]
fn a_sockpuppet_left_is_pruned_with_its_introduction() {
    let (a, s, q, p, r) = (
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
        SecretKey::generate(),
    );
    let mut log = History::new(a.public());
    for (key, name) in [(&a, "a"), (&s, "s"), (&q, "q"), (&p, "p")] {
        log.append(&a, joined(key, name)).unwrap();
    }
    let intro = Signed::new(&s, 3, joined(&r, "r")).unwrap();
    let honest = left_listing(&q, 5, &p, vec![]);
    let puppet = left_listing(&r, 10, &q, vec![]);
    let revoke = left_listing(&a, 20, &s, vec![]);
    let entries: Vec<Signed> = log
        .entries
        .iter()
        .cloned()
        .chain([intro.clone(), honest.clone(), puppet.clone(), revoke])
        .collect();
    // The limitation: replayed as it stands, the unpruned set loses the honest `Left`.
    let raw = History {
        root: a.public(),
        entries: entries.clone(),
    };
    let raw_view = raw.replay().unwrap();
    assert!(raw_view.rejected.contains_key(&honest.id().unwrap()));
    assert!(raw_view.members.contains_key(&p.public()));
    // The stored set drops the introduction and the `Left` it made possible.
    let stored = assert_converges(&a, &entries, &[&intro, &puppet]);
    let view = stored.replay().unwrap();
    assert!(!view.rejected.contains_key(&honest.id().unwrap()));
    assert!(!view.members.contains_key(&p.public()));
    assert!(view.members.contains_key(&q.public()));
    assert!(!view.members.contains_key(&s.public()));
    assert!(!view.members.contains_key(&r.public()));
}

/// Two removed members each backdate a `Left` that bars a different honest `Left`. Both
/// are banned and the honest entries count.
#[test]
fn chained_backdated_lefts_are_banned_together() {
    let keys: Vec<SecretKey> = (0..7).map(|_| SecretKey::generate()).collect();
    let [a, q, p, q2, p2, r1, r2] = keys.as_slice() else {
        unreachable!()
    };
    let mut log = History::new(a.public());
    for (index, key) in keys.iter().enumerate() {
        log.append(a, joined(key, &format!("m{index}"))).unwrap();
    }
    let honest = left_listing(q, 8, p, vec![]);
    let honest2 = left_listing(q2, 9, p2, vec![]);
    let backdated = left_listing(r1, 10, q, vec![]);
    let backdated2 = left_listing(r2, 11, q2, vec![]);
    let revoke = left_listing(a, 20, r1, vec![]);
    let revoke2 = left_listing(a, 21, r2, vec![]);
    let entries: Vec<Signed> = log
        .entries
        .iter()
        .cloned()
        .chain([
            honest.clone(),
            honest2.clone(),
            backdated.clone(),
            backdated2.clone(),
            revoke,
            revoke2,
        ])
        .collect();
    let raw = History {
        root: a.public(),
        entries: entries.clone(),
    };
    let raw_view = raw.replay().unwrap();
    for gone in [p, p2, r1, r2] {
        assert!(!raw_view.members.contains_key(&gone.public()));
    }
    for stays in [a, q, q2] {
        assert!(raw_view.members.contains_key(&stays.public()));
    }
    assert!(raw_view.rejected.contains_key(&backdated.id().unwrap()));
    assert!(raw_view.rejected.contains_key(&backdated2.id().unwrap()));
    assert!(!raw_view.rejected.contains_key(&honest.id().unwrap()));
    assert!(!raw_view.rejected.contains_key(&honest2.id().unwrap()));
    assert_converges(a, &entries, &[&backdated, &backdated2]);
}

#[test]
fn account_fields_resolve_independently_of_delivery_and_reject_unfenced_epochs() {
    let a = SecretKey::generate();
    let b = SecretKey::generate();
    let name = "codex-shared".to_owned();
    let mut history = History::new(a.public());
    history.append(&a, joined(&a, "a")).unwrap();
    history.append(&a, joined(&b, "b")).unwrap();
    let holder = |endpoint_id, epoch| Body::Holder {
        name: name.clone(),
        endpoint_id,
        epoch,
    };
    history.append(&a, holder(a.public(), 1)).unwrap();
    for (signer, endpoint, epoch) in [(&a, b.public(), 1), (&b, b.public(), 2)] {
        let entry = Signed::new(signer, 4, holder(endpoint, epoch)).unwrap();
        assert!(history.merge(vec![entry]).is_err());
    }
    let account =
        so_core::AccountFile::new(&name, so_core::Harness::Codex, "~/.codex-shared", "codex")
            .unwrap();
    let store = so_store::Store::open_in_memory().unwrap();
    history
        .append(
            &a,
            Body::AccountSet {
                name: name.clone(),
                fields: AccountChanges::initial(&account, &store).unwrap(),
            },
        )
        .unwrap();
    let field = |key: &SecretKey, lamport, fields| {
        Signed::new(
            key,
            lamport,
            Body::AccountSet {
                name: name.clone(),
                fields,
            },
        )
        .unwrap()
    };
    let left_cap = field(
        &a,
        5,
        AccountChanges {
            cap: Some(3),
            ..Default::default()
        },
    );
    let right_cap = field(
        &b,
        5,
        AccountChanges {
            cap: Some(4),
            ..Default::default()
        },
    );
    let priority = field(
        &a,
        6,
        AccountChanges {
            priority: Some(-2),
            ..Default::default()
        },
    );
    let mut reverse = history.clone();
    history
        .merge(vec![left_cap.clone(), right_cap.clone(), priority.clone()])
        .unwrap();
    reverse.merge(vec![priority, right_cap, left_cap]).unwrap();
    for result in [history, reverse] {
        let view = result.verified_view().unwrap();
        let shared = &view.accounts[&name];
        assert_eq!(shared.holder(), Some(a.public()));
        let projected = shared.project(&view, b.public(), &name).unwrap();
        assert_eq!(projected.cap, if a.public() > b.public() { 3 } else { 4 });
        assert_eq!(projected.priority, -2);
    }
}
