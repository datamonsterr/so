//! Machine ordering uses one status snapshot. No network I/O happens during selection.
use so_core::config::MeshStrategy;

/// One member with status and replicated settings.
#[derive(Clone, Debug)]
pub struct Candidate {
    pub name: String,
    pub priority: i32,
    pub local: bool,
    pub enabled: bool,
    pub stale: bool,
    pub load: u32,
    pub cap: u32,
}

/// Pick a preferred machine, preserving fill-first order for subsequent attempts.
/// The caller supplies only reachable members and tracks a cursor per origin.
pub fn rank(
    rows: &[Candidate],
    strategy: MeshStrategy,
    last: Option<&str>,
    answer: Option<(&str, f64)>,
    min_confidence: f64,
) -> Vec<String> {
    use std::cmp::Reverse;
    let mut choices: Vec<_> = rows
        .iter()
        .filter(|r| r.enabled && r.load < r.cap)
        .collect();
    choices.sort_by_key(|r| {
        (
            r.stale,
            Reverse(r.priority),
            !r.local,
            Reverse(r.cap - r.load),
            &r.name,
        )
    });
    let preferred = match strategy {
        MeshStrategy::FillFirst => None,
        MeshStrategy::Agent => {
            return choices
                .iter()
                .find(|r| r.local)
                .map(|r| r.name.clone())
                .into_iter()
                .collect();
        }
        MeshStrategy::RoundRobin => choices
            .iter()
            .min_by_key(|r| (r.stale, last.is_some_and(|s| r.name.as_str() <= s), &r.name))
            .map(|r| r.name.as_str()),
        MeshStrategy::Decider => answer
            .filter(|(_, v)| v.is_finite() && (min_confidence..=1.0).contains(v))
            .map(|(name, _)| name),
    };
    if let Some(index) = choices
        .iter()
        .position(|r| Some(r.name.as_str()) == preferred && (!r.stale || choices[0].stale))
    {
        choices[..=index].rotate_right(1);
    }
    choices.into_iter().map(|r| r.name.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn member(name: &str) -> Candidate {
        Candidate {
            name: name.into(),
            priority: 0,
            local: false,
            enabled: true,
            stale: false,
            load: 0,
            cap: 2,
        }
    }
    #[test]
    fn mesh_002_machine_eligibility_and_fallback() {
        let mut a = member("a");
        a.local = true;
        let mut b = member("b");
        b.priority = 1;
        let mut c = member("c");
        c.priority = 10;
        c.stale = true;
        let mut d = member("d");
        d.load = 2;
        let mut e = member("e");
        e.enabled = false;
        let candidates = [a, b, c, d, e];
        let order = |s, choice| rank(&candidates, s, None, choice, 0.6);
        assert_eq!(order(MeshStrategy::FillFirst, None), ["b", "a", "c"]);
        assert_eq!(order(MeshStrategy::Agent, None), ["a"]);
        assert_eq!(
            order(MeshStrategy::Decider, Some(("a", 0.7))),
            ["a", "b", "c"]
        );
        assert_eq!(
            order(MeshStrategy::Decider, Some(("a", 0.4))),
            ["b", "a", "c"]
        );
        assert_eq!(
            order(MeshStrategy::Decider, Some(("e", 1.0))),
            ["b", "a", "c"]
        );
    }
    #[test]
    fn mesh_002_machine_round_robin_wraps_and_skips_a_departed_member() {
        let rows = [member("c"), member("a"), member("b")];
        for (cursor, next) in [
            (None, "a"),
            (Some("a"), "b"),
            (Some("b"), "c"),
            (Some("c"), "a"),
            (Some("bb"), "c"),
        ] {
            assert_eq!(
                rank(&rows, MeshStrategy::RoundRobin, cursor, None, 0.5)[0],
                next
            );
        }
    }
}
