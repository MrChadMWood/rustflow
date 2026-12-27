//! `PARTITION_CYCLE`: a cycle through assets is refused unless one edge on
//! it lies wholly before its downstream window
//! ([`super::mapping::lies_before`]), such as `window(offset=-1)` onto the
//! task's own asset. `identity` onto it is refused.

use super::diagnostic::{Code, Diagnostic};
use std::collections::BTreeMap;

/// One asset dependency: a task reads `upstream` through an input port and
/// writes `downstream`. `lies_before` comes from
/// [`super::mapping::lies_before`] for the port's mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AssetEdge<'a> {
    pub upstream: &'a str,
    pub downstream: &'a str,
    pub lies_before: bool,
}

/// Refuse a cycle made only of edges that do not lie before; the message
/// names the assets in order, starting from the smallest name on it.
pub fn check_cycles(edges: &[AssetEdge<'_>]) -> Result<(), Diagnostic> {
    let mut next: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in edges.iter().filter(|edge| !edge.lies_before) {
        next.entry(edge.upstream).or_default().push(edge.downstream);
        next.entry(edge.downstream).or_default();
    }
    for targets in next.values_mut() {
        targets.sort_unstable();
        targets.dedup();
    }
    // 0 unseen, 1 on the path, 2 done. Iterative depth-first search.
    let mut color: BTreeMap<&str, u8> = next.keys().map(|node| (*node, 0)).collect();
    for root in next.keys() {
        if color[root] != 0 {
            continue;
        }
        let mut path: Vec<(&str, usize)> = vec![(root, 0)];
        color.insert(root, 1);
        while let Some((node, at)) = path.last_mut() {
            let node = *node;
            match next[node].get(*at) {
                Some(target) => {
                    *at += 1;
                    match color[target] {
                        0 => {
                            color.insert(target, 1);
                            path.push((target, 0));
                        }
                        1 => {
                            let from = path
                                .iter()
                                .position(|(on, _)| on == target)
                                .expect("on the path");
                            let mut cycle: Vec<&str> =
                                path[from..].iter().map(|(on, _)| *on).collect();
                            let smallest =
                                (0..cycle.len()).min_by_key(|at| cycle[*at]).unwrap_or(0);
                            cycle.rotate_left(smallest);
                            cycle.push(cycle[0]);
                            return Err(Diagnostic::new(
                                Code::Cycle,
                                format!(
                                    "assets {} form a cycle; one edge on it must be a window mapping wholly before its downstream window, such as window(offset=-1)",
                                    cycle.join(" -> ")
                                ),
                            ));
                        }
                        _ => (),
                    }
                }
                None => {
                    color.insert(node, 2);
                    path.pop();
                }
            }
        }
    }
    Ok(())
}
