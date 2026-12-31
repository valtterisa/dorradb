//! The set of live tables, and the choice of what to compact next.

use std::ops::Bound;
use std::sync::Arc;

use crate::error::{Result, corrupt};
use crate::iter::Source;
use crate::options::Options;
use crate::slice::{Entry, Slice};
use crate::sstable::Table;

pub const LEVELS: usize = 7;
const GROWTH: u64 = 10;

/// An immutable list of tables per level. L0 tables may overlap and are kept
/// oldest first. In deeper levels tables are disjoint and sorted by key, and a
/// key's newer versions are always in shallower levels than its older ones.
#[derive(Clone)]
pub struct Version {
    pub levels: Vec<Vec<Arc<Table>>>,
}

pub struct Compaction {
    pub level: usize,
    /// Inputs from `level`, oldest first.
    pub upper: Vec<Arc<Table>>,
    /// The tables one level down that they overlap.
    pub lower: Vec<Arc<Table>>,
}

impl Compaction {
    pub fn inputs(&self) -> impl Iterator<Item = &Arc<Table>> {
        self.upper.iter().chain(&self.lower)
    }

    /// True if the inputs can change level without being rewritten. Tables with
    /// delete markers are rewritten, since that is what gets rid of the markers.
    pub fn is_move(&self) -> bool {
        let mut sorted: Vec<_> = self.upper.iter().collect();
        sorted.sort_by(|a, b| a.meta.first.cmp(&b.meta.first));
        self.lower.is_empty()
            && self.upper.iter().all(|t| t.tombstones == 0)
            && sorted.windows(2).all(|w| w[0].meta.last < w[1].meta.first)
    }
}

pub fn level_bytes(level: &[Arc<Table>]) -> u64 {
    level.iter().map(|t| t.meta.size).sum()
}

/// The tables in a disjoint, sorted level that overlap `first..=last`.
fn overlapping<'a>(level: &'a [Arc<Table>], first: &[u8], last: &[u8]) -> &'a [Arc<Table>] {
    let from = level.partition_point(|t| *t.meta.last < *first);
    let to = level.partition_point(|t| *t.meta.first <= *last);
    &level[from..to.max(from)]
}

impl Version {
    /// Checks the ordering that lookups in L1 and deeper rely on.
    pub fn check(&self) -> Result<()> {
        for (n, level) in self.levels.iter().enumerate().skip(1) {
            if level.windows(2).any(|w| w[0].meta.last >= w[1].meta.first) {
                return corrupt(format!("tables overlap in L{n}"));
            }
        }
        Ok(())
    }

    /// The tables that could hold `key`, with their level, newest data first.
    pub fn candidates(&self, key: &[u8]) -> impl Iterator<Item = (usize, &Arc<Table>)> {
        let l0 = self.levels[0].iter().rev().filter(move |t| t.covers(key));
        let deeper = self.levels.iter().enumerate().skip(1);
        let deeper = deeper.filter_map(move |(n, level)| {
            let table = overlapping(level, key, key).first()?;
            Some((n, table))
        });
        l0.map(|t| (0, t)).chain(deeper)
    }

    /// The outer `None` means no table has the key; the inner one is a delete
    /// marker.
    pub fn get(&self, key: &[u8]) -> Result<Option<Option<Slice>>> {
        for (_, table) in self.candidates(key) {
            if let Some(found) = table.get(key)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    pub fn sources(&self, start: Bound<&[u8]>) -> Vec<Source<'_>> {
        let mut sources: Vec<Source> = Vec::new();
        for table in &self.levels[0] {
            sources.push(Box::new(table.iter_from(start, true)));
        }
        for level in &self.levels[1..] {
            if !level.is_empty() {
                sources.push(level_iter(level, start, true));
            }
        }
        sources
    }

    /// How far each level is over its target. Above 1.0 it needs compaction.
    fn pressure(&self, level: usize, opts: &Options) -> f64 {
        let tables = &self.levels[level];
        if level == 0 {
            // Reaching the trigger counts as over.
            return (tables.len() as f64 + 0.5) / opts.l0_compact_tables as f64;
        }
        if level == LEVELS - 1 {
            return 0.0;
        }
        let target = opts.l1_bytes as f64 * (GROWTH as f64).powi(level as i32 - 1);
        level_bytes(tables) as f64 / target
    }

    /// The level most in need of compaction, if any is.
    fn fullest(&self, opts: &Options) -> Option<usize> {
        (0..LEVELS)
            .map(|l| (self.pressure(l, opts), l))
            .filter(|(p, _)| *p > 1.0)
            .max_by(|a, b| a.0.total_cmp(&b.0))
            .map(|(_, l)| l)
    }

    pub fn needs_compaction(&self, opts: &Options) -> bool {
        self.fullest(opts).is_some()
    }

    /// Chooses what to compact next, if anything needs it.
    pub fn pick(&self, opts: &Options) -> Option<Compaction> {
        let level = self.fullest(opts)?;
        let tables = &self.levels[level];
        let upper = if level == 0 {
            // They overlap, so moving a newer one alone could bury it under an
            // older version of the same key.
            tables.clone()
        } else {
            // The table that drags along the least data from the level below.
            let cost = |t: &Arc<Table>| {
                let below = overlapping(&self.levels[level + 1], &t.meta.first, &t.meta.last);
                level_bytes(below) as f64 / t.meta.size as f64
            };
            let cheapest = tables.iter().map(|t| (cost(t), t));
            let (_, table) = cheapest.min_by(|a, b| a.0.total_cmp(&b.0))?;
            vec![table.clone()]
        };
        let first = upper.iter().map(|t| &t.meta.first).min()?;
        let last = upper.iter().map(|t| &t.meta.last).max()?;
        let lower = overlapping(&self.levels[level + 1], first, last).to_vec();
        Some(Compaction {
            level,
            upper,
            lower,
        })
    }

    /// True if a table below `level` might hold an older version of `key`.
    pub fn may_exist_below(&self, level: usize, key: &[u8]) -> bool {
        self.levels[level + 1..]
            .iter()
            .any(|l| !overlapping(l, key, key).is_empty())
    }

    /// Bytes two levels under a compaction's inputs that `first..=last` covers.
    pub fn bytes_overlapping(&self, level: usize, first: &[u8], last: &[u8]) -> u64 {
        self.levels
            .get(level)
            .map_or(0, |l| level_bytes(overlapping(l, first, last)))
    }

    /// A copy with `inputs` gone and `outputs` added to `level`.
    pub fn replace(&self, inputs: &[u64], level: usize, outputs: Vec<Arc<Table>>) -> Self {
        let mut next = self.clone();
        for tables in &mut next.levels {
            tables.retain(|t| !inputs.contains(&t.meta.id));
        }
        next.levels[level].extend(outputs);
        if level > 0 {
            next.levels[level].sort_by(|a, b| a.meta.first.cmp(&b.meta.first));
        }
        next
    }
}

/// Reads a sorted, disjoint level as one run, opening tables as it gets there.
pub fn level_iter<'a>(
    level: &'a [Arc<Table>],
    start: Bound<&[u8]>,
    fill_cache: bool,
) -> Source<'a> {
    let from = match start {
        Bound::Included(k) | Bound::Excluded(k) => level.partition_point(|t| *t.meta.last < *k),
        Bound::Unbounded => 0,
    };
    let Some((head, rest)) = level[from..].split_first() else {
        return Box::new(std::iter::empty::<Result<Entry>>());
    };
    let rest = rest
        .iter()
        .flat_map(move |t| t.iter_from(Bound::Unbounded, fill_cache));
    Box::new(head.iter_from(start, fill_cache).chain(rest))
}
