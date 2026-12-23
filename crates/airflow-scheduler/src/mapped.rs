//! Pure mapping math of the scheduler's dependency evaluation.
//!
//! Sources: `models/expandinput.py:112,155` (`get_parse_time_mapped_ti_count`,
//! `get_total_map_length`), `serialization/definitions/mappedoperator.py:474-486,512-618`
//! (`get_mapped_ti_count`), `models/taskinstance.py:3558-3651` (`_get_relevant_map_indexes`) and
//! `sdk/definitions/_internal/expandinput.py` (`_find_index_for_this_field`: the map index is a
//! mixed-radix number whose last mapped key varies fastest, i.e. `itertools.product` order).

/// Product of lengths, `1` for no inputs; `None` when any length is not known yet.
pub fn product(lengths: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    lengths
        .into_iter()
        .try_fold(1usize, |count, length| count.checked_mul(length?))
}

/// The instance count of one expand input: the product of its mapped lengths, and 0 for an
/// empty input (`expandinput.py:113,163`: an empty `dict-of-lists` maps to nothing).
pub fn expand_input_length(lengths: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    let lengths: Vec<Option<usize>> = lengths.into_iter().collect();
    if lengths.is_empty() {
        return Some(0);
    }
    product(lengths)
}

/// The map index of a mapped ancestor within its own expansion:
/// `map_index * ancestor_ti_count // ti_count` (`taskinstance.py:3638`). `None` when either
/// count is zero; the multiplication saturates instead of overflowing.
pub fn ancestor_map_index(
    map_index: i64,
    ancestor_ti_count: usize,
    ti_count: usize,
) -> Option<i64> {
    if ti_count == 0 || ancestor_ti_count == 0 {
        return None;
    }
    Some(map_index.saturating_mul(ancestor_ti_count as i64) / ti_count as i64)
}

/// The map indexes of an upstream task that one instance of a mapped task depends on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelevantIndexes {
    /// No common mapped ancestor: every instance of the upstream is a dependency.
    All,
    Index(i64),
    /// Half-open, `range(start, stop)` with step 1.
    Range(i64, i64),
}

/// `_get_relevant_map_indexes` (`taskinstance.py:3635-3651`): one index when the upstream is not
/// further mapped inside the common ancestor, the whole partial aggregation when it is.
/// `further_mapped_inside` is `_is_further_mapped_inside(relative, ancestor)`, which needs the Dag.
pub fn relevant_map_indexes(
    map_index: i64,
    ti_count: usize,
    ancestor_ti_count: usize,
    further_mapped_inside: bool,
) -> RelevantIndexes {
    let Some(ancestor_map_index) = ancestor_map_index(map_index, ancestor_ti_count, ti_count)
    else {
        return RelevantIndexes::All;
    };
    if !further_mapped_inside {
        return RelevantIndexes::Index(ancestor_map_index);
    }
    // further_count = ti_count // ancestor_ti_count (`taskinstance.py:3649-3651`).
    let further_count = ti_count / ancestor_ti_count;
    let start = ancestor_map_index * further_count as i64;
    RelevantIndexes::Range(start, start + further_count as i64)
}

impl RelevantIndexes {
    /// `relevant == upstream_map_index` or `upstream_map_index in relevant` (`:264-267`).
    pub fn contains(&self, upstream_map_index: i64) -> bool {
        match self {
            Self::All => true,
            Self::Index(index) => *index == upstream_map_index,
            Self::Range(start, stop) => *start <= upstream_map_index && upstream_map_index < *stop,
        }
    }
}

/// Split a linear map index into one index per mapped input, the last input varying fastest
/// (`_find_index_for_this_field`). `None` for a zero length or an index past the product.
pub fn unmap_index(mut index: usize, lengths: &[usize]) -> Option<Vec<usize>> {
    if lengths.contains(&0) {
        return None;
    }
    let total = product(lengths.iter().map(|length| Some(*length)))?;
    if index >= total {
        return None;
    }
    let mut digits = vec![0; lengths.len()];
    for (position, length) in lengths.iter().enumerate().rev() {
        digits[position] = index % length;
        index /= length;
    }
    Some(digits)
}

/// The inverse of [`unmap_index`].
pub fn flat_index(indexes: &[usize], lengths: &[usize]) -> Option<usize> {
    if indexes.len() != lengths.len() || indexes.iter().zip(lengths).any(|(i, l)| *i >= *l) {
        return None;
    }
    let mut flat = 0usize;
    for (index, length) in indexes.iter().zip(lengths) {
        flat = flat.checked_mul(*length)?.checked_add(*index)?;
    }
    Some(flat)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products_keep_the_empty_input_apart() {
        assert_eq!(product([Some(2), Some(3)]), Some(6));
        assert_eq!(product([Some(2), None]), None);
        assert_eq!(product([]), Some(1));
        assert_eq!(expand_input_length([]), Some(0));
        assert_eq!(expand_input_length([Some(2), Some(3)]), Some(6));
        assert_eq!(expand_input_length([Some(2), None]), None);
        assert_eq!(product([Some(usize::MAX), Some(2)]), None);
    }

    #[test]
    fn map_indexes_follow_the_product_order() {
        let lengths = [2, 3];
        let expected = [[0, 0], [0, 1], [0, 2], [1, 0], [1, 1], [1, 2]];
        for (flat, digits) in expected.iter().enumerate() {
            assert_eq!(unmap_index(flat, &lengths).as_deref(), Some(digits.as_slice()));
            assert_eq!(flat_index(digits, &lengths), Some(flat));
        }
        assert_eq!(unmap_index(6, &lengths), None);
        assert_eq!(unmap_index(0, &[0, 3]), None);
        assert_eq!(flat_index(&[2, 0], &lengths), None);
    }

    #[test]
    fn ancestor_indexes_spread_the_inner_expansion() {
        // tg1 expands 3, tg2 expands 2: each of the 6 outer instances owns 2 inner indexes.
        assert_eq!(ancestor_map_index(0, 3, 6), Some(0));
        assert_eq!(ancestor_map_index(3, 3, 6), Some(1));
        assert_eq!(ancestor_map_index(5, 3, 6), Some(2));
        assert_eq!(ancestor_map_index(0, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(1, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(2, 2, 6), Some(0));
        assert_eq!(ancestor_map_index(0, 0, 6), None);
        assert_eq!(ancestor_map_index(0, 2, 0), None);
    }

    #[test]
    fn relevant_indexes_match_the_reference_examples() {
        assert_eq!(relevant_map_indexes(0, 6, 3, false), RelevantIndexes::Index(0));
        assert_eq!(relevant_map_indexes(4, 6, 3, false), RelevantIndexes::Index(2));
        assert_eq!(
            relevant_map_indexes(0, 6, 3, true),
            RelevantIndexes::Range(0, 2)
        );
        assert_eq!(
            relevant_map_indexes(1, 6, 3, true),
            RelevantIndexes::Range(0, 2)
        );
        assert_eq!(
            relevant_map_indexes(2, 6, 3, true),
            RelevantIndexes::Range(2, 4)
        );
        assert_eq!(relevant_map_indexes(0, 0, 3, true), RelevantIndexes::All);
        assert!(RelevantIndexes::All.contains(42));
        assert!(RelevantIndexes::Index(2).contains(2));
        assert!(!RelevantIndexes::Index(2).contains(3));
        assert!(RelevantIndexes::Range(2, 4).contains(2));
        assert!(RelevantIndexes::Range(2, 4).contains(3));
        assert!(!RelevantIndexes::Range(2, 4).contains(4));
    }
}
