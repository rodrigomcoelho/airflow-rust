//! Line alignment for the read-only diff viewer.
//!
//! `similar` supplies the edit script and this module expands it into
//! side-by-side rows with filler cells, the layout Monaco's `DiffEditor` uses
//! in `pages/Dag/Code/CodeDiffViewer.tsx` (`renderSideBySide: true`). Intraline
//! highlighting is deliberately not ported: the viewer is read-only and the
//! line-level tint is what the DAG version page consumes.

use similar::{DiffOp, TextDiff};

use super::highlight::{CodeToken, highlight_line, normalize_newlines};
use super::language::Language;

/// How a row changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiffKind {
    /// Both sides hold the same line.
    Equal,
    /// The old side has a line the new side does not.
    Delete,
    /// The new side has a line the old side does not.
    Insert,
    /// Both sides hold a line, but the content changed.
    Replace,
}

/// One numbered side of a diff row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiffLine {
    /// One-based line number in the file.
    pub number: usize,
    /// Highlighted runs of the line.
    pub tokens: Vec<CodeToken>,
}

/// One aligned side-by-side row. A filler side is `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiffRow {
    /// Old/left side.
    pub old: Option<DiffLine>,
    /// New/right side.
    pub new: Option<DiffLine>,
    /// The row's change kind.
    pub kind: DiffKind,
}

/// Builds the aligned rows for `old` and `new`.
pub fn side_by_side(old: &str, new: &str, language: Language) -> Vec<DiffRow> {
    // Match Monaco's text model: CRLF and lone CR are LF before diffing, so a
    // Windows checkout does not mark every line as changed.
    let old = normalize_newlines(old);
    let new = normalize_newlines(new);
    let diff = TextDiff::from_lines(&old, &new);
    let mut rows = Vec::new();

    for operation in diff.ops() {
        match *operation {
            DiffOp::Equal {
                old_index,
                new_index,
                len,
            } => {
                for offset in 0..len {
                    rows.push(DiffRow {
                        old: Some(diff_line(
                            &diff,
                            old_index + offset,
                            new_index + offset,
                            false,
                            language,
                        )),
                        new: Some(diff_line(
                            &diff,
                            old_index + offset,
                            new_index + offset,
                            true,
                            language,
                        )),
                        kind: DiffKind::Equal,
                    });
                }
            }
            DiffOp::Delete {
                old_index, old_len, ..
            } => {
                for offset in 0..old_len {
                    rows.push(DiffRow {
                        old: Some(diff_line(&diff, old_index + offset, 0, false, language)),
                        new: None,
                        kind: DiffKind::Delete,
                    });
                }
            }
            DiffOp::Insert {
                new_index, new_len, ..
            } => {
                for offset in 0..new_len {
                    rows.push(DiffRow {
                        old: None,
                        new: Some(diff_line(&diff, 0, new_index + offset, true, language)),
                        kind: DiffKind::Insert,
                    });
                }
            }
            DiffOp::Replace {
                old_index,
                old_len,
                new_index,
                new_len,
            } => {
                for offset in 0..old_len.max(new_len) {
                    let old = (offset < old_len).then(|| {
                        diff_line(
                            &diff,
                            old_index + offset,
                            new_index + offset,
                            false,
                            language,
                        )
                    });
                    let new = (offset < new_len).then(|| {
                        diff_line(
                            &diff,
                            old_index + offset,
                            new_index + offset,
                            true,
                            language,
                        )
                    });
                    rows.push(DiffRow {
                        old,
                        new,
                        kind: DiffKind::Replace,
                    });
                }
            }
        }
    }

    rows
}

fn diff_line(
    diff: &TextDiff<'_, '_, str>,
    old_index: usize,
    new_index: usize,
    new_side: bool,
    language: Language,
) -> DiffLine {
    let (number, text) = if new_side {
        (new_index + 1, diff.new_slice(new_index))
    } else {
        (old_index + 1, diff.old_slice(old_index))
    };
    let text = text.unwrap_or_default().trim_end_matches('\n');
    DiffLine {
        number,
        tokens: highlight_line(text, language),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::highlight::CodeToken;

    fn text(line: &DiffLine) -> String {
        line.tokens
            .iter()
            .map(|token| token.text.as_str())
            .collect()
    }

    #[test]
    fn equal_lines_share_numbers() {
        let rows = side_by_side("a\nb\n", "a\nb\n", Language::PlainText);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.kind == DiffKind::Equal));
        assert_eq!(rows[1].old.as_ref().unwrap().number, 2);
        assert_eq!(rows[1].new.as_ref().unwrap().number, 2);
        assert_eq!(text(rows[1].old.as_ref().unwrap()), "b");
    }

    #[test]
    fn replace_aligns_old_and_new_and_fills_the_shorter_side() {
        let rows = side_by_side("a\nb\nc\n", "a\nB\nc\nd\n", Language::Python);
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[1].kind, DiffKind::Replace);
        assert_eq!(text(rows[1].old.as_ref().unwrap()), "b");
        assert_eq!(text(rows[1].new.as_ref().unwrap()), "B");
        assert_eq!(rows[3].kind, DiffKind::Insert);
        assert!(rows[3].old.is_none());
        assert_eq!(text(rows[3].new.as_ref().unwrap()), "d");
        assert_eq!(rows[3].new.as_ref().unwrap().number, 4);
    }

    #[test]
    fn deletes_leave_the_new_side_empty() {
        let rows = side_by_side("a\nb\n", "b\n", Language::PlainText);
        assert_eq!(rows[0].kind, DiffKind::Delete);
        assert!(rows[0].new.is_none());
        assert_eq!(rows[0].old.as_ref().unwrap().number, 1);
        assert_eq!(rows[1].kind, DiffKind::Equal);
        assert_eq!(rows[1].new.as_ref().unwrap().number, 1);
    }

    #[test]
    fn diff_rows_keep_highlighting() {
        let rows = side_by_side("x = 1\n", "x = 2\n", Language::Python);
        let classes: Vec<_> = rows[0]
            .old
            .as_ref()
            .unwrap()
            .tokens
            .iter()
            .map(|token| token.class)
            .collect();
        assert!(classes.contains(&"airflow-code__tok--number"));
    }

    #[test]
    fn crlf_differences_are_not_line_changes() {
        let rows = side_by_side("a\r\nb\r\n", "a\nb\n", Language::PlainText);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.kind == DiffKind::Equal));
    }

    #[test]
    fn empty_sides_do_not_panic() {
        assert!(side_by_side("", "", Language::PlainText).is_empty());
        let rows = side_by_side("", "a\n", Language::PlainText);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, DiffKind::Insert);

        let rows = side_by_side("a\n", "", Language::PlainText);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, DiffKind::Delete);
    }

    #[test]
    fn token_text_is_never_duplicated_or_dropped() {
        let old = "def f():\n    return 1\n";
        let new = "def f():\n    return 2\n";
        let rows = side_by_side(old, new, Language::Python);
        let old_text: Vec<CodeToken> = rows
            .iter()
            .filter_map(|row| row.old.as_ref())
            .flat_map(|line| line.tokens.clone())
            .collect();
        assert_eq!(
            old_text
                .iter()
                .map(|token| token.text.as_str())
                .collect::<String>(),
            "def f():    return 1"
        );
    }
}
