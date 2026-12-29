//! Stdout of `airflow dags list`, plus the rich `SimpleTable` renderer that the other list
//! commands (`pools list`, `connections list`) reuse.
//!
//! `dag_list_dags` sorts by `dag_id` and hands the rows to
//! `AirflowConsole.print_as(..., output="table")`
//! (`airflow-core/src/airflow/cli/commands/dag_command.py:631`). That path builds a
//! `SimpleTable` — a rich `Table` with `show_edge=False`, `pad_edge=False`, box
//! `ASCII_DOUBLE_HEAD` and caption `" "` (`airflow-core/src/airflow/cli/simple_table.py:84-110`).
//! The console width is capped at `200` when stdout is not a tty (`simple_table.py:52`), so a
//! table that naturally fits keeps its natural width and one that does not is collapsed to 200.
//!
//! Rendering mirrors rich 15.0.0 `table.py`/`_wrap.py`; the references below are to that version.

use serde::Deserialize;

/// The six `DAGResponse.model_dump()` keys the table shows, in model order (the header and
/// column order come from the first row's keys, `simple_table.py:92-96`).
#[derive(Debug, Clone, Deserialize)]
pub struct DagRow {
    pub dag_id: String,
    pub fileloc: String,
    pub owners: String,
    pub is_paused: bool,
    pub bundle_name: String,
    pub bundle_version: Option<String>,
}

const HEADERS: [&str; 6] = [
    "dag_id",
    "fileloc",
    "owners",
    "is_paused",
    "bundle_name",
    "bundle_version",
];

/// `AirflowConsole.__init__`: `self._width = 200 if not is_tty() else self._width`.
const WIDTH: usize = 200;

/// Renders the rows exactly as `airflow dags list` writes them to a pipe.
pub fn table(rows: &[DagRow]) -> String {
    let mut ordered: Vec<&DagRow> = rows.iter().collect();
    // `dag_command.py:631`: `sorted(..., key=operator.attrgetter("dag_id"))`; both sorts are
    // stable and compare the same code points for UTF-8.
    ordered.sort_by(|a, b| a.dag_id.cmp(&b.dag_id));

    // `str(d)` in `print_as_table`: Python booleans and None print as `True`/`False`/`None`.
    let cells: Vec<Vec<String>> = ordered
        .iter()
        .map(|row| {
            vec![
                row.dag_id.clone(),
                row.fileloc.clone(),
                row.owners.clone(),
                if row.is_paused {
                    "True".to_string()
                } else {
                    "False".to_string()
                },
                row.bundle_name.clone(),
                row.bundle_version
                    .clone()
                    .unwrap_or_else(|| "None".to_string()),
            ]
        })
        .collect();
    render(&HEADERS, &cells)
}

/// Renders any `print_as` table: `headers` are the first row's keys and every cell is already
/// `str(value)` (`simple_table.py:92-110`). Empty data prints the reference's single line.
pub fn render(headers: &[&str], rows: &[Vec<String>]) -> String {
    // `print_as_table` prints this instead of a header-only table (`simple_table.py:93-95`).
    if rows.is_empty() {
        return "No data found\n".to_string();
    }

    let columns = headers.len();
    // `Table._extra_width`: one `|` divider between adjacent columns, no edges (`show_edge=False`).
    let borders = columns.saturating_sub(1);
    let available = WIDTH.saturating_sub(borders);

    let mut widths = measured_widths(headers, rows, available);
    if widths.iter().sum::<usize>() > available {
        collapse(&mut widths, available);
        if widths.iter().sum::<usize>() > available {
            // rich's "last resort": reduce every column evenly, then re-measure (`table.py:563-573`).
            let excess = widths.iter().sum::<usize>() - available;
            let values: Vec<i64> = widths.iter().map(|width| *width as i64).collect();
            let reduced = ratio_reduce(excess as i64, &vec![1; columns], &values, &values);
            for (width, value) in widths.iter_mut().zip(reduced) {
                *width = value.max(0) as usize;
            }
        }
        widths = remeasured(&widths, headers, rows);
    }
    render_table(headers, &widths, rows)
}

/// `Table._measure_column` for the initial pass: padding is `(0, 1)` around every cell and
/// `pad_edge=False` drops it at the outer edges (`table.py:529-533,700-753`).
fn measured_widths(headers: &[&str], rows: &[Vec<String>], available: usize) -> Vec<usize> {
    let columns = headers.len();
    (0..columns)
        .map(|column| {
            (content_width(headers, rows, column) + pad_left(column) + pad_right(column, columns))
                .min(available)
        })
        .collect()
}

/// `Table._measure_column` after collapsing, with `options.max_width = width` (`table.py:569-573`).
fn remeasured(widths: &[usize], headers: &[&str], rows: &[Vec<String>]) -> Vec<usize> {
    let columns = headers.len();
    (0..columns)
        .map(|column| {
            (content_width(headers, rows, column) + pad_left(column) + pad_right(column, columns))
                .min(widths[column])
        })
        .collect()
}

fn content_width(headers: &[&str], rows: &[Vec<String>], column: usize) -> usize {
    let mut width = display_width(headers[column]);
    for row in rows {
        for line in cell_lines(&row[column]) {
            width = width.max(display_width(&line));
        }
    }
    width
}

/// rich splits a cell on newlines and expands tabs to 8 columns before it measures and wraps.
fn cell_lines(text: &str) -> Vec<String> {
    text.split('\n')
        .map(|line| {
            let mut out = String::with_capacity(line.len());
            let mut column = 0;
            for c in line.chars() {
                if c == '\t' {
                    let spaces = 8 - column % 8;
                    out.extend(std::iter::repeat_n(' ', spaces));
                    column += spaces;
                } else {
                    out.push(c);
                    column += 1;
                }
            }
            out
        })
        .collect()
}

/// `padding.py:128-134`: `pad_edge=False` zeroes the padding of the outermost edges.
fn pad_left(column: usize) -> usize {
    if column == 0 { 0 } else { 1 }
}

fn pad_right(column: usize, columns: usize) -> usize {
    if column + 1 == columns { 0 } else { 1 }
}

/// `Table._collapse_widths` (`table.py:588-625`): shrink the widest wrapable columns towards the
/// second widest until the table fits `max_width`, then let `ratio_reduce` break the tie.
fn collapse(widths: &mut [usize], available: usize) {
    let columns = widths.len();
    let mut total: usize = widths.iter().sum();
    let mut excess = total.saturating_sub(available);
    while total > 0 && excess > 0 {
        let max_column = widths.iter().copied().max().unwrap_or(0);
        let second_max = widths
            .iter()
            .copied()
            .filter(|width| *width != max_column)
            .max()
            .unwrap_or(0);
        let difference = max_column - second_max;
        let ratios: Vec<i64> = widths
            .iter()
            .map(|width| if *width == max_column { 1 } else { 0 })
            .collect();
        if difference == 0 || ratios.iter().all(|ratio| *ratio == 0) {
            break;
        }
        let maximums = vec![excess.min(difference) as i64; columns];
        let values: Vec<i64> = widths.iter().map(|width| *width as i64).collect();
        let reduced = ratio_reduce(excess as i64, &ratios, &maximums, &values);
        for (width, value) in widths.iter_mut().zip(reduced) {
            *width = value.max(0) as usize;
        }
        total = widths.iter().sum();
        excess = total.saturating_sub(available);
    }
}

/// `rich._ratio.ratio_reduce` (`_ratio.py:79-113`).
fn ratio_reduce(total: i64, ratios: &[i64], maximums: &[i64], values: &[i64]) -> Vec<i64> {
    let ratios: Vec<i64> = ratios
        .iter()
        .zip(maximums)
        .map(|(ratio, maximum)| if *maximum != 0 { *ratio } else { 0 })
        .collect();
    let mut total_ratio: i64 = ratios.iter().sum();
    if total_ratio == 0 {
        return values.to_vec();
    }
    let mut total_remaining = total;
    let mut result = Vec::with_capacity(values.len());
    for ((ratio, maximum), value) in ratios.iter().zip(maximums).zip(values) {
        if *ratio != 0 && total_ratio > 0 {
            let distributed =
                (*maximum).min(round_half_even(*ratio * total_remaining, total_ratio));
            result.push(value - distributed);
            total_remaining -= distributed;
            total_ratio -= ratio;
        } else {
            result.push(*value);
        }
    }
    result
}

/// Python's `round` rounds halves to even; Rust's `f64::round` does not.
fn round_half_even(numerator: i64, denominator: i64) -> i64 {
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    let doubled = 2 * remainder;
    if doubled > denominator || (doubled == denominator && quotient % 2 != 0) {
        quotient + 1
    } else {
        quotient
    }
}

/// `Table._calculate_column_widths` produces padded widths; render each cell inside the padding.
fn render_table(headers: &[&str], widths: &[usize], cells: &[Vec<String>]) -> String {
    let columns = headers.len();
    let borders = columns.saturating_sub(1);
    let table_width: usize = widths.iter().sum::<usize>() + borders;
    let mut output = String::new();

    let header: Vec<Vec<String>> = (0..columns)
        .map(|column| wrap(headers[column], area(widths, column)))
        .collect();
    push_row(&mut output, widths, &header, true);
    output.push_str(&separator(widths));
    output.push('\n');

    for row in cells {
        let wrapped: Vec<Vec<String>> = (0..columns)
            .map(|column| {
                cell_lines(&row[column])
                    .iter()
                    .flat_map(|line| wrap(line, area(widths, column)))
                    .collect()
            })
            .collect();
        push_row(&mut output, widths, &wrapped, false);
    }

    // `SimpleTable` overrides `caption = " "` (`simple_table.py:110`); the caption is centered
    // across the table width, so the line is all spaces.
    output.push_str(&" ".repeat(table_width));
    output.push('\n');
    output
}

fn area(widths: &[usize], column: usize) -> usize {
    let columns = widths.len();
    widths[column].saturating_sub(pad_left(column) + pad_right(column, columns))
}

fn push_row(output: &mut String, widths: &[usize], wrapped: &[Vec<String>], bottom_align: bool) {
    let columns = widths.len();
    let height = wrapped.iter().map(Vec::len).max().unwrap_or(1).max(1);
    for line_number in 0..height {
        for (column, lines) in wrapped.iter().enumerate() {
            if column > 0 {
                output.push('|');
            }
            output.push_str(&" ".repeat(pad_left(column)));
            let area = area(widths, column);
            // rich gives the header row `vertical = "bottom"` (`table.py:854-858`).
            let index = if bottom_align {
                line_number.checked_sub(height - lines.len())
            } else {
                Some(line_number)
            };
            let text = index
                .and_then(|index| lines.get(index))
                .map_or("", String::as_str);
            let mut visible: String = text.chars().take(area).collect();
            visible.push_str(&" ".repeat(area.saturating_sub(display_width(&visible))));
            output.push_str(&visible);
            output.push_str(&" ".repeat(pad_right(column, columns)));
        }
        output.push('\n');
    }
}

/// `Box.get_row(widths, "head", edge=False)` with `ASCII_DOUBLE_HEAD`: `=` runs, `+` crosses.
fn separator(widths: &[usize]) -> String {
    let mut line = String::new();
    for (column, width) in widths.iter().enumerate() {
        if column > 0 {
            line.push('+');
        }
        line.push_str(&"=".repeat(*width));
    }
    line
}

/// rich `cell_len`: the fixture is ASCII, so a code point is one cell.
fn display_width(text: &str) -> usize {
    text.chars().count()
}

/// `Text.wrap` with `overflow="fold"`: rich `_wrap.divide_line` + `cells.chop_cells`
/// (`text.py:1229-1249`, `_wrap.py:37-90`).
fn wrap(text: &str, width: usize) -> Vec<String> {
    if width == 0 {
        return vec![String::new()];
    }
    let chars: Vec<char> = text.chars().collect();
    let mut breaks: Vec<usize> = Vec::new();
    let mut cell_offset = 0usize;
    let mut position = 0usize;

    while position < chars.len() {
        // `_wrap.words`: a word is `\s*\S+\s*`, starting at `position`.
        let start = position;
        let mut end = position;
        while end < chars.len() && chars[end].is_whitespace() {
            end += 1;
        }
        let word_start = end;
        while end < chars.len() && !chars[end].is_whitespace() {
            end += 1;
        }
        let word_end = end;
        while end < chars.len() && chars[end].is_whitespace() {
            end += 1;
        }
        if word_start == word_end {
            break;
        }
        let word_length = word_end - word_start;
        if cell_offset + word_length <= width {
            cell_offset += end - start;
        } else if word_length > width {
            // Fold the raw word (whitespace included) into `width` chunks; the first chunk moves
            // to its own line when the word did not start at column 0.
            let mut offset = start;
            let mut chunk_start = start;
            while chunk_start < end {
                let chunk_end = (chunk_start + width).min(end);
                if offset != 0 {
                    breaks.push(offset);
                }
                if chunk_end == end {
                    cell_offset = chunk_end - chunk_start;
                } else {
                    offset += chunk_end - chunk_start;
                }
                chunk_start = chunk_end;
            }
        } else if cell_offset != 0 && start != 0 {
            breaks.push(start);
            cell_offset = end - start;
        }
        position = end;
    }

    let mut lines = Vec::new();
    let mut from = 0;
    for offset in breaks {
        if offset > from {
            lines.push(
                chars[from..offset]
                    .iter()
                    .collect::<String>()
                    .trim_end()
                    .to_string(),
            );
            from = offset;
        }
    }
    lines.push(
        chars[from..]
            .iter()
            .collect::<String>()
            .trim_end()
            .to_string(),
    );
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_words_fold_on_the_column_width() {
        assert_eq!(wrap("abcdef", 3), ["abc", "def"]);
        assert_eq!(wrap("abcdefg", 3), ["abc", "def", "g"]);
    }

    #[test]
    fn short_words_wrap_greedily() {
        assert_eq!(wrap("a b c", 3), ["a b", "c"]);
        assert_eq!(wrap("aaaa bb", 4), ["aaaa", "bb"]);
    }

    #[test]
    fn a_cell_with_newlines_takes_one_line_each() {
        assert_eq!(cell_lines("a\n\tb"), ["a", "        b"]);
        assert_eq!(
            render(&["e"], &[vec!["x\nyy".to_string()]]),
            "e \n==\nx \nyy\n  \n"
        );
    }

    #[test]
    fn empty_rows_print_the_reference_line() {
        assert_eq!(render(&["a", "b"], &[]), "No data found\n");
    }
}
