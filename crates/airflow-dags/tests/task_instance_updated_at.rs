//! Every insert/update of `task_instance` in the product sources sets `updated_at`.
//!
//! 3.4.1's `TaskInstance.updated_at` is a mapped column with `default=timezone.utcnow` and
//! `onupdate=timezone.utcnow` (`models/taskinstance.py:1164-1166`), so the ORM writes it on every
//! insert and every update; the port writes the table with raw SQL and has to write it itself.
//! Schema history (`src/upgrade`) is excluded: it is the reference's own raw SQL.

use std::fs;
use std::path::{Path, PathBuf};

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("source directory") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            sources(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

#[derive(Clone, Copy)]
struct Literal {
    start: usize,
    end: usize,
}

/// The string literals of one Rust file, raw and normal, comments and char literals skipped.
fn literals(source: &str) -> Vec<Literal> {
    let bytes = source.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'/' if bytes.get(index + 1) == Some(&b'/') => {
                index = source[index..]
                    .find('\n')
                    .map_or(bytes.len(), |offset| index + offset + 1);
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index += 2;
                let mut depth = 1;
                while index < bytes.len() && depth > 0 {
                    if bytes[index] == b'/' && bytes.get(index + 1) == Some(&b'*') {
                        depth += 1;
                        index += 2;
                    } else if bytes[index] == b'*' && bytes.get(index + 1) == Some(&b'/') {
                        depth -= 1;
                        index += 2;
                    } else {
                        index += 1;
                    }
                }
            }
            // A char literal `'x'` / `'\n'` or a lifetime `'a`.
            b'\'' => {
                let next = bytes.get(index + 1).copied();
                let after = bytes.get(index + 2).copied();
                if next == Some(b'\\') {
                    index += 2;
                    while index < bytes.len() {
                        match bytes[index] {
                            b'\\' => index += 2,
                            b'\'' => {
                                index += 1;
                                break;
                            }
                            _ => index += 1,
                        }
                    }
                } else if after == Some(b'\'') && next != Some(b'\'') {
                    index += 3;
                } else {
                    index += 1;
                }
            }
            b'"' => {
                let start = index;
                index += 1;
                while index < bytes.len() {
                    match bytes[index] {
                        b'\\' => index += 2,
                        b'"' => {
                            index += 1;
                            break;
                        }
                        _ => index += 1,
                    }
                }
                out.push(Literal { start, end: index });
            }
            b'r' => {
                let mut hashes = 0;
                let mut cursor = index + 1;
                while bytes.get(cursor) == Some(&b'#') {
                    hashes += 1;
                    cursor += 1;
                }
                if bytes.get(cursor) != Some(&b'"') {
                    index += 1;
                    continue;
                }
                let start = index;
                cursor += 1;
                let closing = format!("\"{}", "#".repeat(hashes));
                index = source[cursor..]
                    .find(&closing)
                    .map_or(bytes.len(), |offset| cursor + offset + closing.len());
                out.push(Literal { start, end: index });
            }
            _ => index += 1,
        }
    }
    out
}

#[test]
fn every_task_instance_writer_sets_updated_at() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("crates");
    let mut files = Vec::new();
    sources(&root, &mut files);
    let mut total = 0;
    let mut missing = Vec::new();
    for path in files {
        let name = path.to_string_lossy().to_string();
        if name.contains("/src/upgrade/") {
            continue;
        }
        let source = fs::read_to_string(&path).expect("source file");
        let literals = literals(&source);
        let mut line_start = 0;
        let mut in_tests = false;
        for (number, line) in source.lines().enumerate() {
            let current = line_start;
            line_start += line.len() + 1;
            if line.contains("mod tests {") {
                in_tests = true;
            }
            if in_tests {
                continue;
            }
            let lowered = line.to_ascii_lowercase();
            for needle in ["insert into task_instance", "update task_instance"] {
                let Some(position) = lowered.find(needle) else {
                    continue;
                };
                let after = &lowered[position + needle.len()..];
                if after.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') {
                    continue; // task_instance_note, task_instance_history
                }
                let at = current + position;
                let Some(literal) = literals
                    .iter()
                    .find(|literal| literal.start <= at && at < literal.end)
                else {
                    continue; // a comment, not SQL
                };
                total += 1;
                let sql = source[literal.start..literal.end].to_ascii_lowercase();
                if !sql.contains("updated_at") {
                    missing.push(format!("{name}:{}", number + 1));
                }
            }
        }
    }
    assert!(total > 50, "the scanner found only {total} writers");
    assert!(
        missing.is_empty(),
        "task_instance writers without updated_at:\n{}",
        missing.join("\n")
    );
}
