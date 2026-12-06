//! Server-side syntax highlighting with syntect.
//!
//! Syntect was chosen over `tree-sitter-highlight` because the viewer is
//! read-only and needs no incremental parse: syntect ships the five Sublime
//! grammars upstream registers with Prism, has no C dependency with
//! `regex-fancy`, and exposes the scope stack this module maps to CSS classes.
//! The classes keep the Prism `oneLight`/`oneDark` colors in CSS, so the same
//! SSR markup follows the page's light/dark class instead of baking a theme.
//!
//! Source: `airflow-core/src/airflow/ui/src/utils/syntaxHighlighter.ts`.

use std::borrow::Cow;
use std::sync::OnceLock;

use syntect::parsing::{ParseState, ScopeStack, SyntaxSet};

use super::language::Language;

/// One highlighted run of text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeToken {
    /// The run's text, without the line terminator.
    pub text: String,
    /// The CSS class carrying this scope's Prism color.
    pub class: &'static str,
}

const TOKEN: &str = "airflow-code__tok";

/// Returns the token classes for every line in `source`.
///
/// A trailing newline does not add a phantom line, matching the markdown fence
/// handling in `ReactMarkdown.tsx:166` (`childString.replace(/\n$/u, "")`).
/// CRLF and lone CR are normalized to LF first, as Monaco's text model does.
pub fn highlight(source: &str, language: Language) -> Vec<Vec<CodeToken>> {
    let source = normalize_newlines(source);
    let Some(syntax_name) = language.syntax_name() else {
        return plain(&source);
    };
    let syntax_set = syntax_set();
    let Some(syntax) = syntax_set.find_syntax_by_name(syntax_name) else {
        return plain(&source);
    };

    let mut state = ParseState::new(syntax);
    let mut stack = ScopeStack::new();
    let mut lines = Vec::new();
    for line in source_lines(&source) {
        match state.parse_line(line, syntax_set) {
            Ok(changes) => lines.push(line_tokens(line, &changes, &mut stack)),
            Err(_) => lines.push(plain_line(line)),
        }
    }
    lines
}

/// Normalizes CRLF and lone CR to LF without copying an already-LF string.
pub(super) fn normalize_newlines(source: &str) -> Cow<'_, str> {
    if source.contains('\r') {
        Cow::Owned(source.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(source)
    }
}

/// Returns the highlighted runs of a single line without line splitting.
///
/// The diff viewer highlights each side once and then aligns the resulting
/// lines, so it does not need the line hand-back from [`highlight`].
pub fn highlight_line(line: &str, language: Language) -> Vec<CodeToken> {
    let mut lines = highlight(line, language);
    lines.pop().unwrap_or_default()
}

fn plain(source: &str) -> Vec<Vec<CodeToken>> {
    source_lines(source).into_iter().map(plain_line).collect()
}

fn plain_line(line: &str) -> Vec<CodeToken> {
    let line = line.trim_end_matches('\n');
    if line.is_empty() {
        Vec::new()
    } else {
        vec![CodeToken {
            text: line.to_string(),
            class: TOKEN,
        }]
    }
}

/// Splits source into display lines, keeping the terminator for the grammar.
///
/// Syntect's newline grammars match `$` and comments more reliably when the
/// line terminator is present, so tokenization sees it and the token builder
/// strips it before rendering.
fn source_lines(source: &str) -> Vec<&str> {
    if source.is_empty() {
        return vec![""];
    }
    source.split_inclusive('\n').collect()
}

fn line_tokens(
    line: &str,
    changes: &[(usize, syntect::parsing::ScopeStackOp)],
    stack: &mut ScopeStack,
) -> Vec<CodeToken> {
    let mut tokens = Vec::new();
    let mut position = 0;
    let mut index = 0;
    while position < line.len() || index < changes.len() {
        let next = changes
            .get(index)
            .map_or(line.len(), |(offset, _)| *offset)
            .max(position)
            .min(line.len());
        if next > position && line.is_char_boundary(position) && line.is_char_boundary(next) {
            let text = line[position..next].trim_end_matches('\n');
            if !text.is_empty() {
                tokens.push(CodeToken {
                    text: text.to_string(),
                    class: class_for(stack.as_slice().iter().rev().copied()),
                });
            }
        }
        while index < changes.len() && changes[index].0 <= next {
            // A malformed grammar scope must not drop the whole line; the
            // remaining text still renders with the last good class.
            let _ = stack.apply(&changes[index].1);
            index += 1;
        }
        position = next;
        // A malformed grammar can report a change past the line end; stop once
        // every byte is consumed so that change cannot stall the loop.
        if position == line.len() {
            break;
        }
    }
    tokens
}

/// Maps the innermost known TextMate scope to its Prism color class.
fn class_for(scopes: impl Iterator<Item = syntect::parsing::Scope>) -> &'static str {
    for scope in scopes {
        let scope = scope.to_string();
        if let Some(class) = class_for_scope(&scope) {
            return class;
        }
    }
    TOKEN
}

fn class_for_scope(scope: &str) -> Option<&'static str> {
    let class = if scope.starts_with("comment") {
        "airflow-code__tok--comment"
    } else if scope.starts_with("string") {
        "airflow-code__tok--string"
    } else if scope.starts_with("constant.numeric") {
        "airflow-code__tok--number"
    } else if scope.starts_with("constant.character.escape") {
        "airflow-code__tok--escape"
    } else if scope.starts_with("constant.language") || scope.starts_with("constant.other") {
        "airflow-code__tok--constant"
    } else if scope.starts_with("keyword.operator") {
        "airflow-code__tok--operator"
    } else if scope.starts_with("keyword") || scope.starts_with("storage") {
        "airflow-code__tok--keyword"
    } else if scope.starts_with("entity.name.tag") {
        "airflow-code__tok--tag"
    } else if scope.starts_with("entity.other.attribute-name") {
        "airflow-code__tok--attr"
    } else if scope.starts_with("entity.name.function") || scope.starts_with("entity.name.method") {
        "airflow-code__tok--function"
    } else if scope.starts_with("entity.name.type")
        || scope.starts_with("entity.name.class")
        || scope.starts_with("support.class")
        || scope.starts_with("support.type")
    {
        "airflow-code__tok--class"
    } else if scope.starts_with("entity.name") {
        "airflow-code__tok--function"
    } else if scope.starts_with("support.function") || scope.starts_with("support.constant") {
        "airflow-code__tok--builtin"
    } else if scope.starts_with("variable") {
        "airflow-code__tok--variable"
    } else if scope.starts_with("invalid") {
        "airflow-code__tok--invalid"
    } else if scope.starts_with("punctuation") {
        "airflow-code__tok--punctuation"
    } else {
        return None;
    };
    Some(class)
}

fn syntax_set() -> &'static SyntaxSet {
    // The default set is kept whole: syntect's dumps do not expose the grammar
    // sources a trimmed set would need. The five registered languages are the
    // only ones `Language` maps to, so the extra grammars are never selected.
    static SET: OnceLock<SyntaxSet> = OnceLock::new();
    SET.get_or_init(SyntaxSet::load_defaults_newlines)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(tokens: &[CodeToken]) -> String {
        tokens.iter().map(|token| token.text.as_str()).collect()
    }

    fn classes(tokens: &[CodeToken]) -> Vec<&'static str> {
        tokens.iter().map(|token| token.class).collect()
    }

    #[test]
    fn python_keywords_strings_and_comments_get_distinct_classes() {
        let lines = highlight(
            "from airflow.sdk import DAG\n# note\ndef hello(name):\n    value = \"x\"\n",
            Language::Python,
        );
        assert_eq!(lines.len(), 4);
        let first = classes(&lines[0]);
        assert!(first.contains(&"airflow-code__tok--keyword"));
        assert!(classes(&lines[1]).contains(&"airflow-code__tok--comment"));
        assert!(classes(&lines[2]).contains(&"airflow-code__tok--function"));
        assert!(classes(&lines[3]).contains(&"airflow-code__tok--string"));
    }

    #[test]
    fn json_sql_yaml_and_bash_highlight() {
        for (language, source, expected) in [
            (Language::Json, "{\"a\": 1}\n", "airflow-code__tok--number"),
            (
                Language::Sql,
                "SELECT 1 FROM t;\n",
                "airflow-code__tok--keyword",
            ),
            (Language::Yaml, "key: value\n", "airflow-code__tok--string"),
            (
                Language::Bash,
                "echo \"hi\"\n",
                "airflow-code__tok--builtin",
            ),
        ] {
            let lines = highlight(source, language);
            let classes: Vec<_> = lines.iter().flatten().map(|token| token.class).collect();
            assert!(
                classes.contains(&expected),
                "missing {expected} for {language:?}: {classes:?}"
            );
        }
    }

    #[test]
    fn plain_text_and_unknown_languages_render_one_token_per_line() {
        let lines = highlight("one\ntwo\n", Language::PlainText);
        assert_eq!(lines.len(), 2);
        assert_eq!(texts(&lines[0]), "one");
        assert_eq!(lines[0][0].class, TOKEN);

        let unknown = highlight("one\n", Language::from_token("rust"));
        assert_eq!(texts(&unknown[0]), "one");
        assert_eq!(unknown[0][0].class, TOKEN);
    }

    #[test]
    fn trailing_newline_does_not_add_a_phantom_line() {
        assert_eq!(highlight("a\n", Language::Python).len(), 1);
        assert_eq!(highlight("a\n\n", Language::Python).len(), 2);
        assert_eq!(highlight("", Language::Python), vec![vec![]]);
    }

    #[test]
    fn highlighted_text_round_trips_exactly() {
        let source = "def f(x):\n    return x + 1  # ✓\n";
        let joined: String = highlight(source, Language::Python)
            .iter()
            .map(|line| texts(line))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(joined, source.trim_end_matches('\n'));
    }

    #[test]
    fn crlf_and_lone_cr_are_normalized_away() {
        let crlf = highlight("def f():\r\n    return 1\r\n", Language::Python);
        assert_eq!(crlf.len(), 2);
        assert_eq!(texts(&crlf[0]), "def f():");
        assert_eq!(texts(&crlf[1]), "    return 1");
        assert!(
            crlf.iter()
                .flatten()
                .all(|token| !token.text.contains('\r'))
        );

        let cr = highlight("one\rtwo", Language::PlainText);
        assert_eq!(cr.len(), 2);
        assert_eq!(texts(&cr[0]), "one");
        assert_eq!(texts(&cr[1]), "two");
    }

    #[test]
    fn out_of_range_grammar_changes_terminate() {
        let mut stack = ScopeStack::new();
        let tokens = line_tokens(
            "a\n",
            &[(usize::MAX, syntect::parsing::ScopeStackOp::Noop)],
            &mut stack,
        );
        assert_eq!(texts(&tokens), "a");
        assert_eq!(tokens[0].class, TOKEN);
    }

    #[test]
    fn language_aliases_and_labels_match_prism() {
        assert_eq!(Language::from_token("py"), Language::Python);
        assert_eq!(Language::from_token("PYTHON"), Language::Python);
        assert_eq!(Language::from_token("yml"), Language::Yaml);
        assert_eq!(Language::from_token("shell"), Language::Bash);
        assert_eq!(Language::from_token("rust"), Language::PlainText);
        assert_eq!(Language::PlainText.label(), "text");
        assert_eq!(Language::Bash.label(), "bash");
    }
}
