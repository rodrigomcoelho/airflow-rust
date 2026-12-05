//! A pure-Rust port of the parts of [`anser`](https://github.com/IonicaBizau/anser) 2.3.5 that the
//! React log viewer uses.
//!
//! Upstream parses every row with `AnsiRenderer.tsx`: it removes backspaced characters, strips
//! `\r`, turns SGR codes into `{ content, fg, bg, decoration }` bundles, drops empty bundles, and
//! maps the 16 standard ANSI RGB values to Chakra tokens. Only the **last** decoration is applied
//! (so `bold+underline` renders underline), and `reverse` is a no-op in the style mapping after
//! anser has already swapped the colours.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/AnsiRenderer.tsx`.

/// One ANSI colour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnsiColor {
    /// One of the 16 standard colours, 0 = black … 15 = bright white.
    Standard(u8),
    /// An xterm 256-colour palette index.
    Fixed(u8),
    /// A 24-bit colour.
    Rgb(u8, u8, u8),
}

impl AnsiColor {
    /// The RGB value anser reports for this colour.
    ///
    /// The standard palette is the xterm one anser embeds, not the terminal
    /// theme; the viewer keys its token mapping off these exact RGB strings.
    pub fn rgb(self) -> (u8, u8, u8) {
        match self {
            Self::Standard(index) => STANDARD_RGB[(index as usize).min(15)],
            Self::Fixed(index) => fixed_rgb(index),
            Self::Rgb(r, g, b) => (r, g, b),
        }
    }

    /// The CSS colour: a Chakra semantic token for the 16 standard RGB values,
    /// otherwise a literal `rgb(...)`, exactly like `rgbToChakraColorMap`.
    pub fn css(self) -> String {
        let (r, g, b) = self.rgb();
        match STANDARD_TOKENS
            .iter()
            .find(|(rgb, _)| *rgb == (r, g, b))
            .map(|(_, token)| *token)
        {
            Some(token) => format!("var(--chakra-colors-{token})"),
            None => format!("rgb({r}, {g}, {b})"),
        }
    }
}

/// The xterm standard palette as anser reports it.
const STANDARD_RGB: [(u8, u8, u8); 16] = [
    (0, 0, 0),
    (187, 0, 0),
    (0, 187, 0),
    (187, 187, 0),
    (0, 0, 187),
    (187, 0, 187),
    (0, 187, 187),
    (187, 187, 187),
    (85, 85, 85),
    (255, 85, 85),
    (85, 255, 85),
    (255, 255, 85),
    (85, 85, 255),
    (255, 85, 255),
    (85, 255, 255),
    (255, 255, 255),
];

/// `rgbToChakraColorMap` from `AnsiRenderer.tsx`.
const STANDARD_TOKENS: [((u8, u8, u8), &str); 16] = [
    ((0, 0, 0), "gray-900"),
    ((0, 0, 187), "blue-fg"),
    ((0, 187, 0), "green-fg"),
    ((0, 187, 187), "cyan-fg"),
    ((0, 255, 0), "green-400"),
    ((85, 85, 85), "black"),
    ((85, 85, 255), "blue-400"),
    ((85, 255, 255), "cyan-400"),
    ((187, 0, 0), "red-fg"),
    ((187, 0, 187), "purple-fg"),
    ((187, 187, 0), "yellow-fg"),
    ((187, 187, 187), "gray-100"),
    ((255, 85, 85), "red-400"),
    ((255, 85, 255), "purple-400"),
    ((255, 255, 85), "yellow-400"),
    ((255, 255, 255), "white"),
];

fn fixed_rgb(index: u8) -> (u8, u8, u8) {
    if index < 16 {
        return STANDARD_RGB[index as usize];
    }
    if index < 232 {
        let cube = index - 16;
        let steps = [0, 95, 135, 175, 215, 255];
        let r = steps[(cube / 36) as usize];
        let g = steps[((cube % 36) / 6) as usize];
        let b = steps[(cube % 6) as usize];
        return (r, g, b);
    }
    let gray = 8 + 10 * (index - 232);
    (gray, gray, gray)
}

/// An SGR text decoration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Decoration {
    /// `1` → font weight bold.
    Bold,
    /// `2` → opacity 0.5.
    Dim,
    /// `3` → italic.
    Italic,
    /// `4` → underlined.
    Underline,
    /// `5` → `text-decoration: blink` (the browser decides whether to honour it).
    Blink,
    /// `7` → anser swaps colours; the style mapping ignores this decoration.
    Reverse,
    /// `8` → `visibility: hidden`.
    Hidden,
    /// `9` → line-through.
    Strikethrough,
}

/// The effective style of one text span.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnsiStyle {
    /// Foreground colour, already swapped when `Reverse` is active.
    pub fg: Option<AnsiColor>,
    /// Background colour, already swapped when `Reverse` is active.
    pub bg: Option<AnsiColor>,
    /// Active decorations in application order.
    pub decorations: Vec<Decoration>,
}

impl AnsiStyle {
    /// The decoration the renderer applies: anser exposes only the last one.
    pub fn decoration(&self) -> Option<Decoration> {
        self.decorations.last().copied()
    }
}

/// One coloured run of text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnsiSpan {
    /// Text with every escape sequence removed.
    pub text: String,
    /// Effective foreground/background/decoration.
    pub style: AnsiStyle,
}

/// Parses a line into coloured spans, reproducing `AnsiRenderer.tsx`.
pub fn parse_ansi(input: &str) -> Vec<AnsiSpan> {
    let processed = fix_backspace(&input.replace('\r', ""));
    let chars: Vec<char> = processed.chars().collect();
    let mut spans = Vec::new();
    let mut style = AnsiStyle::default();
    let mut text = String::new();
    let mut index = 0;

    while index < chars.len() {
        let ch = chars[index];
        if ch == '\u{1b}' {
            let Some(next) = chars.get(index + 1).copied() else {
                break;
            };
            if next == '[' {
                let (consumed, params, final_byte) = read_csi(&chars[index + 2..]);
                if final_byte == Some('m') {
                    flush(&mut spans, &mut text, &style);
                    apply_sgr(&mut style, &params);
                }
                index += 2 + consumed;
                continue;
            }
            if next == ']' {
                index = skip_osc(&chars, index + 2);
                continue;
            }
            // `ESC ( 0` and friends select a charset and consume one more byte.
            index += if is_charset_introducer(next) { 3 } else { 2 };
            continue;
        }
        if ch == '\u{9b}' {
            let (consumed, params, final_byte) = read_csi(&chars[index + 1..]);
            if final_byte == Some('m') {
                flush(&mut spans, &mut text, &style);
                apply_sgr(&mut style, &params);
            }
            index += 1 + consumed;
            continue;
        }
        text.push(ch);
        index += 1;
    }
    flush(&mut spans, &mut text, &style);
    spans
}

/// The plain text of a line: ANSI escapes are removed and backspaces applied.
pub fn ansi_to_text(input: &str) -> String {
    parse_ansi(input)
        .into_iter()
        .map(|span| span.text)
        .collect()
}

fn is_charset_introducer(ch: char) -> bool {
    matches!(ch, '(' | ')' | '*' | '+' | '-' | '.' | '/')
}

/// Reads a CSI sequence after `ESC [` (or after the 8-bit `CSI`), returning
/// the number of characters consumed including the final byte, the raw
/// parameter/intermediate string, and the final byte.
fn read_csi(chars: &[char]) -> (usize, String, Option<char>) {
    let mut params = String::new();
    for (offset, ch) in chars.iter().enumerate() {
        let value = *ch as u32;
        if (0x40..=0x7e).contains(&value) {
            return (offset + 1, params, Some(*ch));
        }
        params.push(*ch);
    }
    (chars.len(), params, None)
}

/// Skips an OSC string until BEL or `ESC \`.
fn skip_osc(chars: &[char], mut index: usize) -> usize {
    while index < chars.len() {
        match chars[index] {
            '\u{7}' => return index + 1,
            '\u{1b}' if chars.get(index + 1) == Some(&'\\') => return index + 2,
            _ => index += 1,
        }
    }
    index
}

fn flush(spans: &mut Vec<AnsiSpan>, text: &mut String, style: &AnsiStyle) {
    if text.is_empty() {
        return;
    }
    let mut effective = style.clone();
    if effective.decorations.contains(&Decoration::Reverse) {
        let fg = effective.fg.unwrap_or(AnsiColor::Standard(15));
        let bg = effective.bg.unwrap_or(AnsiColor::Standard(0));
        effective.fg = Some(bg);
        effective.bg = Some(fg);
    }
    spans.push(AnsiSpan {
        text: std::mem::take(text),
        style: effective,
    });
}

fn apply_sgr(style: &mut AnsiStyle, raw: &str) {
    let params: Vec<u16> = raw
        .split(';')
        .map(|part| part.parse::<u16>().unwrap_or(0))
        .collect();
    let params = if params.is_empty() { vec![0] } else { params };
    let mut index = 0;

    while index < params.len() {
        let code = params[index];
        match code {
            0 => *style = AnsiStyle::default(),
            1 => push_decoration(style, Decoration::Bold),
            2 => push_decoration(style, Decoration::Dim),
            3 => push_decoration(style, Decoration::Italic),
            4 => push_decoration(style, Decoration::Underline),
            5 => push_decoration(style, Decoration::Blink),
            7 => push_decoration(style, Decoration::Reverse),
            8 => push_decoration(style, Decoration::Hidden),
            9 => push_decoration(style, Decoration::Strikethrough),
            22 => remove_decorations(style, &[Decoration::Bold, Decoration::Dim]),
            23 => remove_decorations(style, &[Decoration::Italic]),
            24 => remove_decorations(style, &[Decoration::Underline]),
            25 => remove_decorations(style, &[Decoration::Blink]),
            27 => remove_decorations(style, &[Decoration::Reverse]),
            28 => remove_decorations(style, &[Decoration::Hidden]),
            29 => remove_decorations(style, &[Decoration::Strikethrough]),
            30..=37 => style.fg = Some(AnsiColor::Standard((code - 30) as u8)),
            38 => {
                let (color, consumed) = extended_color(&params[index + 1..]);
                if let Some(color) = color {
                    style.fg = Some(color);
                }
                index += consumed;
            }
            39 => style.fg = None,
            40..=47 => style.bg = Some(AnsiColor::Standard((code - 40) as u8)),
            48 => {
                let (color, consumed) = extended_color(&params[index + 1..]);
                if let Some(color) = color {
                    style.bg = Some(color);
                }
                index += consumed;
            }
            49 => style.bg = None,
            90..=97 => style.fg = Some(AnsiColor::Standard((code - 90 + 8) as u8)),
            100..=107 => style.bg = Some(AnsiColor::Standard((code - 100 + 8) as u8)),
            _ => {}
        }
        index += 1;
    }
}

/// Parses `5;n` or `2;r;g;b` after a `38`/`48`, returning the colour and how
/// many extra parameters it consumed.
fn extended_color(params: &[u16]) -> (Option<AnsiColor>, usize) {
    match params.first() {
        Some(5) => (
            params.get(1).map(|index| AnsiColor::Fixed(*index as u8)),
            2.min(params.len()),
        ),
        Some(2) => {
            let color = match (params.get(1), params.get(2), params.get(3)) {
                (Some(r), Some(g), Some(b)) => Some(AnsiColor::Rgb(*r as u8, *g as u8, *b as u8)),
                _ => None,
            };
            (color, 4.min(params.len()))
        }
        _ => (None, 0),
    }
}

fn push_decoration(style: &mut AnsiStyle, decoration: Decoration) {
    if !style.decorations.contains(&decoration) {
        style.decorations.push(decoration);
    }
}

fn remove_decorations(style: &mut AnsiStyle, decorations: &[Decoration]) {
    style
        .decorations
        .retain(|active| !decorations.contains(active));
}

/// Removes a non-newline character before every backspace, repeatedly, exactly
/// like `fixBackspace` in `AnsiRenderer.tsx`.
fn fix_backspace(input: &str) -> String {
    let mut current = input.to_string();
    loop {
        let mut next = String::with_capacity(current.len());
        let mut chars = current.chars().peekable();
        let mut removed = false;
        while let Some(ch) = chars.next() {
            if chars.peek() == Some(&'\u{8}') {
                // The pair `ch` + backspace disappears; a newline before a
                // backspace is kept because the upstream regex excludes it.
                if ch != '\n' {
                    chars.next();
                    removed = true;
                    continue;
                }
            }
            next.push(ch);
        }
        if !removed {
            return next;
        }
        current = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_text_is_one_unstyled_span() {
        assert_eq!(
            parse_ansi("hello"),
            vec![AnsiSpan {
                text: "hello".into(),
                style: AnsiStyle::default(),
            }]
        );
    }

    #[test]
    fn basic_colours_map_to_standard_tokens() {
        let spans = parse_ansi("\u{1b}[31mred\u{1b}[0m plain");
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Standard(1)));
        assert_eq!(
            spans[0].style.fg.unwrap().css(),
            "var(--chakra-colors-red-fg)"
        );
        assert_eq!(spans[1].text, " plain");
    }

    #[test]
    fn bright_backgrounds_and_resets() {
        let spans = parse_ansi("\u{1b}[102;97mx\u{1b}[39;49my");
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Standard(15)));
        assert_eq!(spans[0].style.bg, Some(AnsiColor::Standard(10)));
        assert_eq!(spans[1].style.fg, None);
        assert_eq!(spans[1].style.bg, None);
    }

    #[test]
    fn fixed_palette_uses_the_xterm_cube_and_grays() {
        assert_eq!(AnsiColor::Fixed(16).rgb(), (0, 0, 0));
        assert_eq!(AnsiColor::Fixed(21).rgb(), (0, 0, 255));
        assert_eq!(AnsiColor::Fixed(231).rgb(), (255, 255, 255));
        assert_eq!(AnsiColor::Fixed(232).rgb(), (8, 8, 8));
        assert_eq!(AnsiColor::Fixed(255).rgb(), (238, 238, 238));
        // A fixed colour that matches a standard RGB value still becomes the token.
        assert_eq!(AnsiColor::Fixed(196).css(), "rgb(255, 0, 0)");
        assert_eq!(AnsiColor::Fixed(1).css(), "var(--chakra-colors-red-fg)");
    }

    #[test]
    fn rgb_colours_are_literal() {
        let spans = parse_ansi("\u{1b}[38;2;1;2;3mrgb\u{1b}[48;5;208mbg");
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Rgb(1, 2, 3)));
        assert_eq!(spans[1].style.bg, Some(AnsiColor::Fixed(208)));
        assert_eq!(spans[1].style.bg.unwrap().css(), "rgb(255, 135, 0)");
    }

    #[test]
    fn only_the_last_decoration_survives_the_style_mapping() {
        let spans = parse_ansi("\u{1b}[1;4mboth");
        assert_eq!(spans[0].style.decoration(), Some(Decoration::Underline));
        let spans = parse_ansi("\u{1b}[4;1mboth");
        assert_eq!(spans[0].style.decoration(), Some(Decoration::Bold));
    }

    #[test]
    fn reverse_swaps_colours_and_defaults() {
        let spans = parse_ansi("\u{1b}[7mno colours");
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Standard(0)));
        assert_eq!(spans[0].style.bg, Some(AnsiColor::Standard(15)));
        assert_eq!(spans[0].style.decoration(), Some(Decoration::Reverse));

        let spans = parse_ansi("\u{1b}[31;44;7mswap");
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Standard(4)));
        assert_eq!(spans[0].style.bg, Some(AnsiColor::Standard(1)));
    }

    #[test]
    fn non_sgr_sequences_are_removed() {
        assert_eq!(ansi_to_text("a\u{1b}[2Kb\u{1b}[1Ac"), "abc");
        assert_eq!(ansi_to_text("a\u{1b}]0;title\u{7}b"), "ab");
        assert_eq!(ansi_to_text("a\u{1b}]0;title\u{1b}\\b"), "ab");
        assert_eq!(ansi_to_text("a\u{1b}(Bb"), "ab");
    }

    #[test]
    fn backspaces_eat_one_character_and_carriage_returns_are_dropped() {
        assert_eq!(ansi_to_text("abc\u{8}d"), "abd");
        assert_eq!(ansi_to_text("ab\u{8}\u{8}"), "");
        assert_eq!(ansi_to_text("a\r\nb"), "a\nb");
        assert_eq!(ansi_to_text("a\n\u{8}b"), "a\n\u{8}b");
    }

    #[test]
    fn empty_runs_are_dropped() {
        let spans = parse_ansi("\u{1b}[31m\u{1b}[32mx");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].text, "x");
        assert_eq!(spans[0].style.fg, Some(AnsiColor::Standard(2)));
    }
}

/// One piece of a linkified line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UrlSegment {
    /// The text.
    pub text: String,
    /// Whether this piece is an `http(s)://` URL.
    pub url: bool,
}

/// Splits a line around `http(s)://` URLs, roughly matching `urlRegex` in
/// `constants/urlRegex.ts`. Plain text is returned as one segment.
pub fn split_urls(text: &str) -> Vec<UrlSegment> {
    let chars: Vec<char> = text.chars().collect();
    let mut segments = Vec::new();
    let mut plain = String::new();
    let mut index = 0;
    while index < chars.len() {
        let rest: String = chars[index..].iter().take(8).collect();
        let scheme_len = if rest.starts_with("https://") {
            8
        } else if rest.starts_with("http://") {
            7
        } else {
            0
        };
        if scheme_len == 0 {
            plain.push(chars[index]);
            index += 1;
            continue;
        }
        let mut end = index + scheme_len;
        while end < chars.len() && is_url_char(chars[end]) {
            end += 1;
        }
        while end > index + scheme_len && is_trailing_punctuation(chars[end - 1]) {
            end -= 1;
        }
        if !plain.is_empty() {
            segments.push(UrlSegment {
                text: std::mem::take(&mut plain),
                url: false,
            });
        }
        segments.push(UrlSegment {
            text: chars[index..end].iter().collect(),
            url: true,
        });
        index = end;
    }
    if !plain.is_empty() {
        segments.push(UrlSegment {
            text: plain,
            url: false,
        });
    }
    if segments.is_empty() {
        segments.push(UrlSegment {
            text: text.to_string(),
            url: false,
        });
    }
    segments
}

fn is_url_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || "-._~:/?#[]@!$&'()*+,;=%".contains(ch)
}

fn is_trailing_punctuation(ch: char) -> bool {
    ".,;:!?)]}'\"".contains(ch)
}

#[cfg(test)]
mod url_tests {
    use super::*;

    #[test]
    fn splits_http_and_https_urls() {
        assert_eq!(
            split_urls("see https://airflow.apache.org/docs#x and http://a.b/c"),
            vec![
                UrlSegment {
                    text: "see ".into(),
                    url: false
                },
                UrlSegment {
                    text: "https://airflow.apache.org/docs#x".into(),
                    url: true
                },
                UrlSegment {
                    text: " and ".into(),
                    url: false
                },
                UrlSegment {
                    text: "http://a.b/c".into(),
                    url: true
                },
            ]
        );
    }

    #[test]
    fn trims_trailing_punctuation_and_leaves_plain_text_alone() {
        assert_eq!(
            split_urls("open (https://example.com/x)."),
            vec![
                UrlSegment {
                    text: "open (".into(),
                    url: false
                },
                UrlSegment {
                    text: "https://example.com/x".into(),
                    url: true
                },
                UrlSegment {
                    text: ").".into(),
                    url: false
                },
            ]
        );
        assert_eq!(
            split_urls("no links here"),
            vec![UrlSegment {
                text: "no links here".into(),
                url: false
            }]
        );
    }
}
