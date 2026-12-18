//! `_token` cookie extraction shared by the REST front door and the UI server functions.
//!
//! Mirrors Starlette's `cookie_parser` (`starlette/requests.py:47-67`) and Python's
//! `http.cookies._unquote`: each `Cookie` header is split on `;` before any unquoting, the name and
//! value are trimmed, and quoted values decode octal/backslash escapes. Every `Cookie` header is
//! read in order because a browser holds one `_token` per cookie path, most specific first;
//! `request.cookies` only keeps the last one.

const COOKIE_NAME_JWT_TOKEN: &str = "_token";

/// Every `_token` cookie in the order the browser sent them, across all `Cookie` headers.
pub fn token_cookies<'a>(cookie_headers: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut tokens = Vec::new();
    for header in cookie_headers {
        for chunk in header.split(';') {
            let (name, value) = match chunk.split_once('=') {
                Some((name, value)) => (name, value),
                None => ("", chunk),
            };
            let (name, value) = (name.trim(), value.trim());
            if name.is_empty() && value.is_empty() {
                continue;
            }
            let value = unquote(value);
            if name == COOKIE_NAME_JWT_TOKEN {
                tokens.push(value);
            }
        }
    }
    tokens
}

/// Python `http.cookies._unquote`: only a value wrapped in quotes is decoded; inside, an octal
/// escape `\ooo` (`0`-`3` then two octal digits) yields that byte, any other `\x` yields `x`.
fn unquote(value: &str) -> String {
    let Some(inner) = value
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    else {
        return value.to_string();
    };
    let chars: Vec<char> = inner.chars().collect();
    let mut out = String::with_capacity(inner.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\\' {
            if i + 3 < chars.len()
                && matches!(chars[i + 1], '0'..='3')
                && matches!(chars[i + 2], '0'..='7')
                && matches!(chars[i + 3], '0'..='7')
            {
                let code = (chars[i + 1] as u32 - '0' as u32) * 64
                    + (chars[i + 2] as u32 - '0' as u32) * 8
                    + (chars[i + 3] as u32 - '0' as u32);
                if let Some(character) = char::from_u32(code) {
                    out.push(character);
                }
                i += 4;
                continue;
            }
            if let Some(next) = chars.get(i + 1) {
                out.push(*next);
                i += 2;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_token_cookie_is_read_in_order() {
        assert_eq!(
            token_cookies(["_token=first; _token=second"]),
            ["first", "second"]
        );
        assert_eq!(
            token_cookies(["a=1", "_token=from-second"]),
            ["from-second"]
        );
        assert_eq!(token_cookies(["a=1; _token = \"abc\" ; b=2"]), ["abc"]);
        assert_eq!(token_cookies(["_token="]), [""]);
        assert_eq!(token_cookies(["_token=; _token=second"]), ["", "second"]);
        assert!(token_cookies(["_token"]).is_empty());
        assert_eq!(token_cookies(["_token; _token=ok"]), ["ok"]);
        assert_eq!(token_cookies(["=v; _token=ok"]), ["ok"]);
        assert!(token_cookies(["a=1"]).is_empty());
        assert!(token_cookies(["; ;"]).is_empty());
        assert_eq!(token_cookies(["_token=a=b"]), ["a=b"]);
    }

    #[test]
    fn quoted_values_decode_like_python() {
        assert_eq!(unquote("\"abc\""), "abc");
        assert_eq!(unquote("\"a\\062b\""), "a2b");
        assert_eq!(unquote("\"a\\400b\""), "a400b");
        assert_eq!(unquote("\"a\\\"b\""), "a\"b");
        assert_eq!(unquote("\"a\\\\b\""), "a\\b");
        assert_eq!(unquote("abc\\062"), "abc\\062");
        assert_eq!(unquote("\"\""), "");
        assert_eq!(unquote("\""), "\"");
        assert_eq!(unquote("\"unterminated"), "\"unterminated");
        // Splitting happens before unquoting: the `;` inside quotes ends the chunk.
        assert_eq!(token_cookies(["x=1; _token=\"a;b\""]), ["\"a"]);
    }
}
