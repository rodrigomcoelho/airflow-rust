//! NDJSON consumer for `/ui/grid/ti_summaries/{dag_id}`.
//!
//! The reference reads one JSON object per line from a `ReadableStream` and keeps the partial
//! tail between chunks (`queries/useGridTISummaries.ts:88-118`). The buffer below is the same
//! parser without a DOM: each push returns the summaries that became complete, and the trailing
//! partial line stays buffered for the next chunk.

use airflow_ui_api::dto::grid::GridTISummaries;

/// Incremental NDJSON parser for grid TI summaries.
#[derive(Debug, Clone, Default)]
pub struct NdjsonBuffer {
    partial: String,
}

impl NdjsonBuffer {
    /// An empty buffer.
    pub fn new() -> Self {
        Self::default()
    }

    /// The incomplete trailing line, kept across chunks.
    pub fn partial(&self) -> &str {
        &self.partial
    }

    /// Appends `chunk` and returns every complete, non-blank line parsed as a summary.
    ///
    /// A malformed line is skipped instead of poisoning the rest of the stream; the reference
    /// rejects the whole fetch (`JSON.parse` inside the read loop), which loses earlier lines to
    /// the caller, while skipping keeps progressive data on the screen. Lines are trimmed of the
    /// `\r` a Windows proxy may leave.
    pub fn push_chunk(&mut self, chunk: &str) -> Vec<GridTISummaries> {
        self.partial.push_str(chunk);
        let mut summaries = Vec::new();
        let mut consumed = 0;
        while let Some(offset) = self.partial[consumed..].find('\n') {
            let end = consumed + offset;
            let line = self.partial[consumed..end].trim_end_matches('\r');
            if !line.trim().is_empty()
                && let Ok(summary) = serde_json::from_str::<GridTISummaries>(line)
            {
                summaries.push(summary);
            }
            consumed = end + 1;
        }
        if consumed > 0 {
            self.partial.drain(..consumed);
        }
        summaries
    }

    /// Parses every complete line and the trailing line, if it is valid JSON.
    ///
    /// Used by a buffered reader (tests, SSR fixtures); the streaming path uses
    /// [`Self::push_chunk`].
    pub fn finish(&mut self) -> Vec<GridTISummaries> {
        let tail = std::mem::take(&mut self.partial);
        let tail = tail.trim_end_matches('\r');
        if tail.trim().is_empty() {
            return Vec::new();
        }
        serde_json::from_str::<GridTISummaries>(tail)
            .ok()
            .into_iter()
            .collect()
    }
}

/// Parses a complete NDJSON body (fixtures and the buffered server helper).
pub fn parse_ndjson(body: &str) -> Vec<GridTISummaries> {
    let mut buffer = NdjsonBuffer::new();
    let mut summaries = buffer.push_chunk(body);
    summaries.extend(buffer.finish());
    summaries
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIRST: &str = r#"{"run_id":"manual__1","dag_id":"canary","task_instances":[]}"#;
    const SECOND: &str = r#"{"run_id":"manual__2","dag_id":"canary","task_instances":[]}"#;

    #[test]
    fn parses_one_summary_per_line() {
        let mut buffer = NdjsonBuffer::new();
        let summaries = buffer.push_chunk(&format!("{FIRST}\n{SECOND}\n"));
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].run_id, "manual__1");
        assert_eq!(summaries[1].run_id, "manual__2");
        assert!(buffer.partial().is_empty());
    }

    #[test]
    fn keeps_the_partial_tail_between_chunks() {
        let mut buffer = NdjsonBuffer::new();
        assert!(buffer.push_chunk(&FIRST[..20]).is_empty());
        assert_eq!(buffer.partial(), &FIRST[..20]);
        let summaries = buffer.push_chunk(&format!("{}\n", &FIRST[20..]));
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].run_id, "manual__1");
        assert!(buffer.partial().is_empty());
    }

    #[test]
    fn handles_crlf_blank_lines_and_multiple_lines_in_one_chunk() {
        let body = format!("\r\n{FIRST}\r\n\r\n{SECOND}\r\n");
        let summaries = parse_ndjson(&body);
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].run_id, "manual__1");
        assert_eq!(summaries[1].run_id, "manual__2");
    }

    #[test]
    fn skips_a_malformed_line_and_keeps_the_next_one() {
        let body = format!("{FIRST}\nnot-json\n{SECOND}\n");
        let summaries = parse_ndjson(&body);
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[1].run_id, "manual__2");
    }

    #[test]
    fn finish_parses_a_trailing_line_without_a_newline() {
        let mut buffer = NdjsonBuffer::new();
        assert!(buffer.push_chunk(FIRST).is_empty());
        let summaries = buffer.finish();
        assert_eq!(summaries.len(), 1);
        assert!(buffer.partial().is_empty());
    }

    #[test]
    fn a_split_multibyte_character_survives_because_chunks_are_strings() {
        // The browser decodes with `TextDecoder({stream: true})` before this buffer; the widget
        // receives already-decoded strings, so this only documents the contract.
        let line = r#"{"run_id":"run-é","dag_id":"canary","task_instances":[]}"#;
        let summaries = parse_ndjson(&format!("{line}\n"));
        assert_eq!(summaries[0].run_id, "run-é");
    }
}
