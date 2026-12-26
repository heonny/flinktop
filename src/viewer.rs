use std::ops::Range;

use unicode_width::UnicodeWidthChar;

/// Scroll and search state of a node's text, wrapped to the screen width.
pub struct TextViewer {
    text: String,
    /// `text` with ASCII letters lowercased: the same byte offsets, so a match found
    /// here is a match in `text`.
    lower: String,
    /// Byte range of each screen row for `wrapped_width`.
    rows: Vec<Range<usize>>,
    /// `None` until the current text is wrapped.
    wrapped_width: Option<u16>,
    /// First row on screen; `usize::MAX` stands for "the end" until the height is known.
    top: usize,
    height: usize,
    pub follow: bool,
    pub search: Option<String>,
    /// Byte offset of the match last moved to; `n` and `N` continue from it, since the
    /// top row stops moving once the end of the text is on screen.
    current_match: Option<usize>,
    pub notice: Option<String>,
}

impl TextViewer {
    /// Opens at the end, where the latest log lines are.
    pub fn new(text: String) -> Self {
        Self {
            lower: text.to_ascii_lowercase(),
            text,
            rows: Vec::new(),
            wrapped_width: None,
            top: usize::MAX,
            height: 0,
            follow: false,
            search: None,
            current_match: None,
            notice: None,
        }
    }

    /// New content for the same file. Stays at the end when following or already there,
    /// otherwise on the same row number.
    pub fn replace_text(&mut self, text: String) {
        let at_end = self.follow || self.top >= self.max_top();
        self.lower = text.to_ascii_lowercase();
        self.text = text;
        self.wrapped_width = None;
        // Metrics reload on their own with the same layout; `n` then goes on from the
        // match instead of finding the same one again.
        self.current_match = self.current_match.filter(|at| {
            let rest = self.lower.get(*at..).unwrap_or("");
            self.search
                .as_ref()
                .is_some_and(|query| rest.starts_with(query))
        });
        if at_end {
            self.top = usize::MAX;
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// Wraps for `width` and clamps the scroll position for `height` rows.
    pub fn layout(&mut self, width: u16, height: u16) {
        if self.wrapped_width != Some(width) {
            self.rows = wrap_rows(&self.text, usize::from(width.max(1)));
            self.wrapped_width = Some(width);
        }
        self.height = usize::from(height);
        if self.follow {
            self.top = usize::MAX;
        }
        self.top = self.top.min(self.max_top());
    }

    pub fn visible_rows(&self) -> &[Range<usize>] {
        let end = (self.top + self.height).min(self.rows.len());
        &self.rows[self.top.min(end)..end]
    }

    /// `(first, last, total)` rows on screen, counted from 1; `None` for empty text.
    pub fn position(&self) -> Option<(usize, usize, usize)> {
        let shown = self.visible_rows().len();
        (shown > 0).then(|| (self.top + 1, self.top + shown, self.rows.len()))
    }

    pub fn scroll_by(&mut self, rows: isize) {
        self.follow = false;
        self.current_match = None;
        self.notice = None;
        self.top = self
            .top
            .min(self.max_top())
            .saturating_add_signed(rows)
            .min(self.max_top());
    }

    pub fn page(&mut self, pages: isize) {
        let page = self.height.saturating_sub(1).max(1) as isize;
        self.scroll_by(page * pages);
    }

    pub fn scroll_to_top(&mut self) {
        self.follow = false;
        self.current_match = None;
        self.top = 0;
    }

    pub fn scroll_to_end(&mut self) {
        self.current_match = None;
        self.top = self.max_top();
    }

    /// Byte ranges of `search` within `range`, for highlighting.
    pub fn matches_in(&self, range: Range<usize>) -> Vec<Range<usize>> {
        let Some(query) = self.search.as_deref().filter(|q| !q.is_empty()) else {
            return Vec::new();
        };
        // Widened by a query length on each side, so a match that wraps onto the next
        // row is still found and its part on this row highlighted.
        let reach = query.len() - 1;
        let mut start = range.start.saturating_sub(reach);
        while !self.lower.is_char_boundary(start) {
            start -= 1;
        }
        let mut end = (range.end + reach).min(self.lower.len());
        while !self.lower.is_char_boundary(end) {
            end += 1;
        }
        self.lower[start..end]
            .match_indices(query)
            .map(|(at, found)| start + at..start + at + found.len())
            .filter(|found| found.start < range.end && found.end > range.start)
            .map(|found| found.start.max(range.start)..found.end.min(range.end))
            .collect()
    }

    /// Moves to the match after the current one, or before it when `forward` is false,
    /// wrapping around the text. Without a current match it starts at the top row.
    pub fn find(&mut self, forward: bool) {
        let Some(query) = self.search.clone().filter(|q| !q.is_empty()) else {
            return;
        };
        self.follow = false;
        let top_start = self.rows.get(self.top).map_or(0, |row| row.start);
        let found = if forward {
            let from = self.current_match.map_or(top_start, |at| at + query.len());
            self.lower[from..]
                .find(&query)
                .map(|at| from + at)
                .or_else(|| self.lower.find(&query))
        } else {
            let before = self.current_match.unwrap_or(top_start);
            self.lower[..before]
                .rfind(&query)
                .or_else(|| self.lower.rfind(&query))
        };
        match found {
            Some(at) => {
                self.current_match = Some(at);
                self.top = self
                    .rows
                    .partition_point(|row| row.end <= at)
                    .min(self.max_top());
                self.notice = None;
            }
            None => self.notice = Some(format!("not found: {query}")),
        }
    }

    pub fn start_search(&mut self, query: &str) {
        self.search = Some(query.to_ascii_lowercase()).filter(|q| !q.is_empty());
        self.current_match = None;
        self.find(true);
    }

    fn max_top(&self) -> usize {
        self.rows.len().saturating_sub(self.height)
    }
}

/// Splits each line into rows of at most `width` display columns.
fn wrap_rows(text: &str, width: usize) -> Vec<Range<usize>> {
    let mut rows = Vec::new();
    let mut line_start = 0;
    for line in text.split_inclusive('\n') {
        let content = line.trim_end_matches(['\n', '\r']);
        let mut row_start = line_start;
        let mut used = 0;
        for (offset, ch) in content.char_indices() {
            let ch_width = ch.width().unwrap_or(0);
            if used + ch_width > width && line_start + offset > row_start {
                rows.push(row_start..line_start + offset);
                row_start = line_start + offset;
                used = 0;
            }
            used += ch_width;
        }
        rows.push(row_start..line_start + content.len());
        line_start += line.len();
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    fn viewer(text: &str, width: u16, height: u16) -> TextViewer {
        let mut viewer = TextViewer::new(text.to_owned());
        viewer.layout(width, height);
        viewer
    }

    fn shown(viewer: &TextViewer) -> Vec<&str> {
        viewer
            .visible_rows()
            .iter()
            .map(|row| &viewer.text()[row.clone()])
            .collect()
    }

    #[test]
    fn wraps_long_lines_and_keeps_empty_ones() {
        let rows = wrap_rows("abcdef\n\n작업이름\n", 4);
        let text = "abcdef\n\n작업이름\n";
        let rows: Vec<&str> = rows.iter().map(|r| &text[r.clone()]).collect();
        assert_eq!(rows, ["abcd", "ef", "", "작업", "이름"]);
    }

    #[test]
    fn opens_at_the_end_and_scrolls_within_bounds() {
        let mut v = viewer("1\n2\n3\n4\n5\n", 10, 2);
        assert_eq!(shown(&v), ["4", "5"]);
        v.scroll_by(-10);
        assert_eq!(shown(&v), ["1", "2"]);
        v.page(1);
        assert_eq!(shown(&v), ["2", "3"]);
        v.scroll_to_end();
        v.scroll_by(5);
        assert_eq!(shown(&v), ["4", "5"]);
    }

    #[test]
    fn new_text_keeps_the_end_in_view_only_when_it_was_there() {
        let mut v = viewer("1\n2\n3\n", 10, 2);
        v.replace_text("1\n2\n3\n4\n".to_owned());
        v.layout(10, 2);
        assert_eq!(shown(&v), ["3", "4"]);
        v.scroll_to_top();
        v.replace_text("1\n2\n3\n4\n5\n".to_owned());
        v.layout(10, 2);
        assert_eq!(shown(&v), ["1", "2"]);
    }

    #[test]
    fn a_reload_with_the_same_layout_keeps_the_current_match() {
        let mut viewer = TextViewer::new("heap 1\nheap 2\nheap 3\n".to_owned());
        viewer.layout(20, 1);
        viewer.scroll_to_top();
        viewer.start_search("heap");
        viewer.replace_text("heap 4\nheap 5\nheap 6\n".to_owned());
        viewer.layout(20, 1);
        viewer.find(true);
        assert_eq!(shown(&viewer), ["heap 5"]);
    }

    #[test]
    fn search_is_case_insensitive_and_wraps_around() {
        let mut v = viewer("ERROR one\nb\nc\nerror two\nd\n", 20, 1);
        v.scroll_to_top();
        v.start_search("Error");
        assert_eq!(shown(&v), ["ERROR one"]);
        v.find(true);
        assert_eq!(shown(&v), ["error two"]);
        v.find(true);
        assert_eq!(shown(&v), ["ERROR one"]);
        v.find(false);
        assert_eq!(shown(&v), ["error two"]);
        let row = v.visible_rows()[0].clone();
        let first_word = row.start..row.start + 5;
        assert_eq!(v.matches_in(row), [first_word]);
        let mut at_end = viewer("x error 1\nerror 2\nerror 3\n", 20, 2);
        at_end.start_search("error");
        at_end.find(true);
        at_end.find(true);
        assert_eq!(at_end.current_match, Some(2));
        v.start_search("absent");
        assert_eq!(v.notice.as_deref(), Some("not found: absent"));
        v.scroll_by(1);
        assert_eq!(v.notice, None);
        v.start_search("");
        assert_eq!(v.search, None);
    }

    #[test]
    fn highlights_both_parts_of_a_match_split_by_wrapping() {
        let mut v = viewer("abcdefgh\n", 4, 2);
        v.search = Some("cdef".to_owned());
        let (first_part, second_part) = (2..4, 4..6);
        assert_eq!(v.matches_in(0..4), [first_part]);
        assert_eq!(v.matches_in(4..8), [second_part]);
    }

    #[test]
    fn empty_text_and_degenerate_sizes_do_not_panic() {
        let mut v = viewer("", 10, 5);
        assert_eq!(v.position(), None);
        let mut long = viewer("a long line\nand another\n", 0, 0);
        assert_eq!(long.position(), None);
        long.replace_text("x".to_owned());
        long.layout(0, 3);
        assert_eq!(shown(&long), ["x"]);
        v.find(false);
        v.page(1);
    }
}
