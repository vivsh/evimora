use crate::{ClaimView, SearchRequest, SearchTimeline, ValidTime};
use chrono::{DateTime, Utc};

/// Resolves simple relative/date expressions and skips time-only candidates for ordinary queries.
pub(super) fn analyze_temporal_query(request: &mut SearchRequest, now: DateTime<Utc>) {
    if request.timeline != SearchTimeline::default() {
        return;
    }
    let text = request.text.to_lowercase();
    if text.contains("all time") || text.contains(" ever ") {
        request.timeline.view = ClaimView::AllVersions;
        request.timeline.valid_time = ValidTime::Any;
    } else if text.contains("historical") || text.contains("in the past") {
        request.timeline.valid_time = ValidTime::Before(now);
    } else if text.contains("yesterday") {
        request.timeline.valid_time = ValidTime::At(now - chrono::Duration::days(1));
    } else if text.contains("tomorrow") {
        request.timeline.valid_time = ValidTime::At(now + chrono::Duration::days(1));
    } else if text.contains("as of")
        && let Some(at) = date_in_query(&text)
    {
        request.timeline.valid_time = ValidTime::At(at);
    }
    if request.timeline == SearchTimeline::default()
        && (request.weights.lexical > 0.0
            || request.weights.vector > 0.0
            || request.weights.entity > 0.0)
    {
        request.weights.temporal = 0.0;
    }
    request.timeline.reference_time = Some(match request.timeline.valid_time {
        ValidTime::At(at) | ValidTime::Before(at) | ValidTime::After(at) => at,
        ValidTime::Between { start, .. } => start,
        ValidTime::Current | ValidTime::Any => now,
    });
}

fn date_in_query(text: &str) -> Option<DateTime<Utc>> {
    text.split_whitespace().find_map(|token| {
        let token = token.trim_matches(|c: char| !c.is_ascii_digit() && c != '-');
        chrono::NaiveDate::parse_from_str(token, "%Y-%m-%d")
            .ok()?
            .and_hms_opt(0, 0, 0)
            .map(|date| date.and_utc())
    })
}

#[cfg(test)]
#[path = "tests/temporal.rs"]
mod tests;
