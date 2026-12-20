//! Batch only after deduplication. The NNTP source accepts at most 100
//! candidates. A smaller batch can still reach the ConnectRPC byte limit.
use super::Refs;
use suyori_contracts::buffa::Message;
use suyori_contracts::connectrpc::service::{
    DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_MAX_REQUEST_BODY_SIZE,
};
use suyori_contracts::suyori::plugin::v1::{AnalyzeCandidatesRequest, ReleaseCandidate};

const MAX_CANDIDATES: usize = 100;

pub(super) fn budget(refs: &Refs) -> usize {
    // The analysis envelope includes both the media and the episode. The
    // availability envelope only includes the episode, so both fit.
    let envelope = AnalyzeCandidatesRequest {
        media: Some(refs.media.clone()).into(),
        episode: refs.episode.clone().into(),
        ..Default::default()
    };
    let limit = DEFAULT_MAX_REQUEST_BODY_SIZE.min(DEFAULT_MAX_MESSAGE_SIZE);
    limit.saturating_sub(envelope.try_encoded_len().map_or(limit, |n| n as usize))
}

pub(super) fn count(input: &[ReleaseCandidate], mut remaining: usize) -> usize {
    input
        .iter()
        .take(MAX_CANDIDATES)
        .take_while(|candidate| {
            let Ok(bytes) = candidate.try_encoded_len() else {
                return false;
            };
            // One field tag plus at most five bytes for a uint32 length prefix.
            let Some(next) = remaining.checked_sub(bytes as usize + 6) else {
                return false;
            };
            remaining = next;
            true
        })
        .count()
}

pub(super) fn analysis(input: &[ReleaseCandidate]) -> Vec<ReleaseCandidate> {
    let mut visible = input.to_vec();
    // The HTTP source needs the direct URL to test availability. No analyst
    // needs a download capability, including for direct HTTP releases.
    for item in &mut visible {
        item.payload_uri.clear();
    }
    visible
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stop_before_oversize_records_and_enforce_category_limit() {
        let item = ReleaseCandidate {
            title: "Example".repeat(100),
            ..Default::default()
        };
        let one = item.try_encoded_len().unwrap() as usize + 6;
        let batch = vec![item; 150];
        assert_eq!(count(&batch, one - 1), 0);
        assert_eq!(count(&batch, one), 1);
        assert_eq!(count(&batch, one * 2 - 1), 1);
        assert_eq!(count(&batch, one * 2), 2);
        assert_eq!(count(&batch, one * 150), 100);
    }
}
