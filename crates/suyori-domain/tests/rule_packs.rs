//! The Show signals below come from the public shows-trash pack analyzing
//! a normalized 1080p Prowlarr search result over AnalyzeCandidates.
use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, IntelSignal, rank_candidates,
};

#[test]
fn selected_packs_control_weight_overrides_and_badges() {
    let candidate = CandidateInput {
        parsed: None,
        title: "Example.Series.S01E05.1080p.WEB-DL.DDP5.1.H.264-EXAMPLE".into(),
        candidate_id: "wire".into(),
        protocol: "bittorrent".into(),
        size_bytes: 1_073_741_824,
        source_plugin_id: "source".into(),
        availability: CandidateAvailabilityState::InstantCached,
    };
    let mut signals: Vec<_> = [
        ("full_hd", 15, "1080p"),
        ("web_source", 17, "WEB-DL"),
        ("enhanced_audio", 10, "DD+"),
    ]
    .into_iter()
    .map(|(key, hint, badge)| IntelSignal {
        pack_id: Some("shows-trash".into()),
        candidate_id: "wire".into(),
        signal_key: key.into(),
        score_delta_hint: hint,
        badges: vec![badge.into()],
    })
    .collect();
    let rank = |signals: &[IntelSignal], profile: &RankingProfileConfig| {
        rank_candidates(
            std::slice::from_ref(&candidate),
            signals,
            profile,
            &ClientProfile::default(),
            &DeliveryPolicyConfig::default(),
        )
        .0
    };
    let mut profile = RankingProfileConfig::default();
    let baseline = rank(&[], &profile)[0].total_score;
    let boosted = rank(&signals, &profile);
    assert_eq!(boosted[0].total_score, baseline + 42);
    assert!(boosted[0].badges.iter().any(|b| b == "DD+"));
    assert_eq!(
        boosted[0].badges.iter().filter(|b| *b == "1080p").count(),
        1
    );
    profile.signal_weights.insert("web_source".into(), -30);
    assert_eq!(rank(&signals, &profile)[0].total_score, baseline - 5);
    profile.rule_packs = vec!["tv-safe-compat".into()];
    let disabled = rank(&signals, &profile);
    assert_eq!(disabled[0].total_score, baseline);
    assert!(!disabled[0].badges.iter().any(|b| b == "DD+"));
    signals.push(IntelSignal {
        pack_id: None,
        candidate_id: "wire".into(),
        signal_key: "independent".into(),
        score_delta_hint: 7,
        badges: vec![],
    });
    assert_eq!(rank(&signals, &profile)[0].total_score, baseline + 7);
    profile.rule_packs.push("shows-trash".into());
    assert_eq!(rank(&signals, &profile)[0].total_score, baseline + 2);
    profile.max_size_bytes = Some(candidate.size_bytes - 1);
    assert!(rank(&signals, &profile).is_empty());
    profile.max_size_bytes = None;
    profile.allowed_protocols = vec!["http_direct".into()];
    assert!(rank(&signals, &profile).is_empty());
}
