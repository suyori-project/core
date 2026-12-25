use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;
use suyori_config::{
    DeliveryPolicyConfig, LayoutDefinition, Predicate, RankingProfileConfig, RelationPredicate,
    ScoringRule, ShelfDefinition, ShelfPolicy, ShelfSource, SmartViewDefinition, SortRule,
};
use suyori_domain::DomainError;
use suyori_domain::export::{
    ExportBundleInput, ExportScope, read_and_verify_export_archive, write_export_archive,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalMedia, CanonicalRelation, ExternalId, LocalizedText, MediaDomain,
    MetadataContribution, RelationType, ReleaseStatus, merge_metadata,
};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, DeliveryMode, IntelSignal,
    StreamSpec, TransformWorkerSnapshot, delivery_policy_rejection, negotiate_delivery,
    parse_release_title, rank_candidates,
};
use suyori_domain::smart_view::{
    InMemoryDataset, compile_smart_view_sql, evaluate_layout, evaluate_smart_view_in_memory,
};
use suyori_domain::sync::{
    ConflictPolicy, LibraryEntryState, SyncReconcilePolicy, SyncRole, TrackerCapabilities,
    UnsupportedStatusStrategy, WatchStatus, reconcile_entry, scale_score_from_normalized,
    scale_score_to_normalized,
};
use suyori_domain::watch_together::{
    DEFAULT_DRIFT_TOLERANCE_SECONDS, LeaveOutcome, WatchTogetherRoomState, needs_seek_correction,
};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

#[path = "domain_engines/metadata.rs"]
mod metadata;

#[path = "domain_engines/reconciliation.rs"]
mod reconciliation;

#[path = "domain_engines/airing.rs"]
mod airing;

#[path = "domain_engines/views.rs"]
mod views;

#[path = "domain_engines/playback.rs"]
mod playback;

#[path = "domain_engines/watch_together_cases.rs"]
mod watch_together_cases;

#[path = "domain_engines/archives.rs"]
mod archives;
