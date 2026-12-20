//! Bind referenced feeds, including nested views and scoring predicates,
//! once per request. A hidden shelf does not issue any provider requests.
use crate::api::discovery;
use crate::state::{CoreState, LoadedPresentation};
use crate::store::{ProfileRecord, media_pg::CatalogMembers};
use std::collections::BTreeMap;
use std::sync::Arc;
use suyori_config::{ShelfSource, SmartViewDefinition};
use suyori_contracts::connectrpc::ConnectError;
use suyori_domain::smart_view::{SqlParam, compile_smart_view_sql};
use uuid::Uuid;

pub(super) struct Selection<'a> {
    state: &'a Arc<CoreState>,
    presentation: &'a LoadedPresentation,
    profile: &'a ProfileRecord,
    catalogs: BTreeMap<String, CatalogMembers>,
}

impl<'a> Selection<'a> {
    pub(super) fn new(
        state: &'a Arc<CoreState>,
        presentation: &'a LoadedPresentation,
        profile: &'a ProfileRecord,
    ) -> Self {
        Self {
            state,
            presentation,
            profile,
            catalogs: BTreeMap::new(),
        }
    }

    pub(super) fn source(&self, source: &ShelfSource) -> Result<SmartViewDefinition, ConnectError> {
        match source {
            ShelfSource::SmartView { smart_view_ref } => self
                .presentation
                .smart_views
                .get(smart_view_ref)
                .cloned()
                .ok_or_else(|| ConnectError::internal("missing view definition")),
            ShelfSource::Catalog { catalog_ref } => {
                let catalog = self
                    .presentation
                    .catalogs
                    .get(catalog_ref)
                    .ok_or_else(|| ConnectError::internal("missing catalog definition"))?;
                Ok(SmartViewDefinition {
                    id: catalog.id.clone(),
                    title: catalog.title.clone(),
                    domain: catalog.domain.clone(),
                    uses: vec![],
                    builtin: None,
                    base_catalog_ref: Some(catalog.id.clone()),
                    base_view_ref: None,
                    filter: None,
                    scoring: vec![],
                    sort: vec![],
                    deduplicate_by: Default::default(),
                    limit: 500,
                })
            }
        }
    }

    pub(super) async fn select(
        &mut self,
        view: &SmartViewDefinition,
    ) -> Result<(Vec<Uuid>, bool), ConnectError> {
        let definitions = &self.presentation.smart_views;
        let query = compile_smart_view_sql(view, self.profile.profile_id, definitions)
            .map_err(|_| ConnectError::internal("invalid view definition"))?;
        #[cfg(test)]
        if let crate::store::DataStore::Memory(data) = &self.state.store {
            let guard = data.read().await;
            let items = suyori_domain::smart_view::evaluate_smart_view_in_memory(
                view,
                &guard.dataset,
                self.profile.profile_id,
                definitions,
            )
            .map_err(|_| ConnectError::internal("invalid reference view"))?;
            return Ok((items.into_iter().map(|i| i.canonical_id).collect(), false));
        }
        let mut degraded = false;
        for param in &query.params {
            let SqlParam::CatalogIds(id) = param else {
                continue;
            };
            if !self.catalogs.contains_key(id) {
                let catalog = self
                    .presentation
                    .catalogs
                    .get(id)
                    .ok_or_else(|| ConnectError::internal("unknown catalog"))?;
                let result = discovery::members(
                    self.state,
                    self.profile.into(),
                    catalog,
                    discovery::window(self.presentation, id),
                )
                .await
                .map_err(|_| ConnectError::unavailable("cannot load catalog"))?;
                self.catalogs.insert(id.clone(), result);
            }
            degraded |= self.catalogs.get(id).is_some_and(|c| c.degraded);
        }
        let ids = self
            .state
            .store
            .select_view(self.profile, query, &self.catalogs)
            .await
            .map_err(|_| ConnectError::internal("cannot run view query"))?;
        Ok((ids, degraded))
    }
}
