//! Validate cross-bundle references before accepting requests.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use suyori_config::{
    CatalogBundle, CatalogDefinition, ConfigError, ConfigError::InvalidPresentation,
    LayoutDefinition, ShelfBundle, ShelfDefinition, ShelfPolicy, ShelfSource, SmartViewBundle,
    SmartViewDefinition,
};
use suyori_domain::DomainError;
use suyori_domain::smart_view::{SqlParam, compile_smart_view_sql};
use uuid::Uuid;

/// Loaded presentation bundles (Catalogs, SmartViews, Shelves).
#[derive(Debug, Clone)]
pub struct LoadedPresentation {
    /// Raw catalog definitions keyed by ID.
    pub catalogs: BTreeMap<String, CatalogDefinition>,
    /// SmartView AST definitions keyed by ID.
    pub smart_views: BTreeMap<String, SmartViewDefinition>,
    /// Placement layouts keyed by placement name (`home`, `anime_home`, etc.).
    pub layouts: BTreeMap<String, LayoutDefinition>,
    /// Operator shelf override policy.
    pub shelf_policy: ShelfPolicy,
}

impl Default for LoadedPresentation {
    fn default() -> Self {
        Self {
            catalogs: BTreeMap::new(),
            smart_views: BTreeMap::new(),
            layouts: BTreeMap::new(),
            shelf_policy: ShelfPolicy {
                allow_profile_overrides: true,
                locked_shelf_ids: Vec::new(),
            },
        }
    }
}

impl LoadedPresentation {
    /// Validate schemas, unique IDs, shelf order and compiled SmartView references.
    pub fn load_from_paths(
        base_dir: &Path,
        catalog_files: &[String],
        smart_view_files: &[String],
        shelf_files: &[String],
    ) -> Result<Self, ConfigError> {
        let read = |field: &'static str, index: usize, name: &str| {
            std::fs::read_to_string(base_dir.join(name)).map_err(|source| ConfigError::Io {
                field: format!("presentation.{field}[{index}]"),
                source,
            })
        };
        let mut loaded = Self::default();
        for (index, file) in catalog_files.iter().enumerate() {
            for cat in CatalogBundle::from_yaml_str(&read("catalog_files", index, file)?)?.catalogs
            {
                insert(&mut loaded.catalogs, cat.id.clone(), cat, "catalog")?;
            }
        }
        for (index, file) in smart_view_files.iter().enumerate() {
            for view in
                SmartViewBundle::from_yaml_str(&read("smart_view_files", index, file)?)?.views
            {
                insert(&mut loaded.smart_views, view.id.clone(), view, "view")?;
            }
        }
        for (index, file) in shelf_files.iter().enumerate() {
            let bundle = ShelfBundle::from_yaml_str(&read("shelf_files", index, file)?)?;
            loaded.shelf_policy.allow_profile_overrides &= bundle.policy.allow_profile_overrides;
            loaded
                .shelf_policy
                .locked_shelf_ids
                .extend(bundle.policy.locked_shelf_ids);
            for layout in bundle.layouts {
                insert(
                    &mut loaded.layouts,
                    layout.placement.clone(),
                    layout,
                    "layout",
                )?;
            }
        }
        loaded.validate()?;
        Ok(loaded)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        for view in self.smart_views.values() {
            let query =
                compile_smart_view_sql(view, Uuid::nil(), &self.smart_views).map_err(|error| {
                    match error {
                        DomainError::CyclicSmartView(_) => {
                            InvalidPresentation("cyclic SmartView reference".into())
                        }
                        _ => InvalidPresentation("invalid SmartView query or reference".into()),
                    }
                })?;
            for binding in query.params {
                if let SqlParam::CatalogIds(id) = binding {
                    let source = self.catalogs.get(&id).ok_or_else(|| {
                        InvalidPresentation("unknown SmartView catalog reference".into())
                    })?;
                    if view.domain != "mixed"
                        && view.base_catalog_ref.as_ref() == Some(&id)
                        && view.domain != source.domain
                    {
                        return Err(InvalidPresentation(
                            "base_catalog_ref has the wrong domain".into(),
                        ));
                    }
                }
            }
            if let Some(base) = view
                .base_view_ref
                .as_ref()
                .and_then(|s| self.smart_views.get(s))
                && base.domain != "mixed"
                && view.domain != "mixed"
                && view.domain != base.domain
            {
                return Err(InvalidPresentation(
                    "base_view_ref has the wrong domain".into(),
                ));
            }
        }
        for layout in self.layouts.values() {
            let mut before = BTreeSet::new();
            for (index, shelf) in layout.shelves.iter().enumerate() {
                let found = match &shelf.source {
                    ShelfSource::SmartView { smart_view_ref } => {
                        self.smart_views.contains_key(smart_view_ref)
                    }
                    ShelfSource::Catalog { catalog_ref } => self.catalogs.contains_key(catalog_ref),
                };
                if !found {
                    return Err(InvalidPresentation(format!(
                        "unknown source at shelves[{index}].source"
                    )));
                }
                if shelf
                    .exclude_items_from_shelves
                    .iter()
                    .any(|id| !before.contains(id))
                {
                    return Err(InvalidPresentation(format!(
                        "shelves[{index}] excludes a shelf that was not rendered earlier"
                    )));
                }
                if !before.insert(shelf.id.clone()) {
                    return Err(InvalidPresentation(format!(
                        "duplicate id at shelves[{index}].id"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Only request a raw feed in domain browsing if a visible shelf exposes it.
    /// Feeds used to derive a filtered view are not raw browse sources.
    pub(crate) fn browse_catalog(&self, id: &str, roles: &BTreeSet<String>) -> bool {
        self.shelves().any(|s| {
            matches!(&s.source, ShelfSource::Catalog{catalog_ref} if catalog_ref==id)
                && visible(s, roles)
        })
    }

    /// Unplaced views remain callable for collection and discovery clients.
    pub(crate) fn view_visible(&self, id: &str, roles: &BTreeSet<String>) -> bool {
        let mut bound = false;
        for shelf in self.shelves() {
            if matches!(&shelf.source,ShelfSource::SmartView{smart_view_ref} if smart_view_ref==id)
            {
                bound = true;
                if visible(shelf, roles) {
                    return true;
                }
            }
        }
        !bound
    }

    fn shelves(&self) -> impl Iterator<Item = &ShelfDefinition> {
        self.layouts.values().flat_map(|layout| &layout.shelves)
    }
}

pub(crate) fn visible(shelf: &ShelfDefinition, roles: &BTreeSet<String>) -> bool {
    shelf.visible_to_roles.is_empty()
        || shelf
            .visible_to_roles
            .iter()
            .any(|role| roles.contains(role))
}

fn insert<T>(
    map: &mut BTreeMap<String, T>,
    id: String,
    value: T,
    kind: &'static str,
) -> Result<(), ConfigError> {
    if map.insert(id, value).is_some() {
        return Err(InvalidPresentation(format!("duplicate {kind} identifier")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn presentation(views: serde_json::Value) -> LoadedPresentation {
        let mut pres = LoadedPresentation::default();
        for view in views.as_array().unwrap() {
            let v: SmartViewDefinition = serde_json::from_value(view.clone()).unwrap();
            pres.smart_views.insert(v.id.clone(), v);
        }
        pres
    }

    fn view(id: &str, domain: &str) -> serde_json::Value {
        json!({"id":id,"title":id,"domain":domain,"uses":["discovery"]})
    }

    #[test]
    fn startup_rejects_invalid_graphs_and_domain_mismatches() {
        let mut child = view("child", "movie");
        child["base_view_ref"] = json!("base");
        assert!(presentation(json!([child])).validate().is_err());
        let mut base = view("base", "show");
        assert!(presentation(json!([child, base])).validate().is_err());
        base["domain"] = json!("mixed");
        assert!(presentation(json!([child, base])).validate().is_ok());
        base["filter"] = json!({"in_view":"child"});
        assert!(presentation(json!([child, base])).validate().is_err());

        child["base_view_ref"] = json!(null);
        child["base_catalog_ref"] = json!("trending");
        let mut pres = presentation(json!([child]));
        assert!(pres.validate().is_err());
        pres.catalogs.insert("trending".into(),serde_json::from_value(json!({
            "id":"trending","title":"trending","domain":"show","source":{"type":"local_canonical"}
        })).unwrap());
        assert!(pres.validate().is_err());
    }

    #[test]
    fn presentation_errors_omit_identifiers_and_compiler_details() {
        let marker = "rejected_input_marker";
        let mut child = view(marker, "anime");
        child["base_view_ref"] = json!(marker);
        let error = presentation(json!([child])).validate().unwrap_err();
        assert!(error.to_string().contains("cyclic"));
        assert!(!format!("{error:?}").contains(marker));

        let mut ids = BTreeMap::from([(marker.to_owned(), ())]);
        let error = insert(&mut ids, marker.into(), (), "view").unwrap_err();
        assert!(error.to_string().contains("duplicate view"));
        assert!(!format!("{error:?}").contains(marker));
    }

    #[test]
    fn restricted_and_derived_feeds_are_not_raw_browse_sources() {
        let mut pres = presentation(json!([view("staff", "anime")]));
        let restricted = json!({"id":"staff","title":"Staff","source":{"smart_view_ref":"staff"},"visible_to_roles":["staff"]});
        let layout: LayoutDefinition = serde_json::from_value(json!({
            "placement":"home","shelves":[restricted]
        }))
        .unwrap();
        pres.layouts.insert("home".into(), layout.clone());
        assert!(pres.validate().is_ok());
        assert!(!pres.view_visible("staff", &BTreeSet::new()));
        assert!(pres.view_visible("staff", &BTreeSet::from(["staff".to_owned()])));
        assert!(!pres.browse_catalog("staff", &BTreeSet::new()));
        pres.layouts
            .get_mut("home")
            .unwrap()
            .shelves
            .extend(layout.shelves);
        assert!(pres.validate().is_err());
        pres.smart_views.clear();
        assert!(pres.validate().is_err());
        assert!(
            insert(
                &mut pres.layouts,
                "home".into(),
                serde_json::from_value(json!({
                    "placement":"home","shelves":[]
                }))
                .unwrap(),
                "layout"
            )
            .is_err()
        );
    }
}
