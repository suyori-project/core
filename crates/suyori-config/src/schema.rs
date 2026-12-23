//! Embedded Draft 2020-12 JSON Schemas synced from `suyori-project/contracts`.

use jsonschema::error::ValidationErrorKind;
use serde_json::Value;

use crate::ConfigError;

/// Raw `config.schema.json` (v1).
pub const CONFIG_SCHEMA_JSON: &str = include_str!("../schemas/v1/config.schema.json");
/// Raw `catalog-bundle.schema.json` (v1).
pub const CATALOG_BUNDLE_SCHEMA_JSON: &str =
    include_str!("../schemas/v1/catalog-bundle.schema.json");
/// Raw `smart-view-bundle.schema.json` (v1).
pub const SMART_VIEW_BUNDLE_SCHEMA_JSON: &str =
    include_str!("../schemas/v1/smart-view-bundle.schema.json");
/// Raw `shelf-bundle.schema.json` (v1).
pub const SHELF_BUNDLE_SCHEMA_JSON: &str = include_str!("../schemas/v1/shelf-bundle.schema.json");
/// Raw `export-manifest.schema.json` (v1).
pub const EXPORT_MANIFEST_SCHEMA_JSON: &str =
    include_str!("../schemas/v1/export-manifest.schema.json");
/// Raw `export-record.schema.json` (v1).
pub const EXPORT_RECORD_SCHEMA_JSON: &str = include_str!("../schemas/v1/export-record.schema.json");

/// Validate a parsed JSON value against an embedded Draft 2020-12 schema string.
pub fn validate_against_schema(
    schema_name: &str,
    schema_json: &str,
    instance: &Value,
) -> Result<(), ConfigError> {
    let schema_val: Value = serde_json::from_str(schema_json)?;
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema_val)
        .map_err(|err| ConfigError::SchemaValidation {
            schema: schema_name.to_owned(),
            errors: vec![format!("failed to compile schema at {}", err.schema_path())],
        })?;

    let errors: Vec<String> = validator
        .iter_errors(instance)
        // Only the rule path comes from the embedded schema. Instance paths
        // may contain arbitrary keys, and the formatted error includes values.
        .map(|err| {
            let rule = err.evaluation_path();
            match err.kind() {
                // The name of a missing required field is also schema-defined.
                ValidationErrorKind::Required { property } => {
                    format!("  - {rule}: missing {property}")
                }
                _ => format!("  - {rule}"),
            }
        })
        .collect();

    if errors.is_empty() {
        Ok(())
    } else {
        Err(ConfigError::SchemaValidation {
            schema: schema_name.to_owned(),
            errors,
        })
    }
}
