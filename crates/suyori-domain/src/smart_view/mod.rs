//! Server-evaluated SmartView typed AST compiler (parameterized PostgreSQL SQL),
//! deterministic in-memory evaluator, and Shelf presentation layout engine (ADR-0006).

mod compiler;
mod evaluator;
mod layout;

pub use compiler::{CompiledSql, SqlParam, compile_smart_view_sql};
pub use evaluator::{EvaluatedMediaItem, InMemoryDataset, evaluate_smart_view_in_memory};
pub use layout::{RenderedShelfResult, evaluate_layout};
