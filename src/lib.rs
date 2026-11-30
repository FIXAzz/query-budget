//! Hierarchical resource accounting for embedded DataFusion.

mod memory;

pub use memory::{Budget, Snapshot, Usage};

pub mod demo;
pub mod fixture;
pub mod workload;
