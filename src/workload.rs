use std::{
    hash::{DefaultHasher, Hasher},
    path::Path,
    sync::Arc,
};

use datafusion::{
    arrow::row::{RowConverter, SortField},
    common::{DataFusionError, Result},
    execution::{
        memory_pool::MemoryPool,
        runtime_env::{RuntimeEnv, RuntimeEnvBuilder},
    },
    physical_plan::{ExecutionPlan, execute_stream},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext},
};
use futures::TryStreamExt;
use serde::Serialize;

pub const SORT: &str = "SELECT id, sort_key, payload FROM events ORDER BY sort_key, id";
pub const SHORT: &str = "SELECT bucket, CAST(SUM(id) AS BIGINT) AS id_sum, COUNT(*) AS event_count     FROM events WHERE id < 8192 AND bucket < 8 GROUP BY bucket ORDER BY bucket";

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Fingerprint {
    pub rows: u64,
    pub checksum: String,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct SpillStats {
    pub files_written: usize,
    pub bytes_written: usize,
}

impl SpillStats {
    fn from_plan(plan: &dyn ExecutionPlan) -> Self {
        let mut total = Self::default();
        if let Some(metrics) = plan.metrics() {
            total.files_written = metrics.spill_count().unwrap_or(0);
            total.bytes_written = metrics.spilled_bytes().unwrap_or(0);
        }
        for child in plan.children() {
            let child = Self::from_plan(child.as_ref());
            total.files_written += child.files_written;
            total.bytes_written += child.bytes_written;
        }
        total
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct LiveDisk {
    pub limit: u64,
    pub bytes: u64,
    pub files: usize,
}

/// One group's sessions share the same memory handle and native disk manager.
pub struct GroupRuntime {
    context: SessionContext,
    runtime: Arc<RuntimeEnv>,
}

impl GroupRuntime {
    pub async fn new(
        pool: Arc<dyn MemoryPool>,
        parquet_path: &Path,
        scratch: &Path,
        disk_limit: u64,
    ) -> Result<Self> {
        let path = parquet_path.to_str().ok_or_else(|| {
            DataFusionError::Configuration("The demo needs a UTF-8 Parquet path".into())
        })?;
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .with_temp_file_path(scratch)
                .with_max_temp_directory_size(disk_limit)
                .with_max_spill_merge_fan_in(8)
                .build()?,
        );
        let config = SessionConfig::new()
            .with_batch_size(1024)
            .with_target_partitions(1)
            .with_sort_spill_reservation_bytes(512 * 1024);
        let context = SessionContext::new_with_config_rt(config, runtime.clone());
        context
            .register_parquet("events", path, ParquetReadOptions::default())
            .await?;
        Ok(Self { context, runtime })
    }

    pub async fn query(&self, sql: &str) -> Result<(Fingerprint, SpillStats)> {
        let plan = self.context.sql(sql).await?.create_physical_plan().await?;
        let mut stream = execute_stream(plan.clone(), self.context.task_ctx())?;
        let converter = RowConverter::new(
            stream
                .schema()
                .fields()
                .iter()
                .map(|field| SortField::new(field.data_type().clone()))
                .collect(),
        )?;
        let mut digest = DefaultHasher::new();
        let mut rows = 0;

        while let Some(batch) = stream.try_next().await? {
            let encoded = converter.convert_columns(batch.columns())?;
            for row in &encoded {
                // Include a boundary marker so rebatching cannot affect the result.
                digest.write_usize(row.as_ref().len());
                digest.write(row.as_ref());
                rows += 1;
            }
        }
        drop(stream);

        Ok((
            Fingerprint {
                rows,
                checksum: format!("{:016x}", digest.finish()),
            },
            SpillStats::from_plan(plan.as_ref()),
        ))
    }

    pub fn disk(&self) -> LiveDisk {
        let disk = &self.runtime.disk_manager;
        let usage = disk.spilling_progress();
        LiveDisk {
            limit: disk.max_temp_directory_size(),
            bytes: usage.current_bytes,
            files: usage.active_files_count,
        }
    }
}
