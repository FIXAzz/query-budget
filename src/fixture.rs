use std::{fs::File, path::Path, sync::Arc};

use datafusion::{
    arrow::{
        array::{Int64Array, RecordBatch, StringBuilder},
        datatypes::{DataType, Field, Schema},
    },
    common::Result,
    parquet::{arrow::ArrowWriter, file::properties::WriterProperties},
};

const ROWS_PER_GROUP: usize = 8192;
const PAYLOAD_BYTES: usize = 192;

/// Write contiguous ID row groups and pseudo-random sort keys and payload bytes.
/// Generation excludes system time, random state and external inputs.
pub fn write_fixture(path: &Path, rows: usize) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sort_key", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .set_dictionary_enabled(false)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create_new(path)?, schema.clone(), Some(properties))?;

    for start in (0..rows).step_by(ROWS_PER_GROUP) {
        let end = rows.min(start + ROWS_PER_GROUP);
        let ids = Int64Array::from_iter_values(start as i64..end as i64);
        let sort_keys =
            Int64Array::from_iter_values((start..end).map(|id| (mix(id as u64) >> 1) as i64));
        let buckets = Int64Array::from_iter_values((start..end).map(|id| (id % 64) as i64));

        let mut payloads = StringBuilder::with_capacity(end - start, (end - start) * PAYLOAD_BYTES);
        for id in start..end {
            let mut encoded = [b' '; PAYLOAD_BYTES];
            for (index, block) in encoded.chunks_mut(16).enumerate() {
                let mut random = mix((id as u64).wrapping_mul(67) + index as u64);
                for value in block {
                    *value = b"0123456789abcdef"[(random & 15) as usize];
                    random >>= 4;
                }
            }
            payloads.append_value(std::str::from_utf8(&encoded).expect("hex payload is UTF-8"));
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(sort_keys),
                Arc::new(buckets),
                Arc::new(payloads.finish()),
            ],
        )?;
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(())
}

fn mix(mut bits: u64) -> u64 {
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bits ^ (bits >> 31)
}
