//! Create minimal parquet file that triggers the bug.
//!
//! Data layout:
//! - Tag column
//!     - 3 tag values 'a', 'b', 'c' with rows sorted by tag values
//!     - When querying `tag IN ('a', 'c')` this creates range selector list: `[select, skip, select]`
//! - Time column
//!     - Times interleaved: even rows in predicate range, odd rows out of predicate range
//!     - When querying on a time range this creates a sparse selection to trigger Mask strategy

use arrow::array::{StringArray, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::sync::Arc;

// Time range constants (nanoseconds since epoch)
// 2024-01-01 07:00:00 UTC
const TIME_IN_RANGE_START: i64 = 1_704_092_400_000_000_000;
// 2024-01-01 12:00:00 UTC
const TIME_IN_RANGE_END: i64 = 1_704_110_400_000_000_000;
// 2024-01-01 03:00:00 UTC
const TIME_BEFORE_RANGE: i64 = 1_704_078_000_000_000_000;

fn main() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("tag", DataType::Utf8, false),
    ]));

    let tag_vals = ["a", "b", "c"];
    let rows_per_rg = 300;
    let num_row_groups = 2;
    let rows_per_tag = rows_per_rg / tag_vals.len();

    // Limit rows per page so each tag section spans multiple pages.
    // This ensures the skip section (tag='b') contains at least one full page.
    let rows_per_page = rows_per_tag / 3;

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_size(rows_per_rg)
        .set_data_page_row_count_limit(rows_per_page)
        .build();

    let file = File::create("test.parquet").unwrap();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();

    for _ in 0..num_row_groups {
        let mut row_idx = 0;
        for tag in &tag_vals {
            // Write each tag section as separate batch to trigger page breaks
            let mut times = Vec::with_capacity(rows_per_tag);
            let mut tags = Vec::with_capacity(rows_per_tag);

            for j in 0..rows_per_tag {
                // Interleave times: even=in-range, odd=out-of-range
                let time = if row_idx % 2 == 0 {
                    TIME_IN_RANGE_START + (j as i64 * 1_000_000) % (TIME_IN_RANGE_END - TIME_IN_RANGE_START)
                } else {
                    TIME_BEFORE_RANGE + (j as i64 * 1_000_000)
                };
                times.push(time);
                tags.push(*tag);
                row_idx += 1;
            }

            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(TimestampNanosecondArray::from(times)),
                    Arc::new(StringArray::from(tags)),
                ],
            )
            .unwrap();

            writer.write(&batch).unwrap();
        }
        writer.flush().unwrap();
    }

    writer.close().unwrap();
    println!("Created test.parquet");
}
