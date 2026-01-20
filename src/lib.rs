//! Reproducer for parquet 57.1.0 bug where Mask selection strategy tries to read skipped pages.

#[cfg(test)]
mod tests {
    use arrow::array::{StringArray, TimestampNanosecondArray};
    use futures::TryStreamExt;
    use parquet::arrow::arrow_reader::{
        ArrowPredicateFn, ArrowReaderOptions, RowFilter, RowSelection, RowSelector,
    };
    use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
    use tokio::fs::File;

    const TIME_IN_RANGE_START: i64 = 1_704_092_400_000_000_000;
    const TIME_IN_RANGE_END: i64 = 1_704_110_400_000_000_000;

    #[tokio::test]
    async fn test_mask_strategy_with_missing_pages() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/test.parquet");
        let file = File::open(path).await.unwrap();

        let options = ArrowReaderOptions::new().with_page_index(true);
        let builder = ParquetRecordBatchStreamBuilder::new_with_options(file, options)
            .await
            .unwrap();
        let metadata = builder.metadata().clone();

        // Skip middle 100 rows (tag='b') per row group.
        // Simulates page index pruning for SQL query: `tag IN ('a', 'c')`
        let mut selectors = Vec::new();
        for _ in 0..metadata.num_row_groups() {
            selectors.push(RowSelector::select(100));
            selectors.push(RowSelector::skip(100));
            selectors.push(RowSelector::select(100));
        }
        let selection = RowSelection::from(selectors);

        // Predicate 1: tag IN ('a', 'c')
        let tag_predicate = ArrowPredicateFn::new(
            parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [1]),
            |batch| {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                Ok(col
                    .iter()
                    .map(|t| t.map(|v| v == "a" || v == "c"))
                    .collect())
            },
        );

        // Predicate 2: time >= START
        let time_gte_predicate = ArrowPredicateFn::new(
            parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [0]),
            |batch| {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap();
                Ok(col
                    .iter()
                    .map(|t| t.map(|v| v >= TIME_IN_RANGE_START))
                    .collect())
            },
        );

        // Predicate 3: time < END
        let time_lt_predicate = ArrowPredicateFn::new(
            parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [0]),
            |batch| {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap();
                Ok(col
                    .iter()
                    .map(|t| t.map(|v| v < TIME_IN_RANGE_END))
                    .collect())
            },
        );

        let row_filter = RowFilter::new(vec![
            Box::new(tag_predicate),
            Box::new(time_gte_predicate),
            Box::new(time_lt_predicate),
        ]);

        // Output projection: Only tag column. Does not include time column
        let projection = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [1]);

        let stream = builder
            .with_row_filter(row_filter)
            .with_row_selection(selection)
            .with_projection(projection)
            .build()
            .unwrap();

        stream.try_collect::<Vec<_>>().await.unwrap();
    }
}
