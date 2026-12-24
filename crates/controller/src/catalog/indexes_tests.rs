use super::{parse, Action, IndexStatement};

fn accepted(sql: &str) -> IndexStatement {
    parse(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message()))
}

#[test]
fn create_index_reads_names_and_ivf_options() {
    for (sql, table, column, name, vector) in [
        (
            "CREATE INDEX Idx ON docs USING INVERTED (Body)",
            "docs",
            "body",
            "idx",
            None,
        ),
        (
            r#"CREATE INDEX "Idx" ON s."Docs" USING inverted ("Body")"#,
            r#"s."Docs""#,
            "Body",
            "Idx",
            None,
        ),
        (
            "CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 1)",
            "docs",
            "v",
            "idx",
            Some((1, "l2".to_string())),
        ),
        (
            "CREATE INDEX idx ON docs USING ivf_flat (v) WITH (METRIC = 'dot', num_partitions = 65536)",
            "docs",
            "v",
            "idx",
            Some((65_536, "dot".to_string())),
        ),
    ] {
        let index = accepted(sql);
        assert!(matches!(index.action, Action::Create), "{sql}");
        assert_eq!(index.table_name, table, "{sql}");
        assert_eq!(index.column.as_deref(), Some(column), "{sql}");
        assert_eq!(index.name, name, "{sql}");
        assert_eq!(index.vector, vector, "{sql}");
        assert_eq!(index.target_rows, None, "{sql}");
    }
}

#[test]
fn table_calls_read_their_arguments_and_default_target_rows() {
    for (sql, table, column, rows) in [
        ("CALL compact_table('docs')", "docs", None, 1_000_000),
        ("CALL compact_table('it''s', 1)", "it's", None, 1),
        (
            "CALL compact_table('docs', 100000000)",
            "docs",
            None,
            100_000_000,
        ),
        (
            "CALL rewrite_table('docs', 'body')",
            "docs",
            Some("body"),
            1_000_000,
        ),
        (
            "CALL rewrite_table('it''s', 'a''b', 7)",
            "it's",
            Some("a'b"),
            7,
        ),
    ] {
        let index = accepted(sql);
        assert!(
            match column {
                None => matches!(index.action, Action::Compact),
                Some(_) => matches!(index.action, Action::Rewrite),
            },
            "{sql}"
        );
        assert_eq!(index.table_name, table, "{sql}");
        assert_eq!(index.column.as_deref(), column, "{sql}");
        assert_eq!(index.name, "", "{sql}");
        assert_eq!(index.vector, None, "{sql}");
        assert_eq!(index.target_rows, Some(rows), "{sql}");
    }
}

#[test]
fn index_calls_read_the_table_and_index() {
    for (sql, action) in [
        ("CALL drop_fts_index('it''s', 'Idx')", Action::Drop),
        ("CALL optimize_fts_index('it''s', 'Idx')", Action::Optimize),
        ("CALL drop_vector_index('it''s', 'Idx')", Action::DropVector),
        (
            "CALL optimize_vector_index('it''s', 'Idx')",
            Action::OptimizeVector,
        ),
    ] {
        let index = accepted(sql);
        assert_eq!(index.action as u8, action as u8, "{sql}");
        assert_eq!(index.table_name, "it's", "{sql}");
        assert_eq!(index.name, "Idx", "{sql}");
        assert_eq!(index.column, None, "{sql}");
        assert_eq!(index.vector, None, "{sql}");
        assert_eq!(index.target_rows, None, "{sql}");
    }
}

#[test]
fn rejected_statements_keep_their_messages() {
    for (sql, message) in [
        ("SELECT 1", "Unsupported index statement"),
        ("CREATE EXTERNAL TABLE t STORED AS CSV LOCATION 'x'", "Unsupported index statement"),
        ("CALL compact_table('a'); CALL compact_table('b')", "Exactly one statement is required"),
        // CREATE INDEX
        ("CREATE INDEX ON docs USING INVERTED (body)", "Index name required"),
        ("CREATE INDEX idx ON docs (body)", "Use CREATE INDEX name ON table USING INVERTED (column)"),
        ("CREATE INDEX idx ON docs USING btree (body)", "Use CREATE INDEX name ON table USING INVERTED (column)"),
        ("CREATE INDEX a.idx ON docs USING INVERTED (body)", "Use CREATE INDEX name ON table USING INVERTED (column)"),
        ("CREATE INDEX idx ON docs USING INVERTED (a, b)", "Use CREATE INDEX name ON table USING INVERTED (column)"),
        ("CREATE INDEX idx ON docs USING INVERTED (lower(body))", "Index requires one column name"),
        ("CREATE INDEX idx ON docs USING INVERTED (body DESC)", "Index requires one column name"),
        ("CREATE UNIQUE INDEX idx ON docs USING INVERTED (body)", "Unsupported index options"),
        ("CREATE INDEX IF NOT EXISTS idx ON docs USING INVERTED (body)", "Unsupported index options"),
        ("CREATE INDEX idx ON docs USING INVERTED (body) WHERE id > 1", "Unsupported index options"),
        ("CREATE INDEX idx ON docs USING INVERTED (body) WITH (num_partitions = 1)", "Unsupported index options"),
        // IVF_FLAT options
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v)", "IVF_FLAT requires num_partitions"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (metric = 'l2')", "IVF_FLAT requires num_partitions"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions)", "Use WITH (num_partitions = N, metric = 'l2')"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 'a')", "num_partitions must be an integer"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 1.5)", "invalid digit found in string"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 0)", "num_partitions must be from 1 to 65536"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 65537)", "num_partitions must be from 1 to 65536"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (metric = 1)", "metric must be a string"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (metric = 'L2')", "metric must be l2, cosine or dot"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 1, num_partitions = 2)", "Unsupported or duplicate IVF_FLAT option"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (metric = 'l2', metric = 'l2')", "Unsupported or duplicate IVF_FLAT option"),
        ("CREATE INDEX idx ON docs USING IVF_FLAT (v) WITH (lists = 1)", "Unsupported or duplicate IVF_FLAT option"),
        // Options are checked before the name and columns.
        ("CREATE INDEX a.idx ON docs USING IVF_FLAT (a, b) WITH (lists = 1)", "Unsupported or duplicate IVF_FLAT option"),
        ("CREATE INDEX a.idx ON docs USING IVF_FLAT (a, b) WITH (num_partitions = 1)", "Use CREATE INDEX name ON table USING INVERTED (column)"),
        ("CREATE UNIQUE INDEX idx ON docs USING IVF_FLAT (v) WITH (num_partitions = 1)", "Unsupported index options"),
        // rewrite_table
        ("CALL rewrite_table", "Use CALL rewrite_table('table','column'[, target_rows])"),
        ("CALL rewrite_table('docs')", "Use CALL rewrite_table('table','column'[, target_rows])"),
        ("CALL rewrite_table('docs', body)", "Rewrite arguments must be literals"),
        ("CALL rewrite_table('docs', 1)", "Use CALL rewrite_table('table','column'[, target_rows])"),
        ("CALL rewrite_table('docs', 'body', 1.5)", "invalid digit found in string"),
        ("CALL rewrite_table('docs', 'body', 0)", "Invalid rewrite target rows"),
        ("CALL rewrite_table('docs', 'body', 100000001)", "Invalid rewrite target rows"),
        ("CALL rewrite_table('docs', 'body', 1, 2)", "Use CALL rewrite_table('table','column'[, target_rows])"),
        ("CALL rewrite_table('docs', 'body', 01)", "Unsupported index options"),
        ("CALL rewrite_table(DISTINCT 'docs', 'body')", "Unsupported index options"),
        // compact_table
        ("CALL compact_table", "Use CALL compact_table('table'[, target_rows])"),
        ("CALL compact_table()", "Compaction requires a table name"),
        ("CALL compact_table(docs)", "Compaction table must be a string literal"),
        ("CALL compact_table(1)", "Compaction table must be a string literal"),
        ("CALL compact_table('docs', '1')", "Compaction target must be an integer literal"),
        ("CALL compact_table('docs', -1)", "Use CALL compact_table('table'[, target_rows])"),
        ("CALL compact_table('docs', 1.5)", "invalid digit found in string"),
        ("CALL compact_table('docs', 0)", "Compaction target rows must be from 1 to 100000000"),
        ("CALL compact_table('docs', 100000001)", "Compaction target rows must be from 1 to 100000000"),
        ("CALL compact_table('docs', 1, 2)", "Use CALL compact_table('table'[, target_rows])"),
        ("CALL compact_table(DISTINCT 'docs')", "Unsupported index options"),
        // Index calls
        ("CALL other('docs', 'idx')", "Unknown index operation"),
        ("CALL drop_fts_index", "Index operation requires two string literals"),
        ("CALL drop_fts_index('docs')", "Use CALL operation('table','index')"),
        ("CALL drop_fts_index('docs', 1)", "Use string literals"),
        ("CALL drop_fts_index('docs', idx)", "Use string literals"),
        ("CALL drop_fts_index('docs', 'idx', 'x')", "Use CALL operation('table','index')"),
        ("CALL drop_fts_index(DISTINCT 'docs', 'idx')", "Unsupported index options"),
    ] {
        let Err(status) = parse(sql) else {
            panic!("accepted: {sql}");
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{sql}");
        assert_eq!(status.message(), message, "{sql}");
    }
}
