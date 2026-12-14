use super::*;
use crate::ScanOperation;
use datafusion::{arrow::datatypes::Schema, prelude::SessionContext};

fn table() -> LanceTable {
    LanceTable {
        snapshot: Snapshot {
            uri: "s3://test-bucket/catalog/items".into(),
            version: 1,
            schema: Schema::empty(),
            fragments: Vec::new(),
            mutation_id: uuid::Uuid::new_v4().to_string(),
            fixed_mutation_id: false,
            append_creation: None,
        },
        scan_scope: Some("local_scope".into()),
        scoped_delete: None,
    }
}

#[test]
fn a_frontend_can_map_the_bound_scope_without_changing_the_stock_decoder() -> Result<()> {
    let name = TableReference::bare("items");
    let ctx = SessionContext::new();
    let table = table();
    let codec = LogicalCodec::with_scope_encoder(Arc::new(|scope: &str, uri: &str, operation| {
        assert_eq!(scope, "local_scope");
        assert_eq!(uri, "s3://test-bucket/catalog/items");
        assert_eq!(operation, ScanOperation::Read);
        Ok("wire_scope".into())
    }));
    let schema = datafusion::catalog::TableProvider::schema(&table);
    let mut bytes = Vec::new();
    codec.try_encode_table_provider(&name, Arc::new(table), &mut bytes)?;
    let stock = LogicalCodec::default();
    let provider = stock.try_decode_table_provider(&bytes, &name, schema, &ctx.task_ctx())?;
    let provider = provider.downcast_ref::<crate::LanceProvider>().unwrap();
    assert_eq!(
        provider.as_table().unwrap().scan_scope.as_deref(),
        Some("wire_scope")
    );
    Ok(())
}

#[test]
fn guarded_append_is_not_admitted_as_a_read_and_unscoped_plans_are_unchanged() -> Result<()> {
    let name = TableReference::bare("items");
    let mut target = table();
    target.snapshot.fixed_mutation_id = true;
    target.snapshot.append_creation = Some(uuid::Uuid::new_v4().to_string());
    let codec = LogicalCodec::with_scope_encoder(Arc::new(|_: &str, _: &str, operation| {
        assert_eq!(operation, ScanOperation::Write(crate::WriteKind::Dml));
        Err(invalid("write not admitted"))
    }));
    let mut bytes = Vec::new();
    assert!(codec
        .try_encode_table_provider(&name, Arc::new(target), &mut bytes)
        .is_err());
    assert!(bytes.is_empty());

    let mut stock = table();
    stock.scan_scope = None;
    let mut expected = Vec::new();
    LogicalCodec::default().try_encode_table_provider(
        &name,
        Arc::new(stock.clone()),
        &mut expected,
    )?;
    codec.try_encode_table_provider(&name, Arc::new(stock), &mut bytes)?;
    assert_eq!(bytes, expected);
    Ok(())
}

#[test]
fn denial_or_an_invalid_wire_scope_produces_no_frame() {
    let name = TableReference::bare("items");
    let table = Arc::new(table());
    let mut bytes = Vec::new();
    let denied = LogicalCodec::with_scope_encoder(Arc::new(|_: &str, _: &str, _| {
        Err(invalid("scope not admitted"))
    }));
    assert!(denied
        .try_encode_table_provider(&name, table.clone(), &mut bytes)
        .is_err());
    assert!(bytes.is_empty());
    let invalid_scope =
        LogicalCodec::with_scope_encoder(Arc::new(|_: &str, _: &str, _| Ok("not/a/scope".into())));
    assert!(invalid_scope
        .try_encode_table_provider(&name, table, &mut bytes)
        .is_err());
    assert!(bytes.is_empty());
}
