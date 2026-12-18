//! Exact-file providers that use DataFusion's stock Ballista codecs.
use std::{fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    catalog::TableProvider,
    datasource::{
        file_format::{csv::CsvFormat, parquet::ParquetFormat, FileFormat as DataFusionFileFormat},
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
    },
    object_store::{path::Path, ObjectStore},
    prelude::SessionContext,
};
use uuid::Uuid;

use crate::{ExecutionExtensions, StorageObject};

mod s3;
mod store;
pub use s3::S3FileStore;

const ORIGIN: &str = "rusty-files://scan";

/// Host-selected storage scope and a canonical object, without credentials.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileScan {
    scope: Uuid,
    id: Uuid,
    object: StorageObject,
}

/// Resolve a bucket against trusted configuration using a scan's host-bound scope.
/// This runs in the frontend, scheduler and workers; only those trusted processes
/// may submit plans to the private distributed query runtime.
#[async_trait]
pub trait FileScanResolver: Send + Sync + 'static {
    async fn resolve(&self, scan: &FileScan) -> anyhow::Result<Arc<dyn ObjectStore>>;

    /// Optional host policy for distributed execution, separate from local schema discovery.
    fn execution_admission(&self) -> Option<&dyn FileScanAdmission> {
        None
    }
}

/// Activate fresh exact-file scan IDs only after the query service's final policy check.
#[async_trait]
pub trait FileScanAdmission: Send + Sync {
    /// The query service holds the returned guard until execution ends or is dropped.
    async fn admit(&self, scans: &[FileScan]) -> anyhow::Result<Box<dyn Send>>;

    /// Choose the ID of a new scan before schema discovery. A host can encode
    /// routing data in it, such as which service will answer its storage
    /// requests. IDs must be unique and not nil. The default is a random UUID.
    fn scan_id(&self) -> Uuid {
        Uuid::new_v4()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FileFormat {
    Parquet,
    Csv,
}

impl FileScan {
    pub fn new(scope: Uuid, object: StorageObject) -> Self {
        Self {
            scope,
            id: Uuid::new_v4(),
            object,
        }
    }

    /// A scan with a host-chosen ID. See [`FileScanAdmission::scan_id`].
    pub fn with_id(scope: Uuid, id: Uuid, object: StorageObject) -> anyhow::Result<Self> {
        anyhow::ensure!(!id.is_nil(), "File scan IDs must not be nil");
        Ok(Self { scope, id, object })
    }

    pub fn scope(&self) -> Uuid {
        self.scope
    }

    /// Identity of this individual scan, preserved across the distributed wire plan.
    /// It is a correlation key, not a credential or proof of authorization.
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn object(&self) -> &StorageObject {
        &self.object
    }

    /// Infer the schema of one file already admitted by the caller's read policy.
    pub async fn table(
        &self,
        ctx: &SessionContext,
        format: FileFormat,
        resolver: Arc<dyn FileScanResolver>,
    ) -> anyhow::Result<Arc<dyn TableProvider>> {
        // Construct a request-local provider but register the same read router
        // used on the other side of the DataFusion logical/physical codecs.
        let url = ListingTableUrl::parse(format!("{ORIGIN}/{}", self.path()))?;
        ctx.register_object_store(
            url.object_store().as_ref(),
            Arc::new(store::FileStore(resolver)),
        );
        let format: Arc<dyn DataFusionFileFormat> = match format {
            FileFormat::Parquet => Arc::new(ParquetFormat::default()),
            FileFormat::Csv => Arc::new(CsvFormat::default().with_has_header(true)),
        };
        let options = ListingOptions::new(format).with_file_extension("");
        let schema = options.infer_schema(&ctx.state(), &url).await?;
        Ok(Arc::new(ListingTable::try_new(
            ListingTableConfig::new(url)
                .with_listing_options(options)
                .with_schema(schema),
        )?))
    }

    fn path(&self) -> String {
        // Unique cache namespace. Some DataFusion file-stat caches use the
        // object path alone, so different scopes/requests must not alias.
        format!(
            "{}/{}/{}/{}",
            self.scope,
            self.id,
            self.object.bucket(),
            self.object.key()
        )
    }

    fn from_path(path: &Path) -> anyhow::Result<Self> {
        let mut parts = path.as_ref().splitn(3, '/');
        let scope = parts.next().unwrap_or_default().parse()?;
        let id = parts.next().unwrap_or_default().parse()?;
        let object = format!("s3://{}", parts.next().unwrap_or_default()).parse()?;
        let scan = Self { scope, id, object };
        anyhow::ensure!(
            !scan.id.is_nil() && scan.path() == path.as_ref(),
            "Invalid file scan path"
        );
        Ok(scan)
    }
}

impl fmt::Display for FileScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.object.fmt(f)
    }
}

/// Install the read-only router for a scheduler or executor.
pub fn with_file_scans(
    extensions: ExecutionExtensions,
    resolver: Arc<dyn FileScanResolver>,
) -> anyhow::Result<ExecutionExtensions> {
    extensions.with_object_store(ORIGIN, move || {
        Ok(Arc::new(store::FileStore(Arc::clone(&resolver))))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::array::{Array, Int64Array, RecordBatch},
        object_store::{memory::InMemory, ObjectStoreExt},
        parquet::arrow::ArrowWriter,
        physical_plan::collect,
    };
    use datafusion_proto::bytes::{
        logical_plan_from_bytes_with_extension_codec, logical_plan_to_bytes_with_extension_codec,
        physical_plan_from_bytes_with_extension_codec, physical_plan_to_bytes_with_extension_codec,
    };

    struct Fixture(Uuid, Arc<InMemory>);

    #[async_trait]
    impl FileScanResolver for Fixture {
        async fn resolve(&self, scan: &FileScan) -> anyhow::Result<Arc<dyn ObjectStore>> {
            anyhow::ensure!(scan.scope() == self.0);
            Ok(self.1.clone())
        }
    }

    #[tokio::test]
    async fn both_formats_roundtrip_through_stock_distributed_codecs() -> anyhow::Result<()> {
        let scope = Uuid::new_v4();
        let data = Arc::new(InMemory::new());
        data.put(&Path::from("test.csv"), "value\n41\n42\n".into())
            .await?;
        let records =
            RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![41, 42])) as _)])?;
        let mut parquet = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut parquet, records.schema(), None)?;
        writer.write(&records)?;
        writer.close()?;
        data.put(&Path::from("test.parquet"), parquet.into())
            .await?;
        let resolver = Arc::new(Fixture(scope, data));
        let extensions = with_file_scans(ExecutionExtensions::default(), resolver.clone())?;
        let scheduler = SessionContext::new();
        let executor = SessionContext::new();
        for ctx in [&scheduler, &executor] {
            extensions.register_stores(ctx.state().runtime_env())?;
        }
        for (path, format) in [
            ("test.csv", FileFormat::Csv),
            ("test.parquet", FileFormat::Parquet),
        ] {
            let frontend = SessionContext::new();
            let scan = FileScan::new(scope, format!("s3://fixture-files/{path}").parse()?);
            frontend.register_table(
                "fixture",
                scan.table(&frontend, format, resolver.clone()).await?,
            )?;
            let query = frontend
                .sql("SELECT value FROM fixture WHERE value > 41")
                .await?;
            let logical_codec = extensions.logical_codec();
            let logical = logical_plan_to_bytes_with_extension_codec(
                query.logical_plan(),
                logical_codec.as_ref(),
            )?;
            let logical = logical_plan_from_bytes_with_extension_codec(
                &logical,
                &scheduler.task_ctx(),
                logical_codec.as_ref(),
            )?;
            let plan = scheduler.state().create_physical_plan(&logical).await?;
            let physical_codec = extensions.physical_codec();
            let physical =
                physical_plan_to_bytes_with_extension_codec(plan, physical_codec.as_ref())?;
            let plan = physical_plan_from_bytes_with_extension_codec(
                &physical,
                &executor.task_ctx(),
                physical_codec.as_ref(),
            )?;
            let batches = collect(plan, executor.task_ctx()).await?;
            let rows = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(rows, [42], "{format:?}");
        }
        Ok(())
    }

    #[test]
    fn scan_paths_roundtrip_and_isolate_the_datafusion_cache() {
        let object: StorageObject = "s3://shared-raw-data/sales/orders.csv".parse().unwrap();
        let scope = Uuid::new_v4();
        let first = FileScan::new(scope, object.clone());
        let second = FileScan::new(scope, object.clone());
        let other = FileScan::new(Uuid::new_v4(), object.clone());
        let chosen = FileScan::with_id(scope, Uuid::new_v4(), object.clone()).unwrap();
        let path = Path::parse(chosen.path()).unwrap();
        assert_eq!(FileScan::from_path(&path).unwrap(), chosen);
        assert!(FileScan::with_id(scope, Uuid::nil(), object).is_err());
        assert_ne!(first.path(), second.path());
        assert_ne!(first.path(), other.path());
        let path = Path::parse(first.path()).unwrap();
        assert_eq!(FileScan::from_path(&path).unwrap(), first);
        let padded = Path::parse(first.path().replacen(
            "/shared-raw-data/",
            "/%73hared-raw-data/",
            1,
        ))
        .unwrap();
        assert!(FileScan::from_path(&padded).is_err());
    }
}
