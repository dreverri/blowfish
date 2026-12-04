//! `blowfish catalog`: save the Postgres metadata catalog to the bucket, and load metadata from
//! the bucket into the catalog.
use bf_storage::{ImportSource, Storage};
use clap::{Args, Subcommand};
use std::path::PathBuf;

#[derive(Args)]
pub(crate) struct Catalog {
    #[command(subcommand)]
    action: Action,
    /// A server config file; its `[storage]` section (including `catalog_url`) is used.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true, env = "BLOWFISH_STORAGE_URL")]
    storage_url: Option<String>,
    #[arg(long, global = true, env = "BLOWFISH_STORAGE_ENDPOINT")]
    storage_endpoint: Option<String>,
    #[arg(long, global = true, env = "BLOWFISH_STORAGE_REGION")]
    storage_region: Option<String>,
    #[arg(long, global = true, env = "BLOWFISH_STORAGE_PROFILE")]
    storage_profile: Option<String>,
    #[arg(
        long,
        global = true,
        env = "BLOWFISH_CATALOG_URL",
        hide_env_values = true
    )]
    catalog_url: Option<String>,
}

#[derive(Subcommand)]
enum Action {
    /// Save every catalog row, as of one moment, to a new snapshot in the bucket
    /// (`_catalog/snapshots/<id>/`). Safe beside running servers.
    Export,
    /// List the complete snapshots in the bucket, oldest first.
    Snapshots,
    /// Load metadata into the catalog in one transaction. Stop every server writing this
    /// deployment first. Give exactly one source.
    Import {
        /// A snapshot ID from `blowfish catalog snapshots`, or `latest`.
        #[arg(long, required_unless_present = "from_bucket_layout")]
        snapshot: Option<String>,
        /// Migrate a deployment that ran without a catalog: load the metadata objects its
        /// servers wrote to the bucket.
        #[arg(long, conflicts_with = "snapshot")]
        from_bucket_layout: bool,
        /// Overwrite a catalog that already holds namespaces for this deployment.
        #[arg(long)]
        replace: bool,
    },
}

impl Catalog {
    pub(crate) async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        let mut config: super::Config = match &self.config {
            Some(path) => toml::from_str(&std::fs::read_to_string(path)?)?,
            None => super::Config::default(),
        };
        if let Some(url) = self.storage_url.or(config.storage_url.take()) {
            config.storage.url = url;
        }
        if let Some(endpoint) = self.storage_endpoint {
            config.storage.endpoint = Some(endpoint);
        }
        if let Some(region) = self.storage_region {
            config.storage.region = Some(region);
        }
        if let Some(profile) = self.storage_profile {
            config.storage.profile = Some(profile);
        }
        if let Some(url) = self.catalog_url.filter(|u| !u.is_empty()) {
            config.storage.catalog_url = Some(url);
        }
        if config.storage.catalog_url.is_none() {
            return Err(
                "give the catalog with --catalog-url, BLOWFISH_CATALOG_URL, or storage.catalog_url"
                    .into(),
            );
        }
        // An import must open a catalog that is empty or not yet paired with this bucket.
        config.storage.catalog_admin = true;
        config.storage.read_only = matches!(self.action, Action::Snapshots);
        let storage = Storage::open(&config.storage).await?;
        match self.action {
            Action::Export => {
                let snapshot = storage.export_catalog().await?;
                println!("{}", serde_json::to_string_pretty(&snapshot)?);
            }
            Action::Snapshots => {
                for snapshot in storage.catalog_snapshots().await? {
                    println!("{}", serde_json::to_string(&snapshot)?);
                }
            }
            Action::Import {
                snapshot,
                from_bucket_layout,
                replace,
            } => {
                let source = match (snapshot, from_bucket_layout) {
                    (Some(id), false) => ImportSource::Snapshot(id),
                    (None, true) => ImportSource::BucketLayout,
                    _ => return Err("give --snapshot or --from-bucket-layout".into()),
                };
                let report = storage.import_catalog(source, replace).await?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            }
        }
        Ok(())
    }
}
