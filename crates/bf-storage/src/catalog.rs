//! A Postgres catalog for metadata keys, DuckLake-style: WAL commit records, manifests, leases,
//! settings, and `_system/` live in one table, and data (segments, slabs, and WAL payloads)
//! stays in the bucket.
//!
//! [`Routed`] is an `ObjectStore` that sends metadata keys ([`crate::is_metadata_key`]) to
//! [`PgStore`] and everything else to the bucket, so every existing caller keeps its exact
//! semantics: create-only puts are `INSERT ... ON CONFLICT DO NOTHING`, overwrites are upserts,
//! and listings are ordered range scans.
//!
//! On top of that the catalog serializes WAL commits per namespace with a transaction-scoped
//! advisory lock: writers queue instead of racing for a slot. [`PgCatalog::create_next`] commits
//! an entry at the next free slot unless an entry committed since the writer's known position
//! conflicts with it (a different schema fingerprint, a namespace tombstone, or an entry whose
//! effect is unknown). That is DuckLake's rule that inserts never conflict with inserts, only
//! with schema changes and drops.
use crate::{Error, HEADER, MAGIC};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const STORE: &str = "postgres-catalog";

/// The schema. Keys sort bytewise (`COLLATE "C"`), like object-store listings, so the primary
/// key serves prefix scans and "newest slot" lookups.
/// Version of `MIGRATION`. Raise it with every change to the SQL below: a catalog at a lower
/// version is upgraded at startup, and a server older than its catalog refuses to start.
/// 2: `bf_abandoned` and `bf_abandon` (reclaiming payloads of rebasable writes).
const SCHEMA_VERSION: i32 = 2;

const MIGRATION: &str = r#"
CREATE TABLE IF NOT EXISTS bf_objects (
    deployment    text NOT NULL,
    key           text COLLATE "C" NOT NULL,
    value         bytea NOT NULL,
    last_modified timestamptz NOT NULL DEFAULT clock_timestamp(),
    write_id      uuid,
    wal_fp        bigint,
    wal_tombstone boolean,
    PRIMARY KEY (deployment, key)
);

-- Write IDs whose rebasable payloads were reclaimed uncommitted: they can never commit.
CREATE TABLE IF NOT EXISTS bf_abandoned (
    deployment text NOT NULL,
    dir        text COLLATE "C" NOT NULL,
    write_id   uuid NOT NULL,
    at         timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (deployment, dir, write_id)
);

-- One lock per namespace WAL: every slot creation takes it, so slot allocation is a queue.
CREATE OR REPLACE FUNCTION bf_wal_lock(p_dep text, p_dir text) RETURNS void
LANGUAGE sql AS $$ SELECT pg_advisory_xact_lock(hashtextextended(p_dep || '|' || p_dir, 0)) $$;

-- Create one exact slot (the classic optimistic path, for writes validated against state).
CREATE OR REPLACE FUNCTION bf_create_slot(
    p_dep text, p_dir text, p_key text, p_value bytea, p_write_id uuid,
    p_fp bigint, p_tombstone boolean
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE found_id uuid;
BEGIN
    PERFORM bf_wal_lock(p_dep, p_dir);
    INSERT INTO bf_objects (deployment, key, value, write_id, wal_fp, wal_tombstone)
    VALUES (p_dep, p_key, p_value, p_write_id, p_fp, p_tombstone)
    ON CONFLICT DO NOTHING;
    IF FOUND THEN RETURN 'created'; END IF;
    SELECT write_id INTO found_id FROM bf_objects WHERE deployment = p_dep AND key = p_key;
    IF found_id = p_write_id THEN RETURN 'already'; END IF;
    RETURN 'conflict';
END $$;

-- Commit at the next free slot after p_known, unless an entry after p_known conflicts.
-- Slot keys are p_dir || <20-digit sequence> || '.wal'; ':' sorts after every digit.
CREATE OR REPLACE FUNCTION bf_create_next(
    p_dep text, p_dir text, p_known bigint, p_value bytea, p_write_id uuid,
    p_fp bigint, p_tombstone boolean, OUT seq bigint, OUT outcome text
) LANGUAGE plpgsql AS $$
DECLARE
    lo text := p_dir || lpad(p_known::text, 20, '0') || '.wal';
    hi text := p_dir || ':';
    head_key text;
    head bigint;
    conflicted boolean;
BEGIN
    PERFORM bf_wal_lock(p_dep, p_dir);
    -- An ambiguous retry of an attempt that already committed returns its slot.
    SELECT substr(key, length(p_dir) + 1, 20)::bigint INTO seq FROM bf_objects
    WHERE deployment = p_dep AND key > lo AND key < hi AND write_id = p_write_id LIMIT 1;
    IF seq IS NOT NULL THEN outcome := 'already'; RETURN; END IF;
    IF EXISTS (SELECT 1 FROM bf_abandoned
               WHERE deployment = p_dep AND dir = p_dir AND write_id = p_write_id) THEN
        seq := 0; outcome := 'conflict'; RETURN;
    END IF;
    SELECT key INTO head_key FROM bf_objects
    WHERE deployment = p_dep AND key > p_dir AND key < hi ORDER BY key DESC LIMIT 1;
    head := coalesce(substr(head_key, length(p_dir) + 1, 20)::bigint, 0);
    IF head < p_known THEN
        RAISE EXCEPTION 'blowfish catalog: WAL head % is behind the writer''s position %', head, p_known;
    END IF;
    -- Fingerprint 0 marks an entry that changes nothing (an empty fence); NULL marks unknown.
    SELECT bool_or(wal_tombstone IS DISTINCT FROM false OR wal_fp IS NULL
                   OR (wal_fp <> 0 AND wal_fp <> p_fp))
    INTO conflicted FROM bf_objects
    WHERE deployment = p_dep AND key > lo AND key < hi;
    IF coalesce(conflicted, false) THEN seq := head; outcome := 'conflict'; RETURN; END IF;
    seq := head + 1;
    INSERT INTO bf_objects (deployment, key, value, write_id, wal_fp, wal_tombstone)
    VALUES (p_dep, p_dir || lpad(seq::text, 20, '0') || '.wal', p_value, p_write_id, p_fp, p_tombstone);
    outcome := 'committed';
END $$;

-- Before reclaiming a payload staged for no slot: under the WAL lock, either find the entry that
-- committed it ('committed') or make sure it never will ('abandoned').
CREATE OR REPLACE FUNCTION bf_abandon(p_dep text, p_dir text, p_write_id uuid) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM bf_wal_lock(p_dep, p_dir);
    IF EXISTS (SELECT 1 FROM bf_objects WHERE deployment = p_dep AND key > p_dir
               AND key < p_dir || ':' AND write_id = p_write_id) THEN
        RETURN 'committed';
    END IF;
    INSERT INTO bf_abandoned (deployment, dir, write_id) VALUES (p_dep, p_dir, p_write_id)
    ON CONFLICT DO NOTHING;
    RETURN 'abandoned';
END $$;
"#;

/// Outcome of [`PgCatalog::create_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextResult {
    /// Committed at this slot.
    Committed(u64),
    /// An earlier attempt with the same write ID already committed at this slot.
    AlreadyCommitted(u64),
    /// An entry after the writer's position conflicts; the writer must catch up and revalidate.
    Conflict,
}

/// A connection pool and the deployment (storage URL) whose metadata it holds.
pub struct PgCatalog {
    pool: deadpool_postgres::Pool,
    deployment: String,
    /// Benchmarks only: a delay before each round trip, standing in for network latency.
    delay: Option<Duration>,
}

impl std::fmt::Debug for PgCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PgCatalog({})", self.deployment)
    }
}

/// The error and its causes ("db error" alone names none of them).
fn pg_error(e: impl std::error::Error) -> Error {
    let mut message = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source.map(|e| e.to_string()) {
        if !message.contains(&cause) {
            message = format!("{message}: {cause}");
        }
        source = source.and_then(|e| e.source());
    }
    Error::Catalog(message)
}

fn store_error(e: impl std::error::Error + Send + Sync + 'static) -> object_store::Error {
    object_store::Error::Generic {
        store: STORE,
        source: Box::new(e),
    }
}

/// The retry identity carried in a create header, if any.
fn header_id(value: &[u8]) -> Option<Uuid> {
    (value.len() >= HEADER && value.starts_with(MAGIC))
        .then(|| Uuid::from_slice(&value[MAGIC.len()..HEADER]).ok())
        .flatten()
}

/// The directory of a WAL slot key (`.../wal/<seq>.wal` gives `.../wal/`).
fn wal_dir(key: &str) -> Option<&str> {
    let (dir, name) = key.rsplit_once('/')?;
    (dir.ends_with("/wal") || dir == "wal")
        .then_some(name.ends_with(".wal"))
        .filter(|ok| *ok)
        .map(|_| &key[..dir.len() + 1])
}

/// A LIKE pattern matching every key under a path prefix.
fn under(prefix: Option<&Path>) -> String {
    match prefix.map(|p| p.as_ref()).filter(|p| !p.is_empty()) {
        None => "%".to_string(),
        Some(p) => {
            let escaped = p
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            format!("{escaped}/%")
        }
    }
}

impl PgCatalog {
    /// Connect, and create or upgrade the schema (serialized across processes).
    pub async fn connect(url: &str, deployment: &str) -> Result<Arc<Self>, Error> {
        let parsed = crate::catalog_tls::parse(url)?;
        let config: tokio_postgres::Config = parsed.url.parse().map_err(pg_error)?;
        let manager = deadpool_postgres::Manager::from_config(
            config,
            crate::catalog_tls::connector(parsed.root_cert.as_deref())?,
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let size = std::env::var("BF_CATALOG_POOL")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(32);
        let pool = deadpool_postgres::Pool::builder(manager)
            .max_size(size)
            .build()
            .map_err(pg_error)?;
        #[cfg(feature = "bench-latency")]
        let delay = std::env::var("BF_BENCH_META_LATENCY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .map(Duration::from_millis);
        #[cfg(not(feature = "bench-latency"))]
        let delay = None;
        let catalog = Arc::new(Self {
            pool,
            deployment: deployment.to_string(),
            delay,
        });
        let mut client = catalog.client().await?;
        let tx = client.transaction().await.map_err(pg_error)?;
        // Concurrent CREATE OR REPLACE FUNCTION calls fail with "tuple concurrently updated".
        tx.execute("SELECT pg_advisory_xact_lock(7273656473)", &[])
            .await
            .map_err(pg_error)?;
        // The schema is versioned so that an older server, during a rolling upgrade, never
        // replaces a newer server's functions with its own, and a newer schema it does not know
        // stops it instead.
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS bf_schema (one boolean PRIMARY KEY DEFAULT true CHECK (one),
                                                   version integer NOT NULL)",
        )
        .await
        .map_err(pg_error)?;
        let installed: i32 = tx
            .query_opt("SELECT version FROM bf_schema", &[])
            .await
            .map_err(pg_error)?
            .map_or(0, |row| row.get(0));
        if installed > SCHEMA_VERSION {
            return Err(Error::Config(
                "the metadata catalog was upgraded by a newer blowfish; upgrade this server",
            ));
        }
        if installed < SCHEMA_VERSION {
            tx.batch_execute(MIGRATION).await.map_err(pg_error)?;
            tx.execute(
                "INSERT INTO bf_schema (version) VALUES ($1)
                 ON CONFLICT (one) DO UPDATE SET version = excluded.version",
                &[&SCHEMA_VERSION],
            )
            .await
            .map_err(pg_error)?;
        }
        tx.commit().await.map_err(pg_error)?;
        Ok(catalog)
    }

    /// Delete every row of this deployment: a lost catalog, for tests.
    #[doc(hidden)]
    pub async fn forget_deployment(&self) -> Result<u64, Error> {
        self.client()
            .await?
            .execute(
                "DELETE FROM bf_objects WHERE deployment = $1",
                &[&self.deployment],
            )
            .await
            .map_err(pg_error)
    }

    /// The deployment (storage URL) whose rows this catalog handle reads and writes.
    pub fn deployment(&self) -> &str {
        &self.deployment
    }

    async fn client(&self) -> Result<deadpool_postgres::Client, Error> {
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        self.pool.get().await.map_err(pg_error)
    }

    /// Create one exact WAL slot, serialized with every other slot creation in its directory.
    pub async fn create_slot(
        &self,
        key: &str,
        value: Bytes,
        write_id: Uuid,
        fp: Option<i64>,
        tombstone: bool,
    ) -> Result<crate::CreateResult, Error> {
        let dir = wal_dir(key).ok_or(Error::Config("not a WAL slot key"))?;
        let client = self.client().await?;
        let statement = client
            .prepare_cached("SELECT bf_create_slot($1, $2, $3, $4, $5, $6, $7)")
            .await
            .map_err(pg_error)?;
        let row = client
            .query_one(
                &statement,
                &[
                    &self.deployment,
                    &dir,
                    &key,
                    &value.as_ref(),
                    &write_id,
                    &fp,
                    &tombstone,
                ],
            )
            .await
            .map_err(pg_error)?;
        Ok(match row.get::<_, &str>(0) {
            "created" => crate::CreateResult::Created,
            "already" => crate::CreateResult::AlreadyCommitted,
            _ => crate::CreateResult::Conflict,
        })
    }

    /// Commit at the next free slot of `dir` (`.../wal/`) after `known`; see the module docs.
    pub async fn create_next(
        &self,
        dir: &str,
        known: u64,
        value: Bytes,
        write_id: Uuid,
        fp: i64,
        tombstone: bool,
    ) -> Result<NextResult, Error> {
        let client = self.client().await?;
        let statement = client
            .prepare_cached("SELECT seq, outcome FROM bf_create_next($1, $2, $3, $4, $5, $6, $7)")
            .await
            .map_err(pg_error)?;
        let row = client
            .query_one(
                &statement,
                &[
                    &self.deployment,
                    &dir,
                    &(known as i64),
                    &value.as_ref(),
                    &write_id,
                    &fp,
                    &tombstone,
                ],
            )
            .await
            .map_err(pg_error)?;
        let seq = row.get::<_, Option<i64>>(0).unwrap_or(0) as u64;
        Ok(match row.get::<_, &str>(1) {
            "committed" => NextResult::Committed(seq),
            "already" => NextResult::AlreadyCommitted(seq),
            _ => NextResult::Conflict,
        })
    }

    /// Before reclaiming the payload of rebasable write `write_id`: true once it can never commit
    /// (it is fenced), false if it already committed under `dir`.
    pub async fn abandon(&self, dir: &str, write_id: Uuid) -> Result<bool, Error> {
        let client = self.client().await?;
        let row = client
            .query_one(
                "SELECT bf_abandon($1, $2, $3)",
                &[&self.deployment, &dir, &write_id],
            )
            .await
            .map_err(pg_error)?;
        Ok(row.get::<_, &str>(0) == "abandoned")
    }

    async fn get(
        &self,
        key: &str,
        head: bool,
    ) -> Result<Option<(Option<Bytes>, u64, DateTime<Utc>)>, Error> {
        let client = self.client().await?;
        let sql = if head {
            "SELECT NULL::bytea, octet_length(value)::bigint, last_modified FROM bf_objects WHERE deployment = $1 AND key = $2"
        } else {
            "SELECT value, octet_length(value)::bigint, last_modified FROM bf_objects WHERE deployment = $1 AND key = $2"
        };
        let statement = client.prepare_cached(sql).await.map_err(pg_error)?;
        let row = client
            .query_opt(&statement, &[&self.deployment, &key])
            .await
            .map_err(pg_error)?;
        Ok(row.map(|row| {
            (
                row.get::<_, Option<Vec<u8>>>(0).map(Bytes::from),
                row.get::<_, i64>(1) as u64,
                row.get::<_, DateTime<Utc>>(2),
            )
        }))
    }

    async fn put(&self, key: &str, value: Bytes, create: bool) -> Result<bool, Error> {
        let write_id = header_id(&value);
        if create && wal_dir(key).is_some() {
            // A slot created through the generic path still queues with `create_next`; its
            // effect on the schema is unknown, so later rebasing writers treat it as a conflict.
            let result = self
                .create_slot(
                    key,
                    value,
                    write_id.unwrap_or_else(Uuid::new_v4),
                    None,
                    false,
                )
                .await?;
            return Ok(result == crate::CreateResult::Created);
        }
        let client = self.client().await?;
        let sql = if create {
            "INSERT INTO bf_objects (deployment, key, value, write_id) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING"
        } else {
            "INSERT INTO bf_objects (deployment, key, value, write_id) VALUES ($1, $2, $3, $4)
             ON CONFLICT (deployment, key) DO UPDATE
             SET value = excluded.value, write_id = excluded.write_id, last_modified = clock_timestamp()"
        };
        let statement = client.prepare_cached(sql).await.map_err(pg_error)?;
        let n = client
            .execute(
                &statement,
                &[&self.deployment, &key, &value.as_ref(), &write_id],
            )
            .await
            .map_err(pg_error)?;
        Ok(n == 1)
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        let client = self.client().await?;
        let statement = client
            .prepare_cached("DELETE FROM bf_objects WHERE deployment = $1 AND key = $2")
            .await
            .map_err(pg_error)?;
        client
            .execute(&statement, &[&self.deployment, &key])
            .await
            .map_err(pg_error)?;
        Ok(())
    }

    async fn list(
        &self,
        prefix: Option<&Path>,
        after: Option<&Path>,
    ) -> Result<Vec<ObjectMeta>, Error> {
        let client = self.client().await?;
        let statement = client
            .prepare_cached(
                "SELECT key, octet_length(value)::bigint, last_modified FROM bf_objects
                 WHERE deployment = $1 AND key LIKE $2 AND key > $3 ORDER BY key",
            )
            .await
            .map_err(pg_error)?;
        let after = after.map(|p| p.as_ref().to_string()).unwrap_or_default();
        let rows = client
            .query(&statement, &[&self.deployment, &under(prefix), &after])
            .await
            .map_err(pg_error)?;
        Ok(rows
            .into_iter()
            .map(|row| ObjectMeta {
                location: Path::from(row.get::<_, &str>(0)),
                last_modified: row.get(2),
                size: row.get::<_, i64>(1) as u64,
                e_tag: None,
                version: None,
            })
            .collect())
    }
}

/// One catalog row, as saved to and loaded from the bucket (`crate::snapshot`).
#[derive(Debug, Clone)]
pub(crate) struct RawRow {
    /// The full key, including the storage prefix.
    pub key: String,
    pub value: Vec<u8>,
    pub write_id: Option<Uuid>,
    pub wal_fp: Option<i64>,
    pub wal_tombstone: Option<bool>,
    pub last_modified: DateTime<Utc>,
}

impl PgCatalog {
    /// Visit every row of this deployment in key order, as of one moment: the rows are read in a
    /// single repeatable-read transaction, so concurrent commits are either all in or all out.
    pub(crate) async fn export_rows(
        &self,
        mut each: impl FnMut(RawRow) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut client = self.client().await?;
        let tx = client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await
            .map_err(pg_error)?;
        let params: [&(dyn tokio_postgres::types::ToSql + Sync); 1] = [&self.deployment];
        let rows = tx
            .query_raw(
                "SELECT key, value, write_id, wal_fp, wal_tombstone, last_modified
                 FROM bf_objects WHERE deployment = $1 ORDER BY key",
                params
                    .iter()
                    .map(|p| *p as &dyn tokio_postgres::types::ToSql),
            )
            .await
            .map_err(pg_error)?;
        futures::pin_mut!(rows);
        while let Some(row) = rows.next().await {
            let row = row.map_err(pg_error)?;
            each(RawRow {
                key: row.get(0),
                value: row.get(1),
                write_id: row.get(2),
                wal_fp: row.get(3),
                wal_tombstone: row.get(4),
                last_modified: row.get(5),
            })?;
        }
        tx.commit().await.map_err(pg_error)?;
        Ok(())
    }

    /// Replace this deployment's rows with `rows`, in one transaction. Refuses, changing nothing,
    /// when the catalog already holds a namespace under `prefix` and `replace` is false. Returns
    /// whether namespace rows were replaced.
    pub(crate) async fn load_rows(
        &self,
        rows: Vec<RawRow>,
        prefix: &str,
        replace: bool,
    ) -> Result<bool, Error> {
        use tokio_postgres::binary_copy::BinaryCopyInWriter;
        use tokio_postgres::types::Type;
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg_error)?;
        let namespaces = under(Some(&Path::from(format!("{prefix}/ns"))));
        let existing = tx
            .query_opt(
                "SELECT 1 FROM bf_objects WHERE deployment = $1 AND key LIKE $2 LIMIT 1",
                &[&self.deployment, &namespaces],
            )
            .await
            .map_err(pg_error)?
            .is_some();
        if existing && !replace {
            return Err(Error::Config(
                "the metadata catalog already holds namespaces for this deployment; stop every server and pass --replace to overwrite them",
            ));
        }
        tx.execute(
            "DELETE FROM bf_objects WHERE deployment = $1",
            &[&self.deployment],
        )
        .await
        .map_err(pg_error)?;
        let sink = tx
            .copy_in(
                "COPY bf_objects (deployment, key, value, write_id, wal_fp, wal_tombstone, last_modified)
                 FROM STDIN BINARY",
            )
            .await
            .map_err(pg_error)?;
        let writer = BinaryCopyInWriter::new(
            sink,
            &[
                Type::TEXT,
                Type::TEXT,
                Type::BYTEA,
                Type::UUID,
                Type::INT8,
                Type::BOOL,
                Type::TIMESTAMPTZ,
            ],
        );
        futures::pin_mut!(writer);
        for row in &rows {
            writer
                .as_mut()
                .write(&[
                    &self.deployment,
                    &row.key,
                    &row.value,
                    &row.write_id,
                    &row.wal_fp,
                    &row.wal_tombstone,
                    &row.last_modified,
                ])
                .await
                .map_err(pg_error)?;
        }
        writer.finish().await.map_err(pg_error)?;
        tx.commit().await.map_err(pg_error)?;
        Ok(existing)
    }
}

fn to_store(e: Error, path: &Path) -> object_store::Error {
    match e {
        Error::NotFound => object_store::Error::NotFound {
            path: path.to_string(),
            source: "not in catalog".into(),
        },
        e => store_error(e),
    }
}

/// The catalog as an `ObjectStore` (metadata keys only).
#[derive(Debug, Clone)]
pub struct PgStore(pub Arc<PgCatalog>);

impl std::fmt::Display for PgStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PgStore({})", self.0.deployment)
    }
}

#[async_trait]
impl ObjectStore for PgStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let create = match opts.mode {
            PutMode::Overwrite => false,
            PutMode::Create => true,
            PutMode::Update(_) => {
                return Err(object_store::Error::NotImplemented {
                    operation: "conditional update".into(),
                    implementer: STORE.into(),
                });
            }
        };
        let written = self
            .0
            .put(location.as_ref(), Bytes::from(payload), create)
            .await
            .map_err(|e| to_store(e, location))?;
        if create && !written {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: "key exists in catalog".into(),
            });
        }
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotImplemented {
            operation: "multipart upload of a metadata key".into(),
            implementer: STORE.into(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let found = self
            .0
            .get(location.as_ref(), options.head)
            .await
            .map_err(|e| to_store(e, location))?;
        let Some((value, size, last_modified)) = found else {
            return Err(to_store(Error::NotFound, location));
        };
        let range = match &options.range {
            Some(r) => r.as_range(size).map_err(store_error)?,
            None => 0..size,
        };
        let body = value
            .map(|v| v.slice(range.start as usize..range.end as usize))
            .unwrap_or_default();
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures::stream::once(async move { Ok(body) }).boxed(),
            ),
            meta: ObjectMeta {
                location: location.clone(),
                last_modified,
                size,
                e_tag: None,
                version: None,
            },
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let value = self.get(location).await?.bytes().await?;
        ranges
            .iter()
            .map(|r| {
                (r.end <= value.len() as u64 && r.start <= r.end)
                    .then(|| value.slice(r.start as usize..r.end as usize))
                    .ok_or_else(|| store_error(Error::Config("invalid range")))
            })
            .collect()
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let catalog = self.0.clone();
        locations
            .then(move |location| {
                let catalog = catalog.clone();
                async move {
                    let location = location?;
                    catalog
                        .delete(location.as_ref())
                        .await
                        .map_err(|e| to_store(e, &location))?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (catalog, prefix) = (self.0.clone(), prefix.cloned());
        futures::stream::once(async move {
            match catalog.list(prefix.as_ref(), None).await {
                Ok(objects) => futures::stream::iter(objects.into_iter().map(Ok)).boxed(),
                Err(e) => futures::stream::once(async move { Err(store_error(e)) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (catalog, prefix, offset) = (self.0.clone(), prefix.cloned(), offset.clone());
        futures::stream::once(async move {
            match catalog.list(prefix.as_ref(), Some(&offset)).await {
                Ok(objects) => futures::stream::iter(objects.into_iter().map(Ok)).boxed(),
                Err(e) => futures::stream::once(async move { Err(store_error(e)) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let objects = self.0.list(prefix, None).await.map_err(store_error)?;
        let depth = prefix.map_or(0, |p| p.parts().count());
        let mut common = std::collections::BTreeSet::new();
        let mut direct = vec![];
        for object in objects {
            let parts: Vec<_> = object.location.parts().collect();
            if parts.len() == depth + 1 {
                direct.push(object);
            } else {
                common.insert(Path::from_iter(parts.into_iter().take(depth + 1)));
            }
        }
        Ok(ListResult {
            common_prefixes: common.into_iter().collect(),
            objects: direct,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let value = self.get(from).await?.bytes().await?;
        let mode = match options.mode {
            object_store::CopyMode::Create => PutMode::Create,
            _ => PutMode::Overwrite,
        };
        self.put_opts(
            to,
            value.into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .map(|_| ())
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let copy = CopyOptions {
            mode: match options.target_mode {
                object_store::RenameTargetMode::Create => object_store::CopyMode::Create,
                _ => object_store::CopyMode::Overwrite,
            },
            ..Default::default()
        };
        self.copy_opts(from, to, copy).await?;
        self.0
            .delete(from.as_ref())
            .await
            .map_err(|e| to_store(e, from))
    }
}

/// Make sure the bucket and the catalog belong to the same deployment. The first server writes one
/// random ID to both (`_system/catalog-pairing` in the catalog, `catalog-pairing` in the bucket);
/// every later start compares them. Without this, a catalog pointing at a wiped or different
/// bucket (or a bucket whose catalog was reset) would be trusted, and readers would chase segments
/// that are not there, or writers would restart a WAL over existing data.
pub(crate) async fn pair(
    data: &dyn ObjectStore,
    meta: &PgStore,
    prefix: &Path,
    read_only: bool,
) -> Result<(), Error> {
    let in_catalog = Path::from(format!("{prefix}/_system/catalog-pairing"));
    let in_bucket = Path::from(format!("{prefix}/catalog-pairing"));
    let create = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    // A paired bucket whose catalog has no ID lost its catalog: restore it rather than start a
    // new, empty deployment over data that metadata no longer describes.
    let paired = match data.head(&in_bucket).await {
        Ok(_) => true,
        Err(object_store::Error::NotFound { .. }) => false,
        Err(e) => return Err(e.into()),
    };
    if paired {
        match meta.head(&in_catalog).await {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => {
                return Err(Error::Config(
                    "the bucket is paired with a metadata catalog, but this catalog holds nothing for it: restore it with `blowfish catalog import --snapshot latest`",
                ));
            }
            Err(e) => return Err(e.into()),
        }
    }
    if !read_only {
        let id = Uuid::new_v4().to_string();
        match meta.put_opts(&in_catalog, id.into(), create.clone()).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(e) => return Err(e.into()),
        }
    }
    let catalog = match meta.get(&in_catalog).await {
        Ok(found) => found.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => {
            return Err(Error::Config(
                "the metadata catalog has no deployment yet; start a writable server first",
            ));
        }
        Err(e) => return Err(e.into()),
    };
    let bucket = match data.get(&in_bucket).await {
        Ok(found) => Some(found.bytes().await?),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => return Err(e.into()),
    };
    let bucket = match bucket {
        Some(bucket) => bucket,
        // A catalog that holds no namespace yet has nothing a bucket could contradict: the
        // bucket adopts its ID (several servers starting a new deployment together agree on the
        // catalog's, which is create-only). Once namespaces exist, a bucket without the ID was
        // wiped or replaced.
        None if !read_only && !has_namespaces(meta, prefix).await? => {
            match data
                .put_opts(&in_bucket, catalog.clone().into(), create)
                .await
            {
                Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(e) => return Err(e.into()),
            }
            data.get(&in_bucket).await?.bytes().await?
        }
        None => {
            return Err(Error::Config(
                "the metadata catalog already holds a deployment, but the bucket has no pairing record: the bucket was replaced or wiped, or the catalog belongs to another bucket",
            ));
        }
    };
    if bucket != catalog {
        return Err(Error::Config(
            "the bucket and the metadata catalog belong to different deployments",
        ));
    }
    Ok(())
}

async fn has_namespaces(meta: &PgStore, prefix: &Path) -> Result<bool, Error> {
    let namespaces = Path::from(format!("{prefix}/ns"));
    match meta.list(Some(&namespaces)).next().await {
        None => Ok(false),
        Some(Ok(_)) => Ok(true),
        Some(Err(e)) => Err(e.into()),
    }
}

/// Sends metadata keys to the catalog and everything else to the bucket. Listings of a prefix
/// that can hold both (the root, `ns/`, or one namespace) merge the two, sorted by key.
#[derive(Debug)]
pub struct Routed {
    pub data: Arc<dyn ObjectStore>,
    pub meta: PgStore,
}

impl std::fmt::Display for Routed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Routed({}, {})", self.data, self.meta)
    }
}

enum Side {
    Data,
    Meta,
    Both,
}

fn side(prefix: Option<&Path>) -> Side {
    match prefix.map(|p| p.as_ref()) {
        Some(p) if crate::is_metadata_key(p) => Side::Meta,
        Some(p) if crate::keyclass::is_data_key(p) => Side::Data,
        _ => Side::Both,
    }
}

impl Routed {
    fn store(&self, location: &Path) -> &dyn ObjectStore {
        if crate::is_metadata_key(location.as_ref()) {
            &self.meta
        } else {
            &*self.data
        }
    }
}

/// Merge a bucket listing (`a`) and a catalog listing (`b`). Bucket objects at metadata keys are
/// dropped: with a catalog they are never live (for example, the files a deployment wrote before it
/// moved to a catalog, which stay as a way back).
fn merged(
    a: BoxStream<'static, object_store::Result<ObjectMeta>>,
    b: BoxStream<'static, object_store::Result<ObjectMeta>>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    futures::stream::once(async move {
        use futures::TryStreamExt;
        let collected = async {
            let mut all: Vec<ObjectMeta> = a
                .try_filter(|o| {
                    futures::future::ready(!crate::is_metadata_key(o.location.as_ref()))
                })
                .try_collect()
                .await?;
            all.extend(b.try_collect::<Vec<_>>().await?);
            all.sort_by(|x, y| x.location.cmp(&y.location));
            Ok::<_, object_store::Error>(all)
        }
        .await;
        match collected {
            Ok(all) => futures::stream::iter(all.into_iter().map(Ok)).boxed(),
            Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
        }
    })
    .flatten()
    .boxed()
}

#[async_trait]
impl ObjectStore for Routed {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store(location).put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store(location)
            .put_multipart_opts(location, opts)
            .await
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.store(location).get_opts(location, options).await
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.store(location).get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let (data, meta) = (self.data.clone(), self.meta.clone());
        locations
            .then(move |location| {
                let (data, meta) = (data.clone(), meta.clone());
                async move {
                    let location = location?;
                    let one = futures::stream::once({
                        let location = location.clone();
                        async move { Ok(location) }
                    })
                    .boxed();
                    let mut results = if crate::is_metadata_key(location.as_ref()) {
                        meta.delete_stream(one)
                    } else {
                        data.delete_stream(one)
                    };
                    results.next().await.unwrap_or(Ok(location))
                }
            })
            .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        match side(prefix) {
            Side::Meta => self.meta.list(prefix),
            Side::Data => self.data.list(prefix),
            Side::Both => merged(self.data.list(prefix), self.meta.list(prefix)),
        }
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        match side(prefix) {
            Side::Meta => self.meta.list_with_offset(prefix, offset),
            Side::Data => self.data.list_with_offset(prefix, offset),
            Side::Both => merged(
                self.data.list_with_offset(prefix, offset),
                self.meta.list_with_offset(prefix, offset),
            ),
        }
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        match side(prefix) {
            Side::Meta => self.meta.list_with_delimiter(prefix).await,
            Side::Data => self.data.list_with_delimiter(prefix).await,
            Side::Both => {
                let mut a = self.data.list_with_delimiter(prefix).await?;
                a.objects
                    .retain(|o| !crate::is_metadata_key(o.location.as_ref()));
                let b = self.meta.list_with_delimiter(prefix).await?;
                a.objects.extend(b.objects);
                a.objects.sort_by(|x, y| x.location.cmp(&y.location));
                a.common_prefixes.extend(b.common_prefixes);
                a.common_prefixes.sort();
                a.common_prefixes.dedup();
                Ok(a)
            }
        }
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let (a, b) = (
            crate::is_metadata_key(from.as_ref()),
            crate::is_metadata_key(to.as_ref()),
        );
        if a == b {
            return self.store(to).copy_opts(from, to, options).await;
        }
        let value = self.store(from).get(from).await?.bytes().await?;
        let mode = match options.mode {
            object_store::CopyMode::Create => PutMode::Create,
            _ => PutMode::Overwrite,
        };
        self.store(to)
            .put_opts(
                to,
                value.into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::{under, wal_dir};
    use object_store::path::Path;

    #[test]
    fn slot_directories_and_patterns() {
        assert_eq!(
            wal_dir("ns/a/wal/00000000000000000001.wal"),
            Some("ns/a/wal/")
        );
        assert_eq!(
            wal_dir("p/ns/a/wal/00000000000000000001.wal"),
            Some("p/ns/a/wal/")
        );
        assert_eq!(wal_dir("ns/a/wal-data/x.wal"), None);
        assert_eq!(wal_dir("ns/a/manifest/1.json"), None);
        assert_eq!(under(Some(&Path::from("ns/a_b/wal"))), "ns/a\\_b/wal/%");
        assert_eq!(under(None), "%");
    }
}
