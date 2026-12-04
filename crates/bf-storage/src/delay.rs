//! Benchmark-only object-store wrapper that delays every request, standing in for S3 latency on a
//! local disk (see `BF_BENCH_STORE_LATENCY_MS` and `BF_BENCH_META_LATENCY_MS` in `Storage::open`).
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// Waits before each request reaches `inner`: `meta_delay` for metadata keys
/// (`crate::is_metadata_key`), `delay` for everything else.
#[derive(Debug)]
pub(crate) struct Delayed {
    pub inner: Arc<dyn ObjectStore>,
    pub delay: Duration,
    pub meta_delay: Duration,
}

impl Delayed {
    fn delay_for(&self, location: Option<&Path>) -> Duration {
        match location {
            Some(path) if crate::is_metadata_key(path.as_ref()) => self.meta_delay,
            _ => self.delay,
        }
    }
}

impl std::fmt::Display for Delayed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Delayed({:?}, {})", self.delay, self.inner)
    }
}

#[async_trait]
impl ObjectStore for Delayed {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        tokio::time::sleep(self.delay_for(Some(location))).await;
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        tokio::time::sleep(self.delay_for(Some(location))).await;
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        tokio::time::sleep(self.delay_for(Some(location))).await;
        self.inner.get_opts(location, options).await
    }
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        tokio::time::sleep(self.delay_for(Some(location))).await;
        self.inner.get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let (inner, delay) = (self.inner.clone(), self.delay);
        futures::stream::once(async move {
            tokio::time::sleep(delay).await;
            inner.delete_stream(locations)
        })
        .flatten()
        .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let (inner, delay, prefix) = (self.inner.clone(), self.delay_for(prefix), prefix.cloned());
        futures::stream::once(async move {
            tokio::time::sleep(delay).await;
            inner.list(prefix.as_ref())
        })
        .flatten()
        .boxed()
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let (inner, delay, prefix, offset) = (
            self.inner.clone(),
            self.delay_for(prefix),
            prefix.cloned(),
            offset.clone(),
        );
        futures::stream::once(async move {
            tokio::time::sleep(delay).await;
            inner.list_with_offset(prefix.as_ref(), &offset)
        })
        .flatten()
        .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        tokio::time::sleep(self.delay_for(prefix)).await;
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        tokio::time::sleep(self.delay_for(Some(to))).await;
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        tokio::time::sleep(self.delay_for(Some(to))).await;
        self.inner.rename_opts(from, to, options).await
    }
}
