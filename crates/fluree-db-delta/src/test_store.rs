//! An object store through which a test watches and steers a table's
//! data-file reads.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{
    self as object_store, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use futures::stream::BoxStream;

/// Passes every request to the store it wraps. It refuses data-file reads
/// once shut, and can hold a data file's range reads until two of one file
/// are in flight.
#[derive(Debug)]
pub(crate) struct Source {
    inner: Arc<dyn ObjectStore>,
    shut: AtomicBool,
    /// How long range reads wait for two of one file to be in flight. Once
    /// that long has passed without it, none waits again.
    patience: Option<Duration>,
    out_of_patience: AtomicBool,
    range_reads: Mutex<HashMap<Path, usize>>,
    most_at_once: AtomicUsize,
}

/// A range read of a data file, in flight until dropped.
struct RangeRead<'a> {
    source: &'a Source,
    location: &'a Path,
}

impl Drop for RangeRead<'_> {
    fn drop(&mut self) {
        if let Some(reads) = self.source.reads().get_mut(self.location) {
            *reads -= 1;
        }
    }
}

impl Source {
    pub(crate) fn over(inner: impl ObjectStore) -> Arc<Self> {
        Self::build(inner, None)
    }

    /// A source whose range reads of a data file wait, for up to `patience`,
    /// until two of one file are in flight: reads that can overlap do.
    pub(crate) fn awaiting_company(inner: impl ObjectStore, patience: Duration) -> Arc<Self> {
        Self::build(inner, Some(patience))
    }

    fn build(inner: impl ObjectStore, patience: Option<Duration>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(inner),
            shut: AtomicBool::new(false),
            patience,
            out_of_patience: AtomicBool::new(false),
            range_reads: Mutex::default(),
            most_at_once: AtomicUsize::new(0),
        })
    }

    pub(crate) fn shut(&self) {
        self.shut.store(true, Ordering::Relaxed);
    }

    /// The most range reads of any one data file in flight at a time.
    pub(crate) fn most_reads_of_one_file_at_once(&self) -> usize {
        self.most_at_once.load(Ordering::Relaxed)
    }

    fn reads(&self) -> std::sync::MutexGuard<'_, HashMap<Path, usize>> {
        self.range_reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn begin<'a>(&'a self, location: &'a Path) -> RangeRead<'a> {
        let at_once = {
            let mut reads = self.reads();
            let of_this_file = reads.entry(location.clone()).or_default();
            *of_this_file += 1;
            *of_this_file
        };
        self.most_at_once.fetch_max(at_once, Ordering::Relaxed);
        if let Some(patience) = self.patience {
            let started = Instant::now();
            while self.most_at_once.load(Ordering::Relaxed) < 2
                && !self.out_of_patience.load(Ordering::Relaxed)
            {
                if started.elapsed() > patience {
                    self.out_of_patience.store(true, Ordering::Relaxed);
                }
                tokio::task::yield_now().await;
            }
        }
        RangeRead {
            source: self,
            location,
        }
    }

    fn check(&self, location: &Path) -> object_store::Result<()> {
        let data_file = !location.as_ref().contains("_delta_log");
        if data_file && self.shut.load(Ordering::Relaxed) {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "the source is shut".into(),
            });
        }
        Ok(())
    }
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Source({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Source {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.check(location)?;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.check(location)?;
        let _reading = self.begin(location).await;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
