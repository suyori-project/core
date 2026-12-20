//! Bounded Connect streaming, with backpressure between response chunks.
use super::{Error, bad, limit, records::Data, snapshot::Snapshot};
use std::io::{self, Write};
use std::time::Duration;
use suyori_contracts::connectrpc::{InboundStream, ServiceStream};
use suyori_contracts::suyori::api::v1::{
    ExportUserDataResponse as Chunk, ImportUserDataRequest, import_user_data_request::Payload,
};
use suyori_domain::export::{ExportScope, MAX_ARCHIVE};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};

const CHUNK: usize = 64 * 1024;
const MAX_CHUNK: usize = 1024 * 1024;
const MAX_CHUNKS: usize = 4096;

type Sender = mpsc::Sender<Result<Chunk, Error>>;

struct Sink {
    tx: Sender,
    buffer: Vec<u8>,
}

impl Write for Sink {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let n = input.len().min(CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&input[..n]);
        if self.buffer.len() == CHUNK {
            self.flush()?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let chunk = Chunk {
                archive_chunk: std::mem::take(&mut self.buffer),
                ..Default::default()
            };
            tokio::runtime::Handle::current()
                .block_on(self.tx.send_timeout(Ok(chunk), Duration::from_secs(30)))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        Ok(())
    }
}

pub(super) fn output(
    snapshot: Snapshot,
    scope: ExportScope,
    permit: OwnedSemaphorePermit,
) -> ServiceStream<Chunk> {
    let (tx, rx) = mpsc::channel(2);
    let mut sink = Sink {
        tx: tx.clone(),
        buffer: Vec::with_capacity(CHUNK),
    };
    tokio::spawn(async move {
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            // Refuse a malformed source row before emitting any bytes.
            Data::read(&snapshot.rows)?.validate(scope)?;
            snapshot
                .rows
                .write_to(&mut sink, scope, snapshot.as_of, env!("CARGO_PKG_VERSION"))
                .map_err(|_| bad())?;
            sink.flush().map_err(|_| bad())
        })
        .await;
        if !matches!(result, Ok(Ok(()))) {
            let _ = tx
                .send(Err(Error::internal("cannot encode portable data")))
                .await;
        }
    });
    Box::pin(ReceiverStream::new(rx))
}

pub(super) async fn input(
    mut requests: InboundStream<ImportUserDataRequest>,
) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    let mut count = 0;
    while let Some(request) = requests.next().await {
        let Some(Payload::ArchiveChunk(chunk)) = request?.to_owned_message().payload else {
            return Err(bad());
        };
        if chunk.is_empty() {
            return Err(bad());
        }
        count += 1;
        if count > MAX_CHUNKS || chunk.len() > MAX_CHUNK || bytes.len() + chunk.len() > MAX_ARCHIVE
        {
            return Err(limit());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(bad());
    }
    Ok(bytes)
}
