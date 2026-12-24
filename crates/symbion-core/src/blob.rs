//! Streaming upload/download of blobs (packed files) in chunks, shared by the CLI and
//! the worker. A blob's id is the SHA-256 of its content.

use anyhow::{anyhow, bail, Result};
use tonic::transport::Channel;

use crate::archive::MAX_BLOB_BYTES;
use crate::proto::symbion_client::SymbionClient;
use crate::proto::upload_blob_request::Part;
use crate::proto::{BlobAuth, DownloadBlobRequest, UploadBlobRequest, UploadHeader};

const CHUNK_BYTES: usize = 256 * 1024;

/// Upload `data`; returns its blob id. `job_id` is only needed for worker uploads.
pub async fn upload(
    client: &mut SymbionClient<Channel>,
    auth: BlobAuth,
    job_id: &str,
    data: Vec<u8>,
) -> Result<String> {
    if data.len() as u64 > MAX_BLOB_BYTES {
        bail!("{} MB is over the {} MB limit", data.len() / 1024 / 1024, MAX_BLOB_BYTES / 1024 / 1024);
    }
    let header = UploadBlobRequest {
        part: Some(Part::Header(UploadHeader { auth: Some(auth), job_id: job_id.to_string() })),
    };
    let n = data.len().div_ceil(CHUNK_BYTES);
    let chunks = (0..n).map(move |i| UploadBlobRequest {
        part: Some(Part::Chunk(data[i * CHUNK_BYTES..((i + 1) * CHUNK_BYTES).min(data.len())].to_vec())),
    });
    let stream = tokio_stream::iter(std::iter::once(header).chain(chunks));
    let resp = client
        .upload_blob(stream)
        .await
        .map_err(|s| anyhow!("upload failed: {}", s.message()))?
        .into_inner();
    Ok(resp.blob_id)
}

/// Download a blob completely into memory (capped at the blob size limit).
pub async fn download(
    client: &mut SymbionClient<Channel>,
    auth: BlobAuth,
    blob_id: &str,
    job_id: &str,
) -> Result<Vec<u8>> {
    let mut stream = client
        .download_blob(DownloadBlobRequest {
            auth: Some(auth),
            blob_id: blob_id.to_string(),
            job_id: job_id.to_string(),
        })
        .await
        .map_err(|s| anyhow!("download failed: {}", s.message()))?
        .into_inner();
    let mut out = Vec::new();
    while let Some(chunk) = stream
        .message()
        .await
        .map_err(|s| anyhow!("download failed: {}", s.message()))?
    {
        out.extend_from_slice(&chunk.data);
        if out.len() as u64 > MAX_BLOB_BYTES {
            bail!("download is larger than the {} MB limit", MAX_BLOB_BYTES / 1024 / 1024);
        }
    }
    Ok(out)
}
