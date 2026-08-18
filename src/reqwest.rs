use futures_core::future::BoxFuture;
use futures_util::{StreamExt, TryStreamExt};
use http::Response;
use tokio::runtime::Handle;

use crate::{Body, HttpClient, HttpRequest, HttpResponse, Result};

const BODY_CHANNEL_CAPACITY: usize = 16;

#[derive(Clone)]
pub struct ReqwestClient {
    client: ::reqwest::Client,
    handle: Handle,
}

impl ReqwestClient {
    pub fn new() -> Result<Self> {
        Self::with_client(::reqwest::Client::new())
    }

    pub fn with_client(client: ::reqwest::Client) -> Result<Self> {
        Ok(Self {
            client,
            handle: Handle::try_current()?,
        })
    }
}

impl HttpClient for ReqwestClient {
    fn send(&self, request: HttpRequest) -> BoxFuture<'static, Result<HttpResponse>> {
        let client = self.client.clone();
        let handle = self.handle.clone();
        let task = self.handle.spawn(async move {
            let (parts, body) = request.into_parts();
            let response = client
                .request(parts.method, parts.uri.to_string())
                .version(parts.version)
                .headers(parts.headers)
                .body(body)
                .send()
                .await?;
            let status = response.status();
            let version = response.version();
            let headers = response.headers().clone();

            let (tx, rx) =
                async_channel::bounded::<std::io::Result<bytes::Bytes>>(BODY_CHANNEL_CAPACITY);
            handle.spawn(async move {
                let mut stream = response.bytes_stream();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(std::io::Error::other);
                    if tx.send(chunk).await.is_err() {
                        break;
                    }
                }
            });

            let body = Box::pin(rx.into_async_read()) as Body;
            let mut response = Response::builder()
                .status(status)
                .version(version)
                .body(body)?;
            *response.headers_mut() = headers;
            Ok(response)
        });

        Box::pin(async move { task.await? })
    }
}
