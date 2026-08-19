use futures_core::future::BoxFuture;
use futures_util::TryStreamExt;
use http::Response;
use tokio::runtime::Handle;
use tokio_util::task::AbortOnDropHandle;

use crate::{Body, HttpClient, HttpRequest, HttpResponse, Result};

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
        let task = AbortOnDropHandle::new(self.handle.spawn(async move {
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
            let body = Box::pin(
                response
                    .bytes_stream()
                    .map_err(std::io::Error::other)
                    .into_async_read(),
            ) as Body;
            let mut response = Response::builder()
                .status(status)
                .version(version)
                .body(body)?;
            *response.headers_mut() = headers;
            Ok(response)
        }));

        Box::pin(async move { task.await? })
    }
}
