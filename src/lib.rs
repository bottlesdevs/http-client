use std::{error::Error as StdError, pin::Pin, sync::Arc};

use futures_core::future::BoxFuture;
use futures_lite::io::{AsyncRead, Cursor};
use http::{Request, Response};

#[cfg(feature = "reqwest")]
mod reqwest;

#[cfg(feature = "reqwest")]
pub use reqwest::ReqwestClient;

pub type Error = Box<dyn StdError + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;
pub type Body = Pin<Box<dyn AsyncRead + Send>>;
pub type HttpRequest = Request<Vec<u8>>;
pub type HttpResponse = Response<Body>;

pub trait HttpClient: Send + Sync {
    fn send(&self, request: HttpRequest) -> BoxFuture<'static, Result<HttpResponse>>;
}

#[derive(Clone)]
pub struct MockClient {
    handler: Arc<dyn Fn(HttpRequest) -> Result<HttpResponse> + Send + Sync>,
}

impl MockClient {
    pub fn new(
        handler: impl Fn(HttpRequest) -> Result<HttpResponse> + Send + Sync + 'static,
    ) -> Self {
        Self {
            handler: Arc::new(handler),
        }
    }
}

impl HttpClient for MockClient {
    fn send(&self, request: HttpRequest) -> BoxFuture<'static, Result<HttpResponse>> {
        let response = (self.handler)(request);
        Box::pin(async move { response })
    }
}

pub fn body(bytes: impl Into<Vec<u8>>) -> Body {
    Box::pin(Cursor::new(bytes.into()))
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "reqwest")]
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };

    use futures_lite::io::AsyncReadExt;
    use http::StatusCode;

    use super::*;

    #[test]
    fn mock_returns_portable_body() {
        let client = MockClient::new(|request| {
            assert_eq!(request.uri(), "https://example.com/catalog");
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(body("catalog"))?)
        });

        futures_lite::future::block_on(async {
            let request = Request::get("https://example.com/catalog")
                .body(Vec::new())
                .unwrap();
            let mut response = client.send(request).await.unwrap();
            let mut bytes = Vec::new();
            response.body_mut().read_to_end(&mut bytes).await.unwrap();

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(bytes, b"catalog");
        });
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn reqwest_backend_runs_on_its_tokio_handle() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbody")
                .unwrap();
        });
        let client = ReqwestClient::new().unwrap();
        let request = Request::get(format!("http://{address}"))
            .body(Vec::new())
            .unwrap();
        let mut response = client.send(request).await.unwrap();
        let mut bytes = Vec::new();
        response.body_mut().read_to_end(&mut bytes).await.unwrap();
        server.join().unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(bytes, b"body");
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test(flavor = "multi_thread")]
    async fn reqwest_body_reads_without_a_tokio_reactor() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            stream.flush().unwrap();
            thread::sleep(std::time::Duration::from_millis(100));
            stream.write_all(b"body").unwrap();
        });
        let client = ReqwestClient::new().unwrap();
        let request = Request::get(format!("http://{address}"))
            .body(Vec::new())
            .unwrap();
        let response = client.send(request).await.unwrap();

        let status = response.status();
        let mut body = response.into_body();

        let bytes = thread::spawn(move || {
            async_io::block_on(async move {
                let mut bytes = Vec::new();
                body.read_to_end(&mut bytes).await.unwrap();
                bytes
            })
        })
        .join()
        .unwrap();
        server.join().unwrap();

        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes, b"body");
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_request_aborts_reqwest_task() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            accepted_tx.send(()).unwrap();
            let mut bytes = [0; 1024];
            loop {
                match stream.read(&mut bytes) {
                    Ok(0) => return true,
                    Ok(_) => {}
                    Err(_) => return false,
                }
            }
        });
        let client = ReqwestClient::new().unwrap();
        let request = Request::get(format!("http://{address}"))
            .body(Vec::new())
            .unwrap();
        let request = client.send(request);

        accepted_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        drop(request);

        assert!(server.join().unwrap());
    }
}
