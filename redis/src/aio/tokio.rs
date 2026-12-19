use super::{AsyncStream, RedisResult, RedisRuntime, SocketAddr, TaskHandle};
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{self, Poll},
};
#[cfg(unix)]
use tokio::net::UnixStream as UnixStreamTokio;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream as TcpStreamTokio,
};

#[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
use crate::connection::create_native_tls_connector_builder;

#[cfg(feature = "tokio-rustls-comp")]
use crate::connection::create_rustls_config;
#[cfg(feature = "tokio-rustls-comp")]
use std::sync::Arc;
#[cfg(feature = "tokio-rustls-comp")]
use tokio_rustls::{TlsConnector, client::TlsStream};

#[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
use tokio_native_tls::TlsStream;

#[cfg(any(feature = "tls-native-tls", feature = "tls-rustls"))]
use crate::connection::TlsConnParams;

#[cfg(unix)]
use super::Path;

#[inline(always)]
async fn connect_tcp(
    addr: &SocketAddr,
    tcp_settings: &crate::io::tcp::TcpSettings,
) -> io::Result<TcpStreamTokio> {
    let socket = TcpStreamTokio::connect(addr).await?;
    let std_socket = socket.into_std()?;
    let std_socket = crate::io::tcp::stream_with_settings(std_socket, tcp_settings)?;

    TcpStreamTokio::from_std(std_socket)
}

pub(crate) enum Tokio {
    /// Represents a Tokio TCP connection.
    Tcp(TcpStreamTokio),
    /// Represents a Tokio TLS encrypted TCP connection
    #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
    TcpTls(Box<TlsStream<TcpStreamTokio>>),
    /// Represents a Tokio Unix connection.
    #[cfg(unix)]
    Unix(UnixStreamTokio),
}

impl AsyncWrite for Tokio {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Tcp(r) => Pin::new(r).poll_write(cx, buf),
            #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
            Self::TcpTls(r) => Pin::new(r).poll_write(cx, buf),
            #[cfg(unix)]
            Self::Unix(r) => Pin::new(r).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Tcp(r) => Pin::new(r).poll_write_vectored(cx, bufs),
            #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
            Self::TcpTls(r) => Pin::new(r).poll_write_vectored(cx, bufs),
            #[cfg(unix)]
            Self::Unix(r) => Pin::new(r).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(r) => r.is_write_vectored(),
            #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
            Self::TcpTls(r) => r.is_write_vectored(),
            #[cfg(unix)]
            Self::Unix(r) => r.is_write_vectored(),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut task::Context) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(r) => Pin::new(r).poll_flush(cx),
            #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
            Self::TcpTls(r) => Pin::new(r).poll_flush(cx),
            #[cfg(unix)]
            Self::Unix(r) => Pin::new(r).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut task::Context) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(r) => Pin::new(r).poll_shutdown(cx),
            #[cfg(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))]
            Self::TcpTls(r) => Pin::new(r).poll_shutdown(cx),
            #[cfg(unix)]
            Self::Unix(r) => Pin::new(r).poll_shutdown(cx),
        }
    }
}

impl AsyncRead for Tokio {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(r) => Pin::new(r).poll_read(cx, buf),
            #[cfg(feature = "tokio-rustls-comp")]
            Self::TcpTls(r) => Pin::new(r).poll_read(cx, buf),
            #[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
            Self::TcpTls(r) => poll_read_capped(Pin::new(r), cx, buf),
            #[cfg(unix)]
            Self::Unix(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

/// Reads at most [`super::MAX_READ_LEN`] bytes into `buf`, for a reader that initializes all of
/// the buffer it is given, as `tokio-native-tls` does.
#[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
fn poll_read_capped<R: AsyncRead>(
    reader: Pin<&mut R>,
    cx: &mut task::Context,
    buf: &mut ReadBuf<'_>,
) -> Poll<io::Result<()>> {
    let len = buf.remaining().min(super::MAX_READ_LEN);
    let mut limited = ReadBuf::new(buf.initialize_unfilled_to(len));
    futures_util::ready!(reader.poll_read(cx, &mut limited))?;
    let n = limited.filled().len();
    buf.advance(n);
    Poll::Ready(Ok(()))
}

impl RedisRuntime for Tokio {
    async fn connect_tcp(
        socket_addr: SocketAddr,
        tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self> {
        Ok(connect_tcp(&socket_addr, tcp_settings)
            .await
            .map(Tokio::Tcp)?)
    }

    #[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
    async fn connect_tcp_tls(
        hostname: &str,
        socket_addr: SocketAddr,
        insecure: bool,
        params: &Option<TlsConnParams>,
        tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self> {
        let tls_connector: tokio_native_tls::TlsConnector =
            create_native_tls_connector_builder(insecure, params.clone())
                .build()?
                .into();
        Ok(tls_connector
            .connect(hostname, connect_tcp(&socket_addr, tcp_settings).await?)
            .await
            .map(|con| Tokio::TcpTls(Box::new(con)))?)
    }

    #[cfg(feature = "tokio-rustls-comp")]
    async fn connect_tcp_tls(
        hostname: &str,
        socket_addr: SocketAddr,
        insecure: bool,
        tls_params: &Option<TlsConnParams>,
        tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self> {
        let config = create_rustls_config(insecure, tls_params.clone())?;
        let tls_connector = TlsConnector::from(Arc::new(config));

        Ok(tls_connector
            .connect(
                rustls::pki_types::ServerName::try_from(hostname)?.to_owned(),
                connect_tcp(&socket_addr, tcp_settings).await?,
            )
            .await
            .map(|con| Self::TcpTls(Box::new(con)))?)
    }

    // TLS is enabled, but only for smol or for sync connections.
    #[cfg(all(
        any(feature = "tls-native-tls", feature = "tls-rustls"),
        not(any(feature = "tokio-native-tls-comp", feature = "tokio-rustls-comp"))
    ))]
    async fn connect_tcp_tls(
        _hostname: &str,
        _socket_addr: SocketAddr,
        _insecure: bool,
        _tls_params: &Option<TlsConnParams>,
        _tcp_settings: &crate::io::tcp::TcpSettings,
    ) -> RedisResult<Self> {
        fail!((
            crate::errors::ErrorKind::InvalidClientConfig,
            "Cannot connect to TCP with TLS on Tokio without the `tokio-native-tls-comp` or `tokio-rustls-comp` feature"
        ));
    }

    #[cfg(unix)]
    async fn connect_unix(path: &Path) -> RedisResult<Self> {
        Ok(UnixStreamTokio::connect(path).await.map(Tokio::Unix)?)
    }

    fn spawn(f: impl Future<Output = ()> + Send + 'static) -> TaskHandle {
        TaskHandle::Tokio(tokio::spawn(f))
    }

    fn boxed(self) -> Pin<Box<dyn AsyncStream + Send + Sync>> {
        match self {
            Self::Tcp(x) => Box::pin(x),
            #[cfg(feature = "tokio-rustls-comp")]
            Self::TcpTls(x) => Box::pin(x),
            // Kept wrapped, so that reads go through `poll_read_capped`.
            #[cfg(all(feature = "tokio-native-tls-comp", not(feature = "tokio-rustls-comp")))]
            Self::TcpTls(x) => Box::pin(Self::TcpTls(x)),
            #[cfg(unix)]
            Self::Unix(x) => Box::pin(x),
        }
    }
}

#[cfg(all(
    test,
    feature = "tokio-native-tls-comp",
    not(feature = "tokio-rustls-comp")
))]
mod tests {
    use super::*;
    use std::mem::MaybeUninit;

    /// Fills whatever it is given and records how much that was.
    struct FillAll(Vec<usize>);

    impl AsyncRead for FillAll {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut task::Context,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            self.0.push(buf.remaining());
            let n = buf.remaining();
            buf.put_slice(&vec![7; n]);
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn capped_read_fills_at_most_max_read_len() {
        let mut storage = vec![MaybeUninit::<u8>::uninit(); 3 * super::super::MAX_READ_LEN];
        let mut buf = ReadBuf::uninit(&mut storage);
        buf.put_slice(b"ab");
        let mut reader = FillAll(Vec::new());
        let mut cx = task::Context::from_waker(futures_util::task::noop_waker_ref());
        for _ in 0..4 {
            assert!(poll_read_capped(Pin::new(&mut reader), &mut cx, &mut buf).is_ready());
        }
        let max = super::super::MAX_READ_LEN;
        assert_eq!(reader.0, [max, max, max - 2, 0]);
        assert_eq!(&buf.filled()[..2], b"ab");
        assert_eq!(buf.filled().len(), 3 * max);
        assert!(buf.filled()[2..].iter().all(|&b| b == 7));
    }
}
