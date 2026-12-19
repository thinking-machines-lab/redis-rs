use crate::{
    cmd::PackedCommand,
    errors::RedisError,
    parser::{MIN_LEN_TO_REUSE, ValueCodec},
    types::{RedisResult, Value},
};
use ::tokio::io::{AsyncRead, AsyncWrite};
use bytes::{Buf, Bytes};
use futures_util::{Sink, Stream, ready};
use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{self, Poll};
use tokio_util::codec::Framed;

// The most slices passed to a single vectored write.
const MAX_IO_SLICES: usize = 64;

/// A [`Framed`] connection that, on a transport with vectored writes, writes each piece of a
/// command that is at least [`MIN_LEN_TO_REUSE`] bytes long from its own allocation, in the same
/// write as the write buffer. Other transports get the whole command copied into the write buffer.
pub(crate) struct CommandFramed<T> {
    framed: Framed<T, ValueCodec>,
    // The pieces of the command being sent to write after the contents of the write buffer, in
    // the command's own allocation, which is dropped once they are written.
    queued: VecDeque<Bytes>,
}

impl<T> CommandFramed<T> {
    pub(crate) fn new(framed: Framed<T, ValueCodec>) -> Self {
        Self {
            framed,
            queued: VecDeque::new(),
        }
    }
}

impl<T: AsyncWrite + Unpin> CommandFramed<T> {
    fn poll_write_queued(&mut self, cx: &mut task::Context) -> Poll<io::Result<()>> {
        let mut io = Pin::new(self.framed.get_mut());
        while !self.queued.is_empty() {
            let mut slices = [IoSlice::new(&[]); MAX_IO_SLICES];
            let mut count = 0;
            for (slice, piece) in slices.iter_mut().zip(&self.queued) {
                *slice = IoSlice::new(piece);
                count += 1;
            }
            let written = ready!(io.as_mut().poll_write_vectored(cx, &slices[..count]))?;
            if written == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            let mut remaining = written;
            while remaining > 0 {
                let piece = &mut self.queued[0];
                let advance = remaining.min(piece.len());
                piece.advance(advance);
                remaining -= advance;
                if piece.is_empty() {
                    self.queued.pop_front();
                }
            }
        }
        self.queued = VecDeque::new();
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Stream for CommandFramed<T> {
    type Item = RedisResult<Value>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut task::Context) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.framed).poll_next(cx)
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Sink<PackedCommand> for CommandFramed<T> {
    type Error = RedisError;

    fn poll_ready(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
    ) -> Poll<Result<(), Self::Error>> {
        if !self.queued.is_empty() {
            ready!(self.as_mut().poll_flush(cx))?;
        }
        Sink::<Vec<u8>>::poll_ready(Pin::new(&mut self.framed), cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: PackedCommand) -> Result<(), Self::Error> {
        let this = &mut *self;
        let mut pieces = item.pieces;
        debug_assert!(this.queued.is_empty(), "start_send without poll_ready");
        // A command split over several writes waits for an ACK between them (Nagle's algorithm),
        // so pieces are written from their own allocation only if they go out in one write.
        let vectored = this.framed.get_ref().is_write_vectored();
        let small = pieces
            .iter()
            .position(|piece| vectored && piece.len() >= MIN_LEN_TO_REUSE)
            .unwrap_or(pieces.len());
        for piece in pieces.drain(..small) {
            this.framed.write_buffer_mut().extend_from_slice(&piece);
        }
        this.queued = VecDeque::from(pieces);
        this.queued.retain(|piece| !piece.is_empty());
        if this.queued.is_empty() && (!vectored || item.tail.len() < MIN_LEN_TO_REUSE) {
            Pin::new(&mut this.framed).start_send(item.tail)
        } else {
            if !item.tail.is_empty() {
                this.queued.push_back(item.tail.into());
            }
            Ok(())
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
    ) -> Poll<Result<(), Self::Error>> {
        let this = &mut *self;
        if this.queued.is_empty() {
            return Sink::<Vec<u8>>::poll_flush(Pin::new(&mut this.framed), cx);
        }
        let buffered = this.framed.write_buffer_mut().split().freeze();
        if !buffered.is_empty() {
            this.queued.push_front(buffered);
        }
        ready!(this.poll_write_queued(cx))?;
        ready!(Pin::new(this.framed.get_mut()).poll_flush(cx))?;
        Poll::Ready(Ok(()))
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context,
    ) -> Poll<Result<(), Self::Error>> {
        ready!(self.as_mut().poll_flush(cx))?;
        Sink::<Vec<u8>>::poll_close(Pin::new(&mut self.framed), cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::cmd;
    use futures_util::SinkExt;
    use rstest::rstest;
    use tokio::io::ReadBuf;

    // A socket that records what is written to it, accepting at most `max_write` bytes per call.
    struct Recorder {
        written: Vec<u8>,
        // The address of every slice passed to a write.
        slices: Vec<*const u8>,
        // How many write calls were made.
        writes: usize,
        max_write: usize,
        vectored: bool,
    }

    impl Recorder {
        fn new(max_write: usize, vectored: bool) -> Self {
            Self {
                written: Vec::new(),
                slices: Vec::new(),
                writes: 0,
                max_write,
                vectored,
            }
        }
    }

    impl AsyncRead for Recorder {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut task::Context,
            _: &mut ReadBuf,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for Recorder {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut task::Context,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.poll_write_vectored(cx, &[IoSlice::new(buf)])
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _: &mut task::Context,
            bufs: &[IoSlice],
        ) -> Poll<io::Result<usize>> {
            self.writes += 1;
            let mut written = 0;
            for buf in bufs {
                self.slices.push(buf.as_ptr());
                let len = buf.len().min(self.max_write - written);
                self.written.extend_from_slice(&buf[..len]);
                written += len;
                if written == self.max_write {
                    break;
                }
            }
            Poll::Ready(Ok(written))
        }

        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut task::Context) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut task::Context) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn framed(max_write: usize, vectored: bool) -> CommandFramed<Recorder> {
        CommandFramed::new(Framed::new(
            Recorder::new(max_write, vectored),
            ValueCodec::default(),
        ))
    }

    fn large(byte: u8) -> Vec<u8> {
        vec![byte; 4 * MIN_LEN_TO_REUSE]
    }

    #[rstest]
    #[tokio::test]
    async fn writes_commands_in_order(
        #[values(1, 7, MIN_LEN_TO_REUSE + 3, usize::MAX)] max_write: usize,
        #[values(false, true)] vectored: bool,
    ) {
        let small = cmd("GET").arg("key").clone();
        let large_a = cmd("SET").arg("key").arg(&large(b'a')[..]).clone();
        let large_b = cmd("SET").arg("key").arg(&large(b'b')[..]).clone();
        let commands = [&small, &large_a, &small, &large_b, &large_a, &small];

        let mut framed = framed(max_write, vectored);
        for command in commands {
            framed
                .feed(command.get_packed_command().into())
                .await
                .unwrap();
        }
        framed.flush().await.unwrap();

        let expected: Vec<u8> = commands
            .iter()
            .flat_map(|command| command.get_packed_command())
            .collect();
        assert_eq!(framed.framed.get_ref().written, expected);
    }

    /// A large command goes out in the same write as the commands buffered ahead of it, as it
    /// would through `Framed`.
    #[rstest]
    #[tokio::test]
    async fn writes_large_command_with_buffered_ones(#[values(false, true)] vectored: bool) {
        let small = cmd("GET").arg("key").get_packed_command();
        let large = cmd("SET")
            .arg("key")
            .arg(&large(b'a')[..])
            .get_packed_command();
        let mut framed = framed(usize::MAX, vectored);
        framed.feed(small.into()).await.unwrap();
        framed.feed(large.into()).await.unwrap();
        framed.flush().await.unwrap();
        assert_eq!(framed.framed.get_ref().writes, 1);
    }

    // This is what `CommandFramed` exists for: the write buffer of a plain `Framed`, which pub/sub
    // and monitor connections still use, keeps the capacity of the largest command written.
    #[tokio::test]
    async fn framed_write_buffer_keeps_large_commands() {
        let command = cmd("SET")
            .arg("key")
            .arg(&large(b'a')[..])
            .get_packed_command();
        let mut framed = Framed::new(Recorder::new(usize::MAX, false), ValueCodec::default());
        framed.send(command.clone()).await.unwrap();
        assert!(framed.write_buffer().is_empty());
        // `Framed` advances past what it wrote, which hides the allocation from `capacity` until
        // the next write reserves room and takes it back.
        framed.write_buffer_mut().reserve(1);
        assert!(framed.write_buffer().capacity() >= command.len());
    }

    #[rstest]
    #[tokio::test]
    async fn write_buffer_does_not_keep_large_commands(#[values(1, usize::MAX)] max_write: usize) {
        let command = cmd("SET")
            .arg("key")
            .arg(&large(b'a')[..])
            .get_packed_command();
        let pipeline = crate::pipe()
            .cmd("SET")
            .arg("key")
            .arg(&large(b'b')[..])
            .cmd("GET")
            .arg("key")
            .get_packed_pipeline();
        let mut framed = framed(max_write, true);
        let initial = framed.framed.write_buffer().capacity();

        for packed in [command, pipeline] {
            framed.send(packed.into()).await.unwrap();
            assert_eq!(framed.queued.capacity(), 0);
            assert!(framed.framed.write_buffer().is_empty());
            framed.framed.write_buffer_mut().reserve(1);
            assert!(framed.framed.write_buffer().capacity() <= initial);
        }
    }
}
