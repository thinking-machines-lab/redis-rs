use std::{
    io::{self, Read},
    str,
};

use crate::errors::{ParsingError, RedisError, Repr, ServerError, ServerErrorKind};
use crate::types::{PushKind, RedisResult, Value, VerbatimFormat};

use combine::{
    ParseError, Parser as _, any,
    error::StreamError,
    opaque,
    parser::{
        byte::{crlf, take_until_bytes},
        combinator::{AnySendSyncPartialState, any_send_sync_partial_state},
        range::{recognize, take},
    },
    stream::{
        PointerOffset, RangeStream, StreamErrorFor,
        decoder::{self, Decoder},
    },
    unexpected_any,
};

const MAX_RECURSE_DEPTH: usize = 100;

fn err_parser(line: &str) -> ServerError {
    let mut pieces = line.splitn(2, ' ');
    let kind = match pieces.next().unwrap() {
        "ERR" => ServerErrorKind::ResponseError,
        "EXECABORT" => ServerErrorKind::ExecAbort,
        "LOADING" => ServerErrorKind::BusyLoading,
        "NOSCRIPT" => ServerErrorKind::NoScript,
        "MOVED" => ServerErrorKind::Moved,
        "ASK" => ServerErrorKind::Ask,
        "TRYAGAIN" => ServerErrorKind::TryAgain,
        "CLUSTERDOWN" => ServerErrorKind::ClusterDown,
        "CROSSSLOT" => ServerErrorKind::CrossSlot,
        "MASTERDOWN" => ServerErrorKind::MasterDown,
        "READONLY" => ServerErrorKind::ReadOnly,
        "NOTBUSY" => ServerErrorKind::NotBusy,
        "NOSUB" => ServerErrorKind::NoSub,
        "NOPERM" => ServerErrorKind::NoPerm,
        code => {
            return ServerError(Repr::Extension {
                code: code.into(),
                detail: pieces.next().map(|str| str.into()),
            });
        }
    };
    let detail = pieces.next().map(|str| str.into());
    ServerError(Repr::Known { kind, detail })
}

pub fn get_push_kind(kind: String) -> PushKind {
    match kind.as_str() {
        "invalidate" => PushKind::Invalidate,
        "message" => PushKind::Message,
        "pmessage" => PushKind::PMessage,
        "smessage" => PushKind::SMessage,
        "unsubscribe" => PushKind::Unsubscribe,
        "punsubscribe" => PushKind::PUnsubscribe,
        "sunsubscribe" => PushKind::SUnsubscribe,
        "subscribe" => PushKind::Subscribe,
        "psubscribe" => PushKind::PSubscribe,
        "ssubscribe" => PushKind::SSubscribe,
        _ => PushKind::Other(kind),
    }
}

fn value<'a, I>(
    count: Option<usize>,
) -> impl combine::Parser<I, Output = Value, PartialState = AnySendSyncPartialState>
where
    I: RangeStream<Token = u8, Range = &'a [u8]>,
    I::Error: combine::ParseError<u8, &'a [u8], I::Position>,
{
    let count = count.unwrap_or(1);

    opaque!(any_send_sync_partial_state(
        any()
            .then_partial(move |&mut b| {
                if count > MAX_RECURSE_DEPTH {
                    combine::unexpected_any("Maximum recursion depth exceeded").left()
                } else {
                    combine::value(b).right()
                }
            })
            .then_partial(move |&mut b| {
                let line = || {
                    recognize(take_until_bytes(&b"\r\n"[..]).with(take(2).map(|_| ()))).and_then(
                        |line: &[u8]| {
                            str::from_utf8(&line[..line.len() - 2])
                                .map_err(StreamErrorFor::<I>::other)
                        },
                    )
                };

                let simple_string = || {
                    line().map(|line| {
                        if line == "OK" {
                            Value::Okay
                        } else {
                            Value::SimpleString(line.into())
                        }
                    })
                };

                let int = || {
                    line().and_then(|line| {
                        line.trim().parse::<i64>().map_err(|_| {
                            StreamErrorFor::<I>::message_static_message(
                                "Expected integer, got garbage",
                            )
                        })
                    })
                };

                let bulk_string = || {
                    int().then_partial(move |size| {
                        if *size < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            take(*size as usize)
                                .map(|bs: &[u8]| Value::BulkString(bs.to_vec()))
                                .skip(crlf())
                                .right()
                        }
                    })
                };
                let blob = || {
                    int().then_partial(move |size| {
                        take(*size as usize)
                            .map(|bs: &[u8]| String::from_utf8_lossy(bs).to_string())
                            .skip(crlf())
                    })
                };

                let array = || {
                    int().then_partial(move |&mut length| {
                        if length < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .map(Value::Array)
                                .right()
                        }
                    })
                };

                let error = || line().map(err_parser);
                let map = || {
                    int().then_partial(move |&mut kv_length| {
                        match (kv_length as usize).checked_mul(2) {
                            Some(length) => {
                                combine::count_min_max(length, length, value(Some(count + 1)))
                                    .map(move |result: Vec<Value>| {
                                        let mut it = result.into_iter();
                                        let mut x = vec![];
                                        for _ in 0..kv_length {
                                            if let (Some(k), Some(v)) = (it.next(), it.next()) {
                                                x.push((k, v));
                                            }
                                        }
                                        Value::Map(x)
                                    })
                                    .left()
                            }
                            None => {
                                unexpected_any("Attribute key-value length is too large").right()
                            }
                        }
                    })
                };
                let attribute = || {
                    int().then_partial(move |&mut kv_length| {
                        match (kv_length as usize).checked_mul(2) {
                            Some(length) => {
                                // + 1 is for data!
                                let length = length + 1;
                                combine::count_min_max(length, length, value(Some(count + 1)))
                                    .map(move |result: Vec<Value>| {
                                        let mut it = result.into_iter();
                                        let mut attributes = vec![];
                                        for _ in 0..kv_length {
                                            if let (Some(k), Some(v)) = (it.next(), it.next()) {
                                                attributes.push((k, v));
                                            }
                                        }
                                        Value::Attribute {
                                            data: Box::new(it.next().unwrap()),
                                            attributes,
                                        }
                                    })
                                    .left()
                            }
                            None => {
                                unexpected_any("Attribute key-value length is too large").right()
                            }
                        }
                    })
                };
                let set = || {
                    int().then_partial(move |&mut length| {
                        if length < 0 {
                            combine::produce(|| Value::Nil).left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .map(Value::Set)
                                .right()
                        }
                    })
                };
                let push = || {
                    int().then_partial(move |&mut length| {
                        if length <= 0 {
                            combine::produce(|| Value::Push {
                                kind: PushKind::Other("".to_string()),
                                data: vec![],
                            })
                            .left()
                        } else {
                            let length = length as usize;
                            combine::count_min_max(length, length, value(Some(count + 1)))
                                .and_then(|result: Vec<Value>| {
                                    let mut it = result.into_iter();
                                    let first = it.next().unwrap_or(Value::Nil);
                                    if let Value::BulkString(kind) = first {
                                        let push_kind = String::from_utf8(kind)
                                            .map_err(StreamErrorFor::<I>::other)?;
                                        Ok(Value::Push {
                                            kind: get_push_kind(push_kind),
                                            data: it.collect(),
                                        })
                                    } else if let Value::SimpleString(kind) = first {
                                        Ok(Value::Push {
                                            kind: get_push_kind(kind),
                                            data: it.collect(),
                                        })
                                    } else {
                                        Err(StreamErrorFor::<I>::message_static_message(
                                            "parse error when decoding push",
                                        ))
                                    }
                                })
                                .right()
                        }
                    })
                };
                let null = || line().map(|_| Value::Nil);
                let double = || {
                    line().and_then(|line| {
                        line.trim()
                            .parse::<f64>()
                            .map_err(StreamErrorFor::<I>::other)
                    })
                };
                let boolean = || {
                    line().and_then(|line: &str| match line {
                        "t" => Ok(true),
                        "f" => Ok(false),
                        _ => Err(StreamErrorFor::<I>::message_static_message(
                            "Expected boolean, got garbage",
                        )),
                    })
                };
                let blob_error = || blob().map(|line| err_parser(&line));
                let verbatim = || {
                    blob().and_then(|line| {
                        if let Some((format, text)) = line.split_once(':') {
                            let format = match format {
                                "txt" => VerbatimFormat::Text,
                                "mkd" => VerbatimFormat::Markdown,
                                x => VerbatimFormat::Unknown(x.to_string()),
                            };
                            Ok(Value::VerbatimString {
                                format,
                                text: text.to_string(),
                            })
                        } else {
                            Err(StreamErrorFor::<I>::message_static_message(
                                "parse error when decoding verbatim string",
                            ))
                        }
                    })
                };
                let big_number = || {
                    line().and_then(|line| {
                        #[cfg(not(feature = "num-bigint"))]
                        return Ok::<_, StreamErrorFor<I>>(Value::BigNumber(
                            line.as_bytes().to_vec(),
                        ));
                        #[cfg(feature = "num-bigint")]
                        num_bigint::BigInt::parse_bytes(line.as_bytes(), 10)
                            .ok_or_else(|| {
                                StreamErrorFor::<I>::message_static_message(
                                    "Expected bigint, got garbage",
                                )
                            })
                            .map(Value::BigNumber)
                    })
                };
                combine::dispatch!(b;
                    b'+' => simple_string(),
                    b':' => int().map(Value::Int),
                    b'$' => bulk_string(),
                    b'*' => array(),
                    b'%' => map(),
                    b'|' => attribute(),
                    b'~' => set(),
                    b'-' => error().map(Value::ServerError),
                    b'_' => null(),
                    b',' => double().map(Value::Double),
                    b'#' => boolean().map(Value::Boolean),
                    b'!' => blob_error().map(Value::ServerError),
                    b'=' => verbatim(),
                    b'(' => big_number(),
                    b'>' => push(),
                    b => combine::unexpected_any(combine::error::Token(b))
                )
            })
    ))
}

// a macro is needed because of lifetime shenanigans with `decoder`.
macro_rules! to_redis_err {
    ($err: expr, $decoder: expr) => {
        match $err {
            decoder::Error::Io { error, .. } => error.into(),
            decoder::Error::Parse(err) => {
                if err.is_unexpected_end_of_input() {
                    RedisError::from(io::Error::from(io::ErrorKind::UnexpectedEof))
                } else {
                    let err = err
                        .map_range(|range| format!("{range:?}"))
                        .map_position(|pos| pos.translate_position($decoder.buffer()))
                        .to_string();
                    RedisError::from(ParsingError::from(err))
                }
            }
        }
    };
}

#[cfg(feature = "aio")]
mod aio_support {
    use super::*;

    use bytes::{Buf, BytesMut};
    use tokio::io::AsyncRead;
    use tokio_util::codec::{Decoder, Encoder};

    /// Decodes Redis replies out of an async byte stream.
    ///
    /// Harness-visible through the `doc(hidden)` re-export in `lib.rs` so the
    /// codec-level microbenchmarks can drive it directly.
    #[derive(Default)]
    pub struct ValueCodec {
        state: AnySendSyncPartialState,
        // Whether `state` holds a reply that combine has started to parse.
        combine_pending: bool,
        // How many bytes of the current reply combine has consumed so far.
        combine_len: usize,
        // Set while a large bulk string reply is read into a buffer of its own.
        large_reply: Option<LargeReply>,
        // A completed large reply schedules a buffer release at the first reply boundary with
        // less than `MIN_LEN_TO_REUSE` bytes buffered; until then the buffer holds the replies
        // that followed, as with back-to-back large arrays.
        release_pending: bool,
    }

    /// The longest bulk string Redis stores (`proto-max-bulk-len`'s default). A reply's buffer is
    /// sized from its header up to this length; a header that announces more is not trusted, and
    /// the buffer grows with the bytes that arrive instead.
    pub(crate) const MAX_LEN_TO_RESERVE: usize = 512 * 1024 * 1024;

    /// A top-level bulk string reply of at least [`MIN_LEN_TO_REUSE`] bytes, read into a buffer
    /// that stands in for the read buffer until it becomes the reply's value.
    struct LargeReply {
        // The connection's read buffer, set aside with any bytes that followed the header.
        read_buffer: BytesMut,
        // The length of the payload, without the trailing CRLF.
        len: usize,
    }

    impl LargeReply {
        /// Swaps `bytes`, which starts with the reply's header of `header_len` bytes, for the
        /// reply's own buffer.
        fn start(bytes: &mut BytesMut, header_len: usize, len: usize) -> Self {
            let end = len + 2;
            let arrived = (bytes.len() - header_len).min(end);
            let capacity = if len <= MAX_LEN_TO_RESERVE {
                end
            } else {
                arrived.max(MIN_LEN_TO_REUSE)
            };
            let mut reply = BytesMut::with_capacity(capacity);
            reply.extend_from_slice(&bytes[header_len..header_len + arrived]);
            bytes.advance(header_len + arrived);
            let read_buffer = std::mem::replace(bytes, reply);
            Self { read_buffer, len }
        }

        /// Returns the reply once `bytes` holds all of it, or the error once a byte after the
        /// payload is not the CRLF, and puts the read buffer back.
        fn finish(self, bytes: &mut BytesMut) -> RedisResult<Value> {
            let Self {
                mut read_buffer,
                len,
            } = self;
            let crlf = bytes.get(len..len + 2) == Some(&b"\r\n"[..]);
            read_buffer.extend_from_slice(bytes.get(len + 2..).unwrap_or_default());
            bytes.truncate(len);
            let payload = std::mem::replace(bytes, read_buffer);
            if !crlf {
                fail!(ParsingError::from("Expected CRLF after a bulk string"));
            }
            Ok(Value::BulkString(payload.into()))
        }
    }

    /// What the start of the buffer says about the next reply.
    enum NextReply {
        /// A bulk string with a payload of at least [`MIN_LEN_TO_REUSE`] bytes.
        Large { header_len: usize, len: usize },
        /// A bulk string whose header hasn't fully arrived.
        Unknown,
        /// Anything else, including malformed headers, which combine reports.
        Other,
    }

    // Longer than any well-formed bulk string header.
    const MAX_HEADER_LEN: usize = 32;

    fn next_reply(bytes: &[u8]) -> NextReply {
        if bytes.first() != Some(&b'$') {
            return NextReply::Other;
        }
        // A length of at least `MIN_LEN_TO_REUSE` has at least four digits.
        const _: () = assert!(MIN_LEN_TO_REUSE >= 1000);
        match bytes.get(1..5) {
            None if bytes[1..].iter().all(u8::is_ascii_digit) => return NextReply::Unknown,
            None => return NextReply::Other,
            Some(digits) if !digits.iter().all(u8::is_ascii_digit) => return NextReply::Other,
            Some(_) => {}
        }
        let header = &bytes[..bytes.len().min(MAX_HEADER_LEN)];
        let Some(line_len) = header.windows(2).position(|w| w == b"\r\n") else {
            return if header.len() < MAX_HEADER_LEN {
                NextReply::Unknown
            } else {
                NextReply::Other
            };
        };
        // Parsed as combine does, which rejects lengths that don't fit an i64.
        let len = str::from_utf8(&header[1..line_len])
            .ok()
            .and_then(|len| len.trim().parse::<i64>().ok())
            .and_then(|len| usize::try_from(len).ok());
        match len {
            // `len + 2`, the payload with its CRLF, must fit a `usize`.
            Some(len) if len >= MIN_LEN_TO_REUSE && len.checked_add(2).is_some() => {
                NextReply::Large {
                    header_len: line_len + 2,
                    len,
                }
            }
            _ => NextReply::Other,
        }
    }

    impl ValueCodec {
        fn decode_stream(&mut self, bytes: &mut BytesMut, eof: bool) -> RedisResult<Option<Value>> {
            let reply = self.decode_reply(bytes, eof)?;
            let between_replies = self.large_reply.is_none() && !self.combine_pending;
            if self.release_pending && between_replies && bytes.len() < MIN_LEN_TO_REUSE {
                release_read_buffer(bytes);
                self.release_pending = false;
            }
            Ok(reply)
        }

        fn decode_reply(&mut self, bytes: &mut BytesMut, eof: bool) -> RedisResult<Option<Value>> {
            if self.large_reply.is_none() && !self.combine_pending {
                match next_reply(bytes) {
                    NextReply::Large { header_len, len } => {
                        self.large_reply = Some(LargeReply::start(bytes, header_len, len));
                    }
                    NextReply::Unknown if !eof => return Ok(None),
                    _ => {}
                }
            }
            let Some(large_reply) = self.large_reply.take() else {
                return self.decode_with_combine(bytes, eof);
            };
            // Like combine, reject a wrong first byte of the CRLF without waiting for the second.
            if bytes.len() >= large_reply.len + 2
                || bytes.get(large_reply.len).is_some_and(|&b| b != b'\r')
            {
                // Unconditional: `capacity()` can't tell an oversized buffer after `advance`, and
                // `finish` may grow the read buffer with the bytes that followed the reply.
                self.release_pending = true;
                return large_reply.finish(bytes).map(Some);
            }
            if eof {
                *bytes = large_reply.read_buffer;
                fail!(ParsingError::from("Connection closed inside a bulk string"));
            }
            self.large_reply = Some(large_reply);
            Ok(None)
        }

        fn decode_with_combine(
            &mut self,
            bytes: &mut BytesMut,
            eof: bool,
        ) -> RedisResult<Option<Value>> {
            let (opt, removed_len) = {
                let buffer = &bytes[..];
                let mut stream =
                    combine::easy::Stream(combine::stream::MaybePartialStream(buffer, !eof));
                match combine::stream::decode_tokio(value(None), &mut stream, &mut self.state) {
                    Ok(x) => x,
                    Err(err) => {
                        let err = err
                            .map_position(|pos| pos.translate_position(buffer))
                            .map_range(|range| format!("{range:?}"))
                            .to_string();
                        return Err(RedisError::from(ParsingError::from(err)));
                    }
                }
            };

            // Once combine has started a reply, it holds it until it returns it, even across calls
            // with an empty buffer.
            self.combine_pending = opt.is_none() && (self.combine_pending || !bytes.is_empty());
            self.combine_len += removed_len;
            bytes.advance(removed_len);
            if opt.is_some() && std::mem::take(&mut self.combine_len) >= MIN_LEN_TO_REUSE {
                self.release_pending = true;
            }
            Ok(opt)
        }
    }

    /// Replaces the read buffer, which holds less than [`MIN_LEN_TO_REUSE`] bytes, with one of
    /// that size, the size `Framed` starts with.
    fn release_read_buffer(bytes: &mut BytesMut) {
        let mut read_buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
        read_buffer.extend_from_slice(bytes);
        *bytes = read_buffer;
    }

    /// The size from which commands, `Bytes` arguments and replies count as large, and are kept
    /// out of the connection's buffers or have them released afterwards.
    pub(crate) const MIN_LEN_TO_REUSE: usize = 8 * 1024;

    impl Encoder<Vec<u8>> for ValueCodec {
        type Error = RedisError;
        fn encode(&mut self, item: Vec<u8>, dst: &mut BytesMut) -> Result<(), Self::Error> {
            dst.extend_from_slice(item.as_ref());
            Ok(())
        }
    }

    impl Decoder for ValueCodec {
        type Item = Value;
        type Error = RedisError;

        fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            self.decode_stream(src, false)
        }

        fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
            self.decode_stream(buf, true)
        }
    }

    /// Parses a redis value asynchronously.
    pub async fn parse_redis_value_async<R>(
        decoder: &mut combine::stream::Decoder<AnySendSyncPartialState, PointerOffset<[u8]>>,
        read: &mut R,
    ) -> RedisResult<Value>
    where
        R: AsyncRead + std::marker::Unpin,
    {
        let result = combine::decode_tokio!(*decoder, *read, value(None), |input, _| {
            combine::stream::easy::Stream::from(input)
        });
        match result {
            Err(err) => Err(to_redis_err!(err, decoder)),
            Ok(result) => Ok(result),
        }
    }
}

#[cfg(feature = "aio")]
#[cfg_attr(docsrs, doc(cfg(feature = "aio")))]
pub use self::aio_support::*;

/// The internal redis response parser.
pub struct Parser {
    decoder: Decoder<AnySendSyncPartialState, PointerOffset<[u8]>>,
}

impl Default for Parser {
    fn default() -> Self {
        Self::new()
    }
}

/// The parser can be used to parse redis responses into values.  Generally
/// you normally do not use this directly as it's already done for you by
/// the client but in some more complex situations it might be useful to be
/// able to parse the redis responses.
impl Parser {
    /// Creates a new parser that parses the data behind the reader.  More
    /// than one value can be behind the reader in which case the parser can
    /// be invoked multiple times.  In other words: the stream does not have
    /// to be terminated.
    pub fn new() -> Self {
        Self {
            decoder: Decoder::new(),
        }
    }

    // public api

    /// Parses synchronously into a single value from the reader.
    pub fn parse_value<T: Read>(&mut self, mut reader: T) -> RedisResult<Value> {
        let mut decoder = &mut self.decoder;
        let result = combine::decode!(decoder, reader, value(None), |input, _| {
            combine::stream::easy::Stream::from(input)
        });
        match result {
            Err(err) => Err(to_redis_err!(err, decoder)),
            Ok(result) => Ok(result),
        }
    }
}

/// Parses bytes into a redis value.
///
/// This is the most straightforward way to parse something into a low
/// level redis value instead of having to use a whole parser.
pub fn parse_redis_value(bytes: &[u8]) -> RedisResult<Value> {
    let mut parser = Parser::new();
    parser.parse_value(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::ErrorKind;
    use assert_matches::assert_matches;

    #[cfg(feature = "aio")]
    #[test]
    fn decode_eof_returns_none_at_eof() {
        use tokio_util::codec::Decoder;
        let mut codec = ValueCodec::default();

        let mut bytes = bytes::BytesMut::from(&b"+GET 123\r\n"[..]);
        assert_eq!(
            codec.decode_eof(&mut bytes),
            Ok(Some(parse_redis_value(b"+GET 123\r\n").unwrap()))
        );
        assert_eq!(codec.decode_eof(&mut bytes), Ok(None));
        assert_eq!(codec.decode_eof(&mut bytes), Ok(None));
    }

    #[cfg(feature = "aio")]
    #[test]
    fn decode_eof_returns_error_inside_array_and_can_parse_more_inputs() {
        use tokio_util::codec::Decoder;
        let mut codec = ValueCodec::default();

        let mut bytes =
            bytes::BytesMut::from(b"*3\r\n+OK\r\n-LOADING server is loading\r\n+OK\r\n".as_slice());
        let result = codec.decode_eof(&mut bytes).unwrap().unwrap();

        assert_eq!(
            result,
            Value::Array(vec![
                Value::Okay,
                Value::ServerError(ServerError(Repr::Known {
                    kind: ServerErrorKind::BusyLoading,
                    detail: Some(arcstr::literal!("server is loading"))
                })),
                Value::Okay
            ])
        );

        let mut bytes = bytes::BytesMut::from(b"+OK\r\n".as_slice());
        let result = codec.decode_eof(&mut bytes).unwrap().unwrap();

        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn parse_nested_error_and_handle_more_inputs() {
        // from https://redis.io/docs/interact/transactions/ -
        // "EXEC returned two-element bulk string reply where one is an OK code and the other an error reply. It's up to the client library to find a sensible way to provide the error to the user."

        let bytes = b"*3\r\n+OK\r\n-LOADING server is loading\r\n+OK\r\n";
        let result = parse_redis_value(bytes);

        assert_eq!(
            result.unwrap(),
            Value::Array(vec![
                Value::Okay,
                Value::ServerError(ServerError(Repr::Known {
                    kind: ServerErrorKind::BusyLoading,
                    detail: Some(arcstr::literal!("server is loading"))
                })),
                Value::Okay
            ])
        );

        let result = parse_redis_value(b"+OK\r\n").unwrap();

        assert_eq!(result, Value::Okay);
    }

    #[test]
    fn decode_resp3_double() {
        let val = parse_redis_value(b",1.23\r\n").unwrap();
        assert_eq!(val, Value::Double(1.23));
        let val = parse_redis_value(b",nan\r\n").unwrap();
        if let Value::Double(val) = val {
            assert!(val.is_sign_positive());
            assert!(val.is_nan());
        } else {
            panic!("expected double");
        }
        // -nan is supported prior to redis 7.2
        let val = parse_redis_value(b",-nan\r\n").unwrap();
        if let Value::Double(val) = val {
            assert!(val.is_sign_negative());
            assert!(val.is_nan());
        } else {
            panic!("expected double");
        }
        //Allow doubles in scientific E notation
        let val = parse_redis_value(b",2.67923e+8\r\n").unwrap();
        assert_eq!(val, Value::Double(267923000.0));
        let val = parse_redis_value(b",2.67923E+8\r\n").unwrap();
        assert_eq!(val, Value::Double(267923000.0));
        let val = parse_redis_value(b",-2.67923E+8\r\n").unwrap();
        assert_eq!(val, Value::Double(-267923000.0));
        let val = parse_redis_value(b",2.1E-2\r\n").unwrap();
        assert_eq!(val, Value::Double(0.021));

        let val = parse_redis_value(b",-inf\r\n").unwrap();
        assert_eq!(val, Value::Double(-f64::INFINITY));
        let val = parse_redis_value(b",inf\r\n").unwrap();
        assert_eq!(val, Value::Double(f64::INFINITY));
    }

    #[test]
    fn decode_resp3_map() {
        let val = parse_redis_value(b"%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n").unwrap();
        let mut v = val.as_map_iter().unwrap();
        assert_eq!(
            (&Value::SimpleString("first".to_string()), &Value::Int(1)),
            v.next().unwrap()
        );
        assert_eq!(
            (&Value::SimpleString("second".to_string()), &Value::Int(2)),
            v.next().unwrap()
        );
    }

    #[test]
    fn decode_resp3_boolean() {
        let val = parse_redis_value(b"#t\r\n").unwrap();
        assert_eq!(val, Value::Boolean(true));
        let val = parse_redis_value(b"#f\r\n").unwrap();
        assert_eq!(val, Value::Boolean(false));
        let val = parse_redis_value(b"#x\r\n");
        assert_matches!(val, Err(_));
        let val = parse_redis_value(b"#\r\n");
        assert_matches!(val, Err(_));
    }

    #[test]
    fn decode_resp3_blob_error() {
        let val = parse_redis_value(b"!21\r\nSYNTAX invalid syntax\r\n");
        assert_eq!(
            val.unwrap(),
            Value::ServerError(ServerError(Repr::Extension {
                code: arcstr::literal!("SYNTAX"),
                detail: Some(arcstr::literal!("invalid syntax"))
            }))
        );
    }

    #[test]
    fn decode_resp3_big_number() {
        let val = parse_redis_value(b"(3492890328409238509324850943850943825024385\r\n").unwrap();
        #[cfg(feature = "num-bigint")]
        let expected = Value::BigNumber(
            num_bigint::BigInt::parse_bytes(b"3492890328409238509324850943850943825024385", 10)
                .unwrap(),
        );
        #[cfg(not(feature = "num-bigint"))]
        let expected = Value::BigNumber(b"3492890328409238509324850943850943825024385".to_vec());
        assert_eq!(val, expected);
    }

    #[test]
    fn decode_resp3_set() {
        let val = parse_redis_value(b"~5\r\n+orange\r\n+apple\r\n#t\r\n:100\r\n:999\r\n").unwrap();
        let v = val.as_sequence().unwrap();
        assert!(v.len() >= 5);
        assert_eq!(Value::SimpleString("orange".to_string()), v[0]);
        assert_eq!(Value::SimpleString("apple".to_string()), v[1]);
        assert_eq!(Value::Boolean(true), v[2]);
        assert_eq!(Value::Int(100), v[3]);
        assert_eq!(Value::Int(999), v[4]);
    }

    #[test]
    fn decode_resp3_push() {
        let val = parse_redis_value(b">3\r\n+message\r\n+somechannel\r\n+this is the message\r\n")
            .unwrap();
        if let Value::Push { ref kind, ref data } = val {
            assert_eq!(&PushKind::Message, kind);
            assert_eq!(Value::SimpleString("somechannel".to_string()), data[0]);
            assert_eq!(
                Value::SimpleString("this is the message".to_string()),
                data[1]
            );
        } else {
            panic!("Expected Value::Push")
        }
    }

    #[test]
    fn test_max_recursion_depth_set_and_array() {
        for test_byte in ["*", "~"] {
            let initial = format!("{test_byte}1\r\n").as_bytes().to_vec();
            let end = format!("{test_byte}0\r\n").as_bytes().to_vec();

            let mut ba = initial.repeat(MAX_RECURSE_DEPTH - 1).to_vec();
            ba.extend(end.clone());
            match parse_redis_value(&ba) {
                Ok(Value::Array(a)) => assert_eq!(a.len(), 1),
                Ok(Value::Set(s)) => assert_eq!(s.len(), 1),
                _ => panic!("Expected valid array or set"),
            }

            let mut ba = initial.repeat(MAX_RECURSE_DEPTH).to_vec();
            ba.extend(end);
            match parse_redis_value(&ba) {
                Ok(_) => panic!("Expected ParseError"),
                Err(e) => assert_matches!(e.kind(), ErrorKind::Parse),
            }
        }
    }

    #[test]
    fn test_max_recursion_depth_map() {
        let initial = b"%1\r\n+a\r\n";
        let end = b"%0\r\n";

        let mut ba = initial.repeat(MAX_RECURSE_DEPTH - 1).to_vec();
        ba.extend(*end);
        match parse_redis_value(&ba) {
            Ok(Value::Map(m)) => assert_eq!(m.len(), 1),
            Ok(Value::Set(s)) => assert_eq!(s.len(), 1),
            _ => panic!("Expected valid array or set"),
        }

        let mut ba = initial.repeat(MAX_RECURSE_DEPTH).to_vec();
        ba.extend(end);
        match parse_redis_value(&ba) {
            Ok(_) => panic!("Expected ParseError"),
            Err(e) => assert_matches!(e.kind(), ErrorKind::Parse),
        }
    }

    #[cfg(feature = "aio")]
    mod large_replies {
        use super::*;
        use bytes::{BufMut, BytesMut};
        use futures::StreamExt;
        use rstest::rstest;
        use tokio_util::codec::{Decoder, FramedRead};

        // Large enough to tell a buffer that kept a payload from one that didn't.
        const LARGE: usize = 256 * 1024;

        fn payload(len: usize, seed: u8) -> Vec<u8> {
            (0..len).map(|i| (i as u8).wrapping_add(seed)).collect()
        }

        fn bulk(payload: &[u8]) -> Vec<u8> {
            [
                format!("${}\r\n", payload.len()).as_bytes(),
                payload,
                b"\r\n",
            ]
            .concat()
        }

        /// Large payloads at the top level and in arrays, around small replies.
        fn replies() -> (Vec<u8>, Vec<Value>) {
            let a = payload(LARGE, 0);
            let b = payload(MIN_LEN_TO_REUSE, 1);
            let c = payload(MIN_LEN_TO_REUSE - 1, 2);
            let wire = [
                &b"+OK\r\n"[..],
                &bulk(&a),
                b":1\r\n",
                b"*3\r\n",
                &bulk(&b),
                b"$-1\r\n",
                &bulk(&a),
                &bulk(&c),
                &bulk(&b),
                b"$5\r\nhello\r\n",
            ]
            .concat();
            let values = vec![
                Value::Okay,
                Value::BulkString(a.clone()),
                Value::Int(1),
                Value::Array(vec![
                    Value::BulkString(b.clone()),
                    Value::Nil,
                    Value::BulkString(a),
                ]),
                Value::BulkString(c),
                Value::BulkString(b),
                Value::BulkString(b"hello".to_vec()),
            ];
            (wire, values)
        }

        /// A socket that returns at most `chunk` bytes per read.
        struct ChunkedReader {
            data: Vec<u8>,
            pos: usize,
            chunk: usize,
        }

        impl tokio::io::AsyncRead for ChunkedReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                let len = self
                    .chunk
                    .min(buf.remaining())
                    .min(self.data.len() - self.pos);
                let pos = self.pos;
                buf.put_slice(&self.data[pos..pos + len]);
                self.pos += len;
                std::task::Poll::Ready(Ok(()))
            }
        }

        /// The capacity of the allocation behind `buffer`. `capacity` leaves out what was
        /// `advance`d past until a reserve takes it back, as `Framed` does before each read.
        fn allocated(buffer: &mut BytesMut) -> usize {
            buffer.reserve(1);
            buffer.capacity()
        }

        /// Feeds `wire` to the codec as `Framed` does, `chunk` bytes per read, and returns the
        /// values with the largest capacity the buffer had while decoding each.
        fn decode_all(wire: &[u8], chunk: usize) -> Vec<(Value, usize)> {
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
            let mut pos = 0;
            let mut decoded = Vec::new();
            let mut largest = 0;
            loop {
                while let Some(value) = codec.decode(&mut buffer).unwrap() {
                    decoded.push((value, largest));
                    largest = allocated(&mut buffer);
                }
                if pos == wire.len() {
                    break;
                }
                buffer.reserve(1);
                let len = chunk
                    .min(buffer.capacity() - buffer.len())
                    .min(wire.len() - pos);
                buffer.put_slice(&wire[pos..pos + len]);
                pos += len;
                largest = largest.max(buffer.capacity());
            }
            assert!(buffer.is_empty());
            decoded
        }

        #[rstest]
        #[tokio::test]
        async fn read_buffer_does_not_keep_large_replies(
            #[values(1, 1000, LARGE + 7, usize::MAX)] chunk: usize,
        ) {
            let (wire, expected) = replies();
            let reader = ChunkedReader {
                data: wire,
                pos: 0,
                chunk,
            };
            let mut framed = FramedRead::new(reader, ValueCodec::default());
            for value in expected {
                assert_eq!(framed.next().await.unwrap().unwrap(), value);
                if framed.read_buffer().len() < MIN_LEN_TO_REUSE {
                    assert!(allocated(framed.read_buffer_mut()) <= 2 * MIN_LEN_TO_REUSE);
                }
            }
            assert!(framed.next().await.is_none());
        }

        /// A large payload inside an array grows the read buffer while it is parsed, and the
        /// buffer is released once the array is complete.
        #[rstest]
        fn read_buffer_grows_for_large_payload_in_array_and_is_released(
            #[values(1000, usize::MAX)] chunk: usize,
        ) {
            let a = payload(LARGE, 0);
            let wire = [&b"*1\r\n"[..], &bulk(&a), b"+OK\r\n"].concat();
            let decoded = decode_all(&wire, chunk);
            assert_eq!(decoded.len(), 2);
            assert_eq!(decoded[0].0, Value::Array(vec![Value::BulkString(a)]));
            assert!(decoded[0].1 >= LARGE);
            assert_eq!(decoded[1].0, Value::Okay);
            assert!(decoded[1].1 <= 2 * MIN_LEN_TO_REUSE);
        }

        /// Small replies that arrived in the same read as the end of a large one are parsed from
        /// the buffer that holds them, which is released once they are.
        #[test]
        fn read_buffer_is_released_after_replies_that_followed_large_one() {
            let a = payload(LARGE, 0);
            let wire = [&b"*1\r\n"[..], &bulk(&a), &b"+OK\r\n".repeat(20_000)].concat();
            let decoded = decode_all(&wire, usize::MAX);
            assert_eq!(decoded.len(), 20_001);
            assert!(decoded[1].1 > 4 * MIN_LEN_TO_REUSE);
            assert!(decoded.last().unwrap().1 <= 2 * MIN_LEN_TO_REUSE);
        }

        /// A large reply that starts in the read that ends a large array is read into its own
        /// buffer, and the read buffer is still released afterwards.
        #[test]
        fn read_buffer_is_released_after_large_reply_that_followed_large_array() {
            let b = payload(4 * LARGE, 1);
            let wire = [&b"*1\r\n"[..], &bulk(&payload(LARGE, 0)), &bulk(&b)].concat();
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
            let mut pos = 0;
            let mut decoded = Vec::new();
            while pos < wire.len() {
                buffer.reserve(1);
                let len = (buffer.capacity() - buffer.len()).min(wire.len() - pos);
                buffer.put_slice(&wire[pos..pos + len]);
                pos += len;
                while let Some(value) = codec.decode(&mut buffer).unwrap() {
                    decoded.push(value);
                }
            }
            assert_eq!(decoded.len(), 2);
            assert_eq!(decoded[1], Value::BulkString(b));
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            assert!(allocated(&mut buffer) <= 2 * MIN_LEN_TO_REUSE);
        }

        /// Back-to-back large arrays keep the read buffer that holds them, and it is released at
        /// the first reply boundary with less than `MIN_LEN_TO_REUSE` bytes buffered.
        #[test]
        fn read_buffer_is_kept_while_large_arrays_are_buffered() {
            let array = [&b"*1\r\n"[..], &bulk(&payload(LARGE, 0))].concat();
            let wire = [&array[..], &array, &array, b"+OK\r\n"].concat();
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(wire.len());
            let allocation = buffer.as_ptr();
            buffer.put_slice(&wire);
            for _ in 0..2 {
                assert!(matches!(
                    codec.decode(&mut buffer).unwrap(),
                    Some(Value::Array(_))
                ));
                assert_eq!(
                    buffer.as_ptr(),
                    allocation.wrapping_add(wire.len() - buffer.len())
                );
            }
            assert!(matches!(
                codec.decode(&mut buffer).unwrap(),
                Some(Value::Array(_))
            ));
            assert_eq!(allocated(&mut buffer), MIN_LEN_TO_REUSE);
            assert_eq!(codec.decode(&mut buffer).unwrap(), Some(Value::Okay));
        }

        /// Small replies leave the read buffer as it is, however large it has grown.
        #[test]
        fn read_buffer_is_kept_for_small_replies() {
            let wire = b"+OK\r\n".repeat(20_000);
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(wire.len());
            let allocation = buffer.as_ptr();
            buffer.put_slice(&wire);
            while codec.decode(&mut buffer).unwrap().is_some() {}
            assert!(buffer.is_empty());
            assert_eq!(allocated(&mut buffer), wire.len());
            assert_eq!(buffer.as_ptr(), allocation);
        }

        /// A large top-level bulk string is read into a buffer of exactly its size, which becomes
        /// the value, and the read buffer is released afterwards.
        #[test]
        fn large_reply_is_read_into_its_own_buffer() {
            let a = payload(LARGE, 0);
            let reply = bulk(&a);
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(4 * MIN_LEN_TO_REUSE);
            let read_buffer = buffer.as_ptr();
            buffer.put_slice(&reply[..MIN_LEN_TO_REUSE]);

            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            let own_buffer = buffer.as_ptr();
            assert_ne!(own_buffer, read_buffer);
            assert_eq!(buffer.capacity(), LARGE + 2);

            buffer.put_slice(&reply[MIN_LEN_TO_REUSE..]);
            let Some(Value::BulkString(value)) = codec.decode(&mut buffer).unwrap() else {
                panic!("expected a bulk string");
            };
            assert_eq!(value, a);
            assert_eq!(value.as_ptr(), own_buffer);
            assert_eq!(allocated(&mut buffer), MIN_LEN_TO_REUSE);
            buffer.put_slice(b"+OK\r\n");
            assert_eq!(codec.decode(&mut buffer).unwrap(), Some(Value::Okay));
        }

        #[test]
        fn longest_length_reserves_the_reply() {
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::from(format!("${MAX_LEN_TO_RESERVE}\r\nabc").as_bytes());
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            assert_eq!(buffer.capacity(), MAX_LEN_TO_RESERVE + 2);
        }

        /// A header that announces more than Redis stores reserves room for what arrived only,
        /// at the top level and in an array.
        #[rstest]
        fn huge_length_reserves_only_what_arrived(
            #[values("", "*1\r\n", "*2\r\n:1\r\n")] prefix: &str,
            #[values(600_000_000, 9_000_000_000_000_000_000)] len: u64,
        ) {
            let mut codec = ValueCodec::default();
            let wire = [prefix.as_bytes(), format!("${len}\r\n").as_bytes(), b"abc"].concat();
            let mut buffer = BytesMut::from(&wire[..]);
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            assert!(allocated(&mut buffer) <= 2 * MIN_LEN_TO_REUSE);
            assert_matches!(codec.decode_eof(&mut buffer), Err(_));
        }

        /// A large reply cut short by the end of the stream is an error, and leaves the read
        /// buffer in place.
        #[rstest]
        fn large_reply_cut_short(#[values("", "*1\r\n")] prefix: &str) {
            let a = payload(LARGE, 0);
            let wire = [prefix.as_bytes(), &bulk(&a)].concat();
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
            let read_buffer = buffer.as_ptr();
            buffer.put_slice(&wire[..MIN_LEN_TO_REUSE]);
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            buffer.put_slice(&wire[MIN_LEN_TO_REUSE..wire.len() / 2]);
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            assert_matches!(codec.decode_eof(&mut buffer), Err(_));
            if prefix.is_empty() {
                assert_eq!(allocated(&mut buffer), MIN_LEN_TO_REUSE);
                assert_eq!(buffer.as_ptr(), read_buffer);
            }
        }

        /// A large reply followed by anything but its CRLF is an error as soon as the wrong byte
        /// arrives, as with combine, and leaves the read buffer in place.
        #[rstest]
        fn large_reply_with_wrong_crlf(
            #[values(MIN_LEN_TO_REUSE, LARGE)] len: usize,
            #[values("X", "\rX", "\r")] end: &str,
        ) {
            let wire = [
                format!("${len}\r\n").as_bytes(),
                &payload(len, 0),
                end.as_bytes(),
            ]
            .concat();
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
            buffer.put_slice(&wire[..MIN_LEN_TO_REUSE]);
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            buffer.put_slice(&wire[MIN_LEN_TO_REUSE..]);
            if end == "\r" {
                assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            } else {
                assert_matches!(codec.decode(&mut buffer), Err(_));
                assert_eq!(allocated(&mut buffer), MIN_LEN_TO_REUSE);
            }
        }

        /// A large bulk string inside an array, cut right before its header, with a call on an
        /// empty buffer in between, stays part of the array.
        #[rstest]
        fn array_cut_before_large_element(#[values(false, true)] eof: bool) {
            let a = payload(LARGE, 0);
            let wire = [&b"*2\r\n:1\r\n"[..], &bulk(&a), b"+OK\r\n"].concat();
            let cut = b"*2\r\n:1\r\n".len();
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::from(&wire[..cut]);
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            assert!(buffer.is_empty());
            assert_eq!(codec.decode(&mut buffer).unwrap(), None);
            buffer.put_slice(&wire[cut..]);
            let decode = |codec: &mut ValueCodec, buffer: &mut BytesMut| {
                if eof {
                    codec.decode_eof(buffer)
                } else {
                    codec.decode(buffer)
                }
            };
            assert_eq!(
                decode(&mut codec, &mut buffer).unwrap(),
                Some(Value::Array(vec![Value::Int(1), Value::BulkString(a)]))
            );
            assert_eq!(decode(&mut codec, &mut buffer).unwrap(), Some(Value::Okay));
        }

        /// The codec, fed replies cut at arbitrary points and with calls on an empty buffer in
        /// between, returns what combine returns for each reply on its own.
        #[test]
        fn codec_decodes_like_combine() {
            // Payloads that look like the headers the codec looks for.
            fn payload_of(len: usize) -> Vec<u8> {
                b"$12345\r\n*1\r\n"
                    .iter()
                    .copied()
                    .cycle()
                    .take(len)
                    .collect()
            }

            fn reply(kind: u8, size: u16) -> Vec<u8> {
                let large = MIN_LEN_TO_REUSE - 1 + usize::from(size) * 2;
                match kind % 9 {
                    0 => bulk(&payload_of(usize::from(size) % 100)),
                    1 => bulk(&payload_of(large)),
                    2 => [
                        &b"*3\r\n"[..],
                        &bulk(&payload_of(large)),
                        b":7\r\n",
                        &bulk(b"x"),
                    ]
                    .concat(),
                    3 => b":-12\r\n".to_vec(),
                    4 => b"$-1\r\n".to_vec(),
                    5 => b"+OK\r\n".to_vec(),
                    6 => b"-ERR oops\r\n".to_vec(),
                    7 => [&b"%1\r\n+k\r\n"[..], &bulk(&payload_of(large))].concat(),
                    _ => [&b"*1\r\n*1\r\n"[..], &bulk(&payload_of(large))].concat(),
                }
            }

            fn prop(replies: Vec<(u8, u16)>, reads: Vec<u16>) -> bool {
                let replies: Vec<Vec<u8>> =
                    replies.iter().take(12).map(|&(k, s)| reply(k, s)).collect();
                let expected: Vec<Value> = replies
                    .iter()
                    .map(|reply| parse_redis_value(reply).unwrap())
                    .collect();
                let wire = replies.concat();
                let mut reads = reads
                    .iter()
                    .map(|&n| usize::from(n) + 1)
                    .chain(std::iter::repeat(usize::MAX));
                let mut codec = ValueCodec::default();
                let mut buffer = BytesMut::with_capacity(MIN_LEN_TO_REUSE);
                let mut decoded = Vec::new();
                let mut pos = 0;
                while pos < wire.len() {
                    buffer.reserve(1);
                    let len = reads
                        .next()
                        .unwrap()
                        .min(buffer.capacity() - buffer.len())
                        .min(wire.len() - pos);
                    buffer.put_slice(&wire[pos..pos + len]);
                    pos += len;
                    while let Some(value) = codec.decode(&mut buffer).unwrap() {
                        decoded.push(value);
                    }
                    assert_eq!(codec.decode(&mut buffer).unwrap(), None);
                }
                assert_eq!(codec.decode_eof(&mut buffer).unwrap(), None);
                decoded == expected
            }

            quickcheck::QuickCheck::new()
                .tests(200)
                .quickcheck(prop as fn(Vec<(u8, u16)>, Vec<u16>) -> bool);
        }

        #[rstest]
        fn short_malformed_header_is_an_error_at_once(
            #[values("$\r\n", "$x\r\n", "-ERR\r\n$-\r\n")] wire: &str,
        ) {
            let mut codec = ValueCodec::default();
            let mut buffer = BytesMut::from(wire.as_bytes());
            let result = loop {
                match codec.decode(&mut buffer) {
                    Ok(Some(_)) => continue,
                    other => break other,
                }
            };
            assert_matches!(result, Err(_));
        }

        /// A bulk string header split across reads is only parsed once it is complete.
        #[test]
        fn header_split_across_reads() {
            let a = payload(LARGE, 0);
            let reply = bulk(&a);
            let decoded = decode_all(&reply, 1);
            assert_eq!(decoded, vec![(Value::BulkString(a), LARGE + 2)]);
        }
    }
}
