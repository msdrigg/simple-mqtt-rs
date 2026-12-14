#![doc = include_str!("../README.md")]

use bytes::{Buf, BufMut, BytesMut};
use mqtt::control::fixed_header::FixedHeaderError;
use mqtt::control::{ConnectReturnCode, FixedHeader, VariableHeaderError};
pub use mqtt::packet::VariablePacket;
use mqtt::packet::suback::SubscribeReturnCode;
use mqtt::packet::{ConnectPacket, DisconnectPacket, EncodablePacket, SubscribePacket};
use mqtt::topic_filter::TopicFilterError;
use mqtt::topic_name::{TopicNameError, TopicNameRef};
use mqtt::{Decodable, Encodable, QualityOfService, TopicFilter};
use native_tls::Certificate;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

type StreamReader = Box<dyn tokio::io::AsyncRead + Unpin + Send + Sync>;
type StreamWriter = Box<dyn tokio::io::AsyncWrite + Unpin + Send + Sync>;

const MAX_BUFFER_SIZE: usize = 512 * 1024; // 512 KB
const CONNACK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(thiserror::Error, Debug)]
pub enum MqttError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("TLS error: {0}")]
    Tls(#[from] native_tls::Error),
    #[error("MQTT header error: {0}")]
    FixedHeaderError(#[from] FixedHeaderError),
    #[error("MQTT variable header error: {0}")]
    VariableHeaderError(#[from] VariableHeaderError),
    #[error("MQTT topic name error: {0}")]
    TopicNameError(#[from] TopicNameError),

    #[error("MQTT payload error: {0}")]
    PayloadError(anyhow::Error),

    #[error("Connection error")]
    ConnectionError,

    #[error("Invalid CONNACK packet")]
    InvalidConnack,

    #[error("Connection refused: {0:?}")]
    ConnectionRefused(ConnectReturnCode),

    #[error("Subscription failed")]
    SubscriptionFailed,

    #[error("Invalid SUBACK packet")]
    InvalidSuback,

    #[error("Packet too large: {0} bytes")]
    PacketTooLarge(usize),

    #[error("Malformed MQTT packet: {0}")]
    MalformedPacket(String),

    #[error("Timed out waiting for CONNACK")]
    ConnackTimeout,
}

impl MqttError {
    /// A hint for application retry policy. A framing error requires a new connection.
    pub fn is_retryable(&self) -> bool {
        match self {
            MqttError::Io(err) => err.kind() != io::ErrorKind::UnexpectedEof,
            MqttError::InvalidConnack => true,
            MqttError::InvalidSuback => true,
            MqttError::ConnectionRefused(_) => true,
            MqttError::ConnectionError => true,
            MqttError::PayloadError(_) => true,
            MqttError::ConnackTimeout => true,
            // Framing is desynced. The caller must reconnect, not retry on a
            // corrupted stream.
            MqttError::PacketTooLarge(_) => false,
            MqttError::MalformedPacket(_) => false,
            _ => false,
        }
    }
}

pub struct TlsConfig {
    pub root_cert: Certificate,
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConfig")
            .field("root_cert", &"Certificate")
            .finish()
    }
}

pub struct MqttClient {
    client_id: String,
    host: String,
    port: u16,
    keep_alive: u16,
    connection_reader: Option<StreamReader>,
    connection_writer: Option<StreamWriter>,
    tls_config: Option<Arc<TlsConfig>>,
    send_buffer: BytesMut,
    recv_buffer: BytesMut,
    last_pid: u16,
    username: Option<String>,
    password: Option<String>,
}

impl std::fmt::Debug for MqttClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MqttClient")
            .field("client_id", &self.client_id)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("keep_alive", &self.keep_alive)
            .field("connection_reader", &self.connection_reader.is_some())
            .field("connection_writer", &self.connection_writer.is_some())
            .field("tls_config", &self.tls_config)
            .field("send_bytes", &self.send_buffer.len())
            .field("buffered_bytes", &self.recv_buffer.len())
            .field("last_pid", &self.last_pid)
            .finish()
    }
}

pub struct MqttClientBuilder {
    client_id: String,
    host: String,
    port: u16,
    keep_alive: u16,
    tls_config: Option<Arc<TlsConfig>>,
    username: Option<String>,
    password: Option<String>,
}

impl MqttClientBuilder {
    /// Defaults to a random UUID. An empty string is also valid: the client
    /// always connects with a clean session, so per MQTT 3.1.1 the broker
    /// assigns a server-generated client id.
    pub fn client_id(mut self, client_id: &str) -> Self {
        self.client_id = client_id.to_string();
        self
    }

    pub fn host(mut self, host: &str) -> Self {
        self.host = host.to_string();
        self
    }

    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set the keepalive interval in seconds. The caller schedules pings.
    pub fn keep_alive(mut self, keep_alive: u16) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    pub fn tls_config(mut self, tls_config: Arc<TlsConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    pub fn username(mut self, username: &str) -> Self {
        self.username = Some(username.to_string());
        self
    }

    pub fn password(mut self, password: &str) -> Self {
        self.password = Some(password.to_string());
        self
    }

    pub fn build(self) -> MqttClient {
        MqttClient::new(
            self.client_id,
            self.host,
            self.port,
            self.keep_alive,
            self.tls_config,
            self.username.as_deref(),
            self.password.as_deref(),
        )
    }
}

impl MqttClient {
    pub fn builder(host: String) -> MqttClientBuilder {
        let random_cid = Uuid::new_v4().to_string();
        MqttClientBuilder {
            host,
            client_id: random_cid,
            port: 1883,
            keep_alive: 60,
            tls_config: None,
            username: None,
            password: None,
        }
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    pub fn keepalive_duration(&self) -> Duration {
        Duration::from_secs(u64::from(self.keep_alive))
    }

    pub fn new(
        client_id: String,
        host: String,
        port: u16,
        keep_alive: u16,
        tls_config: Option<Arc<TlsConfig>>,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Self {
        MqttClient {
            client_id,
            host,
            port,
            keep_alive,
            connection_reader: None,
            connection_writer: None,
            tls_config,
            send_buffer: BytesMut::with_capacity(1024),
            recv_buffer: BytesMut::with_capacity(1024),
            last_pid: 0,
            username: username.map(|s| s.to_string()),
            password: password.map(|s| s.to_string()),
        }
    }

    /// Start a clean session. The caller must reapply subscriptions.
    pub async fn reconnect(&mut self) -> Result<(), MqttError> {
        self.disconnect().await?;
        self.connect().await?;

        Ok(())
    }

    /// Credentials are optional: when neither is set the CONNECT carries no
    /// username/password flags, which anonymous brokers accept. MQTT 3.1.1
    /// forbids a password without a username (brokers reject the packet), so
    /// a password alone is dropped.
    fn build_connect_packet(&self) -> ConnectPacket {
        let mut connect_packet = ConnectPacket::new(self.client_id.clone());
        connect_packet.set_keep_alive(self.keep_alive);
        connect_packet.set_clean_session(true);
        if self.username.is_some() {
            connect_packet.set_password(self.password.clone());
        } else if self.password.is_some() {
            tracing::warn!("Ignoring MQTT password set without a username (invalid per spec)");
        }
        connect_packet.set_user_name(self.username.clone());
        connect_packet
    }

    /// Request QoS 0 and wait for a matching SUBACK. Other packets received
    /// while waiting are discarded. Subscribe to all filters in one call.
    pub async fn subscribe(&mut self, topics: &[&str]) -> Result<(), MqttError> {
        let pkid = self.get_next_pid();
        if topics.is_empty() {
            return Err(MqttError::SubscriptionFailed);
        }
        let requested = topics.len();
        let connection_writer = self
            .connection_writer
            .as_mut()
            .ok_or(MqttError::ConnectionError)?;

        let topics = topics
            .iter()
            .map(|t| TopicFilter::new(t.to_string()).map(|tf| (tf, QualityOfService::Level0)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err: TopicFilterError| MqttError::PayloadError(anyhow::Error::new(err)))?;
        let subscribe_packet = SubscribePacket::new(pkid, topics);
        let encoded_packet = encode_packet(&mut self.send_buffer, &subscribe_packet)?;
        connection_writer.write_all(encoded_packet).await?;

        loop {
            match self.receive().await? {
                VariablePacket::SubackPacket(suback) if suback.packet_identifier() == pkid => {
                    if suback.subscribes().len() != requested {
                        return Err(MqttError::InvalidSuback);
                    }
                    if suback
                        .subscribes()
                        .iter()
                        .any(|rc| matches!(rc, SubscribeReturnCode::Failure))
                    {
                        return Err(MqttError::SubscriptionFailed);
                    }
                    tracing::debug!(packet = ?suback, "Received successful SUBACK packet");
                    return Ok(());
                }
                _ => {
                    tracing::debug!("Ignoring packet while awaiting SUBACK");
                }
            }
        }
    }

    pub async fn connect(&mut self) -> Result<(), MqttError> {
        tracing::debug!("Connecting to MQTT broker at {}:{}", self.host, self.port);
        // Partial reads belong to the previous session.
        self.connection_reader = None;
        self.connection_writer = None;
        self.recv_buffer.clear();
        let stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
        let (mut reader, mut writer): (StreamReader, StreamWriter) =
            if let Some(tls_config) = &self.tls_config {
                let connector = native_tls::TlsConnector::builder()
                    .add_root_certificate(tls_config.root_cert.clone())
                    .build()?;
                let tls = tokio_native_tls::TlsConnector::from(connector);
                let (reader, writer) = tokio::io::split(tls.connect(&self.host, stream).await?);
                (Box::new(reader), Box::new(writer))
            } else {
                let (reader, writer) = stream.into_split();
                (Box::new(reader), Box::new(writer))
            };

        let connect_packet = self.build_connect_packet();
        let encoded = encode_packet(&mut self.send_buffer, &connect_packet)?;
        writer.write_all(encoded).await?;

        let reply = tokio::time::timeout(
            CONNACK_TIMEOUT,
            decode_packet(&mut reader, &mut self.recv_buffer, &self.client_id),
        )
        .await
        .map_err(|_| MqttError::ConnackTimeout)??;
        let VariablePacket::ConnackPacket(connack) = reply else {
            return Err(MqttError::InvalidConnack);
        };
        if connack.connect_return_code() != ConnectReturnCode::ConnectionAccepted {
            return Err(MqttError::ConnectionRefused(connack.connect_return_code()));
        }

        // A failed or cancelled handshake must leave the client disconnected.
        self.connection_reader = Some(reader);
        self.connection_writer = Some(writer);
        Ok(())
    }

    /// Write a QoS 0 publication. Success only confirms the local write.
    pub async fn publish(&mut self, topic: &str, payload: &[u8]) -> Result<(), MqttError> {
        if let Some(connection_writer) = &mut self.connection_writer {
            let topic_name = TopicNameRef::new(topic)?;
            // PublishPacketRef borrows the payload instead of copying it into an
            // owned Vec, so encoding only copies the bytes once (into send_buffer).
            let packet = mqtt::packet::PublishPacketRef::new(
                topic_name,
                mqtt::packet::QoSWithPacketIdentifier::Level0,
                payload,
            );
            let encoded = encode_packet(&mut self.send_buffer, &packet)?;

            connection_writer.write_all(encoded).await?;
        } else {
            return Err(MqttError::ConnectionError);
        }

        Ok(())
    }

    pub async fn ping(&mut self) -> Result<(), MqttError> {
        if let Some(connection_writer) = &mut self.connection_writer {
            let pingreq = mqtt::packet::PingreqPacket::new();
            let encoded = encode_packet(&mut self.send_buffer, &pingreq)?;

            connection_writer.write_all(encoded).await?;
        } else {
            return Err(MqttError::ConnectionError);
        }

        Ok(())
    }

    pub async fn disconnect(&mut self) -> Result<(), MqttError> {
        if let Some(connection_writer) = &mut self.connection_writer {
            let disconnect_packet = DisconnectPacket::new();
            let encoded_packet = encode_packet(&mut self.send_buffer, &disconnect_packet)?;

            // A stalled peer must not block shutdown.
            tokio::time::timeout(Duration::from_secs(2), async {
                connection_writer.write_all(encoded_packet).await?;
                connection_writer.flush().await?;

                Ok::<_, MqttError>(())
            })
            .await
            .ok();
        }

        self.connection_reader = None;
        self.connection_writer = None;

        Ok(())
    }

    /// Wait for the next packet. Cancelling this future preserves partially read
    /// bytes for the next call on the same connection.
    pub async fn receive(&mut self) -> Result<VariablePacket, MqttError> {
        let Some(connection_reader) = self.connection_reader.as_mut() else {
            return Err(MqttError::ConnectionError);
        };
        tracing::trace!(
            client_id = ?self.client_id,
            "Requesting to receive mqtt packet"
        );
        let result: Result<VariablePacket, MqttError> =
            decode_packet(connection_reader, &mut self.recv_buffer, &self.client_id).await;

        match result {
            Ok(packet) => {
                tracing::trace!(size = packet.fixed_header().remaining_length, packet_type = ?packet.fixed_header().packet_type.control_type(), flags = packet.fixed_header().packet_type.flags(), "Receiving mqtt packet");
                Ok(packet)
            }
            // A desynced frame (oversized or malformed header) leaves the byte
            // stream unparseable: discard the connection so the caller reconnects
            // rather than reading garbage off a corrupted stream.
            Err(err @ (MqttError::PacketTooLarge(_) | MqttError::MalformedPacket(_))) => {
                tracing::warn!(
                    ?err,
                    "Tearing down connection after unrecoverable framing error"
                );
                self.recv_buffer.clear();
                self.connection_reader = None;
                self.connection_writer = None;
                Err(err)
            }
            Err(err) => Err(err),
        }
    }

    fn get_next_pid(&mut self) -> u16 {
        // MQTT packet identifiers must be non-zero, so skip 0 on wrap-around.
        self.last_pid = self.last_pid.wrapping_add(1);
        if self.last_pid == 0 {
            self.last_pid = 1;
        }
        self.last_pid
    }
}

fn encode_packet<'a, P: Encodable>(
    send_buffer: &'a mut BytesMut,
    packet: &P,
) -> Result<&'a [u8], MqttError> {
    send_buffer.clear();

    let estimated_size = packet.encoded_length() as usize;
    if estimated_size > MAX_BUFFER_SIZE {
        return Err(MqttError::PayloadError(anyhow::anyhow!(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Packet too large to encode: {estimated_size}"),
        ))));
    }
    send_buffer.reserve(estimated_size);

    packet.encode(&mut send_buffer.writer())?;

    Ok(&send_buffer[..])
}

/// Decode a single MQTT packet from `connection`.
///
/// This is **cancel-safe**: the only `.await` is [`AsyncReadExt::read_buf`], which
/// guarantees no bytes are lost if the future is dropped (e.g. a `tokio::select!`
/// branch fires first, or a `timeout` elapses).
async fn decode_packet<P, R>(
    connection: &mut R,
    recv_buffer: &mut BytesMut,
    client_id: &str,
) -> Result<P, MqttError>
where
    P: Decodable<Cond = Option<FixedHeader>>,
    P::Error: std::error::Error + Send + Sync + 'static,
    R: AsyncRead + Unpin,
{
    loop {
        // Once the fixed header is buffered we know the full packet length.
        if let Some((header_len, remaining_len)) = parse_fixed_header_len(recv_buffer)? {
            if remaining_len > MAX_BUFFER_SIZE {
                // We can't skip past the body without reading (and discarding)
                // the whole thing, which would leave framing desynced. Signal
                // the caller to tear the connection down instead.
                return Err(MqttError::PacketTooLarge(remaining_len));
            }

            let total_len = header_len + remaining_len;
            if recv_buffer.len() >= total_len {
                // A complete packet is buffered: decode it from a cursor over its
                // bytes, then consume exactly those bytes (any trailing bytes
                // belong to the next packet and are kept for the next call).
                let res = {
                    let mut cursor = Cursor::new(&recv_buffer[..total_len]);
                    P::decode(&mut cursor).map_err(|err| {
                        // Preserve the typed error (and its source chain) instead
                        // of flattening it to a string.
                        MqttError::PayloadError(anyhow::Error::new(err))
                    })
                };
                recv_buffer.advance(total_len);
                tracing::debug!(packet_len = total_len, ?client_id, "Received packet");
                return res;
            }

            // Reserve room for the rest of the packet before reading more.
            recv_buffer.reserve(total_len - recv_buffer.len());
        }

        // Not enough buffered yet. Pull more bytes. `read_buf` is cancel-safe.
        if connection.read_buf(recv_buffer).await? == 0 {
            return Err(MqttError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed while reading packet",
            )));
        }
    }
}

/// Inspect the MQTT fixed header at the front of `buf` to learn the packet's
/// framing, without consuming any bytes.
///
/// Returns `Ok(Some((header_len, remaining_len)))` once the fixed header is fully
/// buffered, `Ok(None)` if more bytes are needed, or `Err(MalformedPacket)` if the
/// remaining-length field is invalid (more than four continuation bytes).
fn parse_fixed_header_len(buf: &BytesMut) -> Result<Option<(usize, usize)>, MqttError> {
    // Byte 0 is the packet type + flags; the remaining-length varint follows it.
    let mut remaining_len: usize = 0;
    let mut multiplier: usize = 1;
    for i in 0..4 {
        let Some(&byte) = buf.get(1 + i) else {
            return Ok(None); // need more bytes to finish the varint
        };
        remaining_len += (byte & 0x7F) as usize * multiplier;
        if byte & 0x80 == 0 {
            // 1 type byte + (i + 1) remaining-length bytes
            return Ok(Some((2 + i, remaining_len)));
        }
        multiplier *= 128;
    }
    Err(MqttError::MalformedPacket(
        "remaining length exceeds 4 bytes".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use mqtt::Decodable;

    use super::{MqttError, decode_packet, parse_fixed_header_len};
    use bytes::BytesMut;
    use mqtt::packet::VariablePacket;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::ReadBuf;

    fn bytes_mut(data: &[u8]) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(data);
        buf
    }

    /// An `AsyncRead` that hands out at most `chunk` bytes per poll, used to drive
    /// `decode_packet` through its `read_buf` loop many times.
    struct ChunkedReader {
        data: Vec<u8>,
        pos: usize,
        chunk: usize,
    }

    impl tokio::io::AsyncRead for ChunkedReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let n = (self.data.len() - self.pos)
                .min(self.chunk)
                .min(buf.remaining());
            if n > 0 {
                let start = self.pos;
                buf.put_slice(&self.data[start..start + n]);
                self.pos += n;
            }
            Poll::Ready(Ok(()))
        }
    }

    // A complete QoS0 PUBLISH: topic "a/b", payload "hi" (remaining length 7).
    const PUBLISH_A_B_HI: &[u8] = &[0x30, 0x07, 0x00, 0x03, b'a', b'/', b'b', b'h', b'i'];
    // A complete PINGRESP (control type 13, remaining length 0).
    const PINGRESP: &[u8] = &[0xD0, 0x00];

    #[test]
    fn parse_fixed_header_len_cases() {
        // Not enough bytes yet to know the framing.
        assert_eq!(parse_fixed_header_len(&bytes_mut(&[])).unwrap(), None);
        assert_eq!(parse_fixed_header_len(&bytes_mut(&[0x30])).unwrap(), None);
        // Continuation bit set but the next varint byte hasn't arrived.
        assert_eq!(
            parse_fixed_header_len(&bytes_mut(&[0x30, 0x80])).unwrap(),
            None
        );
        // Single-byte remaining length.
        assert_eq!(
            parse_fixed_header_len(&bytes_mut(&[0x30, 0x07])).unwrap(),
            Some((2, 7))
        );
        // Two-byte varint: 300 == [0xAC, 0x02].
        assert_eq!(
            parse_fixed_header_len(&bytes_mut(&[0x30, 0xAC, 0x02])).unwrap(),
            Some((3, 300))
        );
        // More than four continuation bytes is illegal.
        assert!(matches!(
            parse_fixed_header_len(&bytes_mut(&[0x30, 0x80, 0x80, 0x80, 0x80])),
            Err(MqttError::MalformedPacket(_))
        ));
    }

    #[tokio::test]
    async fn decode_packet_reassembles_across_partial_reads() {
        // One byte per read forces decode_packet through its read_buf loop many
        // times, proving partial reads accumulate in the buffer rather than being
        // lost. The property that makes receive() cancel-safe.
        let mut reader = ChunkedReader {
            data: PUBLISH_A_B_HI.to_vec(),
            pos: 0,
            chunk: 1,
        };
        let mut buf = BytesMut::new();
        let packet: VariablePacket = decode_packet(&mut reader, &mut buf, "test").await.unwrap();
        match packet {
            VariablePacket::PublishPacket(p) => {
                assert_eq!(p.topic_name(), "a/b");
                assert_eq!(p.payload(), b"hi".as_slice());
            }
            other => panic!("expected PUBLISH, got {other:?}"),
        }
        assert!(
            buf.is_empty(),
            "a fully consumed packet should leave an empty buffer"
        );
    }

    #[tokio::test]
    async fn decode_packet_handles_multiple_buffered_packets() {
        // Two packets arrive together; the second must survive in the buffer
        // until the next call rather than being dropped.
        let mut data = PINGRESP.to_vec();
        data.extend_from_slice(PUBLISH_A_B_HI);
        let mut reader = ChunkedReader {
            data,
            pos: 0,
            chunk: 1024,
        };
        let mut buf = BytesMut::new();

        let first: VariablePacket = decode_packet(&mut reader, &mut buf, "test").await.unwrap();
        assert!(matches!(first, VariablePacket::PingrespPacket(_)));

        let second: VariablePacket = decode_packet(&mut reader, &mut buf, "test").await.unwrap();
        assert!(matches!(second, VariablePacket::PublishPacket(_)));
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn decode_packet_rejects_oversized_packet() {
        // Fixed header advertising a 600 KB body (> MAX_BUFFER_SIZE). Only the
        // header bytes are supplied: the oversize is detected before any body is
        // read, and the error is non-retryable so the caller tears down.
        let header: &[u8] = &[0x30, 0xC0, 0xCF, 0x24]; // remaining length = 600_000
        let mut reader: &[u8] = header;
        let mut buf = BytesMut::new();
        let res: Result<VariablePacket, _> = decode_packet(&mut reader, &mut buf, "test").await;
        assert!(matches!(res, Err(MqttError::PacketTooLarge(600_000))));
        assert!(!res.unwrap_err().is_retryable());
    }

    #[test]
    fn connect_packet_without_creds_is_anonymous() {
        // No username/password configured -> the CONNECT must omit both flags
        // entirely so brokers with anonymous access accept it.
        let client = super::MqttClient::builder("localhost".to_string())
            .client_id("test-client")
            .build();
        let packet = client.build_connect_packet();
        assert_eq!(packet.user_name(), None);
        assert_eq!(packet.password(), None);
        assert!(packet.clean_session());

        // Round-trip through the wire encoding to prove the flags stay clear.
        let mut buf = Vec::new();
        use mqtt::Encodable;
        packet.encode(&mut buf).unwrap();
        let decoded = mqtt::packet::ConnectPacket::decode(&mut std::io::Cursor::new(&buf)).unwrap();
        assert_eq!(decoded.user_name(), None);
        assert_eq!(decoded.password(), None);
    }

    #[test]
    fn connect_packet_drops_password_without_username() {
        // A password with no username is invalid per MQTT 3.1.1; it must not
        // be sent or the broker will reject the otherwise-anonymous connect.
        let client = super::MqttClient::builder("localhost".to_string())
            .password("stale-secret")
            .build();
        let packet = client.build_connect_packet();
        assert_eq!(packet.user_name(), None);
        assert_eq!(packet.password(), None);
    }

    #[test]
    fn connect_packet_keeps_full_credentials() {
        let client = super::MqttClient::builder("localhost".to_string())
            .username("user")
            .password("pass")
            .build();
        let packet = client.build_connect_packet();
        assert_eq!(packet.user_name(), Some("user"));
        assert_eq!(packet.password(), Some("pass"));
    }

    #[tokio::test]
    async fn cancelled_receive_resumes_at_every_byte_boundary() {
        use tokio::io::AsyncWriteExt;

        for cut in 1..PUBLISH_A_B_HI.len() {
            let (reader, mut writer) = tokio::io::duplex(32);
            let mut client = super::MqttClient::builder("localhost".into()).build();
            client.connection_reader = Some(Box::new(reader));
            writer.write_all(&PUBLISH_A_B_HI[..cut]).await.unwrap();

            // Poll receive once, then drop its pending future without a timer.
            tokio::select! {
                biased;
                result = client.receive() => panic!("Unexpected packet {result:?}"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(client.recv_buffer.as_ref(), &PUBLISH_A_B_HI[..cut]);
            writer.write_all(&PUBLISH_A_B_HI[cut..]).await.unwrap();
            drop(writer);
            let VariablePacket::PublishPacket(packet) = client.receive().await.unwrap() else {
                panic!("Expected PUBLISH");
            };
            assert_eq!(packet.topic_name(), "a/b");
            assert_eq!(packet.payload(), b"hi");
        }
    }

    #[test]
    fn debug_output_excludes_credentials_and_payloads() {
        let mut client = super::MqttClient::builder("localhost".into())
            .username("test-user")
            .password("test-password")
            .build();
        client.send_buffer.extend_from_slice(b"test-outgoing");
        client.recv_buffer.extend_from_slice(b"test-incoming");
        assert!(!format!("{client:?}").contains("test-"));
    }
}
