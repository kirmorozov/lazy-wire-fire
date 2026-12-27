//! Test-only binlog wire faults for the real-child chaos harness.
//!
//! The proxy reassembles MySQL packets before relaying them. When armed, it finds a unique
//! marker in one event body and changes the length byte immediately before that marker to an
//! impossible value. The event header, table id and position stay intact, so the real decoder
//! refuses the row rather than the proxy closing the connection.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::fault::FaultLog;

#[derive(Clone, Copy)]
enum Mutation {
    RowPayload,
}

struct State {
    marker: Mutex<Option<Vec<u8>>>,
    mutation: Mutation,
    mutations: AtomicU64,
    log: Option<FaultLog>,
}

/// An in-process TCP proxy that makes one marked binlog event undecodable.
///
/// A new connection starts with a fresh packet buffer, while the marker remains armed in the
/// shared state. Consequently a restarted child sees the same marked event on the replay. Call
/// `heal` to let that event through again.
pub struct BinlogEventFaultProxy {
    addr: SocketAddr,
    state: Arc<State>,
}

impl BinlogEventFaultProxy {
    /// Arm a row-payload fault for `marker` on the connection to `upstream`.
    pub async fn start_rows(
        upstream: &str,
        marker: &[u8],
        log: Option<FaultLog>,
    ) -> BinlogEventFaultProxy {
        Self::start(upstream, marker, Mutation::RowPayload, log).await
    }

    async fn start(
        upstream: &str,
        marker: &[u8],
        mutation: Mutation,
        log: Option<FaultLog>,
    ) -> BinlogEventFaultProxy {
        assert!(!marker.is_empty(), "the event marker must not be empty");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(State {
            marker: Mutex::new(Some(marker.to_vec())),
            mutation,
            mutations: AtomicU64::new(0),
            log,
        });
        let accept_state = state.clone();
        let upstream = upstream.to_string();
        tokio::spawn(async move {
            loop {
                let (client, _) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(_) => return,
                };
                let state = accept_state.clone();
                let upstream = upstream.clone();
                tokio::spawn(async move {
                    if let Ok(server) = TcpStream::connect(&upstream).await {
                        relay(client, server, state).await;
                    }
                });
            }
        });
        BinlogEventFaultProxy { addr, state }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop changing events. Bytes already read remain in order and are relayed unchanged.
    pub fn heal(&self) {
        *self.state.marker.lock().unwrap() = None;
    }

    /// How many marked events this proxy has changed, across all child connections.
    pub fn mutations(&self) -> u64 {
        self.state.mutations.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct PacketBuffer {
    bytes: Vec<u8>,
    mutated: bool,
}

impl PacketBuffer {
    /// Add wire bytes and return the complete packets that can be relayed now.
    ///
    /// An incomplete packet stays buffered. Once this connection has changed its marked event,
    /// later packets are relayed without further changes; a reconnect gets a new buffer and can
    /// change the replay of that event again.
    fn push(
        &mut self,
        input: &[u8],
        marker: Option<&[u8]>,
        mutation: Mutation,
    ) -> (Vec<u8>, Option<u32>) {
        let Some(marker) = marker else {
            if self.bytes.is_empty() {
                return (input.to_vec(), None);
            }
            self.bytes.extend_from_slice(input);
            return (std::mem::take(&mut self.bytes), None);
        };
        if self.mutated && self.bytes.is_empty() {
            return (input.to_vec(), None);
        }

        self.bytes.extend_from_slice(input);
        let mut output = Vec::new();
        let mut consumed = 0;
        let mut fired = None;
        let mut mutated = self.mutated;
        while self.bytes.len().saturating_sub(consumed) >= 4 {
            let header = &self.bytes[consumed..consumed + 4];
            let payload_len =
                (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
            let packet_len = 4 + payload_len;
            if self.bytes.len().saturating_sub(consumed) < packet_len {
                break;
            }
            let event_at = {
                let packet = &mut self.bytes[consumed..consumed + packet_len];
                if mutated {
                    None
                } else {
                    mutate_event(packet, marker, mutation)
                }
            };
            if event_at.is_some() {
                mutated = true;
                fired = event_at;
            }
            output.extend_from_slice(&self.bytes[consumed..consumed + packet_len]);
            consumed += packet_len;
        }
        self.mutated = mutated;
        if consumed != 0 {
            self.bytes.drain(..consumed);
        }
        (output, fired)
    }
}

/// Change the length byte before a unique marker in one complete binlog event packet.
///
/// The packet header is four bytes (three-byte payload length and sequence). The binlog packet
/// payload starts with zero, followed by the 19-byte event header. Restricting the mutation to a
/// complete event with its declared size avoids turning a network truncation into the fault: the
/// decoder receives all the bytes and rejects the malformed value itself.
fn mutate_event(packet: &mut [u8], marker: &[u8], mutation: Mutation) -> Option<u32> {
    if packet.len() < 4 + 1 + 19 || packet[4] != 0 {
        return None;
    }
    let event = &mut packet[5..];
    if event.len() < 19 {
        return None;
    }
    let event_size = u32::from_le_bytes(event[9..13].try_into().ok()?) as usize;
    if event_size != event.len() || event_size < 19 {
        return None;
    }
    let event_type = event[4];
    let wanted = match mutation {
        Mutation::RowPayload => {
            matches!(event_type, 0x17 | 0x18 | 0x19 | 0x1e | 0x1f | 0x20 | 0x27)
        }
    };
    if !wanted {
        return None;
    }

    let marker_at = find(&event[19..], marker)? + 19;
    if marker_at == 0 || marker_at >= event.len() {
        return None;
    }
    let length_at = marker_at - 1;
    if event[length_at] == 0xff {
        return None;
    }
    let position = u32::from_le_bytes(event[13..17].try_into().ok()?);
    event[length_at] = 0xff;
    Some(position)
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn relay(mut client: TcpStream, mut server: TcpStream, state: Arc<State>) {
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.split();
    let mut c2s = [0u8; 16384];
    let mut s2c = [0u8; 16384];
    let mut packets = PacketBuffer::default();
    loop {
        tokio::select! {
            read = client_read.read(&mut c2s) => match read {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    if server_write.write_all(&c2s[..n]).await.is_err() {
                        return;
                    }
                }
            },
            read = server_read.read(&mut s2c) => match read {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    let marker = state.marker.lock().unwrap().clone();
                    let (wire, fired) = packets.push(
                        &s2c[..n],
                        marker.as_deref(),
                        state.mutation,
                    );
                    if let Some(position) = fired {
                        state.mutations.fetch_add(1, Ordering::Relaxed);
                        if let Some(log) = &state.log {
                            log.add(format!(
                                "binlog event fault injected at {position}"
                            ));
                        }
                    }
                    if wire.is_empty() {
                        continue;
                    }
                    if client_write.write_all(&wire).await.is_err() {
                        return;
                    }
                }
            },
        }
    }
}
