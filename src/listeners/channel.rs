//! Client plugin-channel handshake and the `coreprotect:data` payloads.
//!
//! A client mod connects on `coreprotect:handshake` with its version, mod id and protocol. Only
//! protocol [`PROTOCOL_VERSION`] is accepted, and only players granted `coreprotect.networking`
//! are registered. Every inspection payload is then built with the same big-endian
//! `DataOutputStream` layout the Java mod reads.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};

use sunrise_plugin_sdk::events::player::{PlayerQuitEvent, PluginMessageEvent};
use sunrise_plugin_sdk::prelude::*;

use crate::config::{CoreProtectConfig, Node};
use crate::permissions::player_allows;

/// The channel a client mod uses to introduce itself.
pub const HANDSHAKE_CHANNEL: &str = "coreprotect:handshake";
/// The channel inspection rows are pushed over.
pub const DATA_CHANNEL: &str = "coreprotect:data";
/// The only handshake protocol this build speaks.
pub const PROTOCOL_VERSION: i32 = 1;
/// The node the client mod must hold to receive inspection data.
pub const NETWORKING_NODE: &str = "coreprotect.networking";

/// A string whose Java modified UTF-8 body exceeds the `writeUTF` 16-bit length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtfTooLong {
    /// The encoded body length, in bytes.
    pub encoded_len: usize,
}

impl fmt::Display for UtfTooLong {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "plugin message string encodes to {} bytes, over the 65535-byte limit",
            self.encoded_len
        )
    }
}

impl std::error::Error for UtfTooLong {}

/// The players whose client mod completed the handshake.
#[derive(Default)]
pub struct PluginChannels {
    players: HashSet<PlayerId>,
}

impl PluginChannels {
    /// Registers `player`, returning whether this handshake was new.
    pub fn register(&mut self, player: PlayerId) -> bool {
        self.players.insert(player)
    }

    /// Drops `player` on quit or `/co reload`.
    pub fn forget(&mut self, player: PlayerId) -> bool {
        self.players.remove(&player)
    }

    pub fn is_registered(&self, player: PlayerId) -> bool {
        self.players.contains(&player)
    }

    pub fn len(&self) -> usize {
        self.players.len()
    }

    pub fn is_empty(&self) -> bool {
        self.players.is_empty()
    }
}

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    channels: Arc<Mutex<PluginChannels>>,
    config: Arc<RwLock<CoreProtectConfig>>,
) {
    {
        let channels = Arc::clone(&channels);
        ctx.subscribe::<PluginMessageEvent>(EventPriority::Monitor, move |event, server| {
            if event.channel != HANDSHAKE_CHANNEL {
                return;
            }
            let Some((_mod_version, _mod_id, protocol)) = parse_handshake(&event.data) else {
                return;
            };
            if protocol != PROTOCOL_VERSION {
                return;
            }
            let explicit = server
                .permissions()
                .has_permission(event.player, NETWORKING_NODE);
            let mut op = false;
            server.with_player(event.player, &mut |player| op = player.is_op());
            let staff = u8::from(op) * 4;
            let allowed = match config.read() {
                Ok(config) => player_allows(&config.permissions, staff, explicit, Node::Networking),
                Err(poisoned) => player_allows(
                    &poisoned.into_inner().permissions,
                    staff,
                    explicit,
                    Node::Networking,
                ),
            };
            if !allowed {
                return;
            }
            let registered = channels
                .lock()
                .map(|mut channels| channels.register(event.player))
                .unwrap_or(false);
            if registered {
                // Acknowledge with the `registered` boolean the mod waits for.
                let _ = server.send_plugin_message(event.player, HANDSHAKE_CHANNEL, &[1]);
            }
        });
    }

    {
        let channels = Arc::clone(&channels);
        ctx.subscribe::<PlayerQuitEvent>(EventPriority::Monitor, move |event, _server| {
            if let Ok(mut channels) = channels.lock() {
                channels.forget(event.player);
            }
        });
    }
}

/// The `(mod_version, mod_id, protocol)` triple of a handshake payload.
pub fn parse_handshake(data: &[u8]) -> Option<(String, String, i32)> {
    let mut cursor = Cursor::new(data);
    let mod_version = cursor.utf()?;
    let mod_id = cursor.utf()?;
    let protocol = cursor.i32()?;
    Some((mod_version, mod_id, protocol))
}

/// One inspection row kind pushed to a networked client.
#[derive(Clone, Debug, PartialEq)]
pub enum ChannelMessage {
    /// A block or container row the client renders as a full history entry.
    Row(RowPayload),
    /// A login/logout or other row with no material.
    Info(InfoPayload),
    /// Chat, command or sign text.
    Message(MessagePayload),
    /// A username change.
    Username {
        time_ago: i64,
        user: String,
        target: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct RowPayload {
    pub time_ago: i64,
    pub phrase: String,
    pub user: String,
    pub target: String,
    pub amount: i32,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub world: String,
    pub rollback: bool,
    pub container: bool,
    pub added: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InfoPayload {
    pub time_ago: i64,
    pub phrase: String,
    pub user: String,
    pub amount: i32,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub world: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MessagePayload {
    pub time_ago: i64,
    pub user: String,
    pub message: String,
    pub sign: bool,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub world: String,
}

/// Encodes `message` exactly as the Java `DataOutputStream` writer does.
///
/// Returns [`UtfTooLong`] instead of truncating a field whose modified UTF-8 encoding does not fit
/// the two-byte length prefix Java writes.
pub fn encode(message: &ChannelMessage) -> Result<Vec<u8>, UtfTooLong> {
    let mut out = Vec::new();
    match message {
        ChannelMessage::Row(row) => {
            push_i32(&mut out, 1);
            push_i64(&mut out, row.time_ago.saturating_mul(1000));
            push_utf(&mut out, &row.phrase)?;
            push_utf(&mut out, &row.user)?;
            push_utf(&mut out, &row.target)?;
            push_i32(&mut out, row.amount);
            push_i32(&mut out, row.x);
            push_i32(&mut out, row.y);
            push_i32(&mut out, row.z);
            push_utf(&mut out, &row.world)?;
            push_bool(&mut out, row.rollback);
            push_bool(&mut out, row.container);
            push_bool(&mut out, row.added);
        }
        ChannelMessage::Info(info) => {
            push_i32(&mut out, 2);
            push_i64(&mut out, info.time_ago.saturating_mul(1000));
            push_utf(&mut out, &info.phrase)?;
            push_utf(&mut out, &info.user)?;
            push_i32(&mut out, info.amount);
            push_i32(&mut out, info.x);
            push_i32(&mut out, info.y);
            push_i32(&mut out, info.z);
            push_utf(&mut out, &info.world)?;
        }
        ChannelMessage::Message(message) => {
            push_i32(&mut out, 3);
            push_i64(&mut out, message.time_ago.saturating_mul(1000));
            push_utf(&mut out, &message.user)?;
            push_utf(&mut out, &message.message)?;
            push_bool(&mut out, message.sign);
            push_i32(&mut out, message.x);
            push_i32(&mut out, message.y);
            push_i32(&mut out, message.z);
            push_utf(&mut out, &message.world)?;
        }
        ChannelMessage::Username {
            time_ago,
            user,
            target,
        } => {
            push_i32(&mut out, 4);
            push_i64(&mut out, time_ago.saturating_mul(1000));
            push_utf(&mut out, user)?;
            push_utf(&mut out, target)?;
        }
    }
    Ok(out)
}

/// Sends `message` to `player` when their client mod completed the handshake.
///
/// Returns `Ok(false)` for a player without the mod, so a caller can fall back to chat without an
/// error. A host that cannot send plugin messages surfaces its own error.
pub fn send(
    server: &mut dyn ServerContext,
    channels: &Mutex<PluginChannels>,
    player: PlayerId,
    message: &ChannelMessage,
) -> SdkResult<bool> {
    let registered = channels
        .lock()
        .map(|channels| channels.is_registered(player))
        .unwrap_or(false);
    if !registered {
        return Ok(false);
    }
    let payload = encode(message).map_err(|error| SdkError::InvalidArgument(error.to_string()))?;
    server.send_plugin_message(player, DATA_CHANNEL, &payload)?;
    Ok(true)
}

fn push_bool(out: &mut Vec<u8>, value: bool) {
    out.push(u8::from(value));
}

fn push_i32(out: &mut Vec<u8>, value: i32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn push_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_be_bytes());
}

/// Appends a Java `DataOutputStream.writeUTF` field: a two-byte length and modified UTF-8.
///
/// Modified UTF-8 differs from Rust's encoding: `U+0000` is `C0 80`, and a supplementary
/// character becomes its two surrogate code units of three bytes each instead of a four-byte
/// sequence.
fn push_utf(out: &mut Vec<u8>, value: &str) -> Result<(), UtfTooLong> {
    let mut body = Vec::with_capacity(value.len());
    for character in value.chars() {
        let code = character as u32;
        match code {
            0 => body.extend_from_slice(&[0xC0, 0x80]),
            0x0001..=0x007F => body.push(code as u8),
            0x0080..=0x07FF => {
                body.push(0xC0 | (code >> 6) as u8);
                body.push(0x80 | (code & 0x3F) as u8);
            }
            0x0800..=0xFFFF => push_three(&mut body, code as u16),
            _ => {
                let supplementary = code - 0x10000;
                let high = 0xD800 + (supplementary >> 10) as u16;
                let low = 0xDC00 + (supplementary & 0x3FF) as u16;
                push_three(&mut body, high);
                push_three(&mut body, low);
            }
        }
    }
    let len = u16::try_from(body.len()).map_err(|_| UtfTooLong {
        encoded_len: body.len(),
    })?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&body);
    Ok(())
}

fn push_three(out: &mut Vec<u8>, unit: u16) {
    out.push(0xE0 | (unit >> 12) as u8);
    out.push(0x80 | ((unit >> 6) & 0x3F) as u8);
    out.push(0x80 | (unit & 0x3F) as u8);
}

fn decode_three(bytes: &[u8]) -> Option<u16> {
    let [first, second, third, ..] = bytes else {
        return None;
    };
    if !(0xE0..=0xEF).contains(first)
        || !(0x80..=0xBF).contains(second)
        || !(0x80..=0xBF).contains(third)
    {
        return None;
    }
    Some(
        (u16::from(first & 0x0F) << 12) | (u16::from(second & 0x3F) << 6) | u16::from(third & 0x3F),
    )
}

struct Cursor<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.offset.checked_add(len)?;
        let slice = self.data.get(self.offset..end)?;
        self.offset = end;
        Some(slice)
    }

    fn u16(&mut self) -> Option<u16> {
        let bytes = self.take(2)?;
        Some(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn i32(&mut self) -> Option<i32> {
        let bytes = self.take(4)?;
        Some(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    /// Reads a Java `readUTF` field, decoding modified UTF-8 back into Rust text.
    fn utf(&mut self) -> Option<String> {
        let len = usize::from(self.u16()?);
        let bytes = self.take(len)?;
        let mut text = String::with_capacity(len);
        let mut index = 0;
        while index < bytes.len() {
            let first = bytes[index];
            match first {
                0x01..=0x7F => {
                    text.push(first as char);
                    index += 1;
                }
                0xC0..=0xDF => {
                    let second = *bytes.get(index + 1)?;
                    if !(0x80..=0xBF).contains(&second) {
                        return None;
                    }
                    let code = (u32::from(first & 0x1F) << 6) | u32::from(second & 0x3F);
                    if code < 0x80 {
                        // The one legal overlong form is C0 80, which is U+0000.
                        if first == 0xC0 && second == 0x80 {
                            text.push('\0');
                        } else {
                            return None;
                        }
                    } else {
                        text.push(char::from_u32(code)?);
                    }
                    index += 2;
                }
                0xE0..=0xEF => {
                    let unit = decode_three(&bytes[index..])?;
                    index += 3;
                    if (0xD800..=0xDBFF).contains(&unit) {
                        let low = decode_three(bytes.get(index..)?)?;
                        index += 3;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return None;
                        }
                        let code = 0x10000
                            + ((u32::from(unit) - 0xD800) << 10)
                            + (u32::from(low) - 0xDC00);
                        text.push(char::from_u32(code)?);
                    } else if (0xDC00..=0xDFFF).contains(&unit) {
                        return None;
                    } else {
                        text.push(char::from_u32(u32::from(unit))?);
                    }
                }
                _ => return None,
            }
        }
        Some(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_parses_the_java_layout() {
        let mut data = Vec::new();
        push_utf(&mut data, "1.2.3").expect("encode version");
        push_utf(&mut data, "coreprotect").expect("encode mod id");
        push_i32(&mut data, PROTOCOL_VERSION);
        let parsed = parse_handshake(&data);
        assert_eq!(
            parsed,
            Some(("1.2.3".to_owned(), "coreprotect".to_owned(), 1))
        );
        assert!(parse_handshake(&data[..3]).is_none());
    }

    #[test]
    fn payload_heads_match_the_java_message_ids() {
        let row = ChannelMessage::Row(RowPayload {
            time_ago: 2,
            phrase: "a".to_owned(),
            user: "b".to_owned(),
            target: "c".to_owned(),
            amount: 1,
            x: 0,
            y: 64,
            z: 0,
            world: "world".to_owned(),
            rollback: false,
            container: true,
            added: true,
        });
        let bytes = encode(&row).expect("encode row");
        assert_eq!(&bytes[..4], &1i32.to_be_bytes());
        assert_eq!(&bytes[4..12], &2_000i64.to_be_bytes());

        let username = ChannelMessage::Username {
            time_ago: 0,
            user: "old".to_owned(),
            target: "new".to_owned(),
        };
        assert_eq!(
            &encode(&username).expect("encode username")[..4],
            &4i32.to_be_bytes()
        );
    }

    #[test]
    fn modified_utf8_matches_java_write_utf() {
        let mut encoded = Vec::new();
        push_utf(&mut encoded, "a\0\u{e9}\u{20ac}\u{1f600}").expect("encode");
        assert_eq!(&encoded[..2], &[0, 14]);
        assert_eq!(
            &encoded[2..],
            &[
                b'a', 0xC0, 0x80, 0xC3, 0xA9, 0xE2, 0x82, 0xAC, 0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80,
            ]
        );

        let mut cursor = Cursor::new(&encoded);
        assert_eq!(cursor.utf().as_deref(), Some("a\0\u{e9}\u{20ac}\u{1f600}"));
        assert!(cursor.take(1).is_none());
    }

    #[test]
    fn overlong_the_length_limit_is_an_error_not_a_truncation() {
        let value = "a".repeat(usize::from(u16::MAX));
        let mut encoded = Vec::new();
        push_utf(&mut encoded, &value).expect("65535 bytes fit");
        assert_eq!(&encoded[..2], &[0xFF, 0xFF]);

        let too_long = "a".repeat(usize::from(u16::MAX) + 1);
        assert_eq!(
            push_utf(&mut Vec::new(), &too_long),
            Err(UtfTooLong {
                encoded_len: usize::from(u16::MAX) + 1
            })
        );
        // A supplementary character costs six bytes, so 10923 of them overflow.
        assert!(push_utf(&mut Vec::new(), &"\u{1f600}".repeat(10_924)).is_err());
    }

    #[test]
    fn modified_utf8_rejects_malformed_input() {
        // Raw NUL, an overlong two-byte form other than C0 80, and a lone surrogate all fail.
        assert!(Cursor::new(&[0, 1, 0x00]).utf().is_none());
        assert!(Cursor::new(&[0, 2, 0xC1, 0xBF]).utf().is_none());
        assert!(Cursor::new(&[0, 3, 0xED, 0xA0, 0xBD]).utf().is_none());
    }

    #[test]
    fn registration_round_trips_and_forgets() {
        let player = PlayerId(3);
        let mut channels = PluginChannels::default();
        assert!(channels.register(player));
        assert!(!channels.register(player));
        assert!(channels.is_registered(player));
        assert!(channels.forget(player));
        assert!(!channels.is_registered(player));
    }
}
