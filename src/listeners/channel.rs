//! Client plugin-channel handshake and the `coreprotect:data` payloads.
//!
//! A client mod connects on `coreprotect:handshake` with its version, mod id and protocol. Only
//! protocol [`PROTOCOL_VERSION`] is accepted, and only players granted `coreprotect.networking`
//! are registered. Every inspection payload is then built with the same big-endian
//! `DataOutputStream` layout the Java mod reads.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use sunrise_plugin_sdk::events::player::{PlayerQuitEvent, PluginMessageEvent};
use sunrise_plugin_sdk::prelude::*;

/// The channel a client mod uses to introduce itself.
pub const HANDSHAKE_CHANNEL: &str = "coreprotect:handshake";
/// The channel inspection rows are pushed over.
pub const DATA_CHANNEL: &str = "coreprotect:data";
/// The only handshake protocol this build speaks.
pub const PROTOCOL_VERSION: i32 = 1;
/// The node the client mod must hold to receive inspection data.
pub const NETWORKING_NODE: &str = "coreprotect.networking";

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

pub(crate) fn register(ctx: &mut PluginContext<'_>, channels: Arc<Mutex<PluginChannels>>) {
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
            if !server
                .permissions()
                .has_permission(event.player, NETWORKING_NODE)
            {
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
pub fn encode(message: &ChannelMessage) -> Vec<u8> {
    let mut out = Vec::new();
    match message {
        ChannelMessage::Row(row) => {
            push_i32(&mut out, 1);
            push_i64(&mut out, row.time_ago.saturating_mul(1000));
            push_utf(&mut out, &row.phrase);
            push_utf(&mut out, &row.user);
            push_utf(&mut out, &row.target);
            push_i32(&mut out, row.amount);
            push_i32(&mut out, row.x);
            push_i32(&mut out, row.y);
            push_i32(&mut out, row.z);
            push_utf(&mut out, &row.world);
            push_bool(&mut out, row.rollback);
            push_bool(&mut out, row.container);
            push_bool(&mut out, row.added);
        }
        ChannelMessage::Info(info) => {
            push_i32(&mut out, 2);
            push_i64(&mut out, info.time_ago.saturating_mul(1000));
            push_utf(&mut out, &info.phrase);
            push_utf(&mut out, &info.user);
            push_i32(&mut out, info.amount);
            push_i32(&mut out, info.x);
            push_i32(&mut out, info.y);
            push_i32(&mut out, info.z);
            push_utf(&mut out, &info.world);
        }
        ChannelMessage::Message(message) => {
            push_i32(&mut out, 3);
            push_i64(&mut out, message.time_ago.saturating_mul(1000));
            push_utf(&mut out, &message.user);
            push_utf(&mut out, &message.message);
            push_bool(&mut out, message.sign);
            push_i32(&mut out, message.x);
            push_i32(&mut out, message.y);
            push_i32(&mut out, message.z);
            push_utf(&mut out, &message.world);
        }
        ChannelMessage::Username {
            time_ago,
            user,
            target,
        } => {
            push_i32(&mut out, 4);
            push_i64(&mut out, time_ago.saturating_mul(1000));
            push_utf(&mut out, user);
            push_utf(&mut out, target);
        }
    }
    out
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
    server.send_plugin_message(player, DATA_CHANNEL, &encode(message))?;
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

fn push_utf(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    let len = u16::try_from(bytes.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&bytes[..usize::from(len)]);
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

    fn utf(&mut self) -> Option<String> {
        let len = usize::from(self.u16()?);
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_parses_the_java_layout() {
        let mut data = Vec::new();
        push_utf(&mut data, "1.2.3");
        push_utf(&mut data, "coreprotect");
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
        let bytes = encode(&row);
        assert_eq!(&bytes[..4], &1i32.to_be_bytes());
        assert_eq!(&bytes[4..12], &2_000i64.to_be_bytes());

        let username = ChannelMessage::Username {
            time_ago: 0,
            user: "old".to_owned(),
            target: "new".to_owned(),
        };
        assert_eq!(&encode(&username)[..4], &4i32.to_be_bytes());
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
