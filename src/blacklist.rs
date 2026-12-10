//! CoreProtect's `blacklist.txt`: the entries a logging hook refuses to record.
//!
//! The file is parsed once into sets, and every logging hook asks [`Blacklist::blocks`] before it
//! builds a record. Matching never allocates: user names and ids are compared through a stack
//! buffer, and each family is behind an emptiness guard so a file without that family costs one
//! `bool`.
//!
//! Line shapes, all CoreProtect's:
//!
//! | line | meaning |
//! |---|---|
//! | `Notch`, `#tnt` | every row whose user is that token |
//! | `/co help` | [`Action::Command`] rows whose text starts with the command |
//! | `minecraft:stone` | block, item and container rows naming that material (and entity kills) |
//! | `minecraft:creeper` | [`Action::EntityKill`] of that entity, unless it was renamed |
//! | `minecraft:stone@Notch` | only that user's rows for that material |
//!
//! `;` starts a reason comment anywhere in the line. `#` does not: it prefixes pseudo-users such
//! as `#tnt`, which stay usable.

use std::collections::HashSet;

use super::types::Action;

/// Longest token the hot path lowercases on the stack. Minecraft names are at most 16 bytes; the
/// extra room covers `#pseudo-user` tokens and `namespace:path` ids.
const TOKEN_BUF: usize = 96;

/// One parsed `blacklist.txt`: entries that a logging hook refuses to record.
#[derive(Clone, Debug, Default)]
pub struct Blacklist {
    /// Lowercased user names and `#pseudo-users`.
    users: HashSet<Box<str>>,
    /// Command prefixes with the leading `/` stripped and lowercased.
    commands: HashSet<Box<str>>,
    /// Namespaced material, block and entity ids, lowercased.
    ids: HashSet<Box<str>>,
    /// `(id, user)` entries, both lowercased; scanned only when a file declares any.
    pairs: Vec<(Box<str>, Box<str>)>,
}

impl Blacklist {
    /// Parse `text`, skipping blank lines and anything after `;` (a reason), collecting per-line
    /// errors instead of failing the whole file.
    pub fn parse(text: &str) -> (Self, Vec<BlacklistError>) {
        let mut blacklist = Self::default();
        let mut errors = Vec::new();
        for (index, raw) in text.lines().enumerate() {
            let line = strip_reason(raw).trim();
            if line.is_empty() {
                continue;
            }
            if let Err(reason) = blacklist.insert(line) {
                errors.push(BlacklistError {
                    line: index + 1,
                    reason,
                });
            }
        }
        (blacklist, errors)
    }

    /// Whether no entry at all was parsed.
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
            && self.commands.is_empty()
            && self.ids.is_empty()
            && self.pairs.is_empty()
    }

    /// Whether a row with this material/entity/command/user is silenced.
    /// Allocation-free on the hot path.
    pub fn blocks(&self, entry: &BlacklistEntry<'_>) -> bool {
        if self.is_empty() {
            return false;
        }
        if !self.users.is_empty() && contains_token(&self.users, entry.user) {
            return true;
        }
        if entry.action == Action::Command {
            return match entry.command {
                Some(command) => self.blocks_command(command),
                None => false,
            };
        }
        if !names_material(entry.action) {
            return false;
        }
        // CoreProtect records a renamed entity's death even when its type is blacklisted.
        if entry.action == Action::EntityKill && entry.renamed {
            return false;
        }
        if !self.ids.is_empty() && contains_id(&self.ids, entry.id) {
            return true;
        }
        !self.pairs.is_empty() && self.pairs_block(entry.id, entry.user)
    }

    fn insert(&mut self, line: &str) -> Result<(), String> {
        if let Some(command) = line.strip_prefix('/') {
            let command = command.trim();
            if command.is_empty() {
                return Err("empty command after `/`".to_owned());
            }
            self.commands
                .insert(command.to_ascii_lowercase().into_boxed_str());
            return Ok(());
        }
        if let Some((id, user)) = line.split_once('@') {
            if user.contains('@') {
                return Err(format!("`{line}`: an entry holds a single `@`"));
            }
            let id = namespaced_id(id)?;
            let user = user.trim();
            if user.is_empty() {
                return Err(format!("`{line}`: empty user after `@`"));
            }
            if user.chars().any(char::is_whitespace) || user.contains(':') || unqualified(user) {
                return Err(format!("`{line}`: `{user}` is not a user name"));
            }
            self.pairs.push((
                id.to_ascii_lowercase().into_boxed_str(),
                user.to_ascii_lowercase().into_boxed_str(),
            ));
            return Ok(());
        }
        if line.contains(':') {
            let id = namespaced_id(line)?;
            self.ids.insert(id.to_ascii_lowercase().into_boxed_str());
            return Ok(());
        }
        // A bare lowercase token is an id missing its namespace, not a user: CoreProtect's lists
        // spell user names with their real capitalisation.
        if unqualified(line) {
            return Err(format!(
                "`{line}`: a material or entity needs a namespace, such as `minecraft:{line}`"
            ));
        }
        self.users
            .insert(line.to_ascii_lowercase().into_boxed_str());
        Ok(())
    }

    /// Whether the command entry set silences `command` (the text of an [`Action::Command`] row,
    /// with or without its leading `/`).
    fn blocks_command(&self, command: &str) -> bool {
        if self.commands.is_empty() {
            return false;
        }
        let command = command.trim_start();
        let command = command.strip_prefix('/').unwrap_or(command).trim_start();
        self.commands
            .iter()
            .any(|entry| starts_with_command(command, entry))
    }

    /// Whether an `(id, user)` entry covers this row; the id test is the state-aware one, so a
    /// block row's `minecraft:stone[facing=east]` matches an entry for `minecraft:stone`.
    fn pairs_block(&self, id: &str, user: &str) -> bool {
        self.pairs.iter().any(|(pair_id, pair_user)| {
            entry_matches_id(pair_id, id) && pair_user.eq_ignore_ascii_case(user)
        })
    }
}

/// One row a logging hook is about to record.
#[derive(Clone, Copy, Debug)]
pub struct BlacklistEntry<'a> {
    /// The action the row records; selects which entry families apply.
    pub action: Action,
    /// The material, block or entity id the row names. Ignored by user and command entries.
    pub id: &'a str,
    /// The row's user token: a name, a `#pseudo-user`, or the hex form the store interns.
    pub user: &'a str,
    /// The command text after its `/` for [`Action::Command`] rows.
    pub command: Option<&'a str>,
    /// Whether a killed entity carried a name tag. CoreProtect logs renamed kills even when their
    /// type is blacklisted, so the entity and `(id, user)` entries are skipped when this is true.
    pub renamed: bool,
}

/// One line of `blacklist.txt` that could not be classified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlacklistError {
    /// The 1-based line number in the file.
    pub line: usize,
    /// Why the line was skipped.
    pub reason: String,
}

/// `true` when `line` is a comment/blank (both are skipped, `#` is a pseudo-user, not a comment).
pub fn is_ignored_line(line: &str) -> bool {
    strip_reason(line).trim().is_empty()
}

/// The part of `line` before its first `;` reason comment.
fn strip_reason(line: &str) -> &str {
    match line.split_once(';') {
        Some((head, _)) => head,
        None => line,
    }
}

/// A single `namespace:path` id, rejecting a bare `stone` and an empty side.
fn namespaced_id(raw: &str) -> Result<&str, String> {
    let valid = match raw.split_once(':') {
        Some((namespace, path)) => {
            !namespace.is_empty()
                && !path.is_empty()
                && !path.contains(':')
                && !raw.chars().any(char::is_whitespace)
        }
        None => false,
    };
    if valid {
        Ok(raw)
    } else {
        Err(format!(
            "`{raw}`: a material or entity needs a namespace, such as `minecraft:stone`"
        ))
    }
}

/// A bare all-lowercase word, which CoreProtect's lists only use as an unqualified id.
fn unqualified(token: &str) -> bool {
    !token.starts_with('#')
        && token.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || byte == b'_'
                || byte == b'.'
                || byte == b'-'
        })
}

/// Whether a row of `action` names a block, item, container or entity that id entries match.
fn names_material(action: Action) -> bool {
    matches!(
        action,
        Action::BlockBreak
            | Action::BlockPlace
            | Action::BlockBucketEmpty
            | Action::BlockBucketFill
            | Action::BlockIgnite
            | Action::BlockExplosion
            | Action::BlockFire
            | Action::BlockPiston
            | Action::BlockGravity
            | Action::BlockFluidFlow
            | Action::ContainerAdd
            | Action::ContainerRemove
            | Action::EntityKill
            | Action::EntityChangeBlock
            | Action::EntityPlace
            | Action::ItemAdd
            | Action::ItemRemove
            | Action::InventoryAdd
            | Action::InventoryRemove
    )
}

/// Whether `stored` (a lowercased entry) is `token` or its prefix up to a block state's `[`.
fn entry_matches_id(stored: &str, id: &str) -> bool {
    if stored.eq_ignore_ascii_case(id) {
        return true;
    }
    match id.get(..stored.len()) {
        Some(head) if head.eq_ignore_ascii_case(stored) => {
            id.len() == stored.len() || id.as_bytes()[stored.len()] == b'['
        }
        _ => false,
    }
}

/// Whether a lowercased id set silences `id`; a state string is reduced to its block id first.
fn contains_id(set: &HashSet<Box<str>>, id: &str) -> bool {
    if set.contains(id) {
        return true;
    }
    let base = match id.find('[') {
        Some(bracket) => &id[..bracket],
        None => id,
    };
    if base.len() != id.len() && set.contains(base) {
        return true;
    }
    let mut buffer = [0u8; TOKEN_BUF];
    match lowercase_into(base, &mut buffer) {
        Some(lower) => set.contains(lower),
        None => false,
    }
}

/// Whether a lowercased token set holds `token`, compared through a stack buffer.
fn contains_token(set: &HashSet<Box<str>>, token: &str) -> bool {
    if set.contains(token) {
        return true;
    }
    let mut buffer = [0u8; TOKEN_BUF];
    match lowercase_into(token, &mut buffer) {
        Some(lower) => lower != token && set.contains(lower),
        None => false,
    }
}

/// Lowercase ASCII `text` into `buffer`, or `None` when it does not fit.
fn lowercase_into<'b>(text: &str, buffer: &'b mut [u8]) -> Option<&'b str> {
    let bytes = text.as_bytes();
    if bytes.len() > buffer.len() || !text.is_ascii() {
        return None;
    }
    for (slot, byte) in buffer.iter_mut().zip(bytes) {
        *slot = byte.to_ascii_lowercase();
    }
    std::str::from_utf8(&buffer[..bytes.len()]).ok()
}

/// Whether `command` starts with the lowercased command entry `entry`, on a word boundary.
fn starts_with_command(command: &str, entry: &str) -> bool {
    match command.get(..entry.len()) {
        Some(head) if head.eq_ignore_ascii_case(entry) => {
            command.len() == entry.len() || command.as_bytes()[entry.len()].is_ascii_whitespace()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(id: &str) -> BlacklistEntry<'_> {
        BlacklistEntry {
            action: Action::BlockPlace,
            id,
            user: "#environment",
            command: None,
            renamed: false,
        }
    }

    fn kill(id: &str, renamed: bool) -> BlacklistEntry<'_> {
        BlacklistEntry {
            action: Action::EntityKill,
            id,
            user: "#environment",
            command: None,
            renamed,
        }
    }

    #[test]
    fn user_entry_matches_its_user_only() {
        let (list, errors) = Blacklist::parse("Notch\n");
        assert!(errors.is_empty(), "{errors:?}");
        assert!(!list.is_empty());
        for action in [
            Action::BlockPlace,
            Action::Chat,
            Action::Command,
            Action::EntityKill,
        ] {
            let entry = BlacklistEntry {
                action,
                id: "minecraft:stone",
                user: "notch",
                command: Some("/co help"),
                renamed: false,
            };
            assert!(list.blocks(&entry), "{action:?}");
            let other = BlacklistEntry {
                user: "Tsuki",
                ..entry
            };
            assert!(!list.blocks(&other), "{action:?}");
        }
    }

    #[test]
    fn command_entry_matches_its_command_and_not_its_prefix() {
        let (list, errors) = Blacklist::parse("/co help\n");
        assert!(errors.is_empty(), "{errors:?}");
        let row = |command: &'static str| BlacklistEntry {
            action: Action::Command,
            id: "",
            user: "Notch",
            command: Some(command),
            renamed: false,
        };
        assert!(list.blocks(&row("/co help")));
        assert!(list.blocks(&row("co help")));
        assert!(list.blocks(&row("/co help page 2")));
        assert!(!list.blocks(&row("/co helpme")));
        assert!(!list.blocks(&row("/co")));
    }

    #[test]
    fn block_id_matches_its_material_and_not_a_longer_one() {
        let (list, errors) = Blacklist::parse("minecraft:stone\n");
        assert!(errors.is_empty(), "{errors:?}");
        assert!(list.blocks(&block("minecraft:stone")));
        assert!(list.blocks(&block("minecraft:stone[facing=east]")));
        assert!(!list.blocks(&block("minecraft:stone_bricks")));
        assert!(!list.blocks(&block("minecraft:cobblestone")));
    }

    #[test]
    fn bare_material_is_an_error() {
        let (list, errors) = Blacklist::parse("stone\n");
        assert!(list.is_empty());
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].line, 1);
        assert!(errors[0].reason.contains("namespace"), "{errors:?}");
    }

    #[test]
    fn entity_entry_matches_kills_but_not_renamed_ones() {
        let (list, errors) = Blacklist::parse("minecraft:creeper\n");
        assert!(errors.is_empty(), "{errors:?}");
        assert!(list.blocks(&kill("minecraft:creeper", false)));
        assert!(!list.blocks(&kill("minecraft:creeper", true)));
        assert!(!list.blocks(&kill("minecraft:zombie", false)));
    }

    #[test]
    fn pair_entry_matches_only_that_user() {
        let (list, errors) = Blacklist::parse("minecraft:stone@Notch\n");
        assert!(errors.is_empty(), "{errors:?}");
        let row = |user: &'static str, id: &'static str| BlacklistEntry {
            action: Action::ContainerRemove,
            id,
            user,
            command: None,
            renamed: false,
        };
        assert!(list.blocks(&row("Notch", "minecraft:stone")));
        assert!(list.blocks(&row("notch", "minecraft:stone")));
        assert!(!list.blocks(&row("Tsuki", "minecraft:stone")));
        assert!(!list.blocks(&row("Notch", "minecraft:diamond")));
        // A renamed kill is logged even through a pair: CoreProtect keeps the user's named pet.
        assert!(!list.blocks(&BlacklistEntry {
            action: Action::EntityKill,
            id: "minecraft:stone",
            user: "Notch",
            command: None,
            renamed: true,
        }));
    }

    #[test]
    fn comments_and_blank_lines_are_ignored() {
        let text = "; a reason\n\n   \nminecraft:stone ; Stone blocks\n";
        let (list, errors) = Blacklist::parse(text);
        assert!(errors.is_empty(), "{errors:?}");
        assert!(list.blocks(&block("minecraft:stone")));
        assert!(is_ignored_line("; everything after this"));
        assert!(is_ignored_line("  \t "));
        assert!(!is_ignored_line("Notch"));
        let (empty, errors) = Blacklist::parse("   \n\t\n;only a comment\n");
        assert!(errors.is_empty(), "{errors:?}");
        assert!(empty.is_empty());
    }

    #[test]
    fn hash_prefix_is_a_pseudo_user_not_a_comment() {
        let (list, errors) = Blacklist::parse("#tnt\n");
        assert!(errors.is_empty(), "{errors:?}");
        assert!(!is_ignored_line("#tnt"));
        assert!(!list.is_empty());
        assert!(list.blocks(&BlacklistEntry {
            action: Action::BlockExplosion,
            id: "minecraft:tnt",
            user: "#tnt",
            command: None,
            renamed: false,
        }));
        assert!(!list.blocks(&block("minecraft:tnt")));
    }

    #[test]
    fn parse_collects_per_line_errors_and_keeps_good_lines() {
        let (list, errors) = Blacklist::parse("stone\nminecraft:stone@\nTsuki\n");
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert_eq!(errors[0].line, 1);
        assert_eq!(errors[1].line, 2);
        assert!(list.blocks(&BlacklistEntry {
            action: Action::Chat,
            id: "",
            user: "Tsuki",
            command: None,
            renamed: false,
        }));
    }
}
