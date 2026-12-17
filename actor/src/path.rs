//! Hierarchical path addressing for actors (e.g. `/user/parent/child`).

use crate::Error;
use serde::{Deserialize, Serialize};

use std::cmp::Ordering;
use std::fmt::{Error as FmtError, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

/// Maximum depth allowed for an actor path (number of segments).
const MAX_PATH_DEPTH: usize = 255;

/// Maximum length of a single path segment.
const MAX_SEGMENT_LENGTH: usize = 256;

/// Returns `true` if `c` is allowed inside an `ActorPath` segment.
const fn is_valid_segment_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '-'
}

/// Shared immutable segment storage for one full concrete path.
///
/// `ActorPath` itself carries an active prefix length, so `parent`, `root`,
/// and `at_level` are refcount clones with no per-segment allocation.
struct PathInner {
    segments: Box<[Arc<str>]>,
}

fn empty_inner() -> Arc<PathInner> {
    static EMPTY: OnceLock<Arc<PathInner>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| {
        Arc::new(PathInner {
            segments: Box::new([]),
        })
    }))
}

/// A slash-separated path that uniquely identifies an actor in the system (e.g. `/user/orders/order-42`).
///
/// Paths are built by appending segments with the `/` operator. The first
/// segment is conventionally the root scope (`user`, `system`, etc.).
#[derive(Clone)]
pub struct ActorPath {
    inner: Arc<PathInner>,
    level: usize,
}

impl ActorPath {
    fn from_segments(segments: Vec<Arc<str>>) -> Self {
        let level = segments.len();
        if level == 0 {
            return Self {
                inner: empty_inner(),
                level: 0,
            };
        }
        Self {
            inner: Arc::new(PathInner {
                segments: segments.into_boxed_slice(),
            }),
            level,
        }
    }
}

impl Serialize for ActorPath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;
        let mut seq = serializer.serialize_seq(Some(self.level))?;
        for segment in self.segments() {
            seq.serialize_element(segment.as_ref())?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for ActorPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as DeError;
        let vec = Vec::<String>::deserialize(deserializer)?;
        let path = Self::from_segments(
            vec.into_iter().map(Arc::<str>::from).collect(),
        );
        path.validate().map_err(D::Error::custom)?;
        Ok(path)
    }
}

impl PartialEq for ActorPath {
    fn eq(&self, other: &Self) -> bool {
        self.segments() == other.segments()
    }
}

impl Eq for ActorPath {}

impl PartialOrd for ActorPath {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ActorPath {
    fn cmp(&self, other: &Self) -> Ordering {
        self.segments().cmp(other.segments())
    }
}

impl Hash for ActorPath {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.segments().hash(state);
    }
}

impl ActorPath {
    /// Returns a path containing only the first segment (the root scope).
    pub fn root(&self) -> Self {
        if self.level <= 1 {
            self.clone()
        } else {
            Self {
                inner: Arc::clone(&self.inner),
                level: 1,
            }
        }
    }

    /// Returns this path with its last segment removed, or an empty path if already at root.
    pub fn parent(&self) -> Self {
        match self.level {
            0 => self.clone(),
            1 => Self {
                inner: empty_inner(),
                level: 0,
            },
            _ => Self {
                inner: Arc::clone(&self.inner),
                level: self.level - 1,
            },
        }
    }

    /// Returns the last segment of the path (the actor's local id).
    pub fn key(&self) -> &str {
        self.segments().last().map_or("", |s| s.as_ref())
    }

    /// Returns the first segment of the path (the root scope), or an empty
    /// string if the path has no segments.
    pub fn scope_key(&self) -> &str {
        self.segments().first().map_or("", |s| s.as_ref())
    }

    /// Returns the number of segments in this path (its depth).
    pub const fn level(&self) -> usize {
        self.level
    }

    /// Returns the path segments in order.
    pub(crate) fn segments(&self) -> &[Arc<str>] {
        &self.inner.segments[..self.level]
    }

    /// Returns this path truncated to `level` segments, or `self` unchanged if `level` is out of range.
    pub fn at_level(&self, level: usize) -> Self {
        if level < 1 || level >= self.level {
            self.clone()
        } else {
            Self {
                inner: Arc::clone(&self.inner),
                level,
            }
        }
    }

    /// Returns `true` if this path has no segments (e.g. parsed from `"/"`).
    pub const fn is_empty(&self) -> bool {
        self.level == 0
    }

    /// Returns `true` if this path is a proper prefix of `other`, meaning this actor is an ancestor of `other`.
    pub fn is_ancestor_of(&self, other: &Self) -> bool {
        self.level < other.level
            && other.segments().starts_with(self.segments())
    }

    /// Returns `true` if `other` is a proper prefix of this path, meaning this actor is a descendant of `other`.
    pub fn is_descendant_of(&self, other: &Self) -> bool {
        other.is_ancestor_of(self)
    }

    /// Returns `true` if this path is the direct parent of `other` (one level above it).
    pub fn is_parent_of(&self, other: &Self) -> bool {
        self.level + 1 == other.level
            && self.segments() == &other.segments()[..self.level]
    }

    /// Returns `true` if `other` is the direct parent of this path (this path is one level below `other`).
    pub fn is_child_of(&self, other: &Self) -> bool {
        other.is_parent_of(self)
    }

    /// Returns `true` if this path has exactly one segment, i.e. it is a direct child of the root scope.
    pub const fn is_top_level(&self) -> bool {
        self.level == 1
    }

    /// Validates that `segment` is a legal `ActorPath` component.
    ///
    /// Allowed characters are ASCII alphanumeric, `_` and `-`. The segment
    /// must be non-empty and no longer than 256 bytes.
    pub fn validate_segment(segment: &str) -> Result<(), Error> {
        if segment.is_empty() {
            return Err(Error::InvalidConfiguration {
                component: "ActorPath".to_owned(),
                reason: "path segment cannot be empty".to_owned(),
            });
        }
        if segment.len() > MAX_SEGMENT_LENGTH {
            return Err(Error::InvalidConfiguration {
                component: "ActorPath".to_owned(),
                reason: format!(
                    "path segment length {} exceeds maximum {}",
                    segment.len(),
                    MAX_SEGMENT_LENGTH
                ),
            });
        }
        if let Some(c) = segment.chars().find(|&c| !is_valid_segment_char(c)) {
            return Err(Error::InvalidConfiguration {
                component: "ActorPath".to_owned(),
                reason: format!(
                    "path segment '{}' contains invalid character '{}'",
                    segment, c
                ),
            });
        }
        Ok(())
    }

    /// Validates the full path: each segment must be legal and the depth must
    /// not exceed 255 segments.
    pub fn validate(&self) -> Result<(), Error> {
        if self.level > MAX_PATH_DEPTH {
            return Err(Error::InvalidConfiguration {
                component: "ActorPath".to_owned(),
                reason: format!(
                    "path depth {} exceeds maximum {}",
                    self.level, MAX_PATH_DEPTH
                ),
            });
        }
        for segment in self.segments() {
            Self::validate_segment(segment.as_ref())?;
        }
        Ok(())
    }

    /// Creates a path from a `/`-separated string, validating every segment and
    /// the overall depth.
    ///
    /// Prefer this over [`ActorPath::from`] when the input comes from an
    /// untrusted source.
    pub fn try_from_str(str: &str) -> Result<Self, Error> {
        let path = Self::from(str);
        path.validate()?;
        Ok(path)
    }
}

/// Creates a path from a `/`-separated string such as `"/user/parent/child"`.
impl From<&str> for ActorPath {
    fn from(str: &str) -> Self {
        let segments = str
            .split('/')
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(Arc::<str>::from)
            .collect();
        Self::from_segments(segments)
    }
}

/// Creates a path from a string. Equivalent to [`ActorPath::from`] with a `&str`.
impl From<String> for ActorPath {
    fn from(string: String) -> Self {
        Self::from(string.as_str())
    }
}

impl From<&String> for ActorPath {
    fn from(string: &String) -> Self {
        Self::from(string.as_str())
    }
}

/// Appends `segment` as a new path component: `parent_path / "child-id"`.
impl std::ops::Div<&str> for ActorPath {
    type Output = Self;

    fn div(self, rhs: &str) -> Self::Output {
        let tokens: Vec<Arc<str>> = rhs
            .split('/')
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(Arc::<str>::from)
            .collect();
        if tokens.is_empty() {
            return self;
        }
        let mut keys =
            Vec::with_capacity(self.level.saturating_add(tokens.len()));
        keys.extend(self.segments().iter().cloned());
        keys.extend(tokens);
        Self::from_segments(keys)
    }
}

impl std::fmt::Display for ActorPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        if self.level == 0 {
            return f.write_str("/");
        }
        f.write_str("/")?;
        for (index, segment) in self.segments().iter().enumerate() {
            if index > 0 {
                f.write_str("/")?;
            }
            f.write_str(segment.as_ref())?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for ActorPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        std::fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn parse_empty_string() {
        let path = ActorPath::from("");
        assert!(path.segments().is_empty());
        assert_eq!(format!("{path:?}"), "/");
    }

    #[test]
    fn test_from_owned_and_borrowed_string() {
        let owned = String::from("/user/worker");
        assert_eq!(ActorPath::from(owned.clone()).to_string(), "/user/worker");
        assert_eq!(ActorPath::from(&owned).to_string(), "/user/worker");
    }

    #[test]
    fn parse_single_root() {
        let path = ActorPath::from("/acme");
        println!("{:?}", path);
        let segments: Vec<&str> = path
            .segments()
            .iter()
            .map(|segment| segment.as_ref())
            .collect();
        assert_eq!(segments, vec!["acme"]);
    }

    #[test]
    fn parse_two_deep() {
        let path = ActorPath::from("/acme/building");
        println!("{:?}", path);
        let segments: Vec<&str> = path
            .segments()
            .iter()
            .map(|segment| segment.as_ref())
            .collect();
        assert_eq!(segments, vec!["acme", "building"]);
    }

    #[test]
    fn parse_three_deep() {
        let path = ActorPath::from("/acme/building/room");
        println!("{:?}", path);
        let segments: Vec<&str> = path
            .segments()
            .iter()
            .map(|segment| segment.as_ref())
            .collect();
        assert_eq!(segments, vec!["acme", "building", "room"]);
    }

    #[test]
    fn parse_levels() {
        let path = ActorPath::from("/acme/building/room/sensor");
        println!("{:?}", path);
        assert_eq!(path.level(), 4);
    }

    #[test]
    fn test_get_key() {
        let path = ActorPath::from("/acme/building/room/sensor");
        println!("{:?}", path);
        assert_eq!(path.key(), "sensor");
    }

    #[test]
    fn test_scope_key() {
        let path = ActorPath::from("/acme/building/room/sensor");
        assert_eq!(path.scope_key(), "acme");
        assert_eq!(ActorPath::from("/").scope_key(), "");
        assert_eq!(ActorPath::from("/user").scope_key(), "user");
    }

    #[test]
    fn parse_get_parent() {
        let path = ActorPath::from("/acme/building/room/sensor").parent();
        println!("{:?}", path);
        let grandparent = path.parent();
        let segments: Vec<&str> = grandparent
            .segments()
            .iter()
            .map(|segment| segment.as_ref())
            .collect();
        assert_eq!(segments, vec!["acme", "building"]);
    }

    #[test]
    fn parse_to_string() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let string = path.to_string();
        println!("{:?}", string);
        assert_eq!(string, "/acme/building/room/sensor");
    }

    #[test]
    fn parse_root_at_root() {
        let path = ActorPath::from("/acme");
        let string = path.root().to_string();
        println!("{:?}", string);
        assert_eq!(string, "/acme");
    }

    #[test]
    fn parse_parent_at_root() {
        let path = ActorPath::from("/acme");
        let string = path.parent().to_string();
        println!("{:?}", string);
        assert_eq!(string, "/");
    }

    #[test]
    fn parse_root_to_string() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let string = path.root().to_string();
        println!("{:?}", string);
        assert_eq!(string, "/acme");
    }

    #[test]
    fn test_if_empty() {
        let path = ActorPath::from("/");
        assert!(path.is_empty());
        let not_empty = ActorPath::from("/not_empty");
        assert!(!not_empty.is_empty());
    }

    #[test]
    fn test_if_parent_child() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let parent = path.parent();
        assert!(parent.is_parent_of(&path));
        assert!(path.is_child_of(&parent));
    }

    #[test]
    fn test_if_descendant() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let parent = path.parent();
        assert!(path.is_descendant_of(&parent));
        assert!(!path.is_descendant_of(&path));
    }

    #[test]
    fn test_if_ancestor() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let parent = path.parent();
        assert!(parent.is_ancestor_of(&path));
        assert!(!path.is_ancestor_of(&path));
    }

    #[test]
    fn test_if_ancestor_descendant() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let root = path.root();
        assert!(root.is_ancestor_of(&path));
        assert!(path.is_descendant_of(&root));
    }

    #[test]
    fn test_root_slash_relationships() {
        let root = ActorPath::from("/");
        let child = ActorPath::from("/acme");
        let grandchild = ActorPath::from("/acme/building");

        assert!(root.is_ancestor_of(&child));
        assert!(root.is_ancestor_of(&grandchild));
        assert!(child.is_descendant_of(&root));
        assert!(grandchild.is_descendant_of(&root));
        assert!(!root.is_ancestor_of(&root));
        assert!(!root.is_descendant_of(&root));
    }

    #[test]
    fn test_if_root() {
        let path = ActorPath::from("/acme/building/room/sensor");
        let root = path.root();
        println!("{:?}", path);
        println!("{:?}", root);
        assert!(root.is_top_level());
        assert!(!path.is_top_level());
    }

    #[test]
    fn test_at_level() {
        let path = ActorPath::from("/acme/building/room/sensor");
        assert_eq!(path.at_level(0), path);
        assert_eq!(path.at_level(1), path.root());
        assert_eq!(path.at_level(2), ActorPath::from("/acme/building"));
        assert_eq!(path.at_level(3), path.parent());
        assert_eq!(path.at_level(4), path);
        assert_eq!(path.at_level(5), path);
    }

    #[test]
    fn test_add_path() {
        let path = ActorPath::from("/acme");
        let child = path.clone() / "child";
        println!("{}", child);
        assert!(path.is_parent_of(&child))
    }

    #[test]
    fn test_div_with_slashes() {
        let path = ActorPath::from("/acme");
        let child = path / "building/room";
        assert_eq!(child.level(), 3);
        assert_eq!(child.key(), "room");
    }

    #[test]
    fn test_serde_roundtrip() {
        let path = ActorPath::from("/acme/building/room");
        let json = serde_json::to_string(&path).unwrap();
        let decoded: ActorPath = serde_json::from_str(&json).unwrap();
        assert_eq!(path, decoded);
    }

    #[test]
    fn test_deserialize_rejects_invalid_segments() {
        for payload in [
            r#"[""]"#,
            r#"["a/b"]"#,
            r#"["with space"]"#,
            r#"["with.dot"]"#,
        ] {
            let result: Result<ActorPath, _> = serde_json::from_str(payload);
            assert!(
                result.is_err(),
                "payload {payload} must be rejected by deserialization"
            );
        }
    }

    #[test]
    fn test_deserialize_rejects_excessive_depth() {
        let segments: Vec<String> =
            (0..256).map(|i| format!("seg{i}")).collect();
        let payload = serde_json::to_string(&segments).unwrap();
        let result: Result<ActorPath, _> = serde_json::from_str(&payload);
        assert!(result.is_err(), "depth 256 must be rejected");
    }

    #[test]
    fn test_deserialize_accepts_valid_path() {
        let payload = r#"["user","a_b","child-1"]"#;
        let decoded: ActorPath = serde_json::from_str(payload).unwrap();
        assert_eq!(decoded.to_string(), "/user/a_b/child-1");
    }

    #[test]
    fn test_validate_segment_accepts_alphanumeric_dash_underscore() {
        assert!(ActorPath::validate_segment("valid").is_ok());
        assert!(ActorPath::validate_segment("valid-2").is_ok());
        assert!(ActorPath::validate_segment("valid_2").is_ok());
    }

    #[test]
    fn test_validate_segment_rejects_empty() {
        assert!(ActorPath::validate_segment("").is_err());
    }

    #[test]
    fn test_validate_segment_rejects_invalid_characters() {
        assert!(ActorPath::validate_segment("with space").is_err());
        assert!(ActorPath::validate_segment("with/slash").is_err());
        assert!(ActorPath::validate_segment("with.dot").is_err());
        assert!(ActorPath::validate_segment("with@symbol").is_err());
    }

    #[test]
    fn test_validate_rejects_excessive_depth() {
        let segments: Vec<String> =
            (0..=255).map(|i| format!("seg{i}")).collect();
        let path = ActorPath::from(segments.join("/").as_str());
        assert!(path.validate().is_err());
    }

    #[test]
    fn test_validate_accepts_max_depth() {
        let segments: Vec<String> =
            (0..255).map(|i| format!("seg{i}")).collect();
        let path = ActorPath::from(segments.join("/").as_str());
        assert!(path.validate().is_ok());
    }

    #[test]
    fn test_try_from_str_validates() {
        assert!(ActorPath::try_from_str("/a/b").is_ok());
        assert!(ActorPath::try_from_str("/a/b c").is_err());
    }

    #[test]
    fn parent_root_and_at_level_share_segment_storage() {
        let path = ActorPath::from("/user/a/b/c");
        let parent = path.parent();
        let root = path.root();
        let truncated = path.at_level(2);
        assert!(Arc::ptr_eq(&path.inner, &parent.inner));
        assert!(Arc::ptr_eq(&path.inner, &root.inner));
        assert!(Arc::ptr_eq(&path.inner, &truncated.inner));
        assert_eq!(parent.level(), 3);
        assert_eq!(root.level(), 1);
        assert_eq!(truncated.level(), 2);
        assert!(path.is_child_of(&parent));
        assert!(parent.is_parent_of(&path));
        assert!(path.is_descendant_of(&root));

        let child = path.clone() / "d";
        assert!(!Arc::ptr_eq(&path.inner, &child.inner));
        assert_eq!(child.level(), 5);
    }
}
