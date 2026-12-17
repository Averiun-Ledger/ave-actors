//! Named registry lookups and path-pattern actor selection.
//!
//! [`SystemRef::register_name`] binds an operator-chosen name to a live
//! actor path; [`ActorSelection`] resolves names or path patterns lazily on
//! every send, so callers never hold stale [`ActorRef`]s across restarts.
//! Re-register the same name in `pre_start` and selections keep working.

use crate::{
    Actor, ActorPath, ActorRef, Error, Handler, SystemRef,
    actor::validate_timeout,
};
use std::sync::Arc;
use std::time::Duration;

const FANOUT_LIMIT: usize = 16;
const DEFAULT_TELL_TIMEOUT: Duration = Duration::from_secs(5);

/// A compiled path pattern: one compiled segment per non-empty `/` piece.
///
/// Compilation happens once per [`ActorSelection`]; the matcher itself never
/// allocates. Segment text is owned so a selection does not borrow the
/// original pattern string.
#[derive(Clone, Debug)]
pub struct CompiledPattern {
    segments: Vec<CompiledSegment>,
}

#[derive(Clone, Debug)]
enum CompiledSegment {
    Literal(Box<str>),
    Glob {
        prefix: Option<Box<str>>,
        middle: Vec<Box<str>>,
        suffix: Option<Box<str>>,
    },
}

impl CompiledPattern {
    pub(crate) fn compile(pattern: &str) -> Self {
        Self {
            segments: pattern
                .split('/')
                .filter(|segment| !segment.is_empty())
                .map(CompiledSegment::compile)
                .collect(),
        }
    }

    pub(crate) fn matches(&self, path: &ActorPath) -> bool {
        let value_segments = path.segments();
        if self.segments.len() != value_segments.len() {
            return false;
        }
        self.segments
            .iter()
            .zip(value_segments.iter())
            .all(|(pattern, value)| pattern.matches(value.as_ref()))
    }
}

impl CompiledSegment {
    fn compile(pattern: &str) -> Self {
        if !pattern.contains('*') {
            return Self::Literal(pattern.into());
        }
        let mut parts = pattern.split('*');
        let prefix = if pattern.starts_with('*') {
            None
        } else {
            parts.next().map(Into::into)
        };
        let mut middle: Vec<Box<str>> = parts
            .filter(|part| !part.is_empty())
            .map(Into::into)
            .collect();
        // With an anchored end the final part must reach the end of the
        // value, so it is matched with `ends_with` instead of `find`.
        let suffix = if pattern.ends_with('*') {
            None
        } else {
            middle.pop()
        };
        Self::Glob {
            prefix,
            middle,
            suffix,
        }
    }

    fn matches(&self, value: &str) -> bool {
        match self {
            Self::Literal(literal) => literal.as_ref() == value,
            Self::Glob {
                prefix,
                middle,
                suffix,
            } => {
                let mut rest = value;
                if let Some(prefix) = prefix {
                    let Some(remaining) = rest.strip_prefix(prefix.as_ref())
                    else {
                        return false;
                    };
                    rest = remaining;
                }
                for part in middle {
                    let Some(position) = rest.find(part.as_ref()) else {
                        return false;
                    };
                    rest = &rest[position + part.len()..];
                }
                suffix
                    .as_ref()
                    .is_none_or(|suffix| rest.ends_with(suffix.as_ref()))
            }
        }
    }
}

/// Matches an actor path against a `/`-separated glob pattern.
///
/// Empty pattern segments are ignored and the remaining segment count must
/// equal the path's segment count. Within one segment, `*` matches any
/// possibly empty substring; a bare `*` therefore matches the whole segment.
///
/// This helper compiles `pattern` on every call. Reuse an [`ActorSelection`]
/// when the same pattern is evaluated repeatedly.
///
/// # Examples
///
/// ```
/// use ave_actors_actor::{ActorPath, path_matches};
///
/// assert!(path_matches(
///     "/user/worker-*",
///     &ActorPath::from("/user/worker-1"),
/// ));
/// assert!(!path_matches(
///     "/user/*",
///     &ActorPath::from("/user/worker-1/extra"),
/// ));
/// ```
pub fn path_matches(pattern: &str, path: &ActorPath) -> bool {
    CompiledPattern::compile(pattern).matches(path)
}

/// A lazily-resolved set of actors: either one registry name or all paths
/// matching a pattern.
///
/// Resolution happens on every send through the live registry, so restarts
/// (which re-register names) are transparent to callers.
#[derive(Clone)]
pub struct ActorSelection {
    system: SystemRef,
    target: SelectionTarget,
}

#[derive(Clone, Debug)]
enum SelectionTarget {
    Name(String),
    Pattern(Arc<CompiledPattern>),
}

impl ActorSelection {
    pub(crate) const fn by_name(system: SystemRef, name: String) -> Self {
        Self {
            system,
            target: SelectionTarget::Name(name),
        }
    }

    pub(crate) fn by_pattern(system: SystemRef, pattern: String) -> Self {
        Self {
            system,
            target: SelectionTarget::Pattern(Arc::new(
                CompiledPattern::compile(&pattern),
            )),
        }
    }

    /// Resolves the selection to live typed actor references right now.
    ///
    /// Stale registry entries are pruned; actors of another type are
    /// skipped silently.
    pub async fn resolve<A>(&self) -> Vec<ActorRef<A>>
    where
        A: Actor + Handler<A>,
    {
        let paths = match &self.target {
            SelectionTarget::Name(name) => {
                self.system.resolve_name(name).into_iter().collect()
            }
            SelectionTarget::Pattern(pattern) => {
                self.system.matching_paths(pattern)
            }
        };
        let mut refs = Vec::new();
        for path in paths {
            if let Ok(actor_ref) = self.system.get_actor::<A>(&path).await {
                refs.push(actor_ref);
            }
        }
        refs
    }

    /// Sends `message` to every resolved actor (fire-and-forget).
    ///
    /// All destinations are attempted even when an earlier one fails. The
    /// returned [`Error::PartialDelivery`] lists the paths that accepted the
    /// message and those that rejected it, so the caller can retry only the
    /// failed subset instead of duplicating the whole broadcast.
    ///
    /// Returns [`Error::NotFound`] when nothing matches: unlike a direct
    /// `tell`, silence here would mean the message went nowhere.
    pub async fn tell<A>(&self, message: A::Message) -> Result<(), Error>
    where
        A: Actor + Handler<A>,
    {
        self.tell_timeout::<A>(message, DEFAULT_TELL_TIMEOUT).await
    }

    /// Like [`tell`](Self::tell), with a per-destination timeout.
    ///
    /// Destinations are attempted concurrently with a bounded fanout. A slow
    /// or blocked destination cannot prevent the remaining actors from being
    /// attempted; the returned [`Error::PartialDelivery`] lists successes,
    /// failures and timeouts deterministically by path.
    pub async fn tell_timeout<A>(
        &self,
        message: A::Message,
        timeout: Duration,
    ) -> Result<(), Error>
    where
        A: Actor + Handler<A>,
    {
        validate_timeout("Selection::tell_timeout", timeout)?;
        let refs = self.resolve::<A>().await;
        if refs.is_empty() {
            return Err(Error::NotFound {
                path: ActorPath::from("/"),
            });
        }

        let mut pending = refs.into_iter();
        let mut set = tokio::task::JoinSet::new();
        let mut delivered = Vec::new();
        let mut failed = Vec::new();

        loop {
            while set.len() < FANOUT_LIMIT {
                let Some(actor_ref) = pending.next() else {
                    break;
                };
                let message = message.clone();
                set.spawn(async move {
                    let path = actor_ref.path();
                    match tokio::time::timeout(timeout, actor_ref.tell(message))
                        .await
                    {
                        Ok(Ok(())) => Ok(path),
                        Ok(Err(error)) => Err((path, error.to_string())),
                        Err(_) => Err((
                            path,
                            Error::Timeout { duration: timeout }.to_string(),
                        )),
                    }
                });
            }

            let Some(outcome) = set.join_next().await else {
                break;
            };
            match outcome {
                Ok(Ok(path)) => delivered.push(path),
                Ok(Err(failure)) => failed.push(failure),
                Err(join_error) => failed.push((
                    ActorPath::from("/"),
                    format!("selection task failed: {join_error}"),
                )),
            }
        }

        delivered.sort();
        failed.sort_by(|a, b| a.0.cmp(&b.0));
        if failed.is_empty() {
            Ok(())
        } else {
            Err(Error::PartialDelivery { delivered, failed })
        }
    }

    /// Sends `message` and waits for a response. Requires exactly one
    /// match: zero matches is [`Error::NotFound`], several is a
    /// [`Error::Functional`] ambiguity error since replies cannot be
    /// attributed.
    pub async fn ask<A>(
        &self,
        message: A::Message,
    ) -> Result<A::Response, Error>
    where
        A: Actor + Handler<A>,
    {
        let mut refs = self.resolve::<A>().await;
        if refs.is_empty() {
            return Err(Error::NotFound {
                path: ActorPath::from("/"),
            });
        }
        if refs.len() > 1 {
            return Err(Error::Functional {
                description: "multiple actors matched selection".to_owned(),
            });
        }
        refs.pop().expect("exactly one match").ask(message).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Parser used before precompilation, kept only as a test oracle.
    fn reference_segment_matches(pattern: &str, value: &str) -> bool {
        if !pattern.contains('*') {
            return pattern == value;
        }
        let mut parts = pattern.split('*');
        let mut rest = value;
        if !pattern.starts_with('*') {
            let first = parts.next().unwrap_or("");
            match rest.strip_prefix(first) {
                Some(remaining) => rest = remaining,
                None => return false,
            }
        }
        let mut middle: Vec<&str> =
            parts.filter(|part| !part.is_empty()).collect();
        let last = if pattern.ends_with('*') {
            None
        } else {
            middle.pop()
        };
        for part in &middle {
            match rest.find(part) {
                Some(pos) => rest = &rest[pos + part.len()..],
                None => return false,
            }
        }
        last.is_none_or(|suffix| rest.ends_with(suffix))
    }

    /// Path parser used before precompilation, kept only as a test oracle.
    fn reference_path_matches(pattern: &str, path: &ActorPath) -> bool {
        let pattern_segments: Vec<&str> =
            pattern.split('/').filter(|s| !s.is_empty()).collect();
        let value_segments = path.segments();
        if pattern_segments.len() != value_segments.len() {
            return false;
        }
        pattern_segments
            .iter()
            .zip(value_segments.iter())
            .all(|(pat, val)| reference_segment_matches(pat, val.as_ref()))
    }

    fn compiled_segment(pattern: &str, value: &str) -> bool {
        let compiled = CompiledSegment::compile(pattern).matches(value);
        let reference = reference_segment_matches(pattern, value);
        assert_eq!(
            compiled, reference,
            "segment mismatch for pattern {pattern:?} and value {value:?}"
        );
        compiled
    }

    fn assert_path(pattern: &str, path: &str) {
        let path = ActorPath::from(path);
        let compiled = CompiledPattern::compile(pattern).matches(&path);
        let wrapper = path_matches(pattern, &path);
        let reference = reference_path_matches(pattern, &path);
        assert_eq!(
            compiled, reference,
            "path mismatch for pattern {pattern:?} and path {path:?}"
        );
        assert_eq!(
            wrapper, reference,
            "public wrapper diverged for {pattern:?} and {path:?}"
        );
    }

    fn generated(
        prefixes: &[&str],
        alphabet: &[&str],
        max_len: usize,
    ) -> Vec<String> {
        let mut result = prefixes
            .iter()
            .map(|prefix| (*prefix).to_owned())
            .collect::<Vec<_>>();
        let mut frontier = result.clone();
        for _ in 0..max_len {
            let mut next = Vec::new();
            for base in &frontier {
                for symbol in alphabet {
                    next.push(format!("{base}{symbol}"));
                }
            }
            result.extend(next.iter().cloned());
            frontier = next;
        }
        result
    }

    #[test]
    fn test_segment_matches_exact() {
        assert!(compiled_segment("pagos", "pagos"));
        assert!(!compiled_segment("pagos", "pagos-1"));
        assert!(!compiled_segment("pagos-1", "pagos"));
    }

    #[test]
    fn test_segment_matches_wildcards() {
        assert!(compiled_segment("*", "anything"));
        assert!(compiled_segment("*", ""));
        assert!(compiled_segment("pagos-*", "pagos-1"));
        assert!(!compiled_segment("pagos-*", "x-pagos-1"));
        assert!(!compiled_segment("pagos-*", "pagos"));
        assert!(compiled_segment("*-worker", "a-worker"));
        assert!(!compiled_segment("*-worker", "a-worker-x"));
        assert!(compiled_segment("*mid*", "amidb"));
        assert!(!compiled_segment("*mid*", "adb"));
        assert!(compiled_segment("a*b*c", "axbyc"));
        assert!(!compiled_segment("a*b*c", "axby"));
        assert!(compiled_segment("**", ""));
        assert!(compiled_segment("**", "a"));
        assert!(compiled_segment("a**b", "ab"));
        assert!(compiled_segment("é*", "é-1"));
        assert!(compiled_segment("*💸", "x💸"));
        assert!(!compiled_segment("a*b", "abx"));
    }

    #[test]
    fn test_segment_exhaustive_equivalence() {
        let patterns = generated(&[""], &["a", "*"], 5);
        let values = generated(&[""], &["a", "b", "*"], 4);
        for pattern in &patterns {
            for value in &values {
                let compiled = CompiledSegment::compile(pattern).matches(value);
                let reference = reference_segment_matches(pattern, value);
                assert_eq!(
                    compiled, reference,
                    "pattern {pattern:?} value {value:?}"
                );
            }
        }
        for (pattern, value) in [
            ("", ""),
            ("", "a"),
            ("*", ""),
            ("***", ""),
            ("a*", "a"),
            ("*a", "a"),
            ("a**b", "ab"),
            ("é*", "éé"),
            ("*é*", "aé"),
            ("💸*💸", "💸"),
        ] {
            assert_eq!(
                CompiledSegment::compile(pattern).matches(value),
                reference_segment_matches(pattern, value),
                "explicit pattern {pattern:?} value {value:?}"
            );
        }
    }

    #[test]
    fn test_path_matches_segments() {
        assert!(path_matches(
            "/user/pagos-*",
            &ActorPath::from("/user/pagos-1")
        ));
        assert!(!path_matches(
            "/user/pagos-*",
            &ActorPath::from("/user/other/pagos-1")
        ));
        assert!(!path_matches("/user/*", &ActorPath::from("/user")));
        assert!(path_matches("/*/*", &ActorPath::from("/user/a")));
    }

    #[test]
    fn test_path_exhaustive_equivalence() {
        let patterns = [
            "",
            "/",
            "//",
            "user",
            "/user",
            "user/worker-1",
            "*",
            "**",
            "/*",
            "/**",
            "/user/*",
            "/user/**",
            "/user/pagos-*",
            "//user//pagos-*//",
            "/user/*mid*",
            "/user/*-worker",
            "/user/a*b*c",
            "/user/é*",
            "/user/💸-*",
            "/user/worker-1/extra",
            "/user/worker-1/",
            "/user///worker-1",
        ];
        let paths = [
            "",
            "/",
            "//",
            "user",
            "/user",
            "/user/worker-1",
            "/user/worker-2",
            "/user/worker",
            "/user/a/b",
            "/user/xmidy",
            "/user/abc",
            "/user/é-1",
            "/user/💸-1",
            "/user/a/b/c",
            "/user/worker-1/extra",
            "/user//worker-1",
        ];
        for pattern in patterns {
            for path in paths {
                assert_path(pattern, path);
            }
        }

        let deep = format!("/user/{}", vec!["a"; 16].join("/"));
        for pattern in ["/user/*", "/user/**", "/user/a/*", "/*/*"] {
            assert_path(pattern, &deep);
        }
        let four = "/user/a/b/c";
        for pattern in ["/user/*/*/*", "/user/a/*/*", "/user/*/b/c"] {
            assert_path(pattern, four);
        }
    }
}
