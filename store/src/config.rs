use std::fmt::Display;

use crate::Error;
use serde::{Deserialize, Serialize};

/// How to size the database backend.
///
/// - `Profile` — use a predefined instance type: implies fixed vCPU and RAM.
/// - `Custom`  — supply exact RAM (MB) and vCPU count manually.
/// - Absent (`None` in `Config`) — auto-detect from the running host.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "snake_case")]
pub enum MachineSpec {
    Profile(MachineProfile),
    Custom { ram_mb: u64, cpu_cores: usize },
}

/// Predefined instance profiles with fixed vCPU and RAM.
/// They only exist to provide convenient default values — the actual
/// DB tuning is derived from the resolved `ram_mb` and `cpu_cores`.
///
/// | Profile  | vCPU | RAM    |
/// |----------|------|--------|
/// | Nano     | 2    | 512 MB |
/// | Micro    | 2    | 1 GB   |
/// | Small    | 2    | 2 GB   |
/// | Medium   | 2    | 4 GB   |
/// | Large    | 2    | 8 GB   |
/// | XLarge   | 4    | 16 GB  |
/// | XXLarge  | 8    | 32 GB  |
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MachineProfile {
    Nano,
    Micro,
    Small,
    Medium,
    Large,
    XLarge,
    #[serde(rename = "2xlarge")]
    XXLarge,
}

impl MachineProfile {
    /// Canonical RAM for this profile in megabytes.
    pub const fn ram_mb(self) -> u64 {
        match self {
            Self::Nano => 512,
            Self::Micro => 1024,
            Self::Small => 2048,
            Self::Medium => 4096,
            Self::Large => 8192,
            Self::XLarge => 16384,
            Self::XXLarge => 32768,
        }
    }

    /// vCPU count for this profile.
    pub const fn cpu_cores(self) -> usize {
        match self {
            Self::Nano => 2,
            Self::Micro => 2,
            Self::Small => 2,
            Self::Medium => 2,
            Self::Large => 2,
            Self::XLarge => 4,
            Self::XXLarge => 8,
        }
    }
}

impl Display for MachineProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Nano => write!(f, "nano"),
            Self::Micro => write!(f, "micro"),
            Self::Small => write!(f, "small"),
            Self::Medium => write!(f, "medium"),
            Self::Large => write!(f, "large"),
            Self::XLarge => write!(f, "xlarge"),
            Self::XXLarge => write!(f, "2xlarge"),
        }
    }
}

/// Resolved machine parameters ready to be consumed by database backends.
/// Database tuning is computed directly from these two values.
#[derive(Debug)]
pub struct ResolvedSpec {
    pub ram_mb: u64,
    pub cpu_cores: usize,
}

/// Resolve the final DB sizing parameters from a [`MachineSpec`]:
///
/// - `Profile(p)` → use the profile's canonical RAM and vCPU.
/// - `Custom { ram_mb, cpu_cores }` → use the supplied values directly.
/// - `None` → auto-detect total RAM and available CPU cores from the host.
///
/// # Errors
///
/// Returns [`Error::InvalidConfiguration`] when a custom spec declares
/// `ram_mb == 0` or `cpu_cores == 0`.
pub fn resolve_spec(spec: Option<MachineSpec>) -> Result<ResolvedSpec, Error> {
    match spec {
        Some(MachineSpec::Profile(p)) => Ok(ResolvedSpec {
            ram_mb: p.ram_mb(),
            cpu_cores: p.cpu_cores(),
        }),
        Some(MachineSpec::Custom { ram_mb, cpu_cores }) => {
            const MAX_RAM_MB: u64 = 1_048_576; // 1 TiB
            const MAX_CPU_CORES: usize = 4096;
            if ram_mb > MAX_RAM_MB {
                return Err(Error::InvalidConfiguration {
                    component: "MachineSpec".to_owned(),
                    reason: format!(
                        "custom ram_mb {ram_mb} exceeds the maximum \
                         {MAX_RAM_MB}"
                    ),
                });
            }
            if cpu_cores > MAX_CPU_CORES {
                return Err(Error::InvalidConfiguration {
                    component: "MachineSpec".to_owned(),
                    reason: format!(
                        "custom cpu_cores {cpu_cores} exceeds the maximum \
                         {MAX_CPU_CORES}"
                    ),
                });
            }
            if ram_mb == 0 {
                return Err(Error::InvalidConfiguration {
                    component: "MachineSpec".to_owned(),
                    reason: "custom ram_mb must be >= 1".to_owned(),
                });
            }
            if cpu_cores == 0 {
                return Err(Error::InvalidConfiguration {
                    component: "MachineSpec".to_owned(),
                    reason: "custom cpu_cores must be >= 1".to_owned(),
                });
            }
            Ok(ResolvedSpec { ram_mb, cpu_cores })
        }
        None => Ok(ResolvedSpec {
            ram_mb: detect_total_memory_mb().unwrap_or(4096).max(1),
            cpu_cores: detect_cpu_cores().max(1),
        }),
    }
}

/// Reads total physical RAM from `/proc/meminfo` on Linux and returns it in megabytes.
///
/// Container-aware: when a cgroup memory limit (`memory.max` v2 or
/// `memory.limit_in_bytes` v1) is lower than the host value, the limit wins,
/// so pool/cache budgets do not over-commit inside containers.
///
/// Returns `None` on non-Linux platforms or if the file cannot be parsed.
pub(crate) fn detect_total_memory_mb() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        use std::fs;
        let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
        let mut host_mb = None;
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb_str = rest.split_whitespace().next()?;
                let kb: u64 = kb_str.parse().ok()?;
                host_mb = Some(kb / 1024);
                break;
            }
        }
        let host_mb = host_mb?;
        Some(cap_at_host(host_mb, cgroup_memory_limit_mb()))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Parses the unified cgroup v2 path from `/proc/self/cgroup`.
#[cfg(target_os = "linux")]
fn parse_cgroup_self_path(raw: &str) -> Option<String> {
    raw.lines().find_map(|line| {
        line.strip_prefix("0::").map(|path| path.trim().to_owned())
    })
}

/// Parses a v1 controller path from `/proc/self/cgroup`.
#[cfg(target_os = "linux")]
fn parse_cgroup_v1_path(raw: &str, controller: &str) -> Option<String> {
    raw.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let _id = fields.next()?;
        let controllers = fields.next()?;
        let path = fields.next()?;
        controllers
            .split(',')
            .any(|item| item == controller)
            .then(|| path.trim().to_owned())
    })
}

#[cfg(target_os = "linux")]
fn decode_mountinfo_field(field: &str) -> String {
    field
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

#[cfg(target_os = "linux")]
fn parse_mountinfo_line(line: &str, fstype: &str) -> Option<(String, String)> {
    let (left, right) = line.split_once(" - ")?;
    if right.split_whitespace().next()? != fstype {
        return None;
    }
    let fields: Vec<&str> = left.split_whitespace().collect();
    Some((
        decode_mountinfo_field(fields.get(3)?),
        decode_mountinfo_field(fields.get(4)?),
    ))
}

/// Parses the mount root and mount point for `fstype` from mountinfo.
#[cfg(target_os = "linux")]
fn parse_mountinfo(raw: &str, fstype: &str) -> Option<(String, String)> {
    raw.lines()
        .find_map(|line| parse_mountinfo_line(line, fstype))
}

/// Finds a v1 mount whose super options enable `controller`.
#[cfg(target_os = "linux")]
fn parse_cgroup_v1_mount(
    raw: &str,
    controller: &str,
) -> Option<(String, String)> {
    raw.lines().find_map(|line| {
        let (_, right) = line.split_once(" - ")?;
        let mut fields = right.split_whitespace();
        if fields.next()? != "cgroup" {
            return None;
        }
        let _source = fields.next();
        if !fields.next()?.split(',').any(|item| item == controller) {
            return None;
        }
        parse_mountinfo_line(line, "cgroup")
    })
}

#[cfg(target_os = "linux")]
fn cgroup_v2_mount() -> (String, String) {
    std::fs::read_to_string("/proc/self/mountinfo")
        .ok()
        .and_then(|raw| parse_mountinfo(&raw, "cgroup2"))
        .unwrap_or_else(|| ("/".to_owned(), "/sys/fs/cgroup".to_owned()))
}

#[cfg(target_os = "linux")]
fn cgroup_v1_mount(controller: &str) -> Option<(String, String)> {
    std::fs::read_to_string("/proc/self/mountinfo")
        .ok()
        .and_then(|raw| parse_cgroup_v1_mount(&raw, controller))
}

#[cfg(target_os = "linux")]
fn cgroup_v2_path() -> Option<String> {
    std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|raw| parse_cgroup_self_path(&raw))
}

#[cfg(target_os = "linux")]
fn cgroup_v1_path(controller: &str) -> Option<String> {
    std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|raw| parse_cgroup_v1_path(&raw, controller))
}

/// Narrows an optional effective limit with another optional limit.
#[cfg(target_os = "linux")]
fn min_optional(current: Option<u64>, next: Option<u64>) -> Option<u64> {
    match (current, next) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Applies a cgroup ceiling without exceeding the corresponding host resource.
#[cfg(target_os = "linux")]
fn cap_at_host<T: Ord + Copy>(host: T, cgroup: Option<T>) -> T {
    cgroup.map_or(host, |limit| limit.min(host))
}

/// Maps a process cgroup path into the mounted hierarchy.
///
/// A process path already relative to the mount root is accepted as-is. The
/// leading `/` must still be removed before joining because `Path::join`
/// replaces the mountpoint when its argument is absolute.
#[cfg(target_os = "linux")]
fn cgroup_process_path(
    mount_root: &str,
    mountpoint: &str,
    process_path: &str,
) -> std::path::PathBuf {
    use std::path::Path;
    let process_path = Path::new(process_path);
    let relative = process_path
        .strip_prefix(mount_root)
        .unwrap_or(process_path);
    let relative = relative.strip_prefix("/").unwrap_or(relative);
    Path::new(mountpoint).join(relative)
}

/// Reads a limit from the leaf cgroup and all its ancestors.
#[cfg(target_os = "linux")]
fn cgroup_chain_limit_with(
    mount_root: &str,
    mountpoint: &str,
    process_path: &str,
    mut read: impl FnMut(&std::path::Path) -> Option<u64>,
) -> Option<u64> {
    use std::path::PathBuf;
    let root = PathBuf::from(mountpoint);
    let mut current = cgroup_process_path(mount_root, mountpoint, process_path);
    let mut effective = None;
    loop {
        effective = min_optional(effective, read(&current));
        if current == root {
            break;
        }
        if !current.pop() || !current.starts_with(&root) {
            break;
        }
    }
    effective
}

/// Reads one controller limit file with an injectable file reader.
#[cfg(target_os = "linux")]
fn cgroup_chain_file_limit_with(
    mount_root: &str,
    mountpoint: &str,
    process_path: &str,
    file: &str,
    parse: impl Fn(&str) -> Option<u64>,
    mut read: impl FnMut(&std::path::Path) -> Option<String>,
) -> Option<u64> {
    cgroup_chain_limit_with(mount_root, mountpoint, process_path, |current| {
        let raw = read(&current.join(file))?;
        parse(&raw)
    })
}

/// Reads one controller limit file from the leaf and all its ancestors.
#[cfg(target_os = "linux")]
fn cgroup_chain_limit(
    mount_root: &str,
    mountpoint: &str,
    process_path: &str,
    file: &str,
    parse: impl Fn(&str) -> Option<u64>,
) -> Option<u64> {
    cgroup_chain_file_limit_with(
        mount_root,
        mountpoint,
        process_path,
        file,
        parse,
        |path| std::fs::read_to_string(path).ok(),
    )
}

/// Reads the cgroup memory ceiling in megabytes from v2 or v1, if any.
///
/// V2 limits are resolved from the process cgroup leaf through every ancestor
/// up to the cgroup2 mount, taking the smallest finite `memory.max`.
#[cfg(target_os = "linux")]
fn cgroup_memory_limit_mb() -> Option<u64> {
    if let Some(path) = cgroup_v2_path() {
        let (mount_root, mountpoint) = cgroup_v2_mount();
        let limit = cgroup_chain_limit(
            &mount_root,
            &mountpoint,
            &path,
            "memory.max",
            parse_cgroup_v2_max,
        );
        if limit.is_some() {
            return limit;
        }
    }
    parse_cgroup_v1_file()
}

/// Parses cgroup v2 `memory.max` content (`"max"` or bytes) to megabytes.
#[cfg(target_os = "linux")]
fn parse_cgroup_v2_max(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if raw == "max" {
        return None;
    }
    raw.parse::<u64>()
        .ok()
        .map(|bytes| (bytes / 1024 / 1024).max(1))
}

/// Reads and parses the cgroup v1 limit file, if it carries a sane value.
#[cfg(target_os = "linux")]
fn parse_cgroup_v1_file() -> Option<u64> {
    if let Some(path) = cgroup_v1_path("memory")
        && let Some((mount_root, mountpoint)) = cgroup_v1_mount("memory")
    {
        return cgroup_chain_limit(
            &mount_root,
            &mountpoint,
            &path,
            "memory.limit_in_bytes",
            parse_cgroup_v1_limit,
        );
    }
    let raw =
        std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
            .ok()?;
    parse_cgroup_v1_limit(&raw)
}

/// Parses cgroup v1 `memory.limit_in_bytes` content to megabytes.
///
/// Values at or above 2^60 mean "unlimited" (v1 reports page-aligned values
/// near 2^63 on unlimited hosts); no real limit is that large.
#[cfg(target_os = "linux")]
fn parse_cgroup_v1_limit(raw: &str) -> Option<u64> {
    let bytes = raw.trim().parse::<u64>().ok()?;
    if bytes >= 1 << 60 {
        return None;
    }
    Some((bytes / 1024 / 1024).max(1))
}

/// Returns the number of logical CPU cores available to the process.
///
/// Falls back to `1` if the value cannot be determined.
pub(crate) fn detect_cpu_cores() -> usize {
    let available = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    #[cfg(target_os = "linux")]
    {
        cap_at_host(available, cgroup_cpu_quota()).max(1)
    }
    #[cfg(not(target_os = "linux"))]
    {
        available.max(1)
    }
}

/// Reads the cgroup v2 CPU quota (`cpu.max`: `"max 100000"` or
/// `"quota period"`) and converts it to whole cores.
#[cfg(target_os = "linux")]
fn cgroup_cpu_quota() -> Option<usize> {
    if let Some(path) = cgroup_v2_path() {
        let (mount_root, mountpoint) = cgroup_v2_mount();
        if let Some(limit) = cgroup_chain_limit(
            &mount_root,
            &mountpoint,
            &path,
            "cpu.max",
            |raw| parse_cpu_max(raw).map(|cores| cores as u64),
        ) {
            return usize::try_from(limit).ok();
        }
    }
    if let Some(path) = cgroup_v1_path("cpu")
        && let Some((mount_root, mountpoint)) = cgroup_v1_mount("cpu")
    {
        let limit = cgroup_chain_limit_with(
            &mount_root,
            &mountpoint,
            &path,
            |current| {
                let quota =
                    std::fs::read_to_string(current.join("cpu.cfs_quota_us"))
                        .ok()?;
                let period =
                    std::fs::read_to_string(current.join("cpu.cfs_period_us"))
                        .ok()?;
                parse_cgroup_v1_cpu(&quota, &period)
            },
        );
        return limit.and_then(|value| usize::try_from(value).ok());
    }
    let quota =
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").ok()?;
    let period =
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us").ok()?;
    let limit = parse_cgroup_v1_cpu(&quota, &period)?;
    usize::try_from(limit).ok()
}

#[cfg(target_os = "linux")]
fn parse_cgroup_v1_cpu(quota: &str, period: &str) -> Option<u64> {
    let quota = quota.trim().parse::<i64>().ok()?;
    let period = period.trim().parse::<i64>().ok()?;
    if quota <= 0 || period <= 0 {
        return None;
    }
    Some((quota as u64).div_ceil(period as u64))
}

#[cfg(target_os = "linux")]
fn parse_cpu_max(raw: &str) -> Option<usize> {
    let mut parts = raw.split_whitespace();
    let quota = parts.next()?;
    if quota == "max" {
        return None;
    }
    let quota: u64 = quota.parse().ok()?;
    let period: u64 = parts.next()?.parse().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    usize::try_from(quota.div_ceil(period)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    #[cfg(target_os = "linux")]
    fn read_fixture_file(
        files: &[(&str, &str)],
        path: &std::path::Path,
    ) -> Option<String> {
        let path = path.to_str()?;
        files.iter().find_map(|(candidate, contents)| {
            (*candidate == path).then(|| (*contents).to_owned())
        })
    }

    #[test]
    fn test_resolve_spec_profile() {
        let spec =
            resolve_spec(Some(MachineSpec::Profile(MachineProfile::Small)))
                .expect("profile spec should resolve");
        assert_eq!(spec.ram_mb, 2048);
        assert_eq!(spec.cpu_cores, 2);
    }

    #[test]
    fn test_machine_profiles_ram_cpu_and_display() {
        for (profile, ram_mb, cpu_cores, name) in [
            (MachineProfile::Nano, 512, 2, "nano"),
            (MachineProfile::Micro, 1024, 2, "micro"),
            (MachineProfile::Small, 2048, 2, "small"),
            (MachineProfile::Medium, 4096, 2, "medium"),
            (MachineProfile::Large, 8192, 2, "large"),
            (MachineProfile::XLarge, 16384, 4, "xlarge"),
            (MachineProfile::XXLarge, 32768, 8, "2xlarge"),
        ] {
            assert_eq!(profile.ram_mb(), ram_mb);
            assert_eq!(profile.cpu_cores(), cpu_cores);
            assert_eq!(profile.to_string(), name);
        }
    }

    #[test]
    fn test_resolve_spec_custom() {
        let spec = resolve_spec(Some(MachineSpec::Custom {
            ram_mb: 1024,
            cpu_cores: 4,
        }))
        .expect("custom spec should resolve");
        assert_eq!(spec.ram_mb, 1024);
        assert_eq!(spec.cpu_cores, 4);
    }

    #[test]
    fn test_resolve_spec_none() {
        let spec =
            resolve_spec(None).expect("auto-detected spec should resolve");
        assert!(spec.ram_mb > 0);
        assert!(spec.cpu_cores > 0);
    }

    #[test]
    fn test_resolve_spec_custom_ram_zero_fails() {
        let err = resolve_spec(Some(MachineSpec::Custom {
            ram_mb: 0,
            cpu_cores: 2,
        }))
        .expect_err("ram_mb == 0 should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "MachineSpec")
        );
    }

    #[test]
    fn test_resolve_spec_custom_cpu_zero_fails() {
        let err = resolve_spec(Some(MachineSpec::Custom {
            ram_mb: 1024,
            cpu_cores: 0,
        }))
        .expect_err("cpu_cores == 0 should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "MachineSpec")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_parse_cgroup_v2_max() {
        assert_eq!(parse_cgroup_v2_max("max\n"), None);
        assert_eq!(
            parse_cgroup_v2_max("1073741824\n"),
            Some(1024),
            "1 GiB in bytes"
        );
        assert_eq!(parse_cgroup_v2_max("not-a-number"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_parse_cgroup_v1_limit() {
        assert_eq!(
            parse_cgroup_v1_limit("536870912\n"),
            Some(512),
            "512 MiB in bytes"
        );
        // v1 reports ~2^63 on unlimited hosts: must not be trusted.
        assert_eq!(parse_cgroup_v1_limit("9223372036854771712\n"), None);
        assert_eq!(parse_cgroup_v1_limit("garbage"), None);
    }
    #[test]
    fn test_resolve_spec_rejects_unbounded_values() {
        for spec in [
            MachineSpec::Custom {
                ram_mb: u64::MAX,
                cpu_cores: 2,
            },
            MachineSpec::Custom {
                ram_mb: 1024,
                cpu_cores: usize::MAX,
            },
        ] {
            assert!(matches!(
                resolve_spec(Some(spec)),
                Err(Error::InvalidConfiguration { .. })
            ));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_tiny_cgroup_limit_is_at_least_one_mb() {
        assert_eq!(parse_cgroup_v2_max("1\n"), Some(1));
        assert_eq!(parse_cgroup_v1_limit("1\n"), Some(1));
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn test_parse_cgroup_self_path() {
        assert_eq!(
            parse_cgroup_self_path("2:cpu:/system\n0::/docker/abc\n"),
            Some("/docker/abc".to_owned())
        );
        assert_eq!(parse_cgroup_self_path("1:name=systemd:/x\n"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_parse_mountinfo_cgroup2() {
        let raw = "36 1 0:32 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw\n";
        assert_eq!(
            parse_mountinfo(raw, "cgroup2"),
            Some(("/".to_owned(), "/sys/fs/cgroup".to_owned()))
        );
        assert_eq!(parse_mountinfo("garbage\n", "cgroup2"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_mountinfo_field_escapes() {
        assert_eq!(
            decode_mountinfo_field(r"/cgroup\040a\011b\012c\134d"),
            "/cgroup a\tb\nc\\d"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_mount_root_is_removed_before_joining_mountpoint() {
        let raw =
            "36 1 0:32 /docker/abc /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n";
        let (root, mountpoint) = parse_mountinfo(raw, "cgroup2").unwrap();
        assert_eq!(root, "/docker/abc");
        assert_eq!(
            cgroup_process_path(&root, &mountpoint, "/docker/abc/team/leaf"),
            std::path::PathBuf::from("/sys/fs/cgroup/team/leaf")
        );
        assert_eq!(
            cgroup_process_path(&root, &mountpoint, "/team/leaf"),
            std::path::PathBuf::from("/sys/fs/cgroup/team/leaf")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_limited_parent_wins_across_mount_root() {
        let limit = cgroup_chain_limit_with(
            "/docker/abc",
            "/cg",
            "/docker/abc/team/leaf",
            |path| {
                let raw = match path.to_str().unwrap() {
                    "/cg/team/leaf" => "max",
                    "/cg/team" => "536870912",
                    "/cg" => "1073741824",
                    _ => return None,
                };
                parse_cgroup_v2_max(raw)
            },
        );
        assert_eq!(limit, Some(512));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_v1_limited_parent_wins_with_relative_process_path() {
        let files = [
            ("/cg/team/leaf/memory.limit_in_bytes", "9223372036854771712"),
            ("/cg/team/memory.limit_in_bytes", "805306368"),
            ("/cg/memory.limit_in_bytes", "1073741824"),
        ];
        let limit = cgroup_chain_file_limit_with(
            "/docker/abc",
            "/cg",
            "/team/leaf",
            "memory.limit_in_bytes",
            parse_cgroup_v1_limit,
            |path| read_fixture_file(&files, path),
        );
        assert_eq!(limit, Some(768));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_cpu_quota_is_inherited_from_parent() {
        let limit = cgroup_chain_limit_with("/", "/cg", "/team/leaf", |path| {
            let raw = match path.to_str().unwrap() {
                "/cg/team/leaf" => "max 100000",
                "/cg/team" => "150000 100000",
                "/cg" => "max 100000",
                _ => return None,
            };
            parse_cpu_max(raw).map(|cores| cores as u64)
        });
        assert_eq!(limit, Some(2));

        let v1_limit =
            cgroup_chain_limit_with("/", "/cg", "/team/leaf", |path| {
                let (quota, period) = match path.to_str().unwrap() {
                    "/cg/team/leaf" => ("-1", "100000"),
                    "/cg/team" => ("150000", "100000"),
                    "/cg" => ("-1", "100000"),
                    _ => return None,
                };
                parse_cgroup_v1_cpu(quota, period)
            });
        assert_eq!(v1_limit, Some(2));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_v1_cpu_quota_and_period_are_paired_per_ancestor() {
        let files = [
            ("/cg/team/leaf/cpu.cfs_quota_us", "100000"),
            ("/cg/team/cpu.cfs_quota_us", "300000"),
            ("/cg/team/cpu.cfs_period_us", "200000"),
            ("/cg/cpu.cfs_quota_us", "250000"),
            ("/cg/cpu.cfs_period_us", "100000"),
        ];
        let limit = cgroup_chain_limit_with("/", "/cg", "/team/leaf", |path| {
            let quota =
                read_fixture_file(&files, &path.join("cpu.cfs_quota_us"))?;
            let period =
                read_fixture_file(&files, &path.join("cpu.cfs_period_us"))?;
            parse_cgroup_v1_cpu(&quota, &period)
        });
        assert_eq!(limit, Some(2));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_v1_controller_mount_and_path() {
        let mounts = concat!(
            "30 1 0:26 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
            "31 1 0:27 /docker/abc /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu,cpuacct\n"
        );
        assert_eq!(
            parse_cgroup_v1_mount(mounts, "cpu"),
            Some(("/docker/abc".to_owned(), "/sys/fs/cgroup/cpu".to_owned()))
        );
        let cgroups = "2:cpu,cpuacct:/docker/abc/leaf\n3:memory:/leaf\n";
        assert_eq!(
            parse_cgroup_v1_path(cgroups, "cpu"),
            Some("/docker/abc/leaf".to_owned())
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_hybrid_v2_memory_and_v1_cpu_resolution() {
        let cgroups = concat!(
            "9:memory:/v1/memory/team/leaf\n",
            "8:cpu,cpuacct:/v1/cpu/team/leaf\n",
            "0::/v2/unified/team/leaf\n",
        );
        let mounts = concat!(
            "22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n",
            "36 22 0:32 /v2/unified /sys/fs/cgroup ",
            "rw,nosuid,nodev,noexec,relatime shared:23 - cgroup2 cgroup2 ",
            "rw,nsdelegate\n",
            "37 22 0:33 /v1/cpu /sys/fs/cgroup/cpu ",
            "rw,nosuid,nodev,noexec,relatime shared:24 - cgroup cgroup ",
            "rw,cpu,cpuacct\n",
            "38 22 0:34 /v1/memory /sys/fs/cgroup/memory ",
            "rw,nosuid,nodev,noexec,relatime shared:25 - cgroup cgroup ",
            "rw,memory\n",
        );
        let memory_files = [
            ("/sys/fs/cgroup/team/leaf/memory.max", "max"),
            ("/sys/fs/cgroup/team/memory.max", "3221225472"),
            ("/sys/fs/cgroup/memory.max", "max"),
        ];
        let cpu_files = [
            ("/sys/fs/cgroup/cpu/team/leaf/cpu.cfs_quota_us", "-1"),
            ("/sys/fs/cgroup/cpu/team/leaf/cpu.cfs_period_us", "100000"),
            ("/sys/fs/cgroup/cpu/team/cpu.cfs_quota_us", "250000"),
            ("/sys/fs/cgroup/cpu/team/cpu.cfs_period_us", "100000"),
            ("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", "-1"),
            ("/sys/fs/cgroup/cpu/cpu.cfs_period_us", "100000"),
        ];

        let (memory_root, memory_mount) = parse_mountinfo(mounts, "cgroup2")
            .expect("v2 mount fixture should parse");
        let memory_path = parse_cgroup_self_path(cgroups)
            .expect("v2 process path fixture should parse");
        let memory = cgroup_chain_file_limit_with(
            &memory_root,
            &memory_mount,
            &memory_path,
            "memory.max",
            parse_cgroup_v2_max,
            |path| read_fixture_file(&memory_files, path),
        );

        let (cpu_root, cpu_mount) = parse_cgroup_v1_mount(mounts, "cpu")
            .expect("v1 CPU mount fixture should parse");
        let cpu_path = parse_cgroup_v1_path(cgroups, "cpu")
            .expect("v1 CPU process path fixture should parse");
        let cpu =
            cgroup_chain_limit_with(&cpu_root, &cpu_mount, &cpu_path, |path| {
                let quota = read_fixture_file(
                    &cpu_files,
                    &path.join("cpu.cfs_quota_us"),
                )?;
                let period = read_fixture_file(
                    &cpu_files,
                    &path.join("cpu.cfs_period_us"),
                )?;
                parse_cgroup_v1_cpu(&quota, &period)
            });
        let cpu = cpu.and_then(|value| usize::try_from(value).ok());

        let spec = ResolvedSpec {
            ram_mb: cap_at_host(8192, memory),
            cpu_cores: cap_at_host(4, cpu),
        };
        assert_eq!((spec.ram_mb, spec.cpu_cores), (3072, 3));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_cgroup_limits_below_and_above_host_are_capped() {
        assert_eq!(cap_at_host(1024_u64, Some(512)), 512);
        assert_eq!(cap_at_host(1024_u64, Some(4096)), 1024);
        assert_eq!(cap_at_host(1024_u64, None), 1024);
        assert_eq!(cap_at_host(8_usize, Some(2)), 2);
        assert_eq!(cap_at_host(2_usize, Some(8)), 2);
        assert_eq!(cap_at_host(8_usize, None), 8);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_min_optional_effective_limit() {
        assert_eq!(min_optional(None, None), None);
        assert_eq!(min_optional(Some(10), None), Some(10));
        assert_eq!(min_optional(None, Some(5)), Some(5));
        assert_eq!(min_optional(Some(10), Some(5)), Some(5));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_parse_cpu_max() {
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2));
        assert_eq!(parse_cpu_max("150000 100000\n"), Some(2));
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("garbage"), None);
    }
}
