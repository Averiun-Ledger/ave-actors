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
        Some(
            cgroup_memory_limit_mb()
                .map_or(host_mb, |limit| limit.min(host_mb)),
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Reads the cgroup memory ceiling in megabytes, if any.
///
/// Checks cgroup v2 (`/sys/fs/cgroup/memory.max`, `"max"` means unlimited)
/// then v1 (`/sys/fs/cgroup/memory/memory.limit_in_bytes`, values near
/// `u64::MAX` mean unlimited). Returns `None` when unlimited or unreadable.
#[cfg(target_os = "linux")]
fn cgroup_v2_path() -> Option<String> {
    let raw = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    raw.lines().find_map(|line| {
        line.strip_prefix("0::").map(|path| path.trim().to_owned())
    })
}

#[cfg(target_os = "linux")]
fn cgroup_memory_limit_mb() -> Option<u64> {
    use std::fs;
    // Prefer the process's actual cgroup (which may be nested) over the
    // mount root, which only reflects the top-level limit.
    if let Some(path) = cgroup_v2_path() {
        let file = format!("/sys/fs/cgroup{path}/memory.max");
        if let Ok(raw) = fs::read_to_string(&file)
            && let Some(mb) = parse_cgroup_v2_max(&raw)
        {
            return Some(mb);
        }
    }
    if let Ok(raw) = fs::read_to_string("/sys/fs/cgroup/memory.max") {
        if let Some(mb) = parse_cgroup_v2_max(&raw) {
            return Some(mb);
        }
        // A present-but-unlimited v2 file means "no v2 limit", but a v1
        // limit could still apply in hybrid setups: keep looking.
        if raw.trim() == "max" {
            return parse_cgroup_v1_file();
        }
        return None;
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
    use std::fs;
    let raw = fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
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
        if let Some(quota) = cgroup_cpu_quota() {
            return available.min(quota).max(1);
        }
    }
    available.max(1)
}

/// Reads the cgroup v2 CPU quota (`cpu.max`: `"max 100000"` or
/// `"quota period"`) and converts it to whole cores.
#[cfg(target_os = "linux")]
fn cgroup_cpu_quota() -> Option<usize> {
    let path = cgroup_v2_path()?;
    let file = format!("/sys/fs/cgroup{path}/cpu.max");
    let raw = std::fs::read_to_string(file).ok()?;
    parse_cpu_max(&raw)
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
    Some(quota.div_ceil(period) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    #[test]
    fn test_resolve_spec_profile() {
        let spec =
            resolve_spec(Some(MachineSpec::Profile(MachineProfile::Small)))
                .expect("profile spec should resolve");
        assert_eq!(spec.ram_mb, 2048);
        assert_eq!(spec.cpu_cores, 2);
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
    fn test_parse_cpu_max() {
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2));
        assert_eq!(parse_cpu_max("150000 100000\n"), Some(2));
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("garbage"), None);
    }
}
