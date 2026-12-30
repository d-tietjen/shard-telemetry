use super::{LokiApiError, WriterPlacement};

const MAX_OWNERS: usize = 64;

// CPU labels can be sparse, and logical CPU zero need not be permitted.
// The first *hardware* sibling identifies the core even when that sibling
// is outside this process's allowed mask.
#[derive(Debug, Clone, Copy)]
struct Cpu {
    id: usize,
    core: Option<usize>,
}

pub(super) fn select(
    placement: &WriterPlacement,
    shards: Option<usize>,
) -> Result<Box<[Option<usize>]>, LokiApiError> {
    choose(placement, shards, &permitted())
}

fn choose(
    placement: &WriterPlacement,
    shards: Option<usize>,
    permitted: &[Cpu],
) -> Result<Box<[Option<usize>]>, LokiApiError> {
    let ceiling = match placement {
        WriterPlacement::Automatic { max_cores } => *max_cores,
        WriterPlacement::Explicit(ids) => ids.len(),
    };
    if !(1..=MAX_OWNERS).contains(&ceiling) || shards.is_some_and(|n| n == 0 || n > ceiling) {
        return Err(LokiApiError::configuration(
            "writer needs 1..=64 cores and enough owners for the configured shards",
        ));
    }
    let mut selected: Vec<Cpu> = Vec::with_capacity(ceiling);
    let distinct = |entries: &[Cpu], cpu: Cpu| {
        entries.iter().all(|used| {
            used.id != cpu.id && used.core.is_some() && cpu.core.is_some() && used.core != cpu.core
        })
    };
    match placement {
        WriterPlacement::Automatic { .. } => {
            for &cpu in permitted {
                if distinct(&selected, cpu) {
                    selected.push(cpu);
                    if selected.len() == shards.unwrap_or(ceiling) {
                        break;
                    }
                }
            }
            if selected.is_empty() && shards.unwrap_or(1) == 1 {
                return Ok(Box::new([None]));
            }
        }
        WriterPlacement::Explicit(ids) => {
            for &id in ids {
                let cpu = permitted
                    .iter()
                    .find(|cpu| cpu.id == id)
                    .copied()
                    .ok_or_else(|| {
                        LokiApiError::configuration(format!("writer CPU {id} is not permitted"))
                    })?;
                if !distinct(&selected, cpu) {
                    return Err(LokiApiError::configuration(
                        "writer CPUs must belong to distinct verified physical cores",
                    ));
                }
                selected.push(cpu);
            }
        }
    }
    if shards.is_some_and(|n| selected.len() != n) {
        return Err(LokiApiError::configuration(
            "writer placement cannot serve the configured shard count",
        ));
    }
    Ok(selected.into_iter().map(|cpu| Some(cpu.id)).collect())
}

#[cfg(target_os = "linux")]
fn permitted() -> Vec<Cpu> {
    use rustix::thread::{CpuSet, sched_getaffinity};

    let Ok(allowed) = sched_getaffinity(None) else {
        return Vec::new();
    };
    (0..CpuSet::MAX_CPU)
        .filter(|id| allowed.is_set(*id))
        .map(|id| {
            let path = format!("/sys/devices/system/cpu/cpu{id}/topology/thread_siblings_list");
            let core = std::fs::read_to_string(path)
                .ok()
                .and_then(|text| text.trim().split([',', '-']).next()?.parse().ok());
            Cpu { id, core }
        })
        .collect()
}

#[cfg(target_os = "linux")]
pub(super) fn pin(cpu: usize) -> Result<(), String> {
    use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
    let allowed = sched_getaffinity(None).map_err(|e| e.to_string())?;
    if cpu >= CpuSet::MAX_CPU || !allowed.is_set(cpu) {
        return Err(format!("writer CPU {cpu} is no longer permitted"));
    }
    let mut requested = CpuSet::new();
    requested.set(cpu);
    sched_setaffinity(None, &requested).map_err(|e| format!("cannot pin writer CPU {cpu}: {e}"))?;
    let actual = sched_getaffinity(None).map_err(|e| e.to_string())?;
    if actual.count() != 1 || !actual.is_set(cpu) {
        return Err(format!("writer CPU {cpu} placement could not be verified"));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn permitted() -> Vec<Cpu> {
    Vec::new()
}

#[cfg(not(target_os = "linux"))]
pub(super) fn pin(_: usize) -> Result<(), String> {
    Err("explicit writer affinity requires Linux".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use WriterPlacement::{Automatic, Explicit};

    #[test]
    fn honors_the_mask_siblings_and_explicit_order() {
        let cpus = [
            Cpu {
                id: 2,
                core: Some(2),
            },
            Cpu {
                id: 6,
                core: Some(2),
            },
            Cpu {
                id: 8,
                core: Some(4),
            },
        ];
        let auto = Automatic { max_cores: 3 };
        assert_eq!(
            &*choose(&auto, None, &cpus).expect("select"),
            &[Some(2), Some(8)]
        );
        assert_eq!(&*choose(&auto, Some(1), &cpus).expect("reuse"), &[Some(2)]);
        assert_eq!(
            &*choose(&Explicit(vec![8, 6]), Some(2), &cpus).expect("order"),
            &[Some(8), Some(6)]
        );
        for invalid in [vec![], vec![2, 6], vec![2, 2], vec![0], vec![usize::MAX]] {
            assert!(choose(&Explicit(invalid), None, &cpus).is_err());
        }
        assert!(choose(&auto, Some(3), &cpus).is_err());
        assert!(choose(&Explicit(vec![2, 8]), Some(1), &cpus).is_err());
    }

    #[test]
    fn uncertain_topology_never_expands_an_owner() {
        let auto = Automatic { max_cores: 8 };
        let cpus = [Cpu { id: 5, core: None }, Cpu { id: 9, core: None }];
        assert_eq!(&*choose(&auto, None, &cpus).expect("one"), &[Some(5)]);
        assert_eq!(&*choose(&auto, None, &[]).expect("portable"), &[None]);
        assert!(choose(&auto, Some(2), &[]).is_err());
        assert!(choose(&Explicit(vec![5, 9]), None, &cpus).is_err());
        for n in [0, MAX_OWNERS + 1] {
            assert!(choose(&Automatic { max_cores: n }, None, &cpus).is_err());
        }
    }
}
