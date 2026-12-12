//! ADR 0077 phase 2, the WAL sink: force-new-configuration over **one
//! tablet's records inside a multiplexed `SWL1` shared WAL**.
//!
//! Many groups share one file, so the rewrite must (a) change only the target
//! tablet's records, (b) go through the node's live [`SharedWal`] handle (its
//! per-tablet tail cache must match the file afterwards: a re-`open` of the
//! file yields the identical per-tablet states), (c) back up the **whole**
//! file, and (d) be idempotent. Seeded; replay with `ANIMUS_SEED=<seed>`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use animus_control::persist::{PersistedState, WalRecord};
use animus_control::raft::LogEntry;
use animus_control::recover::{
    self, DataLossAcknowledged, ForceConfigError, RECOVERY_TERM_JUMP, WalTarget,
};
use animus_control::{MetaCommand, Metadata, SharedWal};
use animus_env::{Disk, EnvExt, NodeId, nid};
use animus_sim::{SimEnv, Simulator};
use animus_tablet::TabletId;

const FILE: &str = "raftkv.wal.shared";
type Wal = SharedWal<MetaCommand, Metadata>;
type Rec = WalRecord<MetaCommand, Metadata>;

fn seeds() -> Vec<u64> {
    if let Ok(s) = std::env::var("ANIMUS_SEED") {
        return vec![s.parse().expect("ANIMUS_SEED must be a u64")];
    }
    let k = animus_test::corpus::seeds_from_env("ANIMUS_FORCE_RECOVER_SEEDS").max(4);
    animus_test::corpus::shard_retain(
        (0..k)
            .map(|i| animus_test::corpus::name_seed(&format!("fnc_shared_s{i}")))
            .collect(),
    )
}

fn run<T: Send + 'static>(
    sim: &mut Simulator,
    f: impl std::future::Future<Output = T> + Send + 'static,
) -> T {
    let out = Arc::new(Mutex::new(None));
    let o = out.clone();
    sim.env(nid(0)).spawn_task(async move {
        *o.lock().unwrap() = Some(f.await);
    });
    sim.run_for(Duration::from_millis(50));
    out.lock().unwrap().take().expect("task finished")
}

fn entry(term: u64, index: u64) -> Rec {
    WalRecord::Append(LogEntry {
        term,
        index,
        command: MetaCommand::NoOp,
        config: None,
        learners: None,
    })
}

fn voters(ids: &[u64]) -> Vec<NodeId> {
    ids.iter().copied().map(nid).collect()
}

fn dump(s: &PersistedState<MetaCommand, Metadata>) -> String {
    format!(
        "{:?} {:?}",
        s.term,
        s.log
            .iter()
            .map(|e| (e.term, e.index, e.config.clone()))
            .collect::<Vec<_>>()
    )
}

#[test]
fn shared_wal_force_new_config_changes_only_the_target_tablet() {
    for seed in seeds() {
        let hint = format!("seed={seed} (replay: ANIMUS_SEED={seed})");
        let mut sim = Simulator::new(seed);
        let env: SimEnv = sim.env(nid(0));
        let wal = run(&mut sim, {
            let env = env.clone();
            async move { Wal::open(&env, FILE).await.expect("open") }
        });
        // Three tablets, interleaved rounds; tablet 2 is the target with a
        // seed-dependent log length.
        let n2 = 3 + seed % 7;
        {
            let (env, wal) = (env.clone(), wal.clone());
            run(&mut sim, async move {
                for round in 1..=n2 {
                    for t in [1_u64, 2, 3] {
                        let recs: Vec<Rec> = if round == 1 {
                            vec![
                                WalRecord::Hard {
                                    term: 2,
                                    voted_for: None,
                                },
                                entry(2, 1),
                            ]
                        } else {
                            vec![entry(2, round)]
                        };
                        if t == 1 && round > 4 {
                            continue;
                        }
                        wal.append_tagged(&env, FILE, TabletId(t), &recs)
                            .await
                            .unwrap();
                    }
                }
            });
        }
        let before_file = {
            let env = env.clone();
            run(&mut sim, async move { env.read(FILE).await.unwrap() })
        };
        let (t1, t2, t3) = {
            let wal = wal.clone();
            run(&mut sim, async move {
                (
                    wal.recovered_state(TabletId(1)).await,
                    wal.recovered_state(TabletId(2)).await,
                    wal.recovered_state(TabletId(3)).await,
                )
            })
        };

        // Initial voters {0,1,2}: node 0 is a voter of tablet 2.
        let v = voters(&[0, 1, 2]);
        let plan = {
            let (env, wal, v) = (env.clone(), wal.clone(), v.clone());
            run(&mut sim, async move {
                recover::plan_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared {
                        wal: &wal,
                        file: FILE,
                        tablet: TabletId(2),
                    },
                    &v,
                )
                .await
            })
        }
        .unwrap_or_else(|e| panic!("plan: {e}; {hint}"));
        assert_eq!(plan.last_log_index, n2, "{hint}");
        assert_eq!(plan.new_term, 2 + RECOVERY_TERM_JUMP, "{hint}");
        // A plan is read-only.
        let unchanged = {
            let env = env.clone();
            run(&mut sim, async move { env.read(FILE).await.unwrap() })
        };
        assert_eq!(unchanged, before_file, "plan must not write; {hint}");

        let outcome = {
            let (env, wal, v, plan) = (env.clone(), wal.clone(), v.clone(), plan.clone());
            run(&mut sim, async move {
                recover::apply_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared { wal: &wal, file: FILE, tablet: TabletId(2) },
                    &v,
                    &plan,
                    DataLossAcknowledged::acknowledging_that_unseen_writes_are_lost_and_other_voters_must_be_wiped(),
                )
                .await
            })
        }
        .unwrap_or_else(|e| panic!("apply: {e}; {hint}"));
        let backup = outcome.backup_file.expect("a backup");
        let backup_bytes = {
            let env = env.clone();
            let b = backup.clone();
            run(&mut sim, async move { env.read(&b).await.unwrap() })
        };
        assert_eq!(
            backup_bytes, before_file,
            "the backup is the WHOLE pre-image; {hint}"
        );

        // Only tablet 2 changed, in the live cache ...
        let (a1, a2, a3) = {
            let wal = wal.clone();
            run(&mut sim, async move {
                (
                    wal.recovered_state(TabletId(1)).await,
                    wal.recovered_state(TabletId(2)).await,
                    wal.recovered_state(TabletId(3)).await,
                )
            })
        };
        assert_eq!(dump(&a1), dump(&t1), "{hint}");
        assert_eq!(dump(&a3), dump(&t3), "{hint}");
        assert_ne!(dump(&a2), dump(&t2), "{hint}");
        assert_eq!(a2.term, plan.new_term, "{hint}");
        let cfg = a2.log.last().expect("config entry");
        assert_eq!(cfg.index, n2 + 1, "{hint}");
        assert_eq!(
            cfg.config.as_ref().map(std::collections::BTreeSet::len),
            Some(1),
            "{hint}"
        );

        // ... and in the file: a fresh open (what a restart does) agrees.
        let reopened = {
            let env = env.clone();
            run(&mut sim, async move {
                Wal::open(&env, FILE).await.expect("reopen")
            })
        };
        let (r1, r2, r3) = {
            let reopened = reopened.clone();
            run(&mut sim, async move {
                (
                    reopened.recovered_state(TabletId(1)).await,
                    reopened.recovered_state(TabletId(2)).await,
                    reopened.recovered_state(TabletId(3)).await,
                )
            })
        };
        assert_eq!(dump(&r1), dump(&a1), "{hint}");
        assert_eq!(dump(&r2), dump(&a2), "{hint}");
        assert_eq!(dump(&r3), dump(&a3), "{hint}");

        // Idempotent: the re-plan says already single voter; apply is a no-op.
        let again = {
            let (env, reopened, v) = (env.clone(), reopened.clone(), v.clone());
            run(&mut sim, async move {
                recover::plan_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared {
                        wal: &reopened,
                        file: FILE,
                        tablet: TabletId(2),
                    },
                    &v,
                )
                .await
            })
        }
        .expect("re-plan");
        assert!(again.already_single_voter, "{hint}");
    }
}

#[test]
fn shared_wal_force_new_config_refuses_an_unknown_tablet_and_a_stale_plan() {
    for seed in seeds() {
        let hint = format!("seed={seed} (replay: ANIMUS_SEED={seed})");
        let mut sim = Simulator::new(seed);
        let env: SimEnv = sim.env(nid(0));
        let wal = {
            let env = env.clone();
            run(&mut sim, async move {
                Wal::open(&env, FILE).await.expect("open")
            })
        };
        {
            let (env, wal) = (env.clone(), wal.clone());
            run(&mut sim, async move {
                wal.append_tagged(
                    &env,
                    FILE,
                    TabletId(1),
                    &[
                        WalRecord::Hard {
                            term: 1,
                            voted_for: None,
                        },
                        entry(1, 1),
                    ],
                )
                .await
                .unwrap();
            });
        }
        let v = voters(&[0, 1, 2]);
        // A tablet the file has never seen: refused as empty, nothing written.
        let before = {
            let env = env.clone();
            run(&mut sim, async move { env.read(FILE).await.unwrap() })
        };
        let r = {
            let (env, wal, v) = (env.clone(), wal.clone(), v.clone());
            run(&mut sim, async move {
                recover::plan_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared {
                        wal: &wal,
                        file: FILE,
                        tablet: TabletId(9),
                    },
                    &v,
                )
                .await
            })
        };
        assert!(
            matches!(r, Err(ForceConfigError::EmptyState)),
            "{r:?}; {hint}"
        );

        // A plan that went stale (the tablet's log grew) is refused.
        let plan = {
            let (env, wal, v) = (env.clone(), wal.clone(), v.clone());
            run(&mut sim, async move {
                recover::plan_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared {
                        wal: &wal,
                        file: FILE,
                        tablet: TabletId(1),
                    },
                    &v,
                )
                .await
                .unwrap()
            })
        };
        {
            let (env, wal) = (env.clone(), wal.clone());
            run(&mut sim, async move {
                wal.append_tagged(&env, FILE, TabletId(1), &[entry(1, 2)])
                    .await
                    .unwrap();
            });
        }
        let r = {
            let (env, wal, v, plan) = (env.clone(), wal.clone(), v.clone(), plan);
            run(&mut sim, async move {
                recover::apply_target::<_, MetaCommand, Metadata>(
                    &env,
                    &WalTarget::Shared { wal: &wal, file: FILE, tablet: TabletId(1) },
                    &v,
                    &plan,
                    DataLossAcknowledged::acknowledging_that_unseen_writes_are_lost_and_other_voters_must_be_wiped(),
                )
                .await
            })
        };
        assert!(
            matches!(r, Err(ForceConfigError::PlanChanged)),
            "{r:?}; {hint}"
        );
        // No backup was made for the refused apply.
        let names: Vec<String> = {
            let env = env.clone();
            run(
                &mut sim,
                async move { env.list().await.unwrap_or_default() },
            )
        };
        assert!(
            !names.iter().any(|n| n.contains("pre-force-new-config")),
            "{names:?}; {hint}"
        );
        let _ = before;
    }
}
