/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! What a fuzzer does with a model and a system: reduce a program to a
//! finding, fuzz, or generate a program. [`Command`] is a clap subcommand
//! for a target's own parser:
//!
//! ```ignore
//! #[derive(clap::Parser)]
//! struct Cli {
//!     #[command(subcommand)]
//!     command: procfuzz::commands::Command,
//!     #[arg(long, env = "MY_SERVER")]
//!     server: PathBuf,
//! }
//!
//! let cli = Cli::parse();
//! let found = cli.command.exec(&MyModel, &my_service(&cli.server), &cli.server)?;
//! ```
//!
//! Progress goes to `log`.

use std::fmt::Debug;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Subcommand;
use log::{info, warn};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::campaign::{self, Campaign};
use crate::draw::Draw;
use crate::edit::{mutate, shrink};
use crate::findings::{Findings, Rate};
use crate::interrupt;
use crate::model::{Model, Program, generate};
use crate::system::{System, run};

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Shrink a program while it still yields a finding, and write the
    /// finding with a script that reproduces it.
    Reduce {
        program: PathBuf,
        /// The finding to keep; by default the program's first.
        #[arg(long)]
        finding: Option<String>,
        #[arg(long, default_value = "findings")]
        findings: PathBuf,
    },
    /// Run coverage-guided campaigns until stopped or for `--duration`.
    Fuzz {
        /// Directories of seed programs.
        #[arg(long)]
        seeds: Vec<PathBuf>,
        /// Stop after this many seconds.
        #[arg(long)]
        duration: Option<u64>,
        /// Where the programs kept are written.
        #[arg(long, default_value = "corpus")]
        corpus: PathBuf,
        #[arg(long, default_value = "findings")]
        findings: PathBuf,
        /// Campaigns to run at once; by default one per core.
        #[arg(long)]
        jobs: Option<usize>,
    },
    /// Print a generated program.
    Generate {
        #[arg(long, default_value_t = 0)]
        seed: u64,
        #[arg(long, default_value_t = 20)]
        ops: usize,
    },
}

impl Command {
    /// Runs the command and returns whether anything was found. `setup` is
    /// recorded in every finding's manifest, such as the binaries used. The
    /// first SIGINT or SIGTERM stops the command cleanly.
    pub fn exec<M, S>(self, model: &M, system: &S, setup: &impl Serialize) -> io::Result<bool>
    where
        M: Model,
        M::Reply: Clone + Serialize + Debug,
        S: System<Input = M::Input, Reply = M::Reply>,
    {
        interrupt::on_signals()?;
        match self {
            Command::Reduce {
                program,
                finding,
                findings,
            } => {
                let findings = Findings::new(&findings, setup)?;
                let program = load(&program)?;
                let observed = run(model, system, &program)?;
                let finding = observed
                    .notes
                    .findings
                    .iter()
                    .map(ToString::to_string)
                    .find(|found| finding.as_deref().is_none_or(|wanted| wanted == found))
                    .ok_or_else(|| io::Error::other("the program does not yield that finding"))?;
                report(
                    model,
                    system,
                    &findings,
                    &program,
                    &finding,
                    &observed,
                    Instant::now() + REPORT_BUDGET,
                )?;
                Ok(true)
            }
            Command::Fuzz {
                seeds,
                duration,
                corpus,
                findings,
                jobs,
            } => {
                let findings = Findings::new(&findings, setup)?;
                let campaign = Campaign {
                    seeds: &seeds,
                    corpus: &corpus,
                    duration: duration.map(Duration::from_secs),
                };
                let jobs = jobs
                    .or_else(|| std::thread::available_parallelism().ok().map(usize::from))
                    .unwrap_or(1);
                fuzz(model, system, &findings, &campaign, jobs)?;
                Ok(false)
            }
            Command::Generate { seed, ops } => {
                let program = generate(model, &mut Draw::new(seed), ops);
                println!(
                    "{}",
                    serde_json::to_string_pretty(&program).expect("serializes")
                );
                Ok(false)
            }
        }
    }
}

/// Runs of a new finding's program that tell how often it reproduces.
const REPRODUCTIONS: u32 = 5;
/// A rare, slow-to-reproduce program should not consume an unbounded reduction run.
const REPORT_BUDGET: Duration = Duration::from_secs(60);

pub fn load<O: DeserializeOwned>(path: &Path) -> io::Result<Program<O>> {
    let text = std::fs::read_to_string(path)?;
    serde_json::from_str(&text).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: {e}", path.display()),
        )
    })
}

/// The smallest program found that still yields `finding`.
pub fn reduce<M, S>(
    model: &M,
    system: &S,
    program: &Program<M::Op>,
    finding: &str,
) -> Program<M::Op>
where
    M: Model,
    S: System<Input = M::Input, Reply = M::Reply>,
{
    reduce_until(model, system, program, finding, None)
}

/// Stops starting new candidate runs at `deadline`, after any in-flight run.
fn reduce_until<M, S>(
    model: &M,
    system: &S,
    program: &Program<M::Op>,
    finding: &str,
    deadline: Option<Instant>,
) -> Program<M::Op>
where
    M: Model,
    S: System<Input = M::Input, Reply = M::Reply>,
{
    info!("reducing {finding} from {} ops", program.ops.len());
    shrink(model, program, |candidate| {
        deadline.is_none_or(|end| Instant::now() < end)
            && run(model, system, candidate).is_ok_and(|run| run.notes.shows(finding))
    })
}

/// Stops starting reduction and confirmation runs at `deadline`. Writes a
/// script for the best confirmed result. `observed` must have shown `finding`;
/// it is saved if no smaller program is confirmed before the deadline.
fn report<M, S>(
    model: &M,
    system: &S,
    findings: &Findings,
    program: &Program<M::Op>,
    finding: &str,
    observed: &crate::system::Run<M::Reply>,
    deadline: Instant,
) -> io::Result<()>
where
    M: Model,
    M::Reply: Serialize,
    S: System<Input = M::Input, Reply = M::Reply>,
{
    let reduced = reduce_until(model, system, program, finding, Some(deadline));
    let mut reproduced = 0;
    let mut runs = 0;
    let mut kept = None;
    for _ in 0..REPRODUCTIONS {
        if Instant::now() >= deadline {
            break;
        }
        let run = run(model, system, &reduced)?;
        runs += 1;
        let shows = run.notes.shows(finding);
        reproduced += u32::from(shows);
        if shows && reproduced == 1 {
            kept = Some(run);
        }
    }
    if runs < REPRODUCTIONS {
        warn!(
            "report budget exhausted for {finding}; completed {runs}/{REPRODUCTIONS} confirmations"
        );
    }
    let (saved, original, witness, rate) = if reproduced == 0 {
        warn!("no confirmed reduced run for {finding}; preserving the original observed run");
        (
            program,
            None,
            observed,
            Rate {
                reproduced: 1,
                runs: 1,
            },
        )
    } else {
        (
            &reduced,
            Some(program),
            kept.as_ref().expect("a reproduction was kept"),
            Rate { reproduced, runs },
        )
    };
    let reproduction = model.reproduction(&saved.ops(), &witness.steps, finding);
    let dir = findings.write(finding, saved, original, witness, rate, reproduction)?;
    info!(
        "{}/{} {finding} -> {}",
        rate.reproduced,
        rate.runs,
        dir.display()
    );
    Ok(())
}

/// Runs a campaign in `jobs` threads, saving each new finding to `findings`.
pub fn fuzz<M, S>(
    model: &M,
    system: &S,
    findings: &Findings,
    campaign: &Campaign<'_>,
    jobs: usize,
) -> io::Result<()>
where
    M: Model,
    M::Reply: Serialize,
    S: System<Input = M::Input, Reply = M::Reply>,
{
    let execute = |program: &Program<M::Op>| {
        let run = run(model, system, program)?;
        for finding in &run.notes.findings {
            let name = finding.to_string();
            if findings.claim(&name)? {
                info!("new finding: {name}");
                let reproduction = model.reproduction(&program.ops(), &run.steps, &name);
                let written = findings.write(
                    &name,
                    program,
                    None,
                    &run,
                    Rate {
                        reproduced: 1,
                        runs: 1,
                    },
                    reproduction,
                );
                let dir = match written {
                    Ok(dir) => dir,
                    Err(error) => {
                        findings.release(&name).map_err(|release| {
                            io::Error::other(format!(
                                "reporting {name} failed: {error}; releasing its claim failed: {release}"
                            ))
                        })?;
                        return Err(error);
                    }
                };
                info!("1/1 {name} -> {}", dir.display());
            }
        }
        Ok(run.notes.features)
    };
    let mutate = |parent: &Program<M::Op>, donor: &Program<M::Op>, rng: &mut Draw| {
        mutate(model, parent, donor, rng)
    };
    campaign::fuzz(campaign, jobs, execute, mutate)
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;
    use crate::system::{Notes, Run, Session, Step};

    struct Empty;

    impl Model for Empty {
        type Op = u8;
        type State = ();
        type Input = ();
        type Reply = ();

        fn next(&self, _: &(), _: &mut Draw) -> u8 {
            0
        }

        fn apply(&self, _: &mut (), _: &u8, _: Option<&()>) {}

        fn lower(&self, _: &(), _: &u8) {}

        fn check(&self, _: &[u8], _: &[Step<()>], notes: &mut Notes) {
            notes.fail("crash", "retry");
        }
    }

    struct Intermittent {
        short_witness: AtomicBool,
    }

    impl Model for Intermittent {
        type Op = u8;
        type State = ();
        type Input = ();
        type Reply = ();

        fn next(&self, _: &(), _: &mut Draw) -> u8 {
            0
        }

        fn apply(&self, _: &mut (), _: &u8, _: Option<&()>) {}

        fn lower(&self, _: &(), _: &u8) {}

        fn check(&self, ops: &[u8], _: &[Step<()>], notes: &mut Notes) {
            if ops.len() == 2
                || (ops.len() == 1 && self.short_witness.swap(false, Ordering::Relaxed))
            {
                notes.fail("crash", "intermittent");
            }
        }

        fn reproduction(
            &self,
            ops: &[u8],
            steps: &[Step<()>],
            _: &str,
        ) -> Option<(&'static str, String)> {
            Some((
                "repro.txt",
                format!("{} ops, {} steps", ops.len(), steps.len()),
            ))
        }
    }

    struct SessionThatFinishes {
        bad_file: bool,
    }

    impl Session for SessionThatFinishes {
        type Input = ();
        type Reply = ();

        fn step(&mut self, at: usize, _: &(), run: &mut Run<()>) -> ControlFlow<()> {
            run.done(at, None);
            ControlFlow::Continue(())
        }

        fn stop(self, run: &mut Run<()>) {
            if self.bad_file {
                run.files.push(("missing/log".into(), Vec::new()));
            }
            run.files.push((
                "server.log".into(),
                run.steps.len().to_string().into_bytes(),
            ));
        }
    }

    fn only_finding(root: &Path) -> PathBuf {
        let mut dirs = std::fs::read_dir(root).unwrap();
        let dir = dirs.next().unwrap().unwrap().path();
        assert!(dirs.next().is_none());
        dir
    }

    #[test]
    fn an_expired_report_budget_keeps_its_observed_trace_without_more_runs() {
        let root = tempfile::tempdir().unwrap();
        let findings = Findings::new(root.path(), &()).unwrap();
        let starts = AtomicUsize::new(0);
        let system = || {
            starts.fetch_add(1, Ordering::Relaxed);
            Ok(SessionThatFinishes { bad_file: false })
        };
        let program = Program {
            ops: vec![crate::model::Made {
                op: 1,
                from: vec![],
            }],
        };
        let observed = run(&Empty, &system, &program).unwrap();
        report(
            &Empty,
            &system,
            &findings,
            &program,
            "crash:retry",
            &observed,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert!(only_finding(root.path()).join("trace.json").exists());
    }

    #[test]
    fn a_reduced_program_that_stops_reproducing_keeps_the_original_witness() {
        let root = tempfile::tempdir().unwrap();
        let findings = Findings::new(root.path(), &()).unwrap();
        let model = Intermittent {
            short_witness: AtomicBool::new(true),
        };
        let system = || Ok(SessionThatFinishes { bad_file: false });
        let program = Program {
            ops: [1, 2]
                .into_iter()
                .map(|op| crate::model::Made { op, from: vec![] })
                .collect(),
        };
        let observed = run(&model, &system, &program).unwrap();
        assert!(observed.notes.shows("crash:intermittent"));
        report(
            &model,
            &system,
            &findings,
            &program,
            "crash:intermittent",
            &observed,
            Instant::now() + REPORT_BUDGET,
        )
        .unwrap();

        let dir = only_finding(root.path());
        let saved: Program<u8> = load(&dir.join("program.json")).unwrap();
        assert_eq!(saved, program);
        assert!(!dir.join("original.json").exists());
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(
            (manifest["reproduced"].as_u64(), manifest["runs"].as_u64()),
            (Some(1), Some(1))
        );
        let trace: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("trace.json")).unwrap()).unwrap();
        assert_eq!(trace["findings"][0], "crash:intermittent");
        assert_eq!(trace["steps"].as_array().unwrap().len(), 2);
        assert_eq!(
            std::fs::read_to_string(dir.join("server.log")).unwrap(),
            "2"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("repro.txt")).unwrap(),
            "2 ops, 2 steps"
        );
        assert!(!model.short_witness.load(Ordering::Relaxed));
    }

    #[test]
    fn a_failed_capture_releases_its_claim_for_a_later_run() {
        let root = tempfile::tempdir().unwrap();
        let corpus = root.path().join("corpus");
        let findings = Findings::new(&root.path().join("findings"), &()).unwrap();
        let campaign = Campaign {
            seeds: &[],
            corpus: &corpus,
            duration: Some(Duration::from_millis(20)),
        };
        let fails = AtomicBool::new(true);
        let system = || -> io::Result<_> {
            Ok(SessionThatFinishes {
                bad_file: fails.load(Ordering::Relaxed),
            })
        };

        assert!(fuzz(&Empty, &system, &findings, &campaign, 1).is_err());
        assert_eq!(
            std::fs::read_dir(root.path().join("findings"))
                .unwrap()
                .count(),
            0
        );

        fails.store(false, Ordering::Relaxed);
        fuzz(&Empty, &system, &findings, &campaign, 1).unwrap();
        let dir = only_finding(&root.path().join("findings"));
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["finding"], "crash:retry");
        assert_eq!(manifest["reproduced"], 1);
        assert_eq!(manifest["runs"], 1);
        assert!(dir.join("trace.json").exists());
    }
}
