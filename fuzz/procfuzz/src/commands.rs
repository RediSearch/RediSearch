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
