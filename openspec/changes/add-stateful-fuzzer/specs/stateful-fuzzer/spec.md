# stateful-fuzzer (delta)

On merge, the requirements below are folded into
`openspec/specs/stateful-fuzzer/spec.md`.

## ADDED Requirements

### Requirement: Hermetic execution
The fuzzer SHALL run every program against a newly started `redis-server` and
SHALL NOT reuse a server for a second program.

#### Scenario: Reduction of a saved program
- **WHEN** a program file is passed to the `reduce` command
- **THEN** a new server SHALL be started for that run
- **AND** the server SHALL be stopped and its process group reaped before the command returns

### Requirement: One execution path
The `fuzz` and `reduce` commands SHALL execute and judge programs with the
same code.

#### Scenario: A finding is reduced again
- **WHEN** the campaign records finding `S` for a program
- **AND** that program is passed to the `reduce` command against the same builds
- **THEN** the run SHALL report finding `S`, subject to the reproduction rate recorded in the finding's manifest

### Requirement: Programs are stable under deletion
Deleting an operation from a program SHALL NOT change the commands sent by any
remaining operation.

#### Scenario: Deleting an index creation
- **WHEN** the operation that creates index `i1` is deleted from a program
- **THEN** each remaining operation SHALL send the same commands as before
- **AND** operations that name `i1` SHALL receive an ordinary server error

#### Scenario: Redrawing a recorded search
- **WHEN** a recorded search command is redrawn with a new query value
- **THEN** its command name, index, and other arguments SHALL remain unchanged
- **AND** the changed program SHALL remain byte-exact when saved and loaded

### Requirement: Byte-exact programs
The program format SHALL represent arbitrary byte strings, including vectors
with any `f32` bit pattern.

#### Scenario: Invalid UTF-8 round-trips
- **WHEN** a program containing an argument that is not valid UTF-8 is written and read back
- **THEN** the argument SHALL be byte-for-byte identical

### Requirement: Findings come with a standalone reproduction
Every finding the fuzzer writes SHALL include a Python script that sends its
saved program's commands to a server the reader started, using redis-py,
without the fuzzer. The saved trace SHALL show that finding for the saved
program. A campaign SHALL save the observed program without replaying it;
reduction and confirmation SHALL be available separately through `reduce`.

#### Scenario: Binary arguments
- **WHEN** a reduced program has an argument that is not valid UTF-8
- **THEN** the script SHALL send it as a `bytes` literal, byte for byte

#### Scenario: A broken logic rule
- **WHEN** the finding is a broken logic rule
- **THEN** the script SHALL end in an assertion over the replies the rule compared

### Requirement: Harness-held controls are not findings
A program that leaves a scheduling control held SHALL NOT be reported as a hang
if the server responds after the harness heals them.

#### Scenario: Workers left paused
- **WHEN** a program pauses the worker pool, issues a query, and never resumes
- **AND** the query replies after the harness undoes the pauses a program can set
- **THEN** the program SHALL continue
- **AND** no finding SHALL be reported for it

### Requirement: Sanitizer reports from child processes are detected
A sanitizer report written by any process in the server's process group SHALL be
reported as a finding.

#### Scenario: Report in the fork-GC child
- **WHEN** the fork-GC child writes a sanitizer report and the parent keeps running
- **THEN** the run SHALL report a finding identified by that report

### Requirement: Logic rules are conservative
A logic rule SHALL be skipped when its preconditions are not confirmed by the
server's replies.

#### Scenario: Query timed out
- **WHEN** one of the queries compared by a logic rule returned a timeout error
- **THEN** that rule instance SHALL be skipped and no finding reported

#### Scenario: Inconclusive settle
- **WHEN** a settle between two compared queries timed out
- **THEN** that rule instance SHALL be skipped and no finding reported

### Requirement: Reduction preserves the finding
The `reduce` command SHALL only accept a smaller program that still produces the
original finding, and SHALL record how often the saved program reproduces.

#### Scenario: A different bug appears during reduction
- **WHEN** a smaller candidate fails with a finding other than the original
- **THEN** the candidate SHALL be rejected

#### Scenario: The reduced finding disappears on confirmation
- **WHEN** none of the completed confirmation runs of a reduced program shows the finding
- **THEN** the saved program, trace, attached run files, and script SHALL come from the original observed run
- **AND** the manifest SHALL record that program's one observed reproduction out of one run

#### Scenario: Slow findings exceed the reporting budget
- **WHEN** the `reduce` command has spent one minute reducing and confirming a finding
- **THEN** it SHALL finish an in-flight run but start no further reduction or confirmation runs
- **AND** the manifest SHALL count only runs actually completed for the saved program, including the initial observation when it is retained
- **AND** the library's standalone reduction function SHALL remain available without that budget

### Requirement: Coverage instrumentation is opt-in
Coverage instrumentation and its shim SHALL be present only in builds made with
`FUZZ_COV=1`.

#### Scenario: Default build
- **WHEN** the module is built without `FUZZ_COV`
- **THEN** the module SHALL contain no coverage shim and no coverage instrumentation

### Requirement: Campaign accepts confirmed improvements
The campaign SHALL keep a program only for features seen on both runs when it
adds a feature or reaches an existing feature in fewer operations. A failed
confirmation SHALL NOT prevent a later program from confirming that feature.

#### Scenario: A query prepares a comparison
- **WHEN** a successful comparable query completes in a settled window
- **THEN** its shape and bounded result count SHALL be observable as a feature

#### Scenario: A comparison completes
- **WHEN** an equivalence, twin, or partition relation has been checked
- **THEN** that check SHALL contribute its own feature

#### Scenario: A shorter program reaches an existing edge
- **WHEN** a program reaches a previously confirmed edge in fewer operations
- **AND** a second run reaches that edge too
- **THEN** that program SHALL become the shortest representative of that edge

#### Scenario: An edge disappears during confirmation
- **WHEN** a program reaches a new edge only on its first run
- **AND** a later program reaches that edge on both runs
- **THEN** the campaign SHALL accept the later program for that edge
