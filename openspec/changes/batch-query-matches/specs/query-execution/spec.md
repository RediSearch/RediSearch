# Query execution

## ADDED Requirements

### Requirement: Preserve the match stream

Given the same index snapshot and query, changing the read capacity SHALL
preserve the sequence, multiplicity and requested data of the matches. A read
SHALL return only a valid prefix and SHALL distinguish completion from a stop
or failure.

#### Scenario: Short final read

- **GIVEN** a source with three matches
- **WHEN** the caller reads with capacity two until completion
- **THEN** the caller receives all three matches in order, each once
- **AND** completion remains distinguishable from a short read with more work

#### Scenario: Seek lands past the target

- **GIVEN** an ordered source positioned at document 4 whose next IDs are 8 and 12
- **WHEN** the caller seeks to 7
- **THEN** the source reports a miss with document 8 current
- **AND** the following read starts at document 12

#### Scenario: Unsupported consumer

- **WHEN** a caller needs data or a resume guarantee a producer cannot supply
- **THEN** the caller uses the ordinary iterator before consuming any matches
- **AND** no batch may carry a borrowed index result across a lock release

### Requirement: Preserve search results

A batched search SHALL return the same total, ordered keys, scores and requested
fields as the ordinary plan. In particular the competitive score SHALL NOT
change an exact total.

#### Scenario: Repeated terms and invisible rows in a full union

- **GIVEN** two OR branches match the same document and one also matches a deleted document
- **WHEN** the query requests an exact total and a page of one
- **THEN** the live document contributes one to the total and both branches to the score
- **AND** the deleted document contributes neither

#### Scenario: Quick union

- **GIVEN** a prefix query matches two terms in one document
- **WHEN** the evaluated union keeps only the first contributor
- **THEN** a batched plan requiring all contributors is ineligible
- **AND** the score remains the ordinary quick union's score

#### Scenario: Scorer rejects a match

- **WHEN** a document score can make the scorer exclude a visible document
- **THEN** counting visible rows alone is ineligible
- **AND** the rejected document contributes neither to the total nor to the page

#### Scenario: Competitors and ties

- **GIVEN** the sorter is full and further visible documents match
- **WHEN** a score bound is below the lowest retained score
- **THEN** a document rejected by that bound still contributes to the exact total
- **AND** equality alone cannot discard a document that could win a tie

### Requirement: Preserve interruption semantics

Execution SHALL apply the request's existing stop policy to the committed prefix.
It SHALL NOT consume later rows after observing a stop or restart the original
plan after committing any rows.

#### Scenario: Stop while filling the sorter

- **GIVEN** a memory stop at a sorter admission checkpoint before the page fills
- **WHEN** the request allows partial results
- **THEN** the reply contains the same prefix and warning as the ordinary plan at that checkpoint
- **AND** a request whose policy requires failure still fails

#### Scenario: Error after valid matches

- **WHEN** the producer reports a partial read followed by an error
- **THEN** the caller can distinguish the valid matches from the unused output
- **AND** the error reaches the caller even if the read produced matches
