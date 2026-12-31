/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#![cfg(not(miri))]

include!("nested_fixture.rs");

#[test]
fn a_group_matches_the_values_of_one_element() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    let mut q = Query::default();
    let color = q.tag_values(field, 0, &["RED"]);
    let size = q.tag_values(field, 1, &["m"]);
    let and = q.combine(QueryNodeType::Phrase, &[color, size]);
    q.group(field, and);
    // The tag value is folded as the sub-field stores it.
    assert_eq!(fixture.eval(&mut q), Some(vec![1]));
}

#[test]
fn a_range_on_the_terminal_and_an_or_across_sub_fields() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    let cheap = q.range(field, 2, 0.0, 20.0);
    let red_and_cheap = q.combine(QueryNodeType::Phrase, &[red, cheap]);
    let large = q.tag_values(field, 1, &["l"]);
    let or = q.combine(QueryNodeType::Union, &[red_and_cheap, large]);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));

    let mut q = Query::default();
    let blue = q.tag_values(field, 0, &["blue"]);
    let cheap = q.range(field, 2, 0.0, 20.0);
    let and = q.combine(QueryNodeType::Phrase, &[blue, cheap]);
    q.group(field, and);
    assert_eq!(fixture.eval(&mut q), Some(vec![2]));
}

#[test]
fn a_tag_terminal_reads_listed_excluded_and_prefixed_values() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"]), tags(&["blue", "wood"])]),
        (2, vec![tags(&["red", "wood"]), tags(&["red", "stone"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;

    // No condition on the terminal: every value of the reached terminal.
    let mut q = Query::default();
    let blue = q.tag_values(field, 0, &["blue"]);
    q.group(field, blue);
    assert_eq!(fixture.eval(&mut q), Some(vec![1]));

    // A negated value on the terminal.
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    let steel = q.tag_values(field, 1, &["steel"]);
    let not_steel = q.combine(QueryNodeType::Not, &[steel]);
    let and = q.combine(QueryNodeType::Phrase, &[red, not_steel]);
    q.group(field, and);
    assert_eq!(fixture.eval(&mut q), Some(vec![2]));

    // A prefix on the terminal.
    let mut q = Query::default();
    let st = q.affix("st", true, false);
    let materials = q.tag(field, 1, &[st]);
    q.group(field, materials);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));
}

#[test]
fn a_prefix_on_the_terminal_follows_the_prefix_settings() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"])]),
        (2, vec![tags(&["red", "stone"])]),
        (3, vec![tags(&["blue", "straw"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let group = |q: &mut Query, prefix: &str| {
        let affix = q.affix(prefix, true, false);
        let materials = q.tag(field, 1, &[affix]);
        q.group(field, materials);
    };
    let config = |min_term_prefix, max_prefix_expansions| Config {
        min_term_prefix,
        max_prefix_expansions,
        ..Config::default()
    };

    // Shorter than the minimum: nothing, without an error.
    let mut q = Query::default();
    group(&mut q, "s");
    assert_eq!(fixture.eval_with(&mut q, config(2, 100)), None);
    assert_eq!(fixture.ctx.status().code(), QueryErrorCode::Ok);

    // The cap counts the values one prefix opens across every terminal it reaches: red's two,
    // then blue's one.
    let mut q = Query::default();
    group(&mut q, "st");
    assert_eq!(fixture.eval_with(&mut q, config(2, 3)), Some(vec![1, 2, 3]));
    assert!(
        !fixture
            .ctx
            .status()
            .warnings()
            .reached_max_prefix_expansions()
    );
    let mut q = Query::default();
    group(&mut q, "st");
    let capped = fixture
        .eval_with(&mut q, config(2, 2))
        .expect("the values within the cap are read");
    assert_eq!(capped.len(), 2, "{capped:?}");
    assert!(
        fixture
            .ctx
            .status()
            .warnings()
            .reached_max_prefix_expansions()
    );
}

#[test]
fn a_prefix_spends_only_its_own_branchs_budget_on_a_shared_terminal() {
    // One terminal, red, holding three `ab` values and two `x` values.
    let docs = vec![
        (1, vec![tags(&["red", "ab1"])]),
        (2, vec![tags(&["red", "ab2"])]),
        (3, vec![tags(&["red", "ab3"])]),
        (4, vec![tags(&["red", "x1"])]),
        (5, vec![tags(&["red", "x2"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let ab = q.affix("ab", true, false);
    let abs = q.tag(field, 1, &[ab]);
    let x = q.affix("x", true, false);
    let xs = q.tag(field, 1, &[x]);
    let or = q.combine(QueryNodeType::Union, &[abs, xs]);
    q.group(field, or);
    let config = Config {
        min_term_prefix: 1,
        max_prefix_expansions: 2,
        ..Config::default()
    };

    // `ab*` uses up its two on red, and stops before `ab3`; `x*` still has its own two, which
    // read both `x` values on the same terminal.
    assert_eq!(fixture.eval_with(&mut q, config), Some(vec![1, 2, 4, 5]));
    assert!(
        fixture
            .ctx
            .status()
            .warnings()
            .reached_max_prefix_expansions()
    );
}

#[test]
fn the_same_prefix_in_two_branches_opens_each_value_once_and_spends_a_budget_each() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"])]),
        (2, vec![tags(&["red", "stone"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let or_of = |q: &mut Query| {
        let first = q.affix("st", true, false);
        let first = q.tag(field, 1, &[first]);
        let second = q.affix("st", true, false);
        let second = q.tag(field, 1, &[second]);
        let or = q.combine(QueryNodeType::Union, &[first, second]);
        q.group(field, or);
    };
    // Two values per branch fit a cap of two. A budget shared by the branches would run out in
    // the second one, which would reach the cap.
    let config = Config {
        min_term_prefix: 2,
        max_prefix_expansions: 2,
        ..Config::default()
    };
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.num_estimated_with(&mut q, config), 2);
    assert!(
        !fixture
            .ctx
            .status()
            .warnings()
            .reached_max_prefix_expansions()
    );
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.eval_with(&mut q, config), Some(vec![1, 2]));
}

#[test]
fn a_multi_word_tag_value_is_one_value() {
    let docs = vec![
        (1, vec![priced("dark red", "m", 1.0)]),
        (2, vec![priced("dark", "m", 1.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let dark = q.token("dark");
    let red = q.token("red");
    let phrase = q.combine(QueryNodeType::Phrase, &[dark, red]);
    let color = q.tag(field, 0, &[phrase]);
    q.group(field, color);
    assert_eq!(fixture.eval(&mut q), Some(vec![1]));
}

#[test]
fn a_stopword_only_clause_matches_nothing() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    let mut q = Query::default();
    let null = q.push(MockQueryNode::new(QueryNodeType::Null));
    q.group(field, null);
    assert_eq!(fixture.eval(&mut q), None);
    assert_eq!(fixture.ctx.status().code(), QueryErrorCode::Ok);
}

#[test]
fn unsupported_clauses_are_errors() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;

    // A suffix wildcard.
    let mut q = Query::default();
    let suffix = q.affix("ed", false, true);
    let color = q.tag(field, 0, &[suffix]);
    q.group(field, color);
    let (code, message) = fixture.error(&mut q);
    assert_eq!(code, QueryErrorCode::Syntax);
    assert!(
        message.contains("supported inside a NESTED group"),
        "{message}"
    );
    fixture.ctx.status().clear();

    // A text term.
    let mut q = Query::default();
    let term = q.token("red");
    q.group(field, term);
    let (code, _) = fixture.error(&mut q);
    assert_eq!(code, QueryErrorCode::Syntax);
}

#[test]
fn a_group_reads_every_terminal_it_reaches() {
    // Three terminals under size M, red, blue and green: an open color level reads them all, with
    // no cap on terminals or posting lists.
    let docs = vec![
        (1, vec![priced("red", "m", 1.0)]),
        (2, vec![priced("blue", "m", 2.0)]),
        (3, vec![priced("green", "m", 3.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let m = q.tag_values(field, 1, &["m"]);
    q.group(field, m);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2, 3]));
}

#[test]
fn a_terminal_reached_by_two_branches_is_opened_once() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    // `red` reaches the terminals red/m and red/l, `m` reaches red/m and blue/m: red/m is shared.
    let or_of = |q: &mut Query| {
        let red = q.tag_values(field, 0, &["red"]);
        let m = q.tag_values(field, 1, &["m"]);
        let or = q.combine(QueryNodeType::Union, &[red, m]);
        q.group(field, or);
    };
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));
    // One document per terminal: three distinct terminals, not four readers.
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.num_estimated(&mut q), 3);
}

#[test]
fn overlapping_ranges_on_the_terminal_open_the_merged_range_once() {
    let docs = (1..=30_u32)
        .map(|n| (u64::from(n), vec![priced("red", "m", f64::from(n))]))
        .collect::<Vec<_>>();
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut or_of = Query::default();
    let low = or_of.range(field, 2, 0.0, 20.0);
    let high = or_of.range(field, 2, 10.0, 30.0);
    let or = or_of.combine(QueryNodeType::Union, &[low, high]);
    or_of.group(field, or);
    let mut merged = Query::default();
    let all = merged.range(field, 2, 0.0, 30.0);
    merged.group(field, all);

    assert_eq!(
        fixture.eval(&mut or_of),
        Some((1..=30_u64).collect::<Vec<_>>())
    );
    assert_eq!(
        fixture.num_estimated(&mut or_of),
        fixture.num_estimated(&mut merged)
    );
}

#[test]
fn branches_that_route_differently_keep_their_own_ranges_on_the_terminals_only_they_reach() {
    // `(red AND price in [0 20]) OR (m AND price in [10 30])`: red/m is reached by both branches
    // and opens over [0 30], red/l only by the first and keeps [0 20], blue/m only by the second
    // and keeps [10 30]. A merge that ignored which branch reached which terminal would widen the
    // single-branch terminals and match documents 3 and 4.
    let docs = vec![
        (1, vec![priced("red", "m", 5.0)]),
        (2, vec![priced("red", "m", 25.0)]),
        (3, vec![priced("red", "l", 25.0)]),
        (4, vec![priced("blue", "m", 5.0)]),
        (5, vec![priced("red", "l", 15.0)]),
        (6, vec![priced("blue", "m", 15.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    let low = q.range(field, 2, 0.0, 20.0);
    let red_and_low = q.combine(QueryNodeType::Phrase, &[red, low]);
    let m = q.tag_values(field, 1, &["m"]);
    let high = q.range(field, 2, 10.0, 30.0);
    let m_and_high = q.combine(QueryNodeType::Phrase, &[m, high]);
    let or = q.combine(QueryNodeType::Union, &[red_and_low, m_and_high]);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2, 5, 6]));
}

#[test]
fn identical_ranges_from_two_branches_open_one_reader() {
    let docs = (1..=30_u32)
        .map(|n| (u64::from(n), vec![priced("red", "m", f64::from(n))]))
        .collect::<Vec<_>>();
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut twice = Query::default();
    let first = twice.range(field, 2, 0.0, 10.0);
    let second = twice.range(field, 2, 0.0, 10.0);
    let or = twice.combine(QueryNodeType::Union, &[first, second]);
    twice.group(field, or);
    let mut once = Query::default();
    let only = once.range(field, 2, 0.0, 10.0);
    once.group(field, only);

    assert_eq!(
        fixture.eval(&mut twice),
        Some((1..=10_u64).collect::<Vec<_>>())
    );
    assert_eq!(
        fixture.num_estimated(&mut twice),
        fixture.num_estimated(&mut once)
    );
}

#[test]
fn empty_ranges_open_nothing() {
    let docs = vec![
        (1, vec![priced("red", "m", 1.0)]),
        (2, vec![priced("red", "m", 3.0)]),
        (3, vec![priced("red", "l", 5.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let empty_ranges = |q: &mut Query| {
        [
            q.range_with(field, 2, (5.0, true), (1.0, true)),
            q.range_with(field, 2, (3.0, true), (3.0, false)),
            q.range_with(field, 2, (3.0, false), (3.0, true)),
            q.range_with(field, 2, (3.0, false), (3.0, false)),
            q.range_with(field, 2, (0.0, false), (-0.0, true)),
        ]
    };

    // Every branch is empty: no terminal is reached.
    let mut q = Query::default();
    let empty = empty_ranges(&mut q);
    let or = q.combine(QueryNodeType::Union, &empty);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), None);
    assert_eq!(fixture.ctx.status().code(), QueryErrorCode::Ok);

    // An empty branch next to one that holds values, on the same terminals and on others.
    let mut q = Query::default();
    let mut alternatives = empty_ranges(&mut q).to_vec();
    alternatives.push(q.range(field, 2, 1.0, 3.0));
    let or = q.combine(QueryNodeType::Union, &alternatives);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));

    // An empty range under one color leaves the other branch's terminals alone.
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    let empty = q.range_with(field, 2, (3.0, false), (3.0, true));
    let red_and_empty = q.combine(QueryNodeType::Phrase, &[red, empty]);
    let large = q.tag_values(field, 1, &["l"]);
    let or = q.combine(QueryNodeType::Union, &[red_and_empty, large]);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), Some(vec![3]));
}

#[test]
fn a_range_between_the_two_zeros_holds_zero_unless_one_end_excludes_it() {
    let docs = vec![
        (1, vec![priced("red", "m", 0.0)]),
        (2, vec![priced("red", "m", 1.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    for (start, end, expected) in [
        ((0.0, true), (-0.0, true), Some(vec![1])),
        ((-0.0, true), (0.0, true), Some(vec![1])),
        ((0.0, false), (-0.0, true), None),
        ((0.0, true), (-0.0, false), None),
    ] {
        let mut q = Query::default();
        let price = q.range_with(field, 2, start, end);
        q.group(field, price);
        assert_eq!(fixture.eval(&mut q), expected, "{start:?} {end:?}");
    }
}

#[test]
fn disjoint_ranges_on_the_terminal_stay_apart() {
    let docs = (1..=30_u32)
        .map(|n| (u64::from(n), vec![priced("red", "m", f64::from(n))]))
        .collect::<Vec<_>>();
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let low = q.range(field, 2, 1.0, 3.0);
    let high = q.range(field, 2, 20.0, 22.0);
    let or = q.combine(QueryNodeType::Union, &[low, high]);
    q.group(field, or);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2, 3, 20, 21, 22]));
}

#[test]
fn a_tag_value_admitted_by_two_branches_is_opened_once() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"]), tags(&["blue", "wood"])]),
        (2, vec![tags(&["red", "wood"]), tags(&["red", "stone"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    // `steel` and `not wood` both admit steel; the negation also admits stone, never wood.
    let or_of = |q: &mut Query| {
        let steel = q.tag_values(field, 1, &["steel"]);
        let wood = q.tag_values(field, 1, &["wood"]);
        let not_wood = q.combine(QueryNodeType::Not, &[wood]);
        let or = q.combine(QueryNodeType::Union, &[steel, not_wood]);
        q.group(field, or);
    };
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));
    // red/steel and red/stone: two readers, not three.
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.num_estimated(&mut q), 2);
}

#[test]
fn a_prefix_and_a_listed_value_admitting_the_same_tag_open_it_once() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"]), tags(&["blue", "wood"])]),
        (2, vec![tags(&["red", "wood"]), tags(&["red", "stone"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    // `st*` admits steel and stone, `steel` and a second `st*` admit steel again: red/steel and
    // red/stone are opened once each.
    let or_of = |q: &mut Query| {
        let st = q.affix("st", true, false);
        let prefixed = q.tag(field, 1, &[st]);
        let steel = q.tag_values(field, 1, &["steel"]);
        let st_again = q.affix("st", true, false);
        let prefixed_again = q.tag(field, 1, &[st_again]);
        let or = q.combine(QueryNodeType::Union, &[prefixed, steel, prefixed_again]);
        q.group(field, or);
    };
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.eval(&mut q), Some(vec![1, 2]));
    let mut q = Query::default();
    or_of(&mut q);
    assert_eq!(fixture.num_estimated(&mut q), 2);
}

#[test]
fn a_walk_past_the_deadline_fails_the_query_with_a_timeout() {
    // An open color level over more colors than the walk enters between two clock reads, and a
    // size no element has: the walk enters every color and reaches no terminal, so only the
    // timeout bounds it.
    let docs: Vec<_> = (0..500)
        .map(|doc| (doc + 1, vec![priced(&format!("c{doc}"), "m", 1.0)]))
        .collect();
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let group = |q: &mut Query| {
        let xl = q.tag_values(field, 1, &["xl"]);
        q.group(field, xl);
    };

    let mut q = Query::default();
    group(&mut q);
    assert_eq!(fixture.eval(&mut q), None, "no element has size XL");

    fixture.expire_deadline();
    let mut q = Query::default();
    group(&mut q);
    let (code, message) = fixture.error_with(&mut q, Config::default());
    assert_eq!(code, QueryErrorCode::TimedOut);
    assert!(message.contains("timed out"), "{message}");
}

#[test]
fn a_deadline_passing_in_a_later_branchs_walk_fails_the_query_with_a_timeout() {
    // The first branch reaches one terminal after entering too few nodes to read the clock, so it
    // completes even past the deadline; the second walks every color and reads it. Everything is
    // gathered before any reader opens, so the timeout leaves no partial result.
    let docs: Vec<_> = (0..500)
        .map(|doc| (doc + 1, vec![priced(&format!("c{doc}"), "m", 1.0)]))
        .collect();
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    fixture.expire_deadline();

    let mut q = Query::default();
    let first = q.tag_values(field, 0, &["c0"]);
    q.group(field, first);
    assert_eq!(
        fixture.eval(&mut q),
        Some(vec![1]),
        "the first walk alone is within budget"
    );

    let mut q = Query::default();
    let first = q.tag_values(field, 0, &["c0"]);
    let xl = q.tag_values(field, 1, &["xl"]);
    let or = q.combine(QueryNodeType::Union, &[first, xl]);
    q.group(field, or);
    let (code, message) = fixture.error(&mut q);
    assert_eq!(code, QueryErrorCode::TimedOut);
    assert!(message.contains("timed out"), "{message}");
}

#[test]
fn a_walk_over_a_terminals_values_past_the_deadline_fails_the_query_with_a_timeout() {
    // One routing path, so the routing walk enters too few nodes to read the clock, and a tag
    // terminal with more values than the value walk considers between two clock reads.
    let docs: Vec<_> = (0..500)
        .map(|doc| (doc + 1, vec![tags(&["red", &format!("m{doc}")])]))
        .collect();
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let group = |q: &mut Query| {
        let red = q.tag_values(field, 0, &["red"]);
        let x = q.tag_values(field, 1, &["x"]);
        let not_x = q.combine(QueryNodeType::Not, &[x]);
        let and = q.combine(QueryNodeType::Phrase, &[red, not_x]);
        q.group(field, and);
    };

    let mut q = Query::default();
    group(&mut q);
    assert_eq!(fixture.eval(&mut q).map(|ids| ids.len()), Some(500));

    fixture.expire_deadline();
    let mut q = Query::default();
    group(&mut q);
    let (code, message) = fixture.error(&mut q);
    assert_eq!(code, QueryErrorCode::TimedOut);
    assert!(message.contains("timed out"), "{message}");
}

#[test]
fn a_hybrid_request_reads_tag_terminals_with_zero_weight() {
    let docs = vec![
        (1, vec![tags(&["red", "steel"])]),
        (2, vec![tags(&["red", "wood"])]),
    ];
    let group = |q: &mut Query, field| {
        let red = q.tag_values(field, 0, &["red"]);
        q.group(field, red);
    };

    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    group(&mut q, field);
    assert_eq!(fixture.eval_leaf_weights(&mut q), vec![1.0, 1.0]);

    for flag in [
        QEFlag::IsHybridSearchSubquery,
        QEFlag::IsHybridVectorAggregateSubquery,
    ] {
        let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
        fixture.set_request_flag(flag);
        let field = fixture.field_index;
        let mut q = Query::default();
        group(&mut q, field);
        assert_eq!(
            fixture.eval_leaf_weights(&mut q),
            vec![0.0, 0.0],
            "{flag:?}"
        );
    }
}

#[test]
fn too_many_alternatives_fail_the_query() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    let m = q.tag_values(field, 1, &["m"]);
    let or = q.combine(QueryNodeType::Union, &[red, m]);
    q.group(field, or);
    let config = Config {
        max_nested_branches: 1,
        ..Config::default()
    };
    let (code, message) = fixture.error_with(&mut q, config);
    assert_eq!(code, QueryErrorCode::Limit);
    assert!(
        message.ends_with("NESTED group: the group expands to more than 1 alternatives"),
        "{message}"
    );
}

#[test]
#[expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "one SAFETY argument covers taking the index out of the field"
)]
fn a_field_without_an_index_matches_nothing() {
    let mut fixture = NestedFixture::priced(&paired());
    let field = fixture.field_index;
    // SAFETY: the field belongs to the fixture's spec, and nothing reads it concurrently. The
    // index is freed here, so the spec's teardown, which frees a null index as a no-op, does
    // not free it again.
    unsafe {
        let spec = fixture
            .ctx
            .sctx()
            .spec
            .as_ref()
            .expect("the fixture has a spec");
        let fs = &mut *spec.fields.add(field as usize);
        let index = fs.__bindgen_anon_1.nestedOpts.compoundIndex;
        drop(Box::from_raw(index.cast::<CompoundFieldIndex>()));
        fs.__bindgen_anon_1.nestedOpts.compoundIndex = ptr::null_mut();
    }
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    q.group(field, red);
    assert_eq!(fixture.eval(&mut q), None);
}

#[test]
fn an_excluded_infinite_end_leaves_out_infinite_values() {
    let docs = vec![
        (1, vec![priced("red", "m", f64::INFINITY)]),
        (2, vec![priced("red", "m", 5.0)]),
        (3, vec![priced("red", "m", f64::NEG_INFINITY)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let cases = [
        ((0.0, true), (f64::INFINITY, false), vec![2]),
        ((0.0, true), (f64::INFINITY, true), vec![1, 2]),
        ((f64::NEG_INFINITY, false), (10.0, true), vec![2]),
        ((f64::NEG_INFINITY, true), (10.0, true), vec![2, 3]),
    ];
    for (start, end, expected) in cases {
        let mut q = Query::default();
        let price = q.range_with(field, 2, start, end);
        q.group(field, price);
        assert_eq!(fixture.eval(&mut q), Some(expected), "{start:?} {end:?}");
    }
}
