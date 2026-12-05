"""The documents the orch-infra library unit tests feed to the YAML readers.

Port of the Rust below. Every file is public, cited by git blob id in `../rust_source_pins.tsv` (rows
`infra_lib`: path, blob, a public commit that carries it, the items ported); blobs are on `main` or on an open
draft PR, and a file whose cited items sit in a different blob than the first-read version is pinned to the blob
that carries them. A port is correct only if its documents hash to the identities the readers saw (README.md),
not because it matches the Rust text.
  crates/orch-infra/src/import/tests/line_break.rs
    matrix()                             -> matrix
    extra_matrix()                       -> extra_matrix
    expand() / breaks() / all_fixtures() -> expand / BREAKS / all_fixtures
    the_importer_never_reads_a_matrix_document_as_another_value
    a_raw_nel_reads_as_the_lf_it_is_to_1_0_or_the_document_is_refused
    a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands
                                         -> matrix_fixtures
    the_originally_failing_nel_cases_read_as_1_0_reads_them
    a_refusal_quotes_nothing_of_the_document
    an_escape_is_not_a_raw_break_and_is_still_imported
    the_byte_limit_counts_the_original_bytes_not_the_rewritten_text
    a_document_of_eighty_thousand_keys_is_checked_in_one_linear_pass
                                         -> line_break_singles
    struct Rng / SOUP / shaped() / generated()
    generated_documents_are_never_read_as_another_value
                                         -> Rng / SOUP / shaped / generated_documents
    task_with() / written() / writer_strings()
    files_the_writer_made_read_back_whole_or_are_refused
                                         -> writer_files
    an_implicit_key_is_read_or_refused_at_the_length_1_0_draws
                                         -> implicit_keys
  crates/orch-infra/src/import/document.rs
    line_break_tests::documents()        -> document_templates
    line_break_tests::a_raw_nel_is_read_back_as_1_0_reads_it_or_refused
    line_break_tests::a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands
                                         -> document_fixtures
    line_break_tests::a_raw_nel_folds_in_a_quoted_scalar_as_the_line_break_it_is
    line_break_tests::a_raw_nel_that_starts_a_continuation_line_reads_as_1_0_reads_it
    line_break_tests::an_escape_is_not_a_raw_break_and_is_still_imported
    line_break_tests::the_byte_limit_counts_a_nel_as_the_two_bytes_it_is
                                         -> document_singles
  crates/orch-infra/src/import/document.rs  (mod anchor_tests)
    a_repeated_anchor_name_is_refused_by_the_import_check  -> anchor_repeats
    a_name_outside_ascii_letters_digits_underscore_and_dash_is_refused -> anchor_names
    a_line_initial_tag_directive_is_refused_whatever_ends_the_line
                                         -> anchor_tag_directives
    one_leading_bom_is_accepted_and_counts_toward_the_byte_limit
    unique_anchors_aliases_and_merges_pass_the_import_check
    names_reset_at_a_document_and_the_second_document_is_still_refused
    the_import_decode_refuses_a_repeat_before_it_builds_a_value
    the_importers_check_fires_before_the_budgets_after_it
    the_shared_1_0_readers_refuse_a_repeat_and_keep_unique_anchors
    the_import_check_scans_scalars_once_and_adds_no_cap_of_its_own
                                         -> anchor_singles
  crates/orch-infra/src/import/tests/mod.rs
    yaml_aliases_tags_cycles_documents_and_expanded_depth_are_checked
    yaml_alias_and_merge_expansions_share_the_node_and_byte_budgets
    merge_values_match_the_guarded_legacy_reader
    budgets_refuse_one_over
    all_document_ceilings_accept_the_boundary_and_refuse_one_over
    depth_bombs_are_refused_on_a_small_stack
    exponential_alias_bomb_is_refused_before_building
                                         -> import_checks
  crates/orch-infra/src/import/tests/compatibility.rs
    effective_config_defaults_and_r109_document_count_are_distinct
    index_damage_distinguishes_unreadable_streams_from_bad_array_entries
    a_config_that_does_not_scan_stops_before_its_documents_are_counted
                                         -> compatibility_documents
  crates/orch-infra/src/import/preflight/tests.rs
    task_yaml() / bomb() / running_source() / entry()
    required_confirmations_and_assumed_stopped_are_not_truncated_at_the_finding_cap
    two_task_ids_that_differ_only_in_case_are_refused_before_any_write
    a_document_id_must_be_its_files_stem_and_stems_stay_in_the_alphabet
    a_workspace_under_another_spelling_of_a_task_id_is_refused_unopened
    a_message_that_a_parser_quotes_is_cut_and_escaped
    the_report_of_refusals_is_bounded   -> preflight_task_files / preflight_singles
  crates/orch-infra/src/import/preflight/native_tests.rs
    teams_retain_every_filename_rank_and_recheck_hash_and_cancellation
                                         -> preflight_team_files
    native_load_refuses_same_length_changes_after_prepare
    task_load_refuses_byte_identical_file_or_directory_replacement
    missing_indexed_file_and_unlisted_files_resume_with_dense_ranks
    known_settings_preserve_types_and_extensions_cannot_smuggle_policy
    selected_catalogue_producers_fit_equality_and_refuse_one_over_without_source_changes
                                         -> preflight_native_task_files / preflight_singles
    staged_task_source()
    task_resume_rejects_replaced_or_changed_source_or_a_replaced_directory
    staged_source_prefix_allows_appends_and_keeps_completed_task_positions
                                         -> staged_task_files
  crates/orch-infra/src/import/preflight.rs
    config_hash_reload_has_fixed_read_requests -> preflight_singles
  crates/orch-infra/src/sqlite/storage/import_batch.rs
    state_tests::prepared()              -> import_batch_state_files
    team_tests::prepared_team_large_description_survives_fresh_t11_read_only_native_reader
                                         -> import_batch_team_file
  crates/orch-infra/src/storage/org_templates/{mod,tests}.rs
    init_bundle() over builtin("a-team")  -> org_template_bundle
    the identity, schema and repair tests -> org_root_identity_files
    the authored and hostile documents    -> org_template_literals
    the NEL, LS, PS and BOM documents     -> org_template_line_breaks
  crates/orch-infra/src/storage/fs_utils.rs  (mod tests, mod c0_rereview)
                                         -> fs_utils_documents / fs_utils_c0_documents
  crates/orch-infra/src/storage/{task,goal,team,agent,index}.rs
    the entity files the file stores write and read back -> entity_store_files
  crates/orch-infra/src/storage/{config,global_config,remote}.rs
                                         -> config_store_files / DEFAULT_CONFIG
  crates/orch-core/src/test_support/factories.rs
    FACTORY_TIMESTAMP / make_task() / make_agent() -> TIMESTAMP / make_task / make_agent
  crates/orch-domain/src/org_templates/a-team/org.yml -> A_TEAM_ORG
  crates/orch-domain/src/org_templates/a-team/agents/*.yml
    the 27 authored agent definitions, read from the corpus's own `fixtures/` copies
    rather than embedded here           -> org_template_bundle

Every document is what a test passed to a reader: `text.as_bytes()`, so UTF-8. Nothing here
reads a project, a home directory or a real agent; the few absolute-looking paths are
invented by the Rust generators themselves and are flagged where they occur.
"""

import copy
import json
import os

import _infra_emit as emit

NEL = '\u0085'
LS = ' '
PS = ' '

# `orch_core::test_support::FACTORY_TIMESTAMP`, and the one the line_break tests hard-code.
TIMESTAMP = '2025-01-01T00:00:00.000Z'

# libyaml draws an implicit key at 1,024 characters; `REPORT_LIMIT` bounds a preflight report.
REPORT_LIMIT = 1000


# =========================================================================================
# import/tests/line_break.rs — the matrix
# =========================================================================================


def matrix():
    """Scalar style x key or value x where the break stands. `{B}` is the break."""
    out = []
    for q, style in (("'", 'single'), ('"', 'double')):
        out += [
            (f'{style}.value.middle', f'k: {q}a{{B}}b{q}\n'),
            (f'{style}.value.start', f'k: {q}{{B}}ab{q}\n'),
            (f'{style}.value.end', f'k: {q}ab{{B}}{q}\n'),
            (f'{style}.value.alone', f'k: {q}{{B}}{q}\n'),
            (f'{style}.value.blank_after', f'k: {q}a{{B}} b{q}\n'),
            (f'{style}.value.blank_before', f'k: {q}a {{B}}b{q}\n'),
            (f'{style}.value.line_start', f'k: {q}a\n  {{B}}b{q}\n'),
            (f'{style}.value.line_end', f'k: {q}a{{B}}\n  b{q}\n'),
            (f'{style}.value.own_line', f'k: {q}a\n  {{B}}\n  b{q}\n'),
            (f'{style}.value.own_line_col0', f'k: {q}a\n{{B}}\n  b{q}\n'),
            (f'{style}.value.in_sequence', f'- {q}a{{B}}b{q}\n'),
            (f'{style}.value.in_flow', f'k: [{q}a{{B}}b{q}, c]\n'),
            (f'{style}.key.middle', f'{q}a{{B}}b{q}: v\n'),
            (f'{style}.key.start', f'{q}{{B}}ab{q}: v\n'),
            (f'{style}.key.end', f'{q}ab{{B}}{q}: v\n'),
            (f'{style}.key.blank_after', f'{q}a{{B}} b{q}: v\n'),
            (f'{style}.key.explicit_multiline', f'? {q}a{{B}}\n  b{q}\n: v\n'),
            (f'{style}.key.in_flow', f'{{{q}a{{B}}b{q}: 1}}\n'),
        ]
    out += [
        ('plain.value.middle', 'k: a{B}b\n'),
        ('plain.value.start', 'k: {B}ab\n'),
        ('plain.value.end', 'k: ab{B}\n'),
        ('plain.value.alone', 'k: {B}\n'),
        ('plain.value.blank_after', 'k: a{B} b\n'),
        ('plain.value.blank_before', 'k: a {B}b\n'),
        ('plain.value.line_start', 'k: a\n  {B}b\n'),
        ('plain.value.line_end', 'k: a{B}\n  b\n'),
        ('plain.value.own_line', 'k: a\n  {B}\n  b\n'),
        ('plain.value.own_line_col0', 'k: a\n{B}\n  b\n'),
        ('plain.value.in_sequence', '- a{B}b\n'),
        ('plain.value.in_flow', 'k: [a{B}b, c]\n'),
        ('plain.value.number', 'k: 1{B}2\n'),
        ('plain.key.middle', 'a{B}b: v\n'),
        ('plain.key.start', '{B}ab: v\n'),
        ('plain.key.end', 'ab{B}: v\n'),
        ('plain.key.blank_after', 'a{B} b: v\n'),
        ('plain.key.explicit_multiline', '? a{B}\n  b\n: v\n'),
        ('plain.key.in_flow', '{a{B}b: 1}\n'),
    ]
    for c, style in (('|', 'literal'), ('>', 'folded')):
        out += [
            (f'{style}.value.middle', f'k: {c}\n  a{{B}}b\n'),
            (f'{style}.value.start', f'k: {c}\n  {{B}}ab\n'),
            (f'{style}.value.end', f'k: {c}\n  ab{{B}}\n'),
            (f'{style}.value.own_line', f'k: {c}\n  a\n  {{B}}\n  b\n'),
            (f'{style}.value.line_start_col0', f'k: {c}\n  a\n{{B}}  b\n'),
            (f'{style}.value.blank_after', f'k: {c}\n  a{{B}} b\n'),
            (f'{style}.value.blank_before', f'k: {c}\n  a {{B}}b\n'),
            (f'{style}.value.more_indented', f'k: {c}\n  a\n   {{B}}b\n'),
            (f'{style}.value.keep', f'k: {c}+\n  a{{B}}\n\n'),
            (f'{style}.value.strip', f'k: {c}-\n  a{{B}}\n'),
            (f'{style}.value.first_line', f'k: {c}\n{{B}}  a\n'),
            (f'{style}.value.after_header', f'k: {c}{{B}}  a\n'),
            (f'{style}.value.header_comment', f'k: {c} # c{{B}}  a\n'),
            (f'{style}.value.in_sequence', f'- {c}\n  a{{B}}b\n'),
            (f'{style}.key.middle', f'? {c}\n  a{{B}}b\n: v\n'),
            (f'{style}.key.start', f'? {c}\n  {{B}}ab\n: v\n'),
            (f'{style}.key.end', f'? {c}\n  ab{{B}}\n: v\n'),
        ]
    # Where no scalar is: structure, comments, directives, properties.
    out += [
        ('structure.after_colon', 'k:{B}v\n'),
        ('structure.between_pairs', 'a: 1{B}b: 2\n'),
        ('structure.after_value', 'a: 1 {B}\nb: 2\n'),
        ('structure.comment_end', 'a: 1 # c{B}b: 2\n'),
        ('structure.comment_start', '# c{B}d\na: 1\n'),
        ('structure.leading', '{B}a: 1\n'),
        ('structure.blank_line', 'a: 1\n{B}\nb: 2\n'),
        ('structure.trailing', 'a: 1\n{B}'),
        ('structure.after_document_start', '---{B}a: 1\n'),
        ('structure.directive', '%YAML 1.1{B}---\na: 1\n'),
        ('structure.indent', 'a:\n  b: 1{B}  c: 2\n'),
        ('structure.in_flow_sequence', 'a: [1,{B}2]\n'),
        ('structure.in_flow_mapping', 'a: {b: 1,{B}c: 2}\n'),
        ('structure.anchor', 'a: &x{B}1\nb: *x\n'),
        ('structure.tag', 'a: !!str{B}1\n'),
        ('structure.after_dash', '-{B}a\n'),
        ('structure.nested_sequence', '- - a{B}  - b\n'),
        ('structure.escaped_line_break', 'k: "a\\{B}  b"\n'),
        ('structure.merge_key', 'a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n'),
        # A CR before a NEL is a break of its own, and CRLF stays one.
        ('neighbour.cr_before', "k: 'a\r{B}b'\n"),
        ('neighbour.crlf_before', "k: 'a\r\n{B}b'\n"),
        ('neighbour.lf_after', "k: 'a{B}\nb'\n"),
        ('neighbour.crlf_after', "k: 'a{B}\r\nb'\n"),
        ('neighbour.two', "k: 'a{B}{B}b'\n"),
        ('neighbour.cr_run', "k: 'a\r\r{B}b'\n"),
    ]
    return out


# Block scalars with no text: every header, every body of blanks, blank lines and breaks.
_BLOCK_BLANK_BODIES = (
    ('empty', ''),
    ('blank_line', '\n'),
    ('two_blank_lines', '\n\n'),
    ('space_line', '  \n'),
    ('deep_space_line', '     \n'),
    ('tab_line', '  \t\n'),
    ('space_then_blank', '  \n\n'),
    ('blank_then_space', '\n  \n'),
    ('space_lines', '  \n  \n'),
    ('mixed', '  \n \n   \n'),
    ('no_final_break', '  '),
    ('break_then_space_tail', '\n  '),
    ('break_in_space', ' {B} \n'),
    ('break_alone', '  {B}\n'),
    ('text_after', '  \n  a\n'),
    ('text_before', '  a\n  \n'),
    ('blanks_between', '  a\n  \n  \n  b\n'),
)

# Block scalars with text: where the text ends, where the final break is missing, and what
# blank lines stand around it.
_BLOCK_TEXT_BODIES = (
    ('a', '  a'),
    ('a_nl', '  a\n'),
    ('a_nlnl', '  a\n\n'),
    ('a_sp_tail', '  a\n  '),
    ('a_blank_tail', '  a\n  \n'),
    ('a_two_blank_tail', '  a\n\n\n'),
    ('lead_blank', '\n  a\n'),
    ('lead_space', '  \n  a'),
    ('more_indented', '  a\n    b\n  c\n'),
    ('more_indented_tail', '  a\n    b'),
    ('trailing_blank_in_line', '  a \n'),
    ('two_lines', '  a\n  b'),
    ('two_lines_nl', '  a\n  b\n'),
    ('fold_blank', '  a\n\n  b\n'),
    ('comment_after', '  a\n# c\n'),
    ('end_marker', '  a\n...\n'),
)

_FLOW_KEY_SEPARATORS = (
    ('\n', 'lf'),
    ('\n  ', 'lf_indent'),
    (' \n ', 'blank_lf_blank'),
    ('\r\n', 'crlf'),
    ('\r', 'cr'),
    ('{B}', 'break'),
)


def extra_matrix():
    """Shapes the first matrix does not hold, with no break character in them (`{B}` stays
    for the ones that take it): a literal or folded scalar of whitespace only, and a key
    that stands across lines in a flow collection."""
    out = []
    for style in ('|', '>'):
        for chomp in ('', '-', '+'):
            for indent in ('', '1', '2', '4'):
                header = f'{style}{chomp}{indent}'
                for name, body in _BLOCK_BLANK_BODIES:
                    out += [
                        (f'blockws.{header}.{name}', f'k: {header}\n{body}'),
                        (f'blockws.{header}.{name}.then_key', f'k: {header}\n{body}z: 1\n'),
                        (f'blockws.{header}.{name}.root', f'{header}\n{body}'),
                        (f'blockws.{header}.{name}.seq', f'- {header}\n{body}- b\n'),
                    ]
    for style in ('|', '>'):
        for chomp in ('', '-', '+'):
            header = f'{style}{chomp}'
            for name, body in _BLOCK_TEXT_BODIES:
                out += [
                    (f'blocktext.{header}.{name}', f'k: {header}\n{body}'),
                    (f'blocktext.{header}.{name}.root', f'{header}\n{body}'),
                    (f'blocktext.{header}.{name}.then_key', f'k: {header}\n{body}\nz: 1\n'),
                ]
    # A key across lines in a flow collection, in every style, with every separator.
    for open_, close, style in (("'", "'", 'single'), ('"', '"', 'double'), ('', '', 'plain')):
        for sep, sepname in _FLOW_KEY_SEPARATORS:
            key = f'{open_}a{sep}b{close}'
            out += [
                (f'flowkey.{style}.{sepname}.map', f'{{{key}: 1}}\n'),
                (f'flowkey.{style}.{sepname}.map_in_map', f'k: {{{key}: 1, c: 2}}\n'),
                (f'flowkey.{style}.{sepname}.seq_pair', f'[{key}: 1]\n'),
                (f'flowkey.{style}.{sepname}.seq_pair_in_map', f'k: [x, {key}: 1]\n'),
                (f'flowkey.{style}.{sepname}.explicit', f'{{? {key} : 1}}\n'),
                (f'flowkey.{style}.{sepname}.value_only', f'{{k: {key}}}\n'),
                (f'flowkey.{style}.{sepname}.no_value', f'{{{key}, c}}\n'),
                (f'flowkey.{style}.{sepname}.block_key', f'{key}: 1\n'),
            ]
    # The line before the colon, in a flow mapping (the key is on one line, the colon is not).
    long = 'a' * 1100
    out += [
        ('flowkey.colon_next_line', '{a\n: 1}\n'),
        ('flowkey.colon_next_line_quoted', "{'a'\n: 1}\n"),
        ('flowkey.json_like', "{'a':\n 1}\n"),
        ('flowkey.long', f'{{{long}: 1}}\n'),
        ('blockkey.long', f'{long}: 1\n'),
        ('blockkey.long_quoted', f"'{long}': 1\n"),
    ]
    return out


BREAKS = (('LF', '\n'), ('NEL', NEL), ('LS', LS), ('PS', PS))


def expand(templates):
    """`expand(templates, &breaks())`: a template that holds `{B}` yields one document per
    break; one that does not yields itself, because the first break is the LF."""
    for name, template in templates:
        if '{B}' in template:
            for label, char in BREAKS:
                yield f'{name}.{label}', template.replace('{B}', char)
        else:
            yield name, template


def all_fixtures():
    yield from expand(matrix())
    yield from expand(extra_matrix())


def matrix_fixtures():
    """Every fixture, as the three matrix tests read it. The LS and PS tests go through
    `check_yaml` and the NEL test through `decode_yaml`, over the same bytes."""
    for name, text in all_fixtures():
        yield f'matrix#{name}', text


def line_break_singles():
    """The documents the remaining line_break.rs tests write out one by one."""
    cases = []
    # the_originally_failing_nel_cases_read_as_1_0_reads_them
    cases += [
        f"'a{NEL}b'\n",
        f'"a{NEL}b"\n',
        f"k: 'a{NEL}  b'\n",
        f'k: a{NEL}  b\n',
        f"k: 'a{NEL}\n  b'\n",
        "k: 'a\nb'\n",
    ]
    # a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands, past the matrix:
    # where no scalar is — a comment, a directive, between tokens.
    cases += [
        f'# c{LS}d\na: 1\n',
        f'a: 1 # c{PS}\n',
        f'%YAML 1.1{LS}---\na: 1\n',
        f'a: [1,{LS}2]\n',
    ]
    # a_refusal_quotes_nothing_of_the_document. `private-marker` is the test's own invented
    # text: the assertion is that the refusal repeats none of it.
    cases += [
        f"k: 'private-marker{LS}more'\n",
        'k: |\n   \n',
        'k: |\n  private-marker',
        "{'private-marker\nmore': 1}\n",
    ]
    # an_escape_is_not_a_raw_break_and_is_still_imported
    cases += [f'k: "a{escape}b"\n' for escape in ('\\N', '\\L', '\\P')]
    # the_byte_limit_counts_the_original_bytes_not_the_rewritten_text: 10 bytes, then 11.
    cases += [f'k: a{NEL}  b\n', f'k: a{NEL}  bc\n']
    for index, text in enumerate(cases):
        yield f'line_break_singles#{index}', text

    # a_document_of_eighty_thousand_keys_is_checked_in_one_linear_pass
    block = ''.join(f"k{i}: 'v'\n" for i in range(80_000))
    flow = '{%s}\n' % ', '.join(f'k{i}: 1' for i in range(80_000))
    yield 'eighty_thousand_keys#block', block
    yield 'eighty_thousand_keys#flow', flow
    yield 'eighty_thousand_keys#nel', block.replace('\n', NEL, 1)


# =========================================================================================
# import/tests/line_break.rs — the generated documents
# =========================================================================================


_U64 = 0xFFFFFFFFFFFFFFFF


class Rng:
    """`struct Rng`: xorshift64, with Rust's wrapping u64 shifts."""

    __slots__ = ('state',)

    def __init__(self, seed):
        self.state = seed

    def next(self):
        state = self.state
        state ^= (state << 13) & _U64
        state ^= state >> 7
        state ^= (state << 17) & _U64
        self.state = state
        return state

    def below(self, bound):
        return self.next() % bound

    def pick(self, of):
        return of[self.below(len(of))]


# `const SOUP: [&str; 52]`, in order — the duplicated entries weight the draw.
SOUP = (
    'a', 'b', '1', ' ', '  ', '\t', '\n', '\n', '\r', '\r\n', NEL, NEL, LS, PS,
    ':', ': ', '- ', '? ', "'", '"', '\\', '|', '>', '|-', '>+', '|+', '|2',
    '#', ' #', '&x', '*x', '!!str ', '---', '...', '%YAML 1.1', '[', ']', '{', '}',
    ',', '~', 'true', '<<', '\\N', 'k: ', '\n  ', '\n    ', '? a\n: ', '{a: ',
    "'a\n b'", ' ', '\n- ',
)

_PIECES = ('a', 'b c', ' ', '\n  ', '\n', '\r\n', NEL, LS, 'x:', '#', '-', '\n\n', '  ', '\t')
_KEY_SEPARATORS = (': ', ':', ': ', ':\n  ', '')
_ENTRY_TAILS = ('\n', '\n', NEL, '\r\n', ' # c\n', '')


def shaped(rng):
    """`shaped()`: a document shaped like YAML — a few entries, each a key and a value in a
    random style. The draw order is the order the Rust expressions are evaluated in."""
    out = []
    for _ in range(1 + rng.below(3)):
        kind = rng.below(4)
        if kind == 0:
            out.append('k')
        elif kind == 1:
            out.append("'%s'" % rng.pick(_PIECES))
        elif kind == 2:
            out.append('"%s"' % rng.pick(_PIECES))
        else:
            out.append('? %s\n' % rng.pick(_PIECES))
        out.append(rng.pick(_KEY_SEPARATORS))
        body = ''.join(rng.pick(_PIECES) for _ in range(1 + rng.below(4)))
        wrap = rng.below(8)
        if wrap == 0:
            out.append(f"'{body}'")
        elif wrap == 1:
            out.append(f'"{body}"')
        elif wrap == 2:
            out.append(body)
        elif wrap == 3:
            out.append(f'|\n  {body}')
        elif wrap == 4:
            out.append(f'>-\n  {body}')
        elif wrap == 5:
            out.append(f'|+\n  {body}')
        elif wrap == 6:
            out.append(f'{{{body}: 1}}')
        else:
            out.append(f'[{body}, c]')
        out.append(rng.pick(_ENTRY_TAILS))
    return ''.join(out)


def generated(seed, rounds):
    """`generated()`: an even round draws a soup of 3 to 16 fragments, an odd one a shaped
    document."""
    rng = Rng(seed)
    for round_ in range(rounds):
        if round_ % 2 == 0:
            count = 3 + rng.below(14)
            yield ''.join(SOUP[rng.below(len(SOUP))] for _ in range(count))
        else:
            yield shaped(rng)


def generated_documents():
    """generated_documents_are_never_read_as_another_value.

    `generated_documents_soak` is `#[ignore]`d, so its 25 further seeds never ran."""
    for index, text in enumerate(generated(0x9E37_79B9_7F4A_7C15, 40_000)):
        yield f'generated#{index}', text


# =========================================================================================
# import/document.rs — line_break_tests
# =========================================================================================


def document_templates():
    """`line_break_tests::documents()`: one document per scalar style, as a key and as a
    value, with `{B}` at the start of a line, in the middle of the text and at the end."""
    out = []
    for open_, close, style in (("'", "'", 'single'), ('"', '"', 'double'), ('', '', 'plain')):
        for place, body in (
            ('start', '{B}ab'),
            ('middle', 'a{B}b'),
            ('end', 'ab{B}'),
            ('line_start', 'a\n  {B}b'),
            ('line_end', 'a{B}\n  b'),
        ):
            scalar = f'{open_}{body}{close}'
            out += [
                (f'{style} value {place}', f'k: {scalar}\n'),
                (f'{style} key {place}', f'{scalar}: v\n'),
                (f'{style} explicit key {place}', f'? {scalar}\n: v\n'),
            ]
    for header, style in (('|', 'literal'), ('>', 'folded')):
        for place, body in (
            ('start', '{B}ab'),
            ('middle', 'a{B}b'),
            ('end', 'ab{B}'),
            ('own_line', 'a\n  {B}\n  b'),
        ):
            out += [
                (f'{style} value {place}', f'k: {header}\n  {body}\n'),
                (f'{style} explicit key {place}', f'? {header}\n  {body}\n: v\n'),
            ]
    return out


def document_fixtures():
    """The NEL document of every template, the LF twin the NEL test checks beside it, and
    the LS and PS documents the refusal test checks."""
    for name, template in document_templates():
        for label, char in (('NEL', NEL), ('LF', '\n'), ('LS', LS), ('PS', PS)):
            yield f'document_line_break#{name}.{label}', template.replace('{B}', char)


def document_singles():
    cases = [
        f"'a{NEL}b'\n",
        f'"a{NEL}b"\n',
        f"k: 'a{NEL}  b'\n",
        f'k: "a\\Nb"\n',
        f'k: "a\\Lb"\n',
        f'k: "a\\Pb"\n',
        f'k: a{NEL}  b\n',
        f'k: a{NEL}  bc\n',
    ]
    for index, text in enumerate(cases):
        yield f'document_singles#{index}', text


# =========================================================================================
# import/tests/line_break.rs — an implicit key around the length 1.0 draws
# =========================================================================================


def implicit_keys():
    """an_implicit_key_is_read_or_refused_at_the_length_1_0_draws: every shape, around the
    line libyaml draws at 1,024 characters."""
    for n in range(1016, 1031):
        plain = 'a' * n
        for index, shape in enumerate((
            f'{plain}: 1\n',
            f"'{plain}': 1\n",
            f'"{plain}": 1\n',
            f'{plain} : 1\n',
            f'{{{plain}: 1}}\n',
            f"{{'{plain}': 1}}\n",
            f'{{{plain} : 1}}\n',
            f'{{{plain}  : 1, b: 2}}\n',
            f'[{plain}: 1]\n',
            f"['{plain}': 1]\n",
            f"k: {{'{plain}': 1}}\n",
            f'? {plain}\n: 1\n',
            f'{{? {plain} : 1}}\n',
        )):
            yield f'implicit_key#{n}.{index}', shape


# =========================================================================================
# import/tests/line_break.rs — files the 1.0 writer made
# =========================================================================================


_WRITER_PLAIN_STRINGS = (
    '', ' ', '  ', '\t', '\n', '\n\n', '\n\n\n', ' \n', '\n ', ' \n ', '  \n  \n', '\n \n',
    'a', 'a\n', 'a\n\n', 'a\n ', 'a\n  ', ' a', ' a\n', 'a ', 'a \n', '\na', '\n\na', '\ta',
    'a\tb', 'a\n\tb', 'a\n\nb', 'a\n \nb', 'a\n  b\n', '  a\n    b\n', 'a: b', '- a', '# a',
    'a # b', "'a'", '"a"', 'a\\b', '|', '>', '-', '?', '~', 'null', '1', '1.5', 'true',
    '&a', '*a', '!a', '%a', '@a', '`a', 'a\r\nb', 'a\rb', '\r', '\r\n',
)

_WRITER_BREAK_SHAPES = (
    'alpha{B}beta', '{B}alpha', 'alpha{B}', '{B}', '{B}{B}', ' {B}', '{B} ',
    'alpha {B}beta', 'alpha{B} beta', 'alpha\n{B}beta', 'alpha{B}\nbeta',
    'alpha\nbeta{B}gamma', 'alpha{B}{B}beta', '- alpha{B}beta: gamma',
    'alpha\n\n{B}\nbeta', '\n{B}\n', 'alpha{B}\n', 'alpha\n{B}',
)


def writer_strings():
    """Strings of every shape the 1.0 writer might meet: whitespace only, blank lines,
    trailing and leading blanks, tabs, and each break character beside text, blanks and
    breaks."""
    out = list(_WRITER_PLAIN_STRINGS)
    for char in (NEL, LS, PS):
        out += [shape.replace('{B}', char) for shape in _WRITER_BREAK_SHAPES]
    return out


def task_with(description, title):
    """`task_with()`, in `struct Task` field order. Every field it leaves `None` carries
    `skip_serializing_if = "Option::is_none"`, so the writer emits none of them; `labels`
    and `depends_on` are plain `Vec`s and are emitted even when empty."""
    return {
        'id': 'tsk_a',
        'title': title,
        'description': description,
        'status': 'todo',
        'priority': 2,
        'labels': [],
        'depends_on': [],
        'created_at': TIMESTAMP,
        'updated_at': TIMESTAMP,
        'attempts': 0,
        'max_attempts': 3,
    }


def writer_files():
    """files_the_writer_made_read_back_whole_or_are_refused: `written()` writes the task
    with the repository's own `write_yaml` and reads the file straight back, so the
    document is those bytes. The temporary directory's name never enters them."""
    for index, text in enumerate(writer_strings()):
        for place, task in (('description', task_with(text, 't')),
                            ('title', task_with('d', text))):
            yield f'writer_files#{index}.{place}', emit.write_yaml(task)


# =========================================================================================
# import/preflight — task, team and config files a preflight walk reads
# =========================================================================================


def preflight_task_yaml(task_id):
    """`preflight::tests::task_yaml()`."""
    return (
        f'id: {task_id}\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n'
        f"created_at: '{TIMESTAMP}'\nupdated_at: '{TIMESTAMP}'\n"
        'attempts: 0\nmax_attempts: 3\n'
    )


def preflight_native_task_yaml(task_id, title):
    """The task file `native_tests.rs` writes inline, with its own title and description."""
    return (
        f'id: {task_id}\ntitle: {title}\ndescription: source file\nstatus: todo\npriority: 1\n'
        f"created_at: '{TIMESTAMP}'\nupdated_at: '{TIMESTAMP}'\n"
        'attempts: 0\nmax_attempts: 3\n'
    )


# The ids `preflight/tests.rs` writes a `task_yaml()` file for and then reads, past the
# `tsk_run_r*` run. The files the walk refuses before reading — a stem outside the alphabet
# (`tsk a`, `tsk\u{e9}`, `.`, `..`), a FIFO, a socket, a hard link, and the files of
# a_listing_over_the_entry_limit_is_refused_before_any_document_is_read — never reach a
# reader, so they are no documents.
_PREFLIGHT_TASK_IDS = (
    'tsk_a', 'tsk_b', '..a', 'tsk.a..b', 'tsk_Case', 'tsk_case', 'tsk_cas3', 'TSK_CASE',
)


def preflight_task_files():
    """Every `task_yaml()` file, including the `REPORT_LIMIT + 1` running tasks of
    required_confirmations_and_assumed_stopped_are_not_truncated_at_the_finding_cap."""
    for task_id in _PREFLIGHT_TASK_IDS:
        yield f'preflight_task#{task_id}', preflight_task_yaml(task_id)
    for i in range(REPORT_LIMIT + 1):
        yield f'preflight_task#tsk_run_r{i}', preflight_task_yaml(f'tsk_run_r{i}')


def preflight_team_files():
    """teams_retain_every_filename_rank_and_recheck_hash_and_cancellation: 1,002 ranked
    team files and two short names, then the one the test rewrites to check the hash."""
    def team(team_id, name):
        return (
            f'id: {team_id}\nname: {name}\nstatus: active\nmembers: []\ntask_pool: []\n'
            'lead_agent_id: absent\ncreated_at: opaque\nupdated_at: opaque\n'
            'config: {auto_claim: false}\n'
        )

    ids = [f't{i:04}' for i in range(1002)] + ['a', 'a-b']
    for team_id in ids:
        yield f'preflight_team#{team_id}', team(team_id, 'original')
    # The test then rewrites row 0's name to `modified`, but that load fails on the source
    # hash before the bytes reach a reader, so the rewritten file is no document.


def preflight_run_task_files():
    """The task files of the in-flight-run tests: `entry()` derives a task id from each run
    id, and `running_source()` writes a `task_yaml()` file for it. Also the attachment
    fixture of native_tests.rs, written with `serde_yaml_ng::to_string` rather than
    `fs_utils::write_yaml`, so its timestamps stay unquoted."""
    for run in ('run_zero', 'run_one', 'run_big', 'run_max'):
        yield f'preflight_task#tsk_{run}', preflight_task_yaml(f'tsk_{run}')
    task = make_task()
    task.update(id='attached',
                attachments=['bytes.bin', 'bytes.bin', '../never-opened'])
    yield 'preflight_native_task#attached', emit.to_string(task)


def preflight_native_task_files():
    # The `modified` rewrite of the `original` file is refused on the source hash before it
    # reaches a reader, so only the two authored files are documents.
    yield ('preflight_native_task#retained.original',
           preflight_native_task_yaml('retained', 'original'))
    yield ('preflight_native_task#retained.synthetic',
           preflight_native_task_yaml('retained', 'synthetic'))
    for task_id in ('zulu', 'alpha', 'unlisted_z', 'unlisted_a'):
        yield (f'preflight_native_task#{task_id}',
               preflight_native_task_yaml(task_id, 'synthetic'))


def preflight_singles():
    # native_tests.rs: known_settings_preserve_types_and_extensions_cannot_smuggle_policy,
    # then the `{}` it rewrites the file to; and the config of
    # selected_catalogue_producers_fit_equality_and_refuse_one_over_without_source_changes.
    yield ('preflight_config#known_settings',
           'project: {name: synthetic}\nscheduling: {max_concurrent_agents: 2}\n'
           'preapproval: true\nrun_cap: 99\n'
           'prompt: {template: custom, extension: ignored}\n')
    yield 'preflight_config#empty', '{}\n'
    yield 'preflight_config#catalogue', 'project: {name: synthetic}\n'
    # preflight.rs: config_hash_reload_has_fixed_read_requests pads `{} #` to the byte
    # ceiling with spaces. It then overwrites the first byte, but that reload fails on the
    # source hash before the bytes reach a reader.
    yield 'preflight_config#ceiling', '{} #' + ' ' * (1048576 - 4)
    # tests.rs: a depth bomb that no limit lets through, and the report-bounding file.
    yield 'preflight_singles#bomb', '[' * 100 + '0' + ']' * 100
    yield 'preflight_singles#custom_tag', 'id: !custom abc\n'
    # tests.rs: a_message_that_a_parser_quotes_is_cut_and_escaped. The ESC is the point.
    yield 'preflight_singles#hostile', 'id: %s\x1b[31m\nstatus: [' % ('x' * 10_000)


# =========================================================================================
# The entity factories, and the documents serialized from them
# =========================================================================================


def make_task():
    """`orch_core::test_support::make_task()`, in `struct Task` field order, with the
    `skip_serializing_if = "Option::is_none"` fields left out."""
    return {
        'id': 'tsk_test1',
        'title': 'Test task',
        'description': 'desc',
        'status': 'todo',
        'priority': 3,
        'labels': [],
        'depends_on': [],
        'created_at': TIMESTAMP,
        'updated_at': TIMESTAMP,
        'attempts': 0,
        'max_attempts': 3,
    }


def make_agent():
    """`orch_core::test_support::make_agent()`, in `struct Agent` field order. `role`,
    `autonomous`, `last_error` and `remote` are `None` and `capabilities` is empty, so
    serde skips all five."""
    return {
        'id': 'agt_test1',
        'name': 'TestAgent',
        'adapter': 'shell',
        'config': {
            'approval_policy': 'auto',
            'max_turns': 50,
            'timeout_ms': 3_600_000,
            'stall_timeout_ms': 300_000,
        },
        'status': 'idle',
        'stats': {
            'tasks_completed': 0,
            'tasks_failed': 0,
            'total_runs': 0,
            'total_runtime_ms': 0,
        },
    }


def _compact_json(value):
    """`serde_json::to_string`: no space after a separator, and the declaration order
    serde emits (`serde_json`'s `preserve_order` feature is on for a `Value`)."""
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


def staged_task_files():
    """`native_tests.rs::staged_task_source()` writes `serde_yaml_ng::to_string(&task)`
    straight out — the repository's ambiguous-scalar quoting is not applied, so the
    timestamps stay unquoted."""
    def staged(labels, external):
        task = make_task()
        task['id'] = 'staged'
        task['labels'] = [f'label{i:05}' for i in range(labels)]
        if external:
            task['description'] = 'external detail \xe9' * 8000
            task['labels'] += ['x' * 70_000, 'label00000']
            task['depends_on'] = ['dep_b', 'dep_a', 'dep_a', 'd' * 70_000]
            task['scope'] = ['z/**', 'a/**', 'a/**', 's' * 70_000]
        return task

    # The label counts the staging tests ask for, at and around the node and byte bounds.
    for labels in (995, 996, 997, 1001, 1994, 1995, 1996):
        yield f'staged_task#labels={labels}', emit.to_string(staged(labels, False))

    # task_resume_rejects_replaced_or_changed_source_or_a_replaced_directory mutates the
    # external source three ways: one byte longer, a changed title, a changed id.
    external = emit.to_string(staged(1001, True))
    yield 'staged_task#external', external
    yield 'staged_task#external.size', external + '\n'
    yield 'staged_task#external.hash', external.replace('Test task', 'Next task')
    yield 'staged_task#external.order', external.replace('id: staged', 'id: earlier')

    # staged_source_prefix_allows_appends_and_keeps_completed_task_positions re-serializes
    # the loaded task under two further ids, with no labels and a done status.
    for task_id in ('successor', 'third'):
        task = staged(1001, False)
        task['id'] = task_id
        task['labels'] = []
        task['status'] = 'done'
        yield f'staged_task#{task_id}', emit.to_string(task)


def preflight_running_agent():
    """`running_source()` writes `serde_json::to_string(&agent)` into `agents/agt_a.yml`:
    JSON in a `.yml` file, which the YAML readers accept."""
    agent = make_agent()
    agent['id'] = 'agt_a'
    agent['config']['approval_policy'] = 'manual'
    yield 'preflight_agent#agt_a', _compact_json(agent)


def import_batch_state_files():
    """`import_batch::state_tests::prepared(matched = true)` writes each entity as
    `serde_json::to_vec(&serde_json::to_value(entity))` — compact JSON, again in `.yml`."""
    task = make_task()
    task['status'] = 'in_progress'
    task['labels'] = [f'label{i}' for i in range(1001)]
    yield 'import_batch_state#task', _compact_json(task)

    agent = make_agent()
    del agent['config']['approval_policy']
    agent['status'] = 'running'
    # `current_task` stands between `status` and `stats` in `struct Agent`.
    agent = {
        **{k: v for k, v in agent.items() if k not in ('stats',)},
        'current_task': task['id'],
        'stats': agent['stats'],
    }
    yield 'import_batch_state#agent', _compact_json(agent)


def import_batch_team_file():
    """`import_batch::team_tests::prepared_team_large_description_survives_fresh_t11_read_only_native_reader`:
    a team whose description is over 64 KiB, through `serde_yaml_ng::to_string`. Its lines
    end in a space, so the emitter cannot use a literal block and double-quotes it."""
    team = {
        'id': 't',
        'name': 'synthetic',
        'description': '\xe9\nsynthetic ' * 7000,
        'status': 'active',
        'members': [],
        'task_pool': ['absent', 'absent'],
        'lead_agent_id': 'absent',
        'created_at': 'opaque',
        'updated_at': 'opaque',
        'config': {'auto_claim': False},
    }
    yield 'import_batch_team#t', emit.to_string(team)


# =========================================================================================
# import/document.rs — anchor_tests
# =========================================================================================


BOM = '\ufeff'

# `const R2`: the repeated-anchor document several anchor tests share.
_REPEATED_ANCHORS = 'a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n'
_TAG_DIRECTIVE = '%TAG !e! tag:example.com,2000:'


def anchor_repeats():
    """a_repeated_anchor_name_is_refused_by_the_import_check."""
    for index, text in enumerate([
        _REPEATED_ANCHORS,
        'a: &x 1\nb: &x 2\n',
        '- &x [1]\n- &x [2]\n',
        '&x a: &x 1\n',
        'a: &x\nb: &x\n',
    ]):
        yield f'anchor_repeat#{index}', text


def anchor_names():
    """a_name_outside_ascii_letters_digits_underscore_and_dash_is_refused."""
    for index, text in enumerate([
        'a: &\u00e9 1\nb: &\u00e9 2\n',
        'a: &x.y 1\n',
        'a: &x:y 1\n',
        'a: &x&y 1\nb: *x&y\n',
        'a: [&x/y 1]\n',
        'a: &x 1\nb: [*x]\nc: &\u65e5\u672c 2\n',
    ]):
        yield f'anchor_name#refused{index}', text
    for index, text in enumerate([
        'a: &Az_09-x 1\nb: *Az_09-x\n',
        'a: &_ 1\nb: *_\n',
        'a: &- 1\nb: *-\n',
    ]):
        yield f'anchor_name#accepted{index}', text


def anchor_tag_directives():
    """a_line_initial_tag_directive_is_refused_whatever_ends_the_line, and the documents
    the same test checks the rule does not touch."""
    body = '---\n!e!x a\n'
    for label, head in (
        ('lf', f'{_TAG_DIRECTIVE}\n'),
        ('bom', f'{BOM}{_TAG_DIRECTIVE}\n'),
        ('comment_first', f'# c\n{_TAG_DIRECTIVE}\n'),
        ('tab', '%TAG\t!e!\ttag:example.com,2000:\n'),
    ):
        yield f'anchor_tag_directive#{label}', f'{head}{body}'
    yield 'anchor_tag_directive#crlf', f'{_TAG_DIRECTIVE}\r\n---\r\n!e!x a\r\n'
    yield 'anchor_tag_directive#cr', f'{_TAG_DIRECTIVE}\r---\r!e!x a\r'
    yield ('anchor_tag_directive#after_a_document',
           f'a: 1\n...\n{_TAG_DIRECTIVE}\n---\n!e!x a\n')
    for index, text in enumerate([
        '%YAML 1.2\n---\na: 1\n',
        'a: |\n  %TAG !e! tag:x:\nb: 1\n',
        'a: "x\\n%TAG y"\n',
        "a: '%TAG !e! tag:x:'\n",
        'a: x%TAG\n',
    ]):
        yield f'anchor_tag_directive#untouched{index}', text


def anchor_singles():
    yield 'anchor_leading_bom#0', f'{BOM}a: 1\n'
    # unique_anchors_aliases_and_merges_pass_the_import_check, and the document
    # the_import_decode_refuses_a_repeat_before_it_builds_a_value reads first.
    yield 'anchor_unique#decode_ok', 'a: &x 1\nb: *x\n'
    for index, text in enumerate([
        'a: &x 1\nb: &y 2\nc: [*x, *y]\n',
        'd: &d {a: 1}\nc: {<<: *d, b: 2}\n',
        'a: &x 1\nb: &X 2\n',
        'a: "&x"\nb: &x 2\nc: |\n  &x\n',
    ]):
        yield f'anchor_unique#{index}', text
    # names_reset_at_a_document_and_the_second_document_is_still_refused
    yield 'anchor_names_reset#refused', 'a: &x 1\n---\nb: &x 2\n'
    yield 'anchor_names_reset#accepted', '---\na: &x 1\n...\n'
    # the_importers_check_fires_before_the_budgets_after_it
    yield ('anchor_check_before_budgets#0',
           'a: &x 1\nb: &x 2\nl: [%s]\n' % ','.join(['*x'] * 65))
    # the_shared_1_0_readers_refuse_a_repeat_and_keep_unique_anchors: the repeat side of
    # every reader is `R2`; these are the unique documents each reader keeps.
    yield 'anchor_shared_readers#definition', 'defaults: &d {a: 1}\nchild: {<<: *d, b: 2}\n'
    yield 'anchor_shared_readers#config', 'agents: {}\nx: &d {a: 1}\ny: *d\n'
    yield 'anchor_shared_readers#org_template', 'name: &n t\nrole: *n\n'
    # the_import_check_scans_scalars_once_and_adds_no_cap_of_its_own
    yield ('anchor_scans_scalars_once#anchors',
           ''.join(f'- &a{n} v\n' for n in range(60_000)))
    yield 'anchor_scans_scalars_once#prose', 'k: |\n' + '  &x &y text\n' * 60_000


# =========================================================================================
# import/tests/mod.rs and import/tests/compatibility.rs
# =========================================================================================


def import_checks():
    """yaml_aliases_tags_cycles_documents_and_expanded_depth_are_checked, and the single
    documents of the budget and ceiling tests beside it. Only the YAML inputs are
    documents: the `check_json` inputs of the same tests go to a JSON reader."""
    for index, text in enumerate([
        'a: &x [0]\nb: *x',
        'a: &x [0]\nb: [*x, *x]',
        'a: &x [0]\nb: [[*x]]',
        'a: &x [*x]',
    ]):
        yield f'import_check#alias{index}', text
    for index, text in enumerate(['!x a', '!!str a', '! a', '!x []', '!!map {}',
                                  '!!binary YWJj']):
        yield f'import_check#tag{index}', text
    yield 'import_check#documents', '---\na\n---\nb'
    yield 'import_check#empty', ''
    # yaml_alias_and_merge_expansions_share_the_node_and_byte_budgets
    yield 'import_check#shared_expansions', 'a: &x {k: v}\nb: {<<: *x}\nc: *x'
    # merge_values_match_the_guarded_legacy_reader
    yield ('import_check#merge_values',
           'base: &x {a: 1, b: 2}\nother: &y {c: 3}\nmerged: {<<: [*x, *y], b: 4}')
    # budgets_refuse_one_over: four bytes fit, five do not.
    yield 'import_check#budget_fits', 'abcd'
    yield 'import_check#budget_over', 'abcde'
    # all_document_ceilings_accept_the_boundary_and_refuse_one_over
    for depth in (0, 1, 64):
        yield f'import_check#depth{depth}', '[' * depth + '0' + ']' * depth
    yield 'import_check#nodes', '[0,0]'
    yield 'import_check#alias_ceiling', 'a: &x ab\nb: *x'
    # depth_bombs_are_refused_on_a_small_stack
    yield 'import_check#depth_bomb', '[' * 20_000 + '0' + ']' * 20_000
    # exponential_alias_bomb_is_refused_before_building
    bomb = ['a: &a [x]\n']
    previous = 'a'
    for index in range(30):
        name = f'a{index}'
        bomb.append(f'{name}: &{name} [*{previous}, *{previous}]\n')
        previous = name
    yield 'import_check#alias_bomb', ''.join(bomb)


def compatibility_documents():
    """import::tests::compatibility — the configs and entity files its three document
    tests read."""
    # effective_config_defaults_and_r109_document_count_are_distinct
    for name, text in (
        ('empty', ''),
        ('whitespace', ' \n  \n'),
        ('comment', '# synthetic config\n'),
        ('null', 'null\n'),
        ('mapping', '{}\n'),
        ('multiple', '{}\n---\n{}\n'),
    ):
        yield f'compatibility_config#{name}', text
    # The typed-entity probe of the same test, with no trailing break.
    yield 'compatibility_config#null_task', 'null'
    # index_damage_distinguishes_unreadable_streams_from_bad_array_entries: the three
    # sibling entity files beside the damaged `_index.json`.
    for entity_id in ('b', 'a', 'c'):
        yield f'compatibility_index_damage#{entity_id}', f'id: {entity_id}\n'
    # a_config_that_does_not_scan_stops_before_its_documents_are_counted
    for index, text in enumerate(['\t\n', ' \n\t \n', '\t', '\n\t\n', '# c\n\t# c2\n',
                                  '\t# c\n']):
        yield f'compatibility_no_scan#{index}', text
    for index, text in enumerate(['', '\n', ' \n  \n', '# c\n', '  # c\r\n\r\n']):
        yield f'compatibility_no_document#{index}', text
    # One tab over the 1 MiB byte ceiling.
    yield 'compatibility_no_scan#over_bytes', '\t' * (1024 * 1024 + 1)


# =========================================================================================
# storage/org_templates — the organization bundle a template root is initialized with
# =========================================================================================


def _pretty_json(node):
    """`serde_json::to_vec_pretty`: two-space indent, `": "` after a key, no final break."""
    return json.dumps(node, indent=2, ensure_ascii=False)


def _swap_remove(node, key):
    """`serde_json::Map::remove`. The workspace builds serde_json with `preserve_order`, so
    a `Map` is an `IndexMap` and `remove` is `swap_remove`: the last field takes the
    removed field's slot."""
    items = list(node.items())
    at = [name for name, _ in items].index(key)
    last = items.pop()
    if at < len(items):
        items[at] = last
    return dict(items)


def _fixtures_dir():
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(here, os.pardir, 'fixtures')


def _fixture_text(name):
    """A tracked public file of the repository, shipped verbatim in `corpus/fixtures/`
    (see its INDEX.tsv). Read, never embedded — these are authored role prose."""
    with open(os.path.join(_fixtures_dir(), name), encoding='utf-8') as handle:
        return handle.read()


def _fixture_names(prefix):
    """The shipped fixtures under one source directory, named by INDEX.tsv, in order."""
    index = os.path.join(_fixtures_dir(), 'INDEX.tsv')
    with open(index, encoding='utf-8') as handle:
        names = [line.split('\t')[0] for line in handle.read().splitlines()]
    return [name for name in names if name.startswith(prefix)]


# `crates/orch-domain/src/org_templates/a-team/org.yml`, in `OrgDefinition` field order.
A_TEAM_ORG = {
    'schema_version': 1,
    'name': 'a-team',
    'lead': 'orchestrator',
    'description': 'A specialist engineering team',
    'rules': ['seniority', 'collaboration-protocol', 'stance'],
    'defaults': {
        'adapter': 'claude',
        'approval_policy': 'auto',
        'max_turns': 100,
        'timeout_ms': 3600000,
        'stall_timeout_ms': 600000,
    },
}

_AGENT_FIXTURE_PREFIX = 'crates__orch-domain__src__org_templates__a-team__agents__'

# `struct AgentDefinition` field order = serialization order. `description` and `rules`
# carry `#[serde(default)]`, so they are emitted even when the authored file omits them;
# every other absent field is skipped.
_AGENT_DEFINITION_FIELDS = (
    'name', 'role', 'description', 'rules', 'adapter', 'model', 'command', 'effort',
    'approval_policy', 'max_turns', 'timeout_ms', 'stall_timeout_ms', 'env',
    'system_prompt', 'workspace_mode', 'skills',
)


def parse_agent_definition(text):
    """Read an authored `a-team/agents/<name>.yml` into an `AgentDefinition`.

    Only the shape those files are written in: `key: "scalar"`, `key: ["a", "b"]` or
    `key: []`, and a final `role: |` or `role: |-` block indented two spaces."""
    raw = {}
    lines = text.split('\n')
    index = 0
    while index < len(lines):
        line = lines[index]
        index += 1
        if not line:
            continue
        key, _, value = line.partition(': ')
        if value.startswith('|'):
            body = [l[2:] for l in lines[index:]]
            while body and body[-1] == '':
                body.pop()
            raw[key] = '\n'.join(body) + ('' if value == '|-' else '\n')
            break
        if value.startswith('['):
            inner = value[1:-1].strip()
            raw[key] = [item.strip()[1:-1] for item in inner.split(',')] if inner else []
        else:
            raw[key] = value[1:-1]
    definition = {}
    for field in _AGENT_DEFINITION_FIELDS:
        if field in raw:
            definition[field] = raw[field]
        elif field == 'description':
            definition[field] = ''
        elif field == 'rules':
            definition[field] = []
    return definition


def org_template_bundle():
    """`init_bundle(&root, &builtin("a-team"))` writes every bundle member back as
    `serde_json::to_vec_pretty`, and the sixteen tests that call it read those files."""
    yield 'org_bundle#org.yml', _pretty_json(A_TEAM_ORG)
    for name in _fixture_names(_AGENT_FIXTURE_PREFIX):
        definition = parse_agent_definition(_fixture_text(name))
        stem = name[len(_AGENT_FIXTURE_PREFIX):]
        yield f'org_bundle#agents/{stem}', _pretty_json(definition)
    # broken_optional_rule_directory_symlinks_are_rejected keeps the backend-eng agents
    # only, moves the lead to one of them and clears the root's rules.
    yield ('org_bundle#org.yml.trimmed',
           _pretty_json(dict(A_TEAM_ORG, lead='backend-eng', rules=[])))


def org_root_identity_files():
    """The roots the identity and schema repair tests write with `serde_json::to_vec`:
    straight off the struct, or off `to_value` with one field removed."""
    yield 'org_root#name_different', _compact_json(dict(A_TEAM_ORG, name='different'))
    yield 'org_root#schema_version_2', _compact_json(dict(A_TEAM_ORG, schema_version=2))
    for missing, present, value in (
        ('name', 'schema_version', 2),
        ('name', 'schema_version', None),
        ('schema_version', 'name', 'different'),
        ('schema_version', 'name', None),
    ):
        root = _swap_remove(A_TEAM_ORG, missing)
        root[present] = value
        yield f'org_root#no_{missing}.{present}={value!r}', _compact_json(root)
    yield 'org_root#no_name', _compact_json(_swap_remove(A_TEAM_ORG, 'name'))
    yield 'org_root#no_schema_version', _compact_json(_swap_remove(A_TEAM_ORG, 'schema_version'))
    nulled = dict(A_TEAM_ORG, schema_version=2)
    nulled['description'] = None
    yield 'org_root#parseable_with_null', _compact_json(nulled)


def org_template_literals():
    """The documents storage::org_templates::tests authors as literals, either handed to
    `parse_document` or written into a template directory and read back."""
    yield 'org_template#duplicate_yaml_keys', 'name: extra\nrole: x\nrole: y\n'
    yield 'org_template#duplicate_json_keys', '{"name":"extra","role":"x","role":"y"}'
    yield ('org_template#multiple_yaml_documents',
           'name: extra\nrole: x\n---\nname: extra\nrole: y\n')
    for index, text in enumerate(['a: 1\na: 2\n', '1: a', 'a: !tag x', 'a: .nan',
                                  'a: 1\n---\nb: 2', '{"a":1,"a":2}', 'a: null']):
        yield f'org_template#hostile{index}', text
    yield 'org_template#hostile_deep', 'a: ' + '[' * 65 + '1' + ']' * 65
    anchored = '[' * 40 + '1' + ']' * 40
    yield ('org_template#alias_past_the_depth_ceiling',
           'x: &x %s\ny: %s*x%s\n' % (anchored, '[' * 30, ']' * 30))
    yield 'org_template#invalid_candidate', 'name: wrong\nrole: valid'
    yield 'org_template#overlay_broken', 'role: [broken'
    yield ('org_template#overlay_replacement',
           'name: backend-eng\nrole: Backend developer\n')
    yield 'org_template#root_broken', 'broken: ['
    yield ('org_template#authored_with_comment',
           '# Keep this comment\nname: backend-eng\nrole: Backend developer\n')
    yield ('org_template#equivalent_replacement',
           '{"name":"backend-eng","role":"Backend developer"}')
    # write_root_fixture, then the revisions the suffix and parent-alias guards publish.
    yield 'org_template#root_fixture', 'schema_version: 1\nname: victim\nlead: lead\n'
    yield 'org_template#lead_fixture', 'name: lead\nrole: Original instructions\n'
    for index in range(5):
        yield f'org_template#lead_revision{index}', f'name: lead\nrole: Revision {index}\n'
    yield 'org_template#lead_via_parent_alias', 'name: lead\nrole: Via parent alias\n'


def _lf_twin(text):
    """The LF twin the organization reader's line-break tests compare against: every CR
    and NEL becomes an LF, but a CRLF stays the one break it is."""
    return (text.replace('\r\n', '\u0001').replace('\r', '\n')
                .replace(NEL, '\n').replace('\u0001', '\r\n'))


def org_template_line_breaks():
    """The line-break and BOM documents of storage::org_templates."""
    yield 'org_template_break#leading_bom_marker', BOM + '---\nname: team\n'
    for index, text in enumerate([
        f'a: 1{NEL}b: 2\n',
        f'{BOM}a: 1{NEL}b: 2\n',
        f'{BOM}---{NEL}a: 1\n',
        f'# c{NEL}a: 1\n',
        f'a: [1,{NEL}  2]\n',
        f'a: 1{NEL}{NEL}b: |{NEL}  x{NEL}  y{NEL}',
        f'{BOM}a: 1\r{NEL}b: 2\r\nc: 3\n',
    ]):
        yield f'org_template_break#nel{index}', text
        yield f'org_template_break#nel{index}.lf_twin', _lf_twin(text)
    yield 'org_template_break#walk_tag', f'{BOM}a: 1{NEL}b: !!str x\n'
    for levels in (66, 8):
        nested = ''.join(f'{" " * level}k{level}:{NEL}' for level in range(levels))
        yield f'org_template_break#walk_nested{levels}', nested + ' ' * levels + 'v\n'
    for index, text in enumerate([
        'k: "a\\Nb"\n',
        'k: "a\\Lb"\n',
        'k: "a\\Pb"\n',
        f'k: "a\\Nb{NEL}  c"\n',
        BOM + 'k: "a\\Nb"\n',
    ]):
        yield f'org_template_break#escape{index}', text
    for label, char in (('LS', LS), ('PS', PS)):
        for index, template in enumerate([
            "k: 'a{B} b'\n",
            'k: "a {B}b"\n',
            'k: |-\n  a{B}  b\nj: 1\n',
            BOM + "k: 'a{B}b'\n",
            'k: a{B}b\n',
            '# c{B}d\nk: 1\n',
            "'a{B}b': 1\n",
            "k: 'a'\n# c{B}\n",
        ]):
            yield f'org_template_break#{label}{index}', template.replace('{B}', char)


# =========================================================================================
# storage/fs_utils.rs — the guarded reader's own documents
# =========================================================================================


def fs_utils_documents():
    """storage::fs_utils::tests: alias and merge-key bombs at and under the caps, ordinary
    documents, markdown prose, and what the writer puts back."""
    yield ('fs_utils#flat_anchor_bomb',
           'a: &a\n' + ''.join(f'  k{i}: v{i}\n' for i in range(60_000))
           + 'list:\n' + '  - *a\n' * 64)
    for width in (300, 1200):
        doc = 'a0: &a0 [' + ','.join(['"xxxxxxxx"'] * width) + ']\n'
        for level in range(1, 6):
            doc += f'a{level}: &a{level} [' + ','.join(
                f'*a{level - 1}' for _ in range(width)) + ']\n'
        yield f'fs_utils#c0_nested_alias.w{width}', doc
    yield ('fs_utils#ordinary_document',
           ''.join(f'k{i}: value number {i}\n' for i in range(20_000)))
    bomb = 'base: &b\n' + ''.join('  k%d: %s\n' % (i, 'v' * 40) for i in range(100))
    previous = 'b'
    for level in range(1, 15):
        bomb += f'm{level}: &m{level}\n  <<: [*{previous}, *{previous}]\n  e{level}: 1\n'
        previous = f'm{level}'
    yield 'fs_utils#nested_alias_bomb', bomb + f'top:\n  <<: [*{previous}, *{previous}]\n'
    yield 'fs_utils#oversized', 'key: ' + 'x' * (1024 * 1024) + '\n'
    yield ('fs_utils#a_few_merge_keys',
           'defaults: &d\n  a: 1\n  b: 2\none:\n  <<: *d\n  b: 3\ntwo:\n  <<: *d\n')
    rows = [f'- **Role {n}:** be *efficient*' for n in range(40)]
    yield ('fs_utils#markdown_literal',
           'id: t\ndescription: |-\n' + ''.join(f'  {row}\n' for row in rows))
    yield ('fs_utils#markdown_folded',
           'title: "it\'s **done**"\nresult: >-\n' + ''.join(f'  {row}\n' for row in rows))
    yield ('fs_utils#markdown_plain',
           ''.join(f'k{n}: see *efficient* code\n' for n in range(70)))
    yield 'fs_utils#exactly_64_aliases', 'a: &a 1\nl: [%s]\n' % ','.join(['*a'] * 64)
    yield ('fs_utils#apostrophe_hides_200_aliases',
           "note: it's fine\na: &a [1,2,3]\nl: [%s]\n" % ','.join(['*a'] * 200))
    yield ('fs_utils#alias_65_before_a_large_suffix',
           'a: &a 1\nl: [%s]\n' % ','.join(['*a'] * 65)
           + ''.join(f'k{n}: a plain scalar value here\n' for n in range(30_000)))
    yield 'fs_utils#unknown_alias', 'a: *nope\n'
    yield ('fs_utils#merge_keys_resolve',
           'base: &b\n  max_turns: 99\n  adapter: codex\n'
           'scheduling:\n  <<: *b\n  poll_interval_ms: 5\n')
    yield ('fs_utils#quoted_timestamp',
           emit.write_yaml({'id': 'tsk_1', 'created_at': '2026-10-13T16:37:58.959Z',
                            'description': ''}))
    yield ('fs_utils#multiline_role',
           emit.write_yaml({
               'role': 'Backend engineer\n\n## WORKFLOW\n\n1) Shipped 2026-10-13\n- keep going',
               'created_at': '2026-10-13T16:37:58.959Z'}))
    yield ('fs_utils#anchor_like_strings',
           emit.write_yaml({
               'document': ''.join(
                   '- **Role %d:** be *efficient*; it\'s "done" # &anchor <<\n' % n
                   for n in range(200)),
               'role': '**Role:** x',
               'alias': '*x',
               'anchor': '&anchor'}))


def fs_utils_c0_documents():
    """storage::fs_utils::c0_rereview: the shapes the C0 re-review added, and the BOM and
    line-ending equivalences."""
    doc = 'b0: &b0 [' + ','.join(['"yyyyyyyyyy"'] * 6000) + ']\n'
    for level in range(1, 31):
        doc += f'b{level}: &b{level} [*b{level - 1}, *b{level - 1}]\n'
    yield 'fs_utils_c0#shape_d', doc
    yield ('fs_utils_c0#deep_nesting_inside_the_alias_cap',
           'c0: &c0 [1]\n'
           + ''.join(f'c{l}: &c{l} [*c{l - 1}, *c{l - 1}]\n' for l in range(1, 33)))
    yield ('fs_utils_c0#merge_key_bomb',
           'big: &big\n' + ''.join(f'  k{i}: v{i}\n' for i in range(5000))
           + ''.join(f'use{n}:\n  <<: *big\n' for n in range(60)))
    big = '[' + ','.join(['"z"'] * 5000) + ']'
    def aliases(name):
        return ''.join(f'u{n}: *{name}\n' for n in range(60))
    for index, (first, second) in enumerate((('[1]', big), (big, '[1]'))):
        yield (f'fs_utils_c0#anchor_redefinition{index}',
               f'a: &x {first}\nuse_first: *x\nb: &x {second}\n' + aliases('x'))
    yield ('fs_utils_c0#distinct_names_large',
           f'a: &small [1]\nuse_small: *small\nb: &large {big}\n' + aliases('large'))
    yield ('fs_utils_c0#distinct_names_small',
           f'a: &small [1]\nb: &large {big}\n' + aliases('small'))
    yield ('fs_utils_c0#tag_directive',
           '%TAG !e! tag:example.com,2000:\n---\na: !e!x 1\n')
    yield ('fs_utils_c0#tag_directive_bom',
           BOM + '%TAG !e! tag:example.com,2000:\r\n---\r\na: !e!x 1\r\n')
    yield 'fs_utils_c0#unrestricted_name', 'a: &x.y 1\nb: 2\n'
    for label, doc in (
        ('lf', 'name: x\nitems:\n  - 1\n  - two\n'),
        ('crlf', 'name: x\r\nitems:\r\n  - 1\r\n  - two\r\n'),
        ('cr', 'name: x\ritems:\r  - 1\r  - two\r'),
        ('bom', BOM + 'name: x\nitems:\n  - 1\n  - two\n'),
        ('bom_crlf', BOM + 'name: x\r\nitems:\r\n  - 1\r\n  - two\r\n'),
    ):
        yield f'fs_utils_c0#line_ending.{label}', doc
    yield ('fs_utils_c0#prose_that_looks_like_yaml',
           emit.write_yaml({
               'name': 'reviewer',
               'role': 'First line.\n%TAG !e! tag:example.com,2000:\n%YAML 1.2\n---\n...\n'
                       '&anchor *alias <<: x\n  - item\n',
               'created_at': '2026-12-04T03:16:43.947Z',
               'note': '%TAG at the start'}))
    yield ('fs_utils_c0#realistic_merge_key_config',
           'defaults: &defaults\n  adapter: claude\n  approval_policy: suggest\n'
           '  max_turns: 40\nagents:\n  nav:\n    <<: *defaults\n    name: nav\n'
           '  review:\n    <<: *defaults\n    approval_policy: never\n')
    yield 'fs_utils_c0#recursive_alias', 'a: &r [*r]\n'


# =========================================================================================
# storage/{task,goal,team,agent,index} — entity files the stores wrote and read back
# =========================================================================================


def _goal(goal_id, status, updated_at):
    """`struct Goal` order. `updated_at` is optional; the rest are always written."""
    goal = {
        'id': goal_id,
        'title': 'Ship v2',
        'description': 'Get it out',
        'status': status,
        'created_at': '2026-10-13T16:42:02.793Z',
    }
    if updated_at is not None:
        goal['updated_at'] = updated_at
    return goal


def _team(team_id, name):
    joined = '2026-10-13T16:42:11.108Z'
    return {
        'id': team_id,
        'name': name,
        'status': 'active',
        'members': [{'agent_id': 'agt_creator', 'role': 'lead', 'joined_at': joined}],
        'task_pool': [],
        'lead_agent_id': 'agt_creator',
        'created_at': joined,
        'updated_at': joined,
        'config': {'auto_claim': True, 'message_ttl_ms': 86400000},
    }


# A task or goal store answers `list` from its index, so the sibling entities a list,
# filter or sort test writes and only lists never reach a reader. What does reach one is
# the entity whose `save` found no index and rebuilt it by walking the directory — the
# first of each test — and any entity a test `get`s back.
_STORED_TASKS = (
    ('tsk_test1', 'todo', TIMESTAMP),
    ('tsk_done', 'done', '2025-01-01T00:00:00Z'),
    ('tsk_a', 'todo', '2025-01-01T00:00:00Z'),
    ('tsk_1', 'todo', 't'),
)

_STORED_GOALS = (
    ('goal_1', 'active', '2026-10-13T16:42:02.793Z'),
    ('goal_abandoned', 'abandoned', 't1'),
    ('goal_none', 'active', None),
    ('goal_a', 'active', 't1'),
    ('goal_1', 'active', 't'),
)


def entity_store_files():
    """The entity files the file stores write with `fs_utils::write_yaml` and read back."""
    for task_id, status, updated_at in _STORED_TASKS:
        task = make_task()
        task.update(id=task_id, status=status, updated_at=updated_at)
        yield f'entity_task#{task_id}.{updated_at}', emit.write_yaml(task)
    task = make_task()
    task.update(created_at='2026-10-13T16:37:58.959Z',
                updated_at='2026-10-13T16:37:58.959Z')
    yield 'entity_task#timestamps_round_trip', emit.write_yaml(task)
    for goal_id, status, updated_at in _STORED_GOALS:
        yield (f'entity_goal#{goal_id}.{updated_at}',
               emit.write_yaml(_goal(goal_id, status, updated_at)))
    for team_id, name in (('team_1', 'squad'), ('team_c', 'C'), ('team_a', 'A'),
                          ('team_b', 'B')):
        yield f'entity_team#{team_id}', emit.write_yaml(_team(team_id, name))
    for agent_id, name in (('agt_test1', 'TestAgent'), ('agt_1', 'nav'), ('agt_c', 'C')):
        agent = make_agent()
        agent.update(id=agent_id, name=name)
        yield f'entity_agent#{agent_id}', emit.write_yaml(agent)
    agent = make_agent()
    agent['config'] = {'command': 'echo hi', 'approval_policy': 'auto',
                       'env': {'B': '2', 'A': '1'}}
    yield 'entity_agent#env_map', emit.write_yaml(agent)
    # storage::index::tests: the entity files a rebuild reads, and the corrupt one.
    yield 'entity_index#a', emit.write_yaml({'id': 'a', 'value': 1})
    yield 'entity_index#b', emit.write_yaml({'id': 'b', 'value': 2})
    yield 'entity_index#unreadable', 'this: is: not: an: item\n'


# =========================================================================================
# storage/{config,global_config,remote} — the configuration files
# =========================================================================================


DEFAULT_CONFIG = {
    'project': {'name': 'my-project'},
    'defaults': {
        'agent': {
            'adapter': 'claude',
            'approval_policy': 'auto',
            'max_turns': 50,
            'timeout_ms': 3600000,
            'stall_timeout_ms': 600000,
            'workspace_mode': 'worktree',
            'prompt_mode': 'normal',
        },
        'task': {'max_attempts': 3, 'priority': 3},
    },
    'scheduling': {
        'poll_interval_ms': 10000,
        'max_concurrent_agents': 6,
        'retry_base_delay_ms': 10000,
        'retry_max_delay_ms': 300000,
    },
}

DEFAULT_GLOBAL_CONFIG = {
    'tui': {
        'palette': 'amber',
        'activity_filter': 'all',
        'notifications': {'toast': True, 'bell': False},
    },
}


def _deep_merge(target, source):
    """`orch_domain::deep_merge`: a mapping merges key by key, anything else replaces."""
    if not (isinstance(target, dict) and isinstance(source, dict)):
        return copy.deepcopy(source)
    merged = copy.deepcopy(target)
    for key, value in source.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _set_by_path(node, key_path, value):
    """`orch_domain::set_by_path`: a dotted path, creating the mappings it needs."""
    keys = key_path.split('.')
    for key in keys[:-1]:
        if not isinstance(node.get(key), dict):
            node[key] = {}
        node = node[key]
    node[keys[-1]] = value


def config_store_files():
    named = copy.deepcopy(DEFAULT_CONFIG)
    named['project']['name'] = 'proj'
    yield 'config#init_shape', emit.write_yaml(named)
    yield ('config#partial_over_the_defaults',
           'project:\n  name: proj\nscheduling:\n  max_concurrent_agents: 2\n')
    yield ('config#unknown_keys_authored',
           'project:\n  name: proj\nmy_extension:\n  k: v\n')
    merged = _deep_merge(DEFAULT_CONFIG,
                         {'project': {'name': 'proj'}, 'my_extension': {'k': 'v'}})
    _set_by_path(merged, 'project.name', 'renamed')
    yield 'config#unknown_keys_rewritten', emit.write_yaml(merged)
    merged = copy.deepcopy(DEFAULT_CONFIG)
    _set_by_path(merged, 'defaults.agent.approval_policy', 'manual')
    yield 'config#dot_path_set', emit.write_yaml(merged)
    merged = copy.deepcopy(DEFAULT_CONFIG)
    _set_by_path(merged, 'prompt.system_template', 'custom.md')
    yield 'config#missing_intermediate_objects', emit.write_yaml(merged)
    yield ('config#merge_keys',
           'base: &b\n  max_concurrent_agents: 99\n  poll_interval_ms: 5\n'
           'scheduling:\n  <<: *b\n')
    yield ('config#raw_mutations',
           emit.write_yaml({'project': {'name': 'custom'},
                            'extension': {'null': None, 'values': [1, 2]}}))
    yield 'global_config#defaults', emit.write_yaml(DEFAULT_GLOBAL_CONFIG)
    tweaked = copy.deepcopy(DEFAULT_GLOBAL_CONFIG)
    tweaked['tui'].update(palette='ocean', activity_filter='errors')
    tweaked['tui']['notifications']['bell'] = True
    yield 'global_config#round_trip', emit.write_yaml(tweaked)
    yield 'global_config#unknown_palette', 'tui:\n  palette: chartreuse\n'
    yield 'global_config#activity_filter', 'tui:\n  activity_filter: something-new\n'
    yield ('global_config#non_boolean_flags',
           'tui:\n  notifications:\n    toast: "yes"\n    bell: 1\n')
    yield 'global_config#malformed', 'tui: [this is: not valid: yaml\n'

    def remote(alias, addr='127.0.0.1:7690', added_at='2026-10-15T00:00:00Z'):
        """A `RemoteConfig` of `remotes.yml`. The address is the test's own loopback
        literal, not a machine of the capture."""
        return {'alias': alias, 'addr': addr, 'added_at': added_at}

    yield 'remote#one', emit.write_yaml([remote('w1')])
    yield 'remote#two', emit.write_yaml([remote('w1'), remote('w2')])
    yield 'remote#changed_addr', emit.write_yaml([remote('w1', addr='127.0.0.1:7691')])
    yield ('remote#changed_added_at',
           emit.write_yaml([remote('w1', added_at='2026-10-16T00:00:00Z')]))
    yield 'remote#alias_only', '- alias: W1\n'


_GENERATORS = (
    matrix_fixtures,
    line_break_singles,
    generated_documents,
    document_fixtures,
    document_singles,
    implicit_keys,
    writer_files,
    preflight_task_files,
    preflight_team_files,
    preflight_native_task_files,
    preflight_singles,
    staged_task_files,
    preflight_running_agent,
    import_batch_state_files,
    import_batch_team_file,
    anchor_repeats,
    anchor_names,
    anchor_tag_directives,
    anchor_singles,
    import_checks,
    compatibility_documents,
    preflight_run_task_files,
    org_template_bundle,
    org_root_identity_files,
    org_template_literals,
    org_template_line_breaks,
    fs_utils_documents,
    fs_utils_c0_documents,
    entity_store_files,
    config_store_files,
)


def generate():
    for generator in _GENERATORS:
        for label, text in generator():
            yield label, text.encode()
