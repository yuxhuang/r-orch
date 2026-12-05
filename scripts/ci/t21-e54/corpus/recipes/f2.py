"""Documents the orch-infra integration tests hand to the YAML readers.

Every generator below is a port of a public Rust test generator, with ONE exception named below
(`project_with_big_task`, defined here). The Rust files are cited by git blob id in `../rust_source_pins.tsv`
(rows `f2`: path, blob, a public commit that carries it, the items ported); the blobs are on `main` or on an
open draft PR. A port is correct only if its documents hash to the identities the readers saw (README.md),
not because it matches the Rust text.

f2_parity_readers.rs:
  shapes()            -> every_stream_shape_anchor_spelling_directive_and_bom_reads_as_recorded_on_all_four_readers
  BOUNDARIES          -> each_boundary_document_passes_with_its_limit_exactly_at_its_size
                         each_boundary_document_is_refused_with_its_limit_one_under_its_size_naming_the_rule
  a_tagged_value_costs_one_more_node_than_the_value_alone_on_the_shared_reader
  a_tag_is_refused_by_name_on_the_strict_presets_whatever_its_spelling
  the_organization_reader_accepts_a_document_of_1_048_576_bytes_and_refuses_one_more
  the_organization_reader_accepts_depth_64_and_refuses_depth_65
  the_organization_reader_counts_depth_through_an_alias
  the_organization_reader_accepts_64_aliases_and_refuses_65
  the_organization_reader_accepts_200_000_nodes_and_refuses_200_001
  the_organization_reader_refuses_what_it_refuses_beyond_the_shared_rules
  a_second_document_is_refused_as_a_second_document_never_as_a_repeated_anchor
  line_endings_change_neither_the_value_nor_the_outcome_on_any_reader
  a_bom_counts_toward_the_source_byte_limit_on_the_injected_limit
  raw_nonprintable_characters_are_refused_on_all_four_readers
  e50_scalar_bom_matrix_matches_libyaml_on_all_applicable_readers
  e50_bom_controls_retain_signed_exceptions_and_libyaml_values (controls and the
    `column-zero-quoted-*-value-*` unmarked repairs)
  e50_implicit_multiline_and_block_keys_are_syntax_inapplicable
  e50_flow_continuations_preserve_the_four_base_admissions
  e50_flow_controls_retain_e48_refusals_and_original_diagnostics
  document_end_before_first_document_is_refused_on_every_reader
  document_end_controls_keep_libyaml_values_and_existing_refusals
  writer_entities()/written() -> what_the_writer_wrote_is_what_every_reader_reads_back
                         a_written_entity_deserialises_to_the_value_that_was_written_through_the_store_reader
                         written_text_that_looks_like_anchors_directives_and_dates_creates_no_alias_and_no_directive

f2_decoder_contract.rs:
  doc_with_bytes      -> source_bytes_are_accepted_at_the_limit_and_refused_one_over_on_every_path
  doc_with_nodes      -> expanded_nodes_are_accepted_at_the_limit_and_refused_one_over_on_every_path
  pairs()             -> mapping_keys_and_aliased_values_count_as_nodes_on_every_path
  doc_with_aliases    -> aliases_are_accepted_at_the_limit_and_refused_one_over_on_every_path
  doc_with_depth      -> depth_is_accepted_at_the_limit_and_refused_one_over_on_the_strict_and_importer_paths
                         depth_is_accepted_at_the_shared_limit_and_refused_one_over
                         the_depth_bomb_is_refused_on_every_path_without_overflowing_the_stack
                         the_importer_stays_stricter_than_the_shared_reader_on_depth_tags_and_scalar_bytes
  doc_with_scalar_bytes / doc_with_multibyte_scalar_bytes
                      -> expanded_scalar_bytes_* (importer, shared and strict)
  head()              -> expanded_scalar_bytes_count_aliased_mapping_keys_like_values
  doc_with_tag_bytes  -> tag_bytes_are_accepted_at_the_limit_and_refused_one_over_by_the_shared_reader
                         a_tag_budget_refusal_names_the_tag_budget
  an_alias_bomb_is_refused_on_every_path_before_it_is_built
  a_document_reads_alike_on_every_path_whatever_its_line_endings
  a_leading_bom_never_changes_what_a_document_says
  a_leading_bom_is_skipped_and_the_document_reads_as_without_it_on_every_path
  a_leading_bom_does_not_hide_a_percent_tag_directive
  a_percent_yaml_directive_is_still_read
  an_unknown_directive_is_refused_on_every_path
  anchor_names_inside_the_documented_alphabet_are_read
  anchor_names_outside_the_documented_alphabet_are_refused_on_every_path
  a_name_outside_the_alphabet_is_refused_for_its_name_not_as_a_parse_error
  a_bom_inside_a_document_is_refused_and_never_blamed_on_a_second_document
  a_block_scalar_may_still_hold_a_percent_tag_line_as_indented_text
  the_bom_counts_toward_the_source_byte_limit
  a_percent_tag_line_inside_a_quoted_scalar_is_data_not_a_directive
  a_line_initial_percent_tag_directive_is_refused_on_every_path_even_when_unused
  a_percent_tag_directive_is_refused_before_either_parser_reads_the_rest
  a_tag_of_any_kind_is_refused_by_the_importer_and_the_strict_reader
  a_second_document_is_refused_by_the_strict_reader_and_the_importer
  a_repeated_anchor_name_is_refused_on_every_path
  a_refusal_quotes_no_more_of_a_long_anchor_name_than_its_cut
  a_colon_in_a_flow_context_anchor_name_is_not_read_as_a_shorter_name

source_budget.rs:
  alias_chain / doubling / review_alias / aliases_of_one_scalar / flat_sequence /
  repeated_scalar / merge_bomb / padded, and the hand-written texts of
  the_depth_bomb_is_refused_without_recursion, a_merge_key_draws_on_the_same_budget_and_still_merges_inside_it,
  an_alias_inside_its_own_anchor_is_refused, a_repeated_anchor_name_is_refused_in_every_yaml_slot,
  an_explicit_tag_of_any_kind_is_refused, a_second_document_is_refused,
  a_stream_of_no_document_is_refused, the_report_of_refusals_is_bounded_in_a_child.
  Only the YAML slots (`config.yml`, `tasks/tsk_a.yml`) reach a YAML reader; the JSON
  slots of the same file are read as JSON and are not documents here.

import_preflight_compat.rs:
  entity() / populate() -> the entity documents of every test that populates a store
  config_empty_null_and_non_mapping_diagnostics_match_the_contract
  omitted_config_run_cap_uses_frozen_legacy_default_and_a_note
  unknown_config_is_inert_bounded_and_values_are_not_reported
  auto_agents_require_owner_confirmation_without_granting_policy
  budgets_and_file_kind_stops_never_become_index_unreadable (the config comment)
  an_entity_file_with_no_document_is_refused_as_1_0_refuses_it
  an_unreadable_entity_is_not_reported_as_a_missing_file
  numeric_and_boolean_yaml_keys_follow_the_effective_legacy_reader
  prefix_id_order_is_independent_of_the_document_extension_in_every_store
  typed_yaml_entities_keep_ignored_yaml_only_fields

import_in_flight.rs: state_with_run() (the task and agent documents)
project_with_big_task(1000) and (190_000): NOT a port. The Rust test that first used these two documents
  is not public, so no Rust text is cited for them. `_f2_big_task` defines them (see there).
index_cross_process.rs: lock_file_is_ignored_when_rebuilding_yaml_and_json_indexes
index_case_identity.rs: record()/bytes() -> the YAML stores of
  variant_delete_sequence, alias_beside_real_record, malformed_file_delete,
  invalid_stored_identity_delete, missing_file_delete
import_index_reference.rs:
  a_changed_payload_or_membership_is_caught (the altered entity file of each case)
  typed_duplicates::check() (the three entity documents of the YAML stores)
store_round_trip.rs: write_every_entity() and a_folded_block_scalar_reads_through_the_task_store

The writer-made documents (`fs_utils::write_yaml`, `serde_yaml_ng::to_string` plus
`quote_ambiguous_scalars`) are rebuilt by the emitter port in `_f2_emit_yaml`; the Rust
struct field orders it needs are written down beside it.

Some generators read a file that the test itself reads from the repository. Those reads
are limited to files tracked on public `main` (`fixtures/storage/index-recovery/**`): the
recipe takes the repository root as an argument and reads the public checkout, it never
embeds captured bytes.
"""

import json
import os

BOM = "\ufeff"
NEL = "\u0085"
LS = "\u2028"
PS = "\u2029"

# ---------------------------------------------------------------------------------------
# f2_parity_readers.rs and f2_decoder_contract.rs share this base document.

BASE = (
    "id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n"
    "created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n"
    "attempts: 0\nmax_attempts: 3\n"
)

TAG_DIR = "%TAG !e! tag:example.com,2000:\n---\n"

# contract::* of f2_decoder_contract.rs.
CONTRACT_BYTES = 1_048_576
CONTRACT_NODES = 200_000
CONTRACT_ALIASES = 64
CONTRACT_DEPTH_STRICT = 64
CONTRACT_DEPTH_SHARED = 128
CONTRACT_SCALAR_BYTES = 4_194_304
CONTRACT_TAG_BYTES_SHARED = 4_194_304

ORG_BYTES = 1_048_576


def _f2_with(extra):
    """`fn with(extra: &str) -> String` of both F-2 files."""
    return BASE + extra


def _f2_json(value):
    """`serde_json::to_string`: compact, keys in insertion order (`preserve_order`)."""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


# ---------------------------------------------------------------------------------------
# f2_parity_readers.rs: stream shapes, spellings, identities, directives, BOM.


def _f2_shapes():
    """`fn shapes() -> Vec<Shape>`, in order; only the document text matters here."""
    out = []
    out.append(BASE)
    out.append("---\n" + BASE)
    out.append("--- # c\n" + BASE)
    out.append(BASE + "...\n")
    out.append("--- &r\n" + BASE)
    out.append("%YAML 1.1\n---\n" + BASE)
    out.append(BASE + "---\n")
    out.append(BASE + "---\n# c\n")
    out.append(BASE + "---\nid: tsk_b\n")
    out.append(BASE + "a: &x 1\n---\nb: &x 2\n---\nc: &x 3\n")
    out.append(BASE + "a: &x 1\n---\nb: *x\n")
    out.append("")
    out.append("# hi\n")
    out.append(BOM)
    out.append("---\n")
    out.append("just text\n")

    out.append(_f2_with("a: &x 1\nb: *x\n"))
    out.append(_f2_with("a: &x 1\nb: &X 2\nc: *X\nd: *x\n"))
    out.append(_f2_with("a: &x 1\nb: *x\nc: &y 2\nd: *y\n"))
    out.append(_f2_with("a: &x 1\nb: &x 2\n"))
    out.append(_f2_with("a: &x 1\nb: *x\nc: &x 2\n"))
    out.append(_f2_with("a: [&x 1, &x 2]\n"))
    out.append(_f2_with("a: &x 1\nb: &x 2\n---\nc: 3\n"))
    out.append(_f2_with("a: &x 1\n---\nb: &x 1\nc: &x 2\n"))
    out.append(_f2_with("a: &x [*x]\n"))
    out.append(_f2_with("a: *nope\n"))

    for name in ["A-b_9", "9", "_", "-", "\u00e9", "x.y", "x/y"]:
        out.append(_f2_with("a: &%s 1\nb: *%s\n" % (name, name)))
    out.append(_f2_with("a: & 1\n"))

    out.append(_f2_with("d: &d {p: 1}\nm: {<<: *d, q: 2}\n"))
    out.append(_f2_with("d: &d {p: 1, q: 1}\nm: {<<: *d, q: 2}\n"))
    out.append(_f2_with("d: &d {p: 1}\ne: &e {z: 1}\nm: {<<: [*d, *e], q: 2}\n"))

    out.append(TAG_DIR + BASE)
    out.append(BOM + TAG_DIR + BASE)
    out.append("%YAML 1.1\n" + TAG_DIR + BASE)
    for br in ["\n", "\r\n", "\r", NEL, LS, PS]:
        out.append("# c" + br + TAG_DIR + BASE)
    for br in ["\r\n", "\r", NEL, LS, PS]:
        out.append(
            "%%YAML 1.1%s%%TAG !e! tag:example.com,2000:%s---%s%s" % (br, br, br, BASE)
        )
    out.append(_f2_with("note: |\n  %TAG !e! x\n"))

    out.append(BOM + BASE)
    out.append(BOM + BOM + BASE)
    out.append(_f2_with("a: %s1\n" % BOM))
    return out


# ---------------------------------------------------------------------------------------
# f2_parity_readers.rs: boundary documents and the organization reader.

BOUNDARY_DOCS = [
    "a: 1\nb: 2",
    "a: \u00e9\n",
    "a: 1\nb: 2\n",
    "a: &x [1, 2]\nb: *x\n",
    "a: &x [1]\nb: &y [*x, *x]\nc: *y\n",
    "ab: cd\n",
    "\u00e9: \u00fc\n",
    "a: &x abc\nb: *x\nc: *x\n",
    'a: "\\u00e9\\u00e9"\n',
    "a: [1]\n",
    "a: &x [1]\nb: [*x]\n",
    "a: &x 1\nb: *x\nc: *x\n",
    "a: &x [1, 2, 3]\nb: *x\n",
    "a: !abc x\n",
    "a: &y !abc x\nb: *y\n",
]

ORG_CONVERSION_DOCS = [
    "a: ~\n",
    "a: null\n",
    "a:\n",
    "1: a\n",
    "- a\n",
    "just text\n",
    "a: .nan\n",
    "a: 1\n",
]


def _f2_org_bytes_doc(n):
    """`|n| format!("k: {}\\n", "x".repeat(n - "k: \\n".len()))`."""
    return "k: %s\n" % ("x" * (n - 4))


def _f2_org_deep(n):
    return "a: %s1%s\n" % ("[" * (n - 1), "]" * (n - 1))


def _f2_org_alias_depth():
    anchored = "%s1%s" % ("[" * 40, "]" * 40)
    return "x: &x %s\ny: %s*x%s\n" % (anchored, "[" * 30, "]" * 30)


def _f2_org_aliases(n):
    return "a: &x 1\n" + "".join("k%d: *x\n" % i for i in range(n))


def _f2_org_nodes(nodes):
    return "k:\n" + "- x\n" * (nodes - 3)


# ---------------------------------------------------------------------------------------
# f2_parity_readers.rs: the E50 BOM matrix and its controls.


def _f2_e50_matrix():
    """`e50_scalar_bom_matrix_matches_libyaml_on_all_applicable_readers`: 120 rows."""
    for style in ["double", "single", "plain", "literal", "folded"]:
        for key in [False, True]:
            for multiline in [False, True]:
                line_count = 3 if multiline else 1
                for line in range(line_count):
                    for position in [0, 1, 3]:
                        lines = ["abc"] * line_count
                        lines[line] = "abc"[:position] + BOM + "abc"[position:]
                        body = "\n  ".join(lines)
                        if style == "double":
                            scalar = '"%s"' % body
                        elif style == "single":
                            scalar = "'%s'" % body
                        elif style == "plain":
                            scalar = body
                        elif style == "literal":
                            scalar = "|-\n  %s" % body
                        else:
                            scalar = ">-\n  %s" % body
                        tail = (
                            "? %s\n: value\n" % scalar
                            if key
                            else "note: %s\n" % scalar
                        )
                        name = "%s/%s/%s/line%d/offset%d" % (
                            style,
                            "key" if key else "value",
                            "multiline" if multiline else "singleline",
                            line,
                            position,
                        )
                        yield name, _f2_with(tail)


def _f2_e50_controls():
    """`e50_bom_controls_retain_signed_exceptions_and_libyaml_values`: 41 controls."""
    controls = [
        ("one-leading", BOM + BASE, "equal"),
        ("second-leading", BOM + BOM + BASE, "refuse"),
        ("column-zero-structural", _f2_with(BOM + "other: value\n"), "refuse"),
        ("comment", _f2_with("# raw %s mark\n" % BOM), "refuse"),
        (
            "E37-directive",
            BOM + "%TAG !e! tag:example.com,2000:\n---\n" + BASE,
            "refuse",
        ),
        ("E37-repeat", _f2_with("one: &a x\ntwo: &a y\n"), "refuse"),
        ("E37-alias", _f2_with("one: &a x\ntwo: *a\n"), "equal"),
        ("E37-tag", _f2_with("note: !!str x\n"), "shared-only"),
        ("escaped-mark", _f2_with('note: "a\\uFEFFb"\n'), "equal"),
    ]
    for quote in ["'", '"']:
        for key in [False, True]:
            for line in [BOM + "abc", "a" + BOM + "bc", "abc" + BOM]:
                scalar = "%sfirst\n%s\nlast%s" % (quote, line, quote)
                tail = "? %s\n: value\n" % scalar if key else "note: %s\n" % scalar
                controls.append(
                    (
                        "column-zero-quoted-%s-%s-%s"
                        % (quote, "key" if key else "value", _f2_debug_str(line)),
                        _f2_with(tail),
                        "equal",
                    )
                )
    for br in [LS, PS]:
        for style in ["double", "single", "plain", "literal", "folded"]:
            if style == "double":
                scalar = '"a%sb%sc"' % (BOM, br)
            elif style == "single":
                scalar = "'a%sb%sc'" % (BOM, br)
            elif style == "plain":
                scalar = "a%sb%sc" % (BOM, br)
            elif style == "literal":
                scalar = "|-\n  a%sb%s  c" % (BOM, br)
            else:
                scalar = ">-\n  a%sb%s  c" % (BOM, br)
            for key in [False, True]:
                tail = "? %s\n: value\n" % scalar if key else "note: %s\n" % scalar
                controls.append(
                    (
                        "E48-%s-%s-%s"
                        % (_f2_debug_char(br), style, "key" if key else "value"),
                        _f2_with(tail),
                        "importer-refuses",
                    )
                )
    return controls


def _f2_debug_char(ch):
    """Rust `{:?}` of a `char`, for the control and case names (`'\\u{2028}'`)."""
    if ch in "'\\":
        return "'\\%s'" % ch
    return "'%s'" % ch if ch.isprintable() else "'\\u{%x}'" % ord(ch)


def _f2_debug_str(text):
    """Rust `{:?}` of a `&str`, for the control and case names."""
    out = ['"']
    for ch in text:
        if ch in ('"', "\\"):
            out.append("\\" + ch)
        elif ch == "\n":
            out.append("\\n")
        elif ch.isprintable():
            out.append(ch)
        else:
            out.append("\\u{%x}" % ord(ch))
    out.append('"')
    return "".join(out)


E50_INAPPLICABLE_SCALARS = [
    '"a\ufeffb\n  cd"',
    "'a\ufeffb\n  cd'",
    "a\ufeffb\n  cd",
    "|-\n  a\ufeffb\n",
    ">-\n  a\ufeffb\n",
]

E50_FLOW_CONTROLS = [
    ("single.value.in_flow", "k: ['a\nb', c]\n"),
    ("double.value.in_flow", 'k: ["a\nb", c]\n'),
    ("structure.in_flow_sequence", "a: [1,\n2]\n"),
    ("structure.in_flow_mapping", "a: {b: 1,\nc: 2}\n"),
]

DOC_END_FIRST = [
    ("Z09", "...\n"),
    ("Z10", "# c\n...\n# d\n"),
    ("Z20", "...\n...\n"),
    ("Z21", "... # c\n"),
    ("Z24", "...\n\n\n"),
    ("Z27", "...\n---\n"),
    ("Z25", BOM + "...\n"),
    ("P01", "...\nk: v\n"),
    ("P02", "...\n---\nk: v\n"),
    ("P03", "...\nhello\n"),
    ("P04", "...\n...\n---\nk: v\n"),
    ("P05", BOM + "...\n---\nk: v\n"),
    ("P06", "# c\n...\n--- {k: v}\n"),
    ("C07", "..."),
    ("tab separator", "...\t# c\n"),
    ("CRLF", "...\r\n"),
    ("NEL", "..." + NEL),
]

DOC_END_CONTROLS = [
    ("C01", "k: v\n...\n"),
    ("C02", "k: v\n...\n...\n"),
    ("C03", "---\n...\n"),
    ("C04", ""),
    ("C05", "k: '...'\n"),
    ("C06", " ...\n"),
    ("C08", "....\n"),
    ("block", "k: |\n  ...\n"),
    ("quoted", 'k: "a\n...\n  b"\n'),
    ("C09", "a: 1\n...\nb: 2\n"),
    ("Z01", ""),
    ("Z02", BOM),
    ("Z03", "\n"),
    ("Z04", "   \n"),
    ("Z05", "# c\n"),
    ("Z06", "\r\n"),
    ("Z07", "\r"),
    ("Z08", NEL),
    ("Z18", BOM + "# c\n"),
]

DOC_END_IDENTITY = [
    "%YAML 1.1\n",
    "%YAML 1.1\n# c\n",
    "%YAML 1.1\n...\n",
    "%TAG !e! tag:example.com,2000:\n",
    "...\n\tk: v\n",
    "\t\n",
    "\t",
    "# c\n\t\n",
]

NONPRINTABLE = ["\u0080", "\u0084", "\u0086", "\u009f", "\ufffe", "\uffff"]


def _f2_parity_readers():
    for i, doc in enumerate(_f2_shapes()):
        yield "every_stream_shape#%d" % i, doc
    for i, doc in enumerate(BOUNDARY_DOCS):
        yield "boundary#%d" % i, doc
    for i, doc in enumerate(
        ["a: !abc x\n", "a: !!str x\n", "!r {a: 1}\n", "a: &t !abc x\nb: *t\n"]
    ):
        yield "a_tag_is_refused_by_name#%d" % i, doc

    yield "org_bytes#at", _f2_org_bytes_doc(ORG_BYTES)
    yield "org_bytes#over", _f2_org_bytes_doc(ORG_BYTES + 1)
    yield "org_depth#64", _f2_org_deep(64)
    yield "org_depth#65", _f2_org_deep(65)
    yield "org_depth#alias", _f2_org_alias_depth()
    yield "org_aliases#64", _f2_org_aliases(64)
    yield "org_aliases#65", _f2_org_aliases(65)
    yield "org_nodes#200000", _f2_org_nodes(200_000)
    yield "org_nodes#200001", _f2_org_nodes(200_001)
    for i, doc in enumerate(ORG_CONVERSION_DOCS):
        yield "org_conversion#%d" % i, doc

    yield (
        "a_second_document_is_refused_as_a_second_document#0",
        BASE + "a: &x 1\n---\nid: tsk_b\nb: &x 2\n",
    )

    lf = _f2_with("note: |\n  one\n  two\nlabels: [a,\n  b]\n")
    for ending in ["\n", "\r\n", "\r"]:
        yield "line_endings#%s" % _f2_debug_str(ending), lf.replace("\n", ending)

    yield "a_bom_counts_toward_the_source_byte_limit#0", BOM + "a: 1\n"

    for ch in NONPRINTABLE:
        for tail in [
            "note: 'a%sb'\n" % ch,
            "note: a%sb\n" % ch,
            "note: |\n  a%sb\n" % ch,
            "# a%sb\n" % ch,
        ]:
            yield (
                "raw_nonprintable#%04X/%s" % (ord(ch), _f2_debug_str(tail)),
                _f2_with(tail),
            )
        yield (
            "raw_nonprintable.escaped#%04X" % ord(ch),
            _f2_with('note: "a\\u%04Xb"\n' % ord(ch)),
        )

    for name, doc in _f2_e50_matrix():
        yield "e50_scalar_bom_matrix#%s" % name, doc

    for name, doc, policy in _f2_e50_controls():
        yield "e50_bom_controls#%s" % name, doc
        repaired = (
            policy == "equal"
            and name.startswith("column-zero-quoted-")
            and "-value-" in name
        )
        if repaired:
            yield "e50_bom_controls.unmarked#%s" % name, doc.replace(BOM, "")

    for scalar in E50_INAPPLICABLE_SCALARS:
        yield (
            "e50_implicit_multiline_and_block_keys#%s" % _f2_debug_str(scalar),
            _f2_with("%s: value\n" % scalar),
        )

    for quote in ["'", '"']:
        for mark in ["", BOM]:
            yield (
                "e50_flow_continuations#%s/%s" % (quote, _f2_debug_str(mark)),
                _f2_with("note: {a: %sx\n%sy%s}\n" % (quote, mark, quote)),
            )

    for name, source in E50_FLOW_CONTROLS:
        for nel in [False, True]:
            text = source.replace("\n", NEL, 1) if nel else source
            yield (
                "e50_flow_controls#%s/nel=%s" % (name, str(nel).lower()),
                _f2_with(text),
            )

    for name, doc in DOC_END_FIRST:
        yield "document_end_before_first_document#%s" % name, doc
    for name, doc in DOC_END_CONTROLS:
        yield "document_end_controls#%s" % name, doc
    for doc in DOC_END_IDENTITY:
        yield "document_end_controls.identity#%s" % _f2_debug_str(doc), doc


# ---------------------------------------------------------------------------------------
# f2_decoder_contract.rs: documents built from a size or a seed.


def _f2_flat_scalar_bytes(text):
    """Decoded scalar bytes of a flat `key: value` block mapping (BASE and its kin)."""
    total = 0
    for line in text.rstrip("\n").split("\n"):
        key, value = line.split(": ", 1)
        if value.startswith("'") and value.endswith("'"):
            value = value[1:-1]
        total += len(key.encode()) + len(value.encode())
    return total


# `expanded(&with("labels: []\n")).nodes`: the root mapping, BASE's 18 scalars, the
# `labels` key and its empty sequence.
NODE_FLOOR = 1 + 18 + 1 + 1

# `expanded(&doc_with_scalar_bytes_filled("")).bytes`: BASE, `extra` and its 65,000-byte
# anchor, 63 alias copies of it, and the `labels` and `feedback` keys.
SCALAR_FLOOR = (
    _f2_flat_scalar_bytes(BASE)
    + len("extra")
    + 65_000
    + 63 * 65_000
    + len("labels")
    + len("feedback")
)

# `expanded(&head("")).bytes`: as above, but the 63 copies are one-pair flow mappings
# `{*d : 0}`, so each charges the 65,000-byte key and the one-byte value.
ALIASED_KEY_FLOOR = (
    _f2_flat_scalar_bytes(BASE)
    + len("extra")
    + 65_000
    + len("labels")
    + len("pairs")
    + 63 * (65_000 + 1)
    + len("feedback")
)


def _f2_doc_with_nodes(target):
    return _f2_with("labels:\n%s" % ("- x\n" * (target - NODE_FLOOR)))


def _f2_doc_with_scalar_bytes_filled(filler):
    return "%sextra: &d %s\nlabels: [%s]\nfeedback: '%s'\n" % (
        BASE,
        "y" * 65_000,
        ", ".join(["*d"] * 63),
        filler,
    )


def _f2_doc_with_scalar_bytes(target):
    return _f2_doc_with_scalar_bytes_filled("f" * (target - SCALAR_FLOOR))


def _f2_doc_with_multibyte_scalar_bytes(target):
    rest = target - SCALAR_FLOOR
    return _f2_doc_with_scalar_bytes_filled("f" * (rest % 2) + "\u00e9" * (rest // 2))


def _f2_doc_with_aliases(n):
    return _f2_with("extra: &d x\nlabels: [%s]\n" % ", ".join(["*d"] * n))


def _f2_doc_with_depth(depth):
    d = depth - 1
    return _f2_with("extra: %s0%s\n" % ("[" * d, "]" * d))


def _f2_doc_with_bytes(total):
    return BASE + "#" * (total - len(BASE))


def _f2_doc_with_tag_bytes(per_copy, extra):
    tag = "t:%s" % ("x" * (per_copy - 2))
    text = _f2_with(
        "extra: &t !<%s> v\nlabels: [%s]\n" % (tag, ", ".join(["*t"] * 63))
    )
    if extra:
        text += "more: !ab y\n"
    return text


def _f2_node_pairs(n):
    """`pairs(n, "")` of mapping_keys_and_aliased_values_count_as_nodes_on_every_path."""
    out = [BASE, "extra:\n"]
    for i in range(n):
        key = "".join(chr(ord("a") + (i // 26**d) % 26) for d in range(3, -1, -1))
        out.append(" k%s: 0\n" % key)
    return "".join(out)


def _f2_aliased_keys_head(filler):
    return "%sextra: &d %s\nlabels: []\npairs: [%s]\nfeedback: '%s'\n" % (
        BASE,
        "y" * 65_000,
        ", ".join(["{*d : 0}"] * 63),
        filler,
    )


def _f2_alias_bomb():
    text = "a0: &a0 [x]\n"
    for k in range(1, 31):
        text += "a%d: &a%d [*a%d, *a%d]\n" % (k, k, k - 1, k - 1)
    return _f2_with(text)


def _f2_decoder_contract():
    lf = (
        "id: tsk_a\ntitle: t\ndescription: |\n  one\n  two\nstatus: todo\npriority: 1\n"
        "labels: [a,\n  b]\ncreated_at: '2025-01-01T00:00:00.000Z'\n"
        "updated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n"
    )
    yield "a_document_reads_alike#reference", lf
    for ending in ["\n", "\r\n", "\r"]:
        yield (
            "a_document_reads_alike#%s" % _f2_debug_str(ending),
            lf.replace("\n", ending),
        )

    for text in ["a: 1\n", "a: 1\nb: 2\n", "- 1\n- 2\n"]:
        yield "a_leading_bom_never_changes#%s" % _f2_debug_str(text), text
        yield "a_leading_bom_never_changes.bom#%s" % _f2_debug_str(text), BOM + text
    for text in ["a: 1\nb: 2\n", "- 1\n- 2\n", "---\na: 1\nb: 2\n"]:
        yield "a_leading_bom_is_skipped#%s" % _f2_debug_str(text), text
        yield "a_leading_bom_is_skipped.bom#%s" % _f2_debug_str(text), BOM + text
    yield "a_leading_bom_is_skipped#task", BOM + BASE
    yield (
        "a_leading_bom_does_not_hide_a_percent_tag_directive#0",
        BOM + "%TAG !e! tag:example.com,2000:\n---\na: 1\n",
    )

    yield "a_percent_yaml_directive_is_still_read#0", "%YAML 1.1\n---\na: 1\n"
    yield "an_unknown_directive#0", "%FOO bar\n---\na: 1\n"

    for name in ["a", "A9", "a-1_B", "1", "0-0", "_", "-x"]:
        yield "anchor_names_inside#%s" % name, "a: &%s 1\nb: *%s\n" % (name, name)
    for name in ["a.b", "a:b", "\u00e9", "a\U0001f600", "\u65e5\u672c", "a/b", "a+b"]:
        yield "anchor_names_outside#%s" % name, "a: &%s 1\nb: *%s\n" % (name, name)
    for name in ["a.b", "a:b", "\u00e9", "a\U0001f600"]:
        yield (
            "a_name_outside_the_alphabet#%s" % name,
            _f2_with("a1: &%s 1\na2: *%s\n" % (name, name)),
        )

    yield "a_bom_inside_a_document#0", "a: 1\n" + BOM + "b: 2\n"
    yield (
        "a_block_scalar_may_still_hold_a_percent_tag_line#0",
        _f2_with("extra: |\n  %TAG !e! tag:example.com,2000:\n"),
    )
    yield (
        "a_percent_tag_line_inside_a_quoted_scalar#0",
        '"first\n%TAG !e! x\nlast"\n',
    )
    for i, text in enumerate(
        [
            "%TAG !e! tag:example.com,2000:\n---\na: 1\n",
            "%TAG !e! tag:example.com,2000:\n%TAG !f! tag:example.com,2001:\n---\na: 1\n",
            "%YAML 1.1\n%TAG !e! tag:example.com,2000:\n---\na: 1\n",
        ]
    ):
        yield "a_line_initial_percent_tag_directive#%d" % i, text
    yield (
        "a_percent_tag_directive_is_refused_before_either_parser_reads#0",
        "%TAG !e! tag:example.com,2000:\n---\n{{{ [ : \u0000\n",
    )

    # One BOM plus a one-key document padded to the limit.
    for total in [CONTRACT_BYTES, CONTRACT_BYTES + 1]:
        yield (
            "the_bom_counts_toward_the_source_byte_limit#%d" % total,
            BOM + "a: 1\n" + "#" * (total - 3 - len("a: 1\n")),
        )

    for total in [CONTRACT_BYTES - 1, CONTRACT_BYTES, CONTRACT_BYTES + 1]:
        yield "source_bytes#%d" % total, _f2_doc_with_bytes(total)
    for target in [CONTRACT_NODES - 1, CONTRACT_NODES, CONTRACT_NODES + 1]:
        yield "expanded_nodes#%d" % target, _f2_doc_with_nodes(target)
    for n in [(CONTRACT_NODES - 21) // 2, (CONTRACT_NODES - 21) // 2 + 1]:
        yield "mapping_keys_count_as_nodes#%d" % n, _f2_node_pairs(n)
    for n in [CONTRACT_ALIASES - 1, CONTRACT_ALIASES, CONTRACT_ALIASES + 1]:
        yield "aliases#%d" % n, _f2_doc_with_aliases(n)
    yield "an_alias_bomb#0", _f2_alias_bomb()
    for depth in [
        CONTRACT_DEPTH_STRICT,
        CONTRACT_DEPTH_STRICT + 1,
        CONTRACT_DEPTH_SHARED,
        CONTRACT_DEPTH_SHARED + 1,
    ]:
        yield "depth#%d" % depth, _f2_doc_with_depth(depth)
    yield (
        "the_depth_bomb#0",
        _f2_with("extra: %s0%s\n" % ("[" * 20_000, "]" * 20_000)),
    )
    for target in [
        CONTRACT_SCALAR_BYTES - 1,
        CONTRACT_SCALAR_BYTES,
        CONTRACT_SCALAR_BYTES + 1,
    ]:
        yield "expanded_scalar_bytes#%d" % target, _f2_doc_with_scalar_bytes(target)
    for target in [CONTRACT_SCALAR_BYTES, CONTRACT_SCALAR_BYTES + 2]:
        yield (
            "expanded_scalar_bytes.multibyte#%d" % target,
            _f2_doc_with_multibyte_scalar_bytes(target),
        )
    yield "the_importer_stays_stricter#tag", _f2_with("extra: !!str x\n")
    for target in [CONTRACT_SCALAR_BYTES, CONTRACT_SCALAR_BYTES + 1]:
        yield (
            "expanded_scalar_bytes_count_aliased_mapping_keys#%d" % target,
            _f2_aliased_keys_head("f" * (target - ALIASED_KEY_FLOOR)),
        )
    per_copy = CONTRACT_TAG_BYTES_SHARED // 64
    yield "tag_bytes#below", _f2_doc_with_tag_bytes(per_copy - 1, False)
    yield "tag_bytes#at", _f2_doc_with_tag_bytes(per_copy, False)
    yield "tag_bytes#over", _f2_doc_with_tag_bytes(per_copy, True)
    yield "a_tag_budget_refusal#0", _f2_doc_with_tag_bytes(131_072, False)

    for tag in ["!custom", "!!str", "!!binary", "!", "!<tag:example.com,2000:x>"]:
        yield "a_tag_of_any_kind#%s" % tag, _f2_with("extra: %s abc\n" % tag)
    yield "a_second_document_is_refused#0", BASE + "---\nid: tsk_b\n"
    yield "a_repeated_anchor_name#0", _f2_with("a1: &x 1\na2: &x 2\n")
    long_name = "SECRETMARKER%sTAIL" % ("n" * 200)
    yield (
        "a_refusal_quotes_no_more_of_a_long_anchor_name#0",
        _f2_with("a1: &%s 1\na2: &%s 2\n" % (long_name, long_name)),
    )
    yield "a_colon_in_a_flow_context_anchor_name#0", "[&a:b 1, *a:b]\n"


# ---------------------------------------------------------------------------------------
# source_budget.rs: the hostile corpus, in its YAML slots.


def _f2_alias_chain(top):
    text = "a0: &a0 [x]\n"
    for k in range(1, top + 1):
        text += "a%d: &a%d [*a%d]\n" % (k, k, k - 1)
    return text


def _f2_doubling(levels):
    text = "a0: &a0 [x]\n"
    for k in range(1, levels + 1):
        text += "a%d: &a%d [*a%d, *a%d]\n" % (k, k, k - 1, k - 1)
    return text


def _f2_review_alias():
    text = "a0: &a0 [x]\n"
    for k in range(1, 9):
        refs = ", ".join(["*a%d" % (k - 1)] * 10)
        text += "a%d: &a%d [%s]\n" % (k, k, refs)
    return text


def _f2_aliases_of_one_scalar(n):
    return "a: &a x\nb: [%s]\n" % ", ".join(["*a"] * n)


def _f2_repeated_scalar(aliases, extra):
    text = "- &a %s\n" % ("x" * 65_536)
    text += "- *a\n" * aliases
    if extra:
        text += "- y\n"
    return text


def _f2_merge_bomb():
    entries = ", ".join("k%d: 0" % i for i in range(4000))
    text = "big: &big {%s}\n" % entries
    for i in range(64):
        text += "m%d: {<<: *big}\n" % i
    return text


def _f2_padded(total):
    return "a: 1\n" + "#" * (total - len("a: 1\n"))


def _f2_source_budget():
    yield "the_depth_bomb#0", "%s0%s" % ("[" * 20_000, "]" * 20_000)
    yield "the_alias_bomb#review", _f2_review_alias()
    yield "the_alias_bomb#2^30", _f2_doubling(30)
    yield "the_alias_bomb#2^70", _f2_doubling(70)
    yield "the_alias_bomb#merge", _f2_merge_bomb()
    yield "each_yaml_budget#1048576 bytes", _f2_padded(1_048_576)
    yield "each_yaml_budget#1048577 bytes", _f2_padded(1_048_577)
    yield "each_yaml_budget#64 aliases", _f2_aliases_of_one_scalar(64)
    yield "each_yaml_budget#65 aliases", _f2_aliases_of_one_scalar(65)
    yield "each_yaml_budget#200000 nodes", "- x\n" * 199_999
    yield "each_yaml_budget#200001 nodes", "- x\n" * 200_000
    yield "each_yaml_budget#4194304 expanded bytes", _f2_repeated_scalar(63, False)
    yield "each_yaml_budget#4194305 expanded bytes", _f2_repeated_scalar(63, True)
    yield "each_yaml_budget#expanded depth 64", _f2_alias_chain(62)
    yield "each_yaml_budget#expanded depth 65", _f2_alias_chain(63)
    yield (
        "a_merge_key_draws_on_the_same_budget#0",
        "defaults: &d {a: 1, b: 2}\none: {<<: *d, b: 3}\ntwo: {<<: *d}\n",
    )
    yield "an_alias_inside_its_own_anchor#0", "a: &a [*a]\n"
    for what, text in [
        ("with an alias", "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n"),
        ("without one", "a: &x 1\nb: &x 2\n"),
        ("on collections", "a: &x [1]\nb: &x {c: 1}\n"),
    ]:
        yield "a_repeated_anchor_name#%s" % what, text
    yield (
        "a_repeated_anchor_name#unique anchors",
        "defaults: &d {a: 1}\nother: &o {z: 2}\none: {<<: [*d, *o], b: 3}\n",
    )
    for what, text in [
        ("custom", "id: !custom abc\n"),
        ("standard", "id: !!str abc\n"),
        ("binary", "data: !!binary YWJj\n"),
        ("non-specific", "id: ! abc\n"),
        ("on a sequence", "x: !!seq [a]\n"),
        ("on the root", "!!map {a: 1}\n"),
    ]:
        yield "an_explicit_tag_of_any_kind#%s" % what, text
    yield "a_second_document_is_refused#0", "a: 1\n---\nb: 2\n"
    for what, text in [
        ("zero bytes", ""),
        ("spaces and newlines", " \n  \n"),
        ("comment only", "# synthetic config\n"),
    ]:
        yield "a_stream_of_no_document#%s" % what, text


# ---------------------------------------------------------------------------------------
# import_preflight_compat.rs: synthetic compatibility vectors.

COMPAT_TIME = "2025-01-01T00:00:00.000Z"


def _f2_compat_entity(store, identity):
    """`fn entity(store: &str, id: &str) -> Value`."""
    if store == "tasks":
        return {
            "id": identity,
            "title": identity,
            "description": "d",
            "status": "todo",
            "priority": 1,
            "created_at": COMPAT_TIME,
            "updated_at": COMPAT_TIME,
            "attempts": 0,
            "max_attempts": 3,
        }
    if store == "agents":
        return {
            "id": identity,
            "name": identity,
            "adapter": "shell",
            "role": "r",
            "status": "idle",
            "created_at": COMPAT_TIME,
            "updated_at": COMPAT_TIME,
            "config": {},
            "stats": {
                "tasks_completed": 0,
                "tasks_failed": 0,
                "total_runs": 0,
                "total_runtime_ms": 0,
            },
        }
    if store == "goals":
        return {
            "id": identity,
            "title": identity,
            "description": "d",
            "status": "active",
            "created_at": COMPAT_TIME,
            "updated_at": COMPAT_TIME,
        }
    raise ValueError(store)


# The stores whose documents `populate` writes as YAML; `messages` and `context` are JSON.
COMPAT_YAML_STORES = ["tasks", "agents", "goals"]


def _f2_import_preflight_compat():
    for text in [
        "",
        " \n  \n",
        "# synthetic config\n",
        "null\n",
        "~\n",
        "---\n",
        "42\n",
        "[1]\n",
        '"x"\n',
        "\t\n",
        "{}\n---\n{}\n",
    ]:
        yield "config_empty_null_and_non_mapping#%s" % _f2_debug_str(text), text
    for text in [
        "{}\n",
        "project: {name: p}\n",
        "scheduling: {max_concurrent_agents: 2}\n",
    ]:
        yield "omitted_config_run_cap#%s" % _f2_debug_str(text), text

    for store in COMPAT_YAML_STORES:
        for identity in ["c", "a", "b"]:
            yield (
                "populate#%s/%s" % (store, identity),
                _f2_json(_f2_compat_entity(store, identity)),
            )

    yield (
        "unknown_config_is_inert#keys",
        "x_extension: {secret: hidden-value}\nproject: {name: p, x_note: v}\n"
        "prompt: {system_template: hello}\n",
    )
    overhead = len(_f2_json({"x_extension": ""}))
    yield (
        "unknown_config_is_inert#at",
        _f2_json({"x_extension": "x" * (65_536 - overhead)}),
    )
    yield (
        "unknown_config_is_inert#over",
        _f2_json({"x_extension": "x" * 65_536}),
    )

    for policy in [None, "auto", "manual"]:
        agent = _f2_compat_entity("agents", "a")
        if policy is not None:
            agent["config"]["approval_policy"] = policy
        yield "auto_agents#%s" % policy, _f2_json(agent)
    for project_policy in ["auto", "manual"]:
        yield (
            "auto_agents.config#%s" % project_policy,
            "defaults: {agent: {approval_policy: %s}}\n" % project_policy,
        )

    yield "budgets_and_file_kind#config comment", "#" + "x" * 1_048_576
    yield "an_unreadable_entity#null", "null\n"
    yield (
        "numeric_and_boolean_yaml_keys#keys",
        "extras: {200: x, true: y}\n200: top\n",
    )
    yield "numeric_and_boolean_yaml_keys#bad", "extras: {~: x}\n"

    for store in COMPAT_YAML_STORES:
        for identity in ["a", "a-b", "a.b", "a_b"]:
            yield (
                "prefix_id_order#%s/%s" % (store, identity),
                _f2_json(_f2_compat_entity(store, identity)),
            )

    # `typed_yaml_entities_keep_ignored_yaml_only_fields`: the agent value emitted
    # by `serde_yaml_ng::to_string` (the test does not go through the writer), with
    # a YAML-only extension appended.
    agent = _f2_compat_entity("agents", "a")
    agent["config"]["approval_policy"] = "auto"
    yield (
        "typed_yaml_entities#0",
        _f2_to_yaml(agent) + "\nx_extension: {[a, b]: ignored}\n",
    )


# ---------------------------------------------------------------------------------------
# import_in_flight.rs, e50_yaml_memory_enforcement.rs, index_cross_process.rs.


# `project_with_big_task`: two Task files that differ only in the length of `labels`.
#
# These two documents are DEFINED here; they are not a port. No Rust text for them is public, and none is
# cited. The definition uses public facts only:
#   * a Task file is the mapping of the public `struct Task` (crates/orch-domain/src/task.rs): `id`, `title`,
#     `status`, `priority`, `labels`, `created_at`, `updated_at`, `attempts`, `max_attempts` and
#     `description` are fields of it, written in that hand-authored order, the rest omitted;
#   * `id` is `tsk_` and a seven-character body; `created_at` and `updated_at` are the fixed test instant
#     `FACTORY_TIMESTAMP` of crates/orch-core/src/test_support/factories.rs, the date-time strings the 1.0
#     readers expect (a quoted scalar, so it stays a string);
#   * `labels` is a block sequence of `items` one-letter entries, `- x` followed by a line feed: a document
#     whose size and node count grow by exactly 4 bytes and 1 node per item;
#   * the two lengths are the ones that stay in bounds the readers publish, and no more: `items` = 1,000 is an
#     ordinary large list, far from every bound; `items` = 190,000 is the largest multiple of 10,000 whose
#     document stays under the expanded-node bound of 200,000 (`MAX_YAML_EXPANDED_NODES`, `nodes: 200_000` in
#     crates/orch-infra/src/import/document.rs; the ten keys, nine scalar values, the sequence and the root
#     add 21 nodes to the items, so 190,000 gives 190,021 and 200,000 would give 200,021) and under the 1 MiB
#     source limit (`MAX_YAML_READ_SIZE`, 1,048,576 bytes; the document is 4 x 190,000 + 204 = 760,204 bytes).
# test_corpus.py (`BigTask`) recomputes sizes and nodes from this definition and checks the constants against
# the pinned public blobs; the signed identity of each document (README.md) is the oracle that the definition
# is the one the readers saw.
BIG_TASK_ITEMS = (1000, 190_000)


def _f2_big_task(items):
    return (
        "id: tsk_BIG0001\ntitle: Ordinary large task\nstatus: todo\npriority: 2\n"
        "labels:\n%screated_at: '2025-01-01T00:00:00.000Z'\n"
        "updated_at: '2025-01-01T00:00:00.000Z'\n"
        "attempts: 0\nmax_attempts: 3\ndescription: ordinary\n" % ("- x\n" * items)
    )


def _f2_small_suites():
    # `state_with_run`: the pid only reaches `runs/run_r1.json` and `state.json`, which
    # are JSON; the two YAML documents do not depend on it.
    yield (
        "state_with_run#tasks/tsk_r1.yml",
        _f2_json(
            {
                "id": "tsk_r1",
                "title": "synthetic R119 task",
                "description": "fixture",
                "status": "in_progress",
                "priority": 2,
                "attempts": 1,
                "max_attempts": 3,
                "created_at": "2025-01-01T00:00:00.000Z",
                "updated_at": "2025-01-01T00:00:00.000Z",
            }
        ),
    )
    yield (
        "state_with_run#agents/agt_a.yml",
        _f2_json(
            {
                "id": "agt_a",
                "name": "synthetic",
                "adapter": "shell",
                "status": "running",
                "current_task": "tsk_r1",
                "config": {"approval_policy": "manual"},
                "stats": {
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                    "total_runs": 0,
                    "total_runtime_ms": 0,
                },
            }
        ),
    )

    for items in BIG_TASK_ITEMS:
        yield "project_with_big_task#%d" % items, _f2_big_task(items)

    yield "lock_file_is_ignored_when_rebuilding#item.yml", "id: item\n"


# ---------------------------------------------------------------------------------------
# import_index_reference.rs: the altered entity file of each damaged-index case.

INDEX_RECOVERY_CASES = [
    "index-absent",
    "index-absent-update-order",
    "index-disagrees",
    "index-malformed",
    "index-null",
    "index-object",
]


def _f2_default_repo_root():
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.abspath(os.path.join(here, "..", "..", "..", "..", ".."))


def _f2_import_index_reference(repo_root):
    """`a_changed_payload_or_membership_is_caught`: the first task of each case with
    `"title": "` replaced once by `"title": "Changed `.

    The unaltered file is the repository's own fixture, tracked on public `main`; it is
    read, never embedded."""
    corpus = os.path.join(repo_root, "fixtures", "storage", "index-recovery")
    for case in INDEX_RECOVERY_CASES:
        expected_path = os.path.join(corpus, case, "expected.json")
        with open(expected_path, encoding="utf-8") as handle:
            expected = json.load(handle)
        source = os.path.join(corpus, case, expected["source"])
        identity = expected["importer_1_1"]["task_order"][0]
        path = os.path.join(source, ".orchestry", "tasks", "%s.yml" % identity)
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        yield (
            "a_changed_payload_or_membership_is_caught#%s" % case,
            text.replace('"title": "', '"title": "Changed ', 1),
        )


# ---------------------------------------------------------------------------------------
# The repository's YAML writer, ported.
#
# `fs_utils::write_yaml` is `serde_yaml_ng::to_string` followed by
# `quote_ambiguous_scalars`. `serde_yaml_ng` 0.10 drives the libyaml emitter with
# `set_width(-1)` (so nothing is ever wrapped: `best_width` becomes `INT_MAX`),
# `set_unicode(true)` and the default indent of 2; the document start and end are
# implicit, so no `---` or `...` is written. The port below is
# `unsafe-libyaml` 0.2.11's `emitter.rs` restricted to what the writer emits:
# block mappings and sequences, empty collections in flow style, and plain,
# single-quoted, double-quoted and literal scalars, with no anchors or tags.
#
# A Rust value is modelled here as: `str` (emitted through `serialize_str`, so its
# style is inferred), `bool`, `int`, `None` (`null`), `list`, `dict`. A Rust enum
# variant and a struct field name both go through `serialize_str` too, so one rule
# covers keys, values and variant names.

_F2_BEST_INDENT = 2

_F2_PLAIN, _F2_SINGLE, _F2_DOUBLE, _F2_LITERAL, _F2_ANY = 0, 1, 2, 3, 4


def _f2_digits_but_not_number(text):
    """`serde_yaml_ng::de::digits_but_not_number`."""
    body = text[1:] if text[:1] in ("-", "+") else text
    return len(body) > 1 and body[0] == "0" and all(c in "0123456789" for c in body[1:])


def _f2_from_str_radix(text, radix):
    """`i128::from_str_radix` / `u128::from_str_radix` on a `&str`."""
    sign, body = ("", text)
    if text[:1] in ("+", "-"):
        sign, body = text[0], text[1:]
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"[:radix]
    if not body or any(c.lower() not in digits for c in body):
        return None
    return int(sign + body, radix)


def _f2_parse_unsigned_int(scalar):
    unpositive = scalar[1:] if scalar.startswith("+") else scalar
    for prefix, radix in (("0x", 16), ("0o", 8), ("0b", 2)):
        if unpositive.startswith(prefix):
            rest = unpositive[len(prefix):]
            if rest[:1] in ("+", "-"):
                return None
            value = _f2_from_str_radix(rest, radix)
            if value is not None and value >= 0:
                return value
    if unpositive[:1] in ("+", "-") or _f2_digits_but_not_number(scalar):
        return None
    value = _f2_from_str_radix(unpositive, 10)
    return value if value is not None and value >= 0 else None


def _f2_parse_negative_int(scalar):
    for prefix, radix in (("-0x", 16), ("-0o", 8), ("-0b", 2)):
        if scalar.startswith(prefix):
            value = _f2_from_str_radix("-" + scalar[len(prefix):], radix)
            if value is not None:
                return value
    if _f2_digits_but_not_number(scalar):
        return None
    return _f2_from_str_radix(scalar, 10)


def _f2_parses_as_f64(scalar):
    """`serde_yaml_ng::de::parse_f64`, which only reports finite floats."""
    unpositive = scalar
    if scalar.startswith("+"):
        unpositive = scalar[1:]
        if unpositive[:1] in ("+", "-"):
            return False
    if unpositive in (".inf", ".Inf", ".INF"):
        return True
    if scalar in ("-.inf", "-.Inf", "-.INF", ".nan", ".NaN", ".NAN"):
        return True
    # Rust's `f64::from_str` takes no `_`, no surrounding space and no hex float,
    # and the non-finite spellings are rejected here as infinite.
    if unpositive.strip() != unpositive or "_" in unpositive:
        return False
    if unpositive.lstrip("+-").lower() in ("inf", "infinity", "nan"):
        return False
    try:
        value = float(unpositive)
    except ValueError:
        return False
    return value == value and value not in (float("inf"), float("-inf"))


def _f2_infer_str_style(value):
    """The style `serde_yaml_ng`'s `serialize_str` gives a Rust `&str`."""
    if "\n" in value:
        return _F2_LITERAL
    if value == "" or value in ("null", "Null", "NULL", "~"):
        return _F2_SINGLE
    if value in ("true", "True", "TRUE", "false", "False", "FALSE"):
        return _F2_SINGLE
    if _f2_parse_unsigned_int(value) is not None:
        return _F2_SINGLE
    if _f2_parse_negative_int(value) is not None:
        return _F2_SINGLE
    if not _f2_digits_but_not_number(value) and _f2_parses_as_f64(value):
        return _F2_SINGLE
    return _F2_SINGLE if _f2_digits_but_not_number(value) else _F2_ANY


def _f2_is_break(ch):
    """libyaml `IS_BREAK`."""
    return ch in ("\r", "\n", NEL, LS, PS)


def _f2_is_printable(ch):
    """libyaml `IS_PRINTABLE`."""
    code = ord(ch)
    if code == 0x0A or 0x20 <= code <= 0x7E:
        return True
    if 0xA0 <= code <= 0xD7FF:
        return True
    if 0xE000 <= code <= 0xFFFD and code != 0xFEFF:
        return True
    return 0x10000 <= code <= 0x10FFFF


class _f2_Analysis:
    """What `yaml_emitter_analyze_scalar` records about one scalar."""

    def __init__(self, value):
        self.length = len(value.encode())
        self.multiline = False
        if value == "":
            self.flow_plain_allowed = False
            self.block_plain_allowed = True
            self.single_quoted_allowed = True
            self.block_allowed = False
            return
        block_indicators = flow_indicators = False
        line_breaks = special_characters = False
        leading_space = leading_break = False
        trailing_space = trailing_break = False
        break_space = space_break = False
        previous_space = previous_break = False
        preceded_by_whitespace = True
        last = len(value) - 1

        def blankz(i):
            # Past the end is the C string's NUL, which `IS_BLANKZ` accepts.
            if i > last:
                return True
            return value[i] in (" ", "\t") or _f2_is_break(value[i])

        if value[:3] in ("---", "..."):
            block_indicators = flow_indicators = True
        followed_by_whitespace = blankz(1)
        for i, ch in enumerate(value):
            if i == 0:
                if ch in "#,[]{}&*!|>'\"%@`":
                    flow_indicators = block_indicators = True
                if ch in "?:":
                    flow_indicators = True
                    if followed_by_whitespace:
                        block_indicators = True
                if ch == "-" and followed_by_whitespace:
                    flow_indicators = block_indicators = True
            else:
                if ch in ",?[]{}":
                    flow_indicators = True
                if ch == ":":
                    flow_indicators = True
                    if followed_by_whitespace:
                        block_indicators = True
                if ch == "#" and preceded_by_whitespace:
                    flow_indicators = block_indicators = True
            if not _f2_is_printable(ch):
                special_characters = True
            if _f2_is_break(ch):
                line_breaks = True
            if ch == " ":
                if i == 0:
                    leading_space = True
                if i == last:
                    trailing_space = True
                if previous_break:
                    break_space = True
                previous_space, previous_break = True, False
            elif _f2_is_break(ch):
                if i == 0:
                    leading_break = True
                if i == last:
                    trailing_break = True
                if previous_space:
                    space_break = True
                previous_space, previous_break = False, True
            else:
                previous_space = previous_break = False
            preceded_by_whitespace = ch in (" ", "\t") or _f2_is_break(ch)
            followed_by_whitespace = blankz(i + 2)

        self.multiline = line_breaks
        self.flow_plain_allowed = True
        self.block_plain_allowed = True
        self.single_quoted_allowed = True
        self.block_allowed = True
        if leading_space or leading_break or trailing_space or trailing_break:
            self.flow_plain_allowed = self.block_plain_allowed = False
        if trailing_space:
            self.block_allowed = False
        if break_space:
            self.flow_plain_allowed = self.block_plain_allowed = False
            self.single_quoted_allowed = False
        if space_break or special_characters:
            self.flow_plain_allowed = self.block_plain_allowed = False
            self.single_quoted_allowed = self.block_allowed = False
        if line_breaks:
            self.flow_plain_allowed = self.block_plain_allowed = False
        if flow_indicators:
            self.flow_plain_allowed = False
        if block_indicators:
            self.block_plain_allowed = False


_F2_ESCAPES = {
    0x00: "0",
    0x07: "a",
    0x08: "b",
    0x09: "t",
    0x0A: "n",
    0x0B: "v",
    0x0C: "f",
    0x0D: "r",
    0x1B: "e",
    0x22: '"',
    0x5C: "\\",
    0x85: "N",
    0xA0: "_",
    0x2028: "L",
    0x2029: "P",
}


class _f2_Emitter:
    """`yaml_emitter_t` and the block/flow states `serde_yaml_ng` reaches."""

    def __init__(self):
        self.out = []
        self.column = 0
        self.whitespace = True
        self.indention = True
        self.indent = -1
        self.indents = []
        self.flow_level = 0
        self.mapping_context = False
        self.simple_key_context = False

    def _put(self, ch):
        self.out.append(ch)
        self.column += 1

    def _put_break(self):
        self.out.append("\n")
        self.column = 0

    def _write_break(self, ch):
        if ch == "\n":
            self._put_break()
        else:
            self.out.append(ch)
            self.column = 0

    def _write_indicator(self, text, need_whitespace, is_whitespace, is_indention):
        if need_whitespace and not self.whitespace:
            self._put(" ")
        for ch in text:
            self._put(ch)
        self.whitespace = is_whitespace
        self.indention = self.indention and is_indention

    def _write_indent(self):
        indent = self.indent if self.indent >= 0 else 0
        if (
            not self.indention
            or self.column > indent
            or (self.column == indent and not self.whitespace)
        ):
            self._put_break()
        while self.column < indent:
            self._put(" ")
        self.whitespace = True
        self.indention = True

    def _increase_indent(self, flow, indentless):
        self.indents.append(self.indent)
        if self.indent < 0:
            self.indent = _F2_BEST_INDENT if flow else 0
        elif not indentless:
            self.indent += _F2_BEST_INDENT

    # -- scalar styles. No branch wraps a line: `best_width` is `INT_MAX`.

    def _write_plain(self, value):
        breaks = False
        if not self.whitespace and (value != "" or self.flow_level != 0):
            self._put(" ")
        for ch in value:
            if ch == " ":
                self._put(ch)
            elif _f2_is_break(ch):
                if not breaks and ch == "\n":
                    self._put_break()
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                self._put(ch)
                self.indention = False
                breaks = False
        self.whitespace = False
        self.indention = False

    def _write_single_quoted(self, value):
        breaks = False
        self._write_indicator("'", True, False, False)
        for ch in value:
            if ch == " ":
                self._put(ch)
            elif _f2_is_break(ch):
                if not breaks and ch == "\n":
                    self._put_break()
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                if ch == "'":
                    self._put("'")
                self._put(ch)
                self.indention = False
                breaks = False
        if breaks:
            self._write_indent()
        self._write_indicator("'", False, False, False)
        self.whitespace = False
        self.indention = False

    def _write_double_quoted(self, value):
        self._write_indicator('"', True, False, False)
        for ch in value:
            code = ord(ch)
            if (
                not _f2_is_printable(ch)
                or code == 0xFEFF
                or _f2_is_break(ch)
                or ch in ('"', "\\")
            ):
                self._put("\\")
                escape = _F2_ESCAPES.get(code)
                if escape is None:
                    if code <= 0xFF:
                        escape = "x%02X" % code
                    elif code <= 0xFFFF:
                        escape = "u%04X" % code
                    else:
                        escape = "U%08X" % code
                for ch2 in escape:
                    self._put(ch2)
            else:
                self._put(ch)
        self._write_indicator('"', False, False, False)
        self.whitespace = False
        self.indention = False

    def _write_block_scalar_hints(self, value):
        if value[:1] == " " or (value and _f2_is_break(value[0])):
            self._write_indicator(str(_F2_BEST_INDENT), False, False, False)
        if value == "":
            self._write_indicator("-", False, False, False)
        elif not _f2_is_break(value[-1]):
            self._write_indicator("-", False, False, False)
        elif len(value) == 1 or _f2_is_break(value[-2]):
            self._write_indicator("+", False, False, False)

    def _write_literal(self, value):
        breaks = True
        self._write_indicator("|", True, False, False)
        self._write_block_scalar_hints(value)
        self._put_break()
        self.indention = True
        self.whitespace = True
        for ch in value:
            if _f2_is_break(ch):
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                self._put(ch)
                self.indention = False
                breaks = False

    # -- nodes

    def _scalar_of(self, node):
        if node is None:
            return "null", _F2_PLAIN
        if isinstance(node, bool):
            return ("true" if node else "false"), _F2_PLAIN
        if isinstance(node, int):
            return str(node), _F2_PLAIN
        if isinstance(node, str):
            return node, _f2_infer_str_style(node)
        raise TypeError("no serde_yaml_ng mapping for %r" % type(node))

    def _simple_key(self, node):
        """`yaml_emitter_check_simple_key`."""
        if isinstance(node, (list, dict)):
            return len(node) == 0
        text, _ = self._scalar_of(node)
        if _f2_Analysis(text).multiline:
            return False
        return len(text.encode()) <= 128

    def _emit_scalar(self, text, style):
        analysis = _f2_Analysis(text)
        if style == _F2_ANY:
            style = _F2_PLAIN
        if self.simple_key_context and analysis.multiline:
            style = _F2_DOUBLE
        if style == _F2_PLAIN:
            if (self.flow_level != 0 and not analysis.flow_plain_allowed) or (
                self.flow_level == 0 and not analysis.block_plain_allowed
            ):
                style = _F2_SINGLE
            if analysis.length == 0 and (
                self.flow_level != 0 or self.simple_key_context
            ):
                style = _F2_SINGLE
        if style == _F2_SINGLE and not analysis.single_quoted_allowed:
            style = _F2_DOUBLE
        if style == _F2_LITERAL and (
            not analysis.block_allowed
            or self.flow_level != 0
            or self.simple_key_context
        ):
            style = _F2_DOUBLE
        self._increase_indent(True, False)
        if style == _F2_PLAIN:
            self._write_plain(text)
        elif style == _F2_SINGLE:
            self._write_single_quoted(text)
        elif style == _F2_DOUBLE:
            self._write_double_quoted(text)
        else:
            self._write_literal(text)
        self.indent = self.indents.pop()

    def emit_node(self, node, mapping, simple_key):
        # libyaml's `root_context` and `sequence_context` are never read on the
        # paths this port covers, so only these two contexts are kept.
        self.mapping_context = mapping
        self.simple_key_context = simple_key
        if isinstance(node, list):
            self._emit_sequence(node)
        elif isinstance(node, dict):
            self._emit_mapping(node)
        else:
            text, style = self._scalar_of(node)
            self._emit_scalar(text, style)

    def _emit_sequence(self, items):
        if self.flow_level != 0 or not items:
            self._write_indicator("[", True, True, False)
            self._increase_indent(True, False)
            self.flow_level += 1
            for i, item in enumerate(items):
                if i:
                    self._write_indicator(",", False, False, False)
                self.emit_node(item, False, False)
            self.flow_level -= 1
            self.indent = self.indents.pop()
            self._write_indicator("]", False, False, False)
            return
        self._increase_indent(False, self.mapping_context and not self.indention)
        for item in items:
            self._write_indent()
            self._write_indicator("-", True, False, True)
            self.emit_node(item, False, False)
        self.indent = self.indents.pop()

    def _emit_mapping(self, pairs):
        items = list(pairs.items())
        flow = self.flow_level != 0 or not items
        if flow:
            self._write_indicator("{", True, True, False)
            self._increase_indent(True, False)
            self.flow_level += 1
        else:
            self._increase_indent(False, False)
        for i, (key, value) in enumerate(items):
            if flow:
                if i:
                    self._write_indicator(",", False, False, False)
            else:
                self._write_indent()
            if self._simple_key(key):
                self.emit_node(key, True, True)
                self._write_indicator(":", False, False, False)
            else:
                self._write_indicator("?", True, False, not flow)
                self.emit_node(key, True, False)
                if not flow:
                    self._write_indent()
                self._write_indicator(":", True, False, not flow)
            self.emit_node(value, True, False)
        if flow:
            self.flow_level -= 1
            self.indent = self.indents.pop()
            self._write_indicator("}", False, False, False)
        else:
            self.indent = self.indents.pop()


def _f2_to_yaml(node):
    """`serde_yaml_ng::to_string`: one implicit document, no trailing marker."""
    emitter = _f2_Emitter()
    emitter.emit_node(node, False, False)
    emitter._write_indent()
    return "".join(emitter.out)


def _f2_is_yaml11_timestamp(value):
    """`fs_utils::is_yaml11_timestamp`."""
    raw = value.encode()
    n = len(raw)

    def digit(i):
        return i < n and 0x30 <= raw[i] <= 0x39

    def take_1_or_2(i):
        if not digit(i):
            return None
        i += 1
        if digit(i):
            i += 1
        return i

    if not (digit(0) and digit(1) and digit(2) and digit(3)):
        return False
    if n <= 4 or raw[4] != 0x2D:
        return False
    i = take_1_or_2(5)
    if i is None or i >= n or raw[i] != 0x2D:
        return False
    i = take_1_or_2(i + 1)
    if i is None:
        return False
    if i == n:
        return n == 10
    if raw[i] in (0x54, 0x74):
        i += 1
    elif raw[i] in (0x20, 0x09):
        while i < n and raw[i] in (0x20, 0x09):
            i += 1
    else:
        return False
    i = take_1_or_2(i)
    if i is None or i >= n or raw[i] != 0x3A:
        return False
    i += 1
    if not (digit(i) and digit(i + 1)):
        return False
    i += 2
    if i >= n or raw[i] != 0x3A:
        return False
    i += 1
    if not (digit(i) and digit(i + 1)):
        return False
    i += 2
    if i < n and raw[i] == 0x2E:
        i += 1
        while digit(i):
            i += 1
    while i < n and raw[i] in (0x20, 0x09):
        i += 1
    if i == n:
        return True
    if raw[i] == 0x5A:
        i += 1
    elif raw[i] in (0x2D, 0x2B):
        i = take_1_or_2(i + 1)
        if i is None:
            return False
        if i < n and raw[i] == 0x3A:
            i += 1
            if not (digit(i) and digit(i + 1)):
                return False
            i += 2
    else:
        return False
    return i == n


def _f2_find_value_start(body):
    """`fs_utils::find_value_start`, in bytes of the line."""
    raw = body.encode()
    indent = len(body) - len(body.lstrip())
    if indent == len(raw):
        return None
    i = indent
    sequence_value_start = None
    if raw[i] == 0x2D:
        following = raw[i + 1] if i + 1 < len(raw) else None
        if following == 0x20:
            i += 2
            sequence_value_start = i
        elif following is None:
            return None
    quote = None
    j = i
    while j < len(raw):
        c = raw[j]
        if quote is not None:
            if c == quote:
                quote = None
        elif c in (0x27, 0x22):
            quote = c
        elif c == 0x3A and j + 1 < len(raw) and raw[j + 1] == 0x20:
            return j + 2
        j += 1
    return sequence_value_start


def _f2_quote_ambiguous_scalars(yaml):
    """`fs_utils::quote_ambiguous_scalars`: single-quote every value-position
    plain scalar a YAML 1.1 reader would resolve to a date or a timestamp."""
    out = []
    block_indent = None
    lines = yaml.split("\n")
    pieces = [line + "\n" for line in lines[:-1]]
    if lines[-1]:
        pieces.append(lines[-1])
    for line in pieces:
        body = line[:-1] if line.endswith("\n") else line
        newline = "\n" if line.endswith("\n") else ""
        indent = len(body) - len(body.lstrip())
        if block_indent is not None:
            if body.strip() == "" or indent > block_indent:
                out.append(line)
                continue
            block_indent = None
        start = _f2_find_value_start(body)
        if start is None:
            out.append(line)
            continue
        head = body.encode()[:start].decode()
        raw = body.encode()[start:].decode()
        value = raw.rstrip(" \t")
        trailing = raw[len(value):]
        if value[:1] in ("|", ">"):
            block_indent = indent
            out.append(line)
            continue
        plain = value != "" and value[0] not in "'\"[{|>&*!#"
        if not plain or not _f2_is_yaml11_timestamp(value):
            out.append(line)
            continue
        out.append("%s'%s'%s%s" % (head, value, trailing, newline))
    return "".join(out)


def _f2_write_yaml(node):
    """`fs_utils::write_yaml`'s bytes for `node`."""
    return _f2_quote_ambiguous_scalars(_f2_to_yaml(node))


# ---------------------------------------------------------------------------------------
# The entity factories the writer tests build from, in each struct's field order.
# A `skip_serializing_if = "Option::is_none"` field is left out when it is unset,
# which is every `None` below; `labels` and `depends_on` are `serde(default)` only,
# so they are written even when empty.

FACTORY_TIMESTAMP = "2025-01-01T00:00:00.000Z"


def _f2_drop_unset(fields):
    return {k: v for k, v in fields.items() if v is not None}


def _f2_make_task(**over):
    """`orch_core::test_support::make_task()` with `Task`'s field order."""
    fields = {
        "id": "tsk_test1",
        "title": "Test task",
        "description": "desc",
        "status": "todo",
        "priority": 3,
        "assignee": None,
        "labels": [],
        "depends_on": [],
        "created_at": FACTORY_TIMESTAMP,
        "updated_at": FACTORY_TIMESTAMP,
        "attempts": 0,
        "max_attempts": 3,
        "workspace_mode": None,
        "workspace": None,
        "proof": None,
        "review_criteria": None,
        "review_results": None,
        "scope": None,
        "feedback": None,
        "goalId": None,
        "attachments": None,
    }
    fields.update(over)
    return _f2_drop_unset(fields)


def _f2_make_agent(**over):
    """`orch_core::test_support::make_agent()` with `Agent`'s field order."""
    fields = {
        "id": "agt_test1",
        "name": "TestAgent",
        "adapter": "shell",
        "role": None,
        "config": {
            "approval_policy": "auto",
            "max_turns": 50,
            "timeout_ms": 3_600_000,
            "stall_timeout_ms": 300_000,
        },
        "status": "idle",
        "current_task": None,
        "autonomous": None,
        "stats": {
            "tasks_completed": 0,
            "tasks_failed": 0,
            "total_runs": 0,
            "total_runtime_ms": 0,
        },
        "last_error": None,
        "remote": None,
    }
    fields.update(over)
    return _f2_drop_unset(fields)


def _f2_goal(identity, title, description, created_at, updated_at=None):
    """`Goal`'s field order."""
    return _f2_drop_unset(
        {
            "id": identity,
            "title": title,
            "description": description,
            "status": "active",
            "assignee": None,
            "created_at": created_at,
            "updated_at": updated_at,
        }
    )


def _f2_team(identity, description, members, task_pool, lead, stamp):
    """`Team`'s field order, with `DEFAULT_TEAM_CONFIG`."""
    return _f2_drop_unset(
        {
            "id": identity,
            "name": "squad",
            "description": description,
            "status": "active",
            "members": members,
            "task_pool": task_pool,
            "lead_agent_id": lead,
            "created_at": stamp,
            "updated_at": stamp,
            "config": {"auto_claim": True, "message_ttl_ms": 86_400_000},
        }
    )


# ---------------------------------------------------------------------------------------
# f2_parity_readers.rs: writer parity.


def _f2_anchor_like_prose():
    return "\n".join(
        [
            "Plan: &first do this, then *first again.",
            "- &item a list item with an anchor-looking word",
            "key: &a value and <<: *a merge-looking text",
            "!tag !!str %TAG !e! tag:example.com,2000:",
            "---",
            "...",
            "2025-01-01T00:00:00Z",
            "0x1F ~ null yes no 1e3 .5 -",
            "it's \"quoted\" \t tabbed",
            "naïve – ✓ \U0001f600",
            "",
        ]
    )


def _f2_multiline_role():
    return (
        "You are a careful reviewer.\n\n## Rules\n\n- Read the diff.\n"
        "  - Then report: file, line.\n"
        "- Never write `key: value` pairs as if they were configuration.\n\n"
        "```yaml\nname: &x demo\nref: *x\n```\n\n" + _f2_anchor_like_prose()
    )


def _f2_writer_entities():
    """`fn writer_entities() -> Vec<(String, Kind, Json)>`."""
    stamp = "2025-01-01T00:00:00.000Z"
    prose = _f2_anchor_like_prose()
    yield (
        "agt_parity.yml",
        _f2_make_agent(id="agt_parity", role=_f2_multiline_role()),
    )
    yield "agt_plain.yml", _f2_make_agent(id="agt_plain")
    yield (
        "goal_parity.yml",
        _f2_goal("goal_parity", "yes: no # not a comment", prose, stamp, stamp),
    )
    yield (
        "team_parity.yml",
        _f2_team(
            "team_parity",
            prose,
            [{"agent_id": "agt_parity", "role": "lead", "joined_at": stamp}],
            ["tsk_a", "tsk_b"],
            "agt_parity",
            stamp,
        ),
    )
    yield (
        "tsk_parity.yml",
        _f2_make_task(
            id="tsk_parity",
            description=prose,
            labels=["null", "1e3", "&x", "*y", "a: b"],
            created_at=stamp,
            updated_at=stamp,
        ),
    )
    yield (
        "config.yml",
        {
            "project": {"name": "parity", "description": prose},
            "scheduling": {"poll_interval_ms": 10_000, "max_concurrent_agents": 3},
            "x_note": {
                "stamp": "2025-01-01T00:00:00Z",
                "list": ["&a", "*a", "<<", "~", "yes"],
            },
        },
    )


# ---------------------------------------------------------------------------------------
# store_round_trip.rs: one of every entity, written through the real stores.

STORE_ROUND_TRIP_STAMP = "2026-10-13T16:37:58.959Z"


def _f2_long_line():
    return "rust-written %send" % ("word " * 800)


def _f2_store_round_trip():
    stamp = STORE_ROUND_TRIP_STAMP
    long_line = _f2_long_line()
    yield (
        "write_every_entity#tsk_test1.yml",
        _f2_make_task(
            created_at=stamp,
            updated_at=stamp,
            goalId="goal_x1",
            description=long_line,
        ),
    )
    yield "write_every_entity#agt_test1.yml", _f2_make_agent(role=long_line)
    yield (
        "write_every_entity#goal_x1.yml",
        _f2_goal("goal_x1", "Ship v2", long_line, stamp, stamp),
    )
    yield (
        "write_every_entity#team_x1.yml",
        _f2_team(
            "team_x1",
            None,
            [{"agent_id": "agt_test1", "role": "lead", "joined_at": stamp}],
            [],
            "agt_test1",
            stamp,
        ),
    )
    # `default_config()` with `project.name` replaced; `prompt` is unset and `peer`
    # is empty, so both are skipped.
    yield (
        "write_every_entity#config.yml",
        {
            "project": {"name": "round-trip"},
            "defaults": {
                "agent": {
                    "adapter": "claude",
                    "approval_policy": "auto",
                    "max_turns": 50,
                    "timeout_ms": 3_600_000,
                    "stall_timeout_ms": 600_000,
                    "workspace_mode": "worktree",
                    "prompt_mode": "normal",
                },
                "task": {"max_attempts": 3, "priority": 3},
            },
            "scheduling": {
                "poll_interval_ms": 10_000,
                "max_concurrent_agents": 6,
                "retry_base_delay_ms": 10_000,
                "retry_max_delay_ms": 300_000,
            },
        },
    )


def _f2_folded_block_scalar_task():
    """`a_folded_block_scalar_reads_through_the_task_store`: the written task with
    its `description:` line replaced by a folded block scalar."""
    written = _f2_write_yaml(_f2_make_task())
    words = ("word " * 60).split()
    folded = "".join(
        "  %s\n" % " ".join(words[i: i + 20]) for i in range(0, len(words), 20)
    )
    line = next(l for l in written.split("\n") if l.startswith("description:"))
    return written.replace(line + "\n", "description: >-\n" + folded, 1)


# ---------------------------------------------------------------------------------------
# index_case_identity.rs: the YAML stores of every identity each test writes.

INDEX_CASE_STAMP = "2025-10-09T08:53:20.000Z"


def _f2_index_case_identity():
    """`record()` and `bytes()` for the `Agent`, `Goal` and `Task` stores. The
    identities are those the five tests write: `foo` and `FOO` (the
    case-sensitive arm keeps both), `real` beside its alias copy, and the `../x`
    of the invalid stored identity."""
    for identity in ["foo", "FOO", "real", "../x"]:
        yield "agent#%s" % identity, _f2_write_yaml(_f2_make_agent(id=identity))
        yield (
            "goal#%s" % identity,
            _f2_write_yaml(_f2_goal(identity, "goal", "", INDEX_CASE_STAMP)),
        )
        yield "task#%s" % identity, _f2_write_yaml(_f2_make_task(id=identity))
    yield "malformed#0", "{broken ["


# ---------------------------------------------------------------------------------------
# import_index_reference.rs: typed_duplicates::check().

TYPED_DUPLICATES_TIME = "2026-01-01T00:00:00.000Z"


def _f2_typed_duplicates():
    """`entity::<T>(directory, identity)` for the YAML stores, emitted by
    `serde_yaml_ng::to_string` alone (this test does not go through the writer)."""
    time = TYPED_DUPLICATES_TIME
    for identity in ["a", "b", "c"]:
        yield (
            "tasks#%s" % identity,
            _f2_make_task(
                id=identity,
                title=identity,
                description="synthetic task",
                priority=2,
                created_at=time,
                updated_at=time,
            ),
        )
        yield (
            "agents#%s" % identity,
            _f2_make_agent(id=identity, name=identity, config={}),
        )
        yield (
            "goals#%s" % identity,
            _f2_goal(identity, identity, "synthetic goal", time, time),
        )


# ---------------------------------------------------------------------------------------


def generate(repo_root=None):
    root = repo_root or _f2_default_repo_root()
    for label, doc in _f2_parity_readers():
        yield "f2_parity_readers." + label, doc.encode("utf-8")
    for name, value in _f2_writer_entities():
        yield "f2_parity_readers.written#" + name, _f2_write_yaml(value).encode("utf-8")
    for label, doc in _f2_decoder_contract():
        yield "f2_decoder_contract." + label, doc.encode("utf-8")
    for label, doc in _f2_source_budget():
        yield "source_budget." + label, doc.encode("utf-8")
    for label, doc in _f2_import_preflight_compat():
        yield "import_preflight_compat." + label, doc.encode("utf-8")
    for label, doc in _f2_small_suites():
        yield label, doc.encode("utf-8")
    for label, doc in _f2_import_index_reference(root):
        yield "import_index_reference." + label, doc.encode("utf-8")
    for label, value in _f2_typed_duplicates():
        yield (
            "import_index_reference.typed_duplicates." + label,
            _f2_to_yaml(value).encode("utf-8"),
        )
    for label, doc in _f2_index_case_identity():
        yield "index_case_identity." + label, doc.encode("utf-8")
    for label, value in _f2_store_round_trip():
        yield "store_round_trip." + label, _f2_write_yaml(value).encode("utf-8")
    yield (
        "store_round_trip.a_folded_block_scalar#0",
        _f2_folded_block_scalar_task().encode("utf-8"),
    )
