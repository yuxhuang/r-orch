"""Synthetic engine fixtures: task, agent, team, goal, config and peer-registry documents.

The engine, daemon, CLI and peer tests write small YAML files (an agent, a task, a team, a goal, a
remote-peer list ...) and feed them to the readers. Their bytes carry machine-specific paths,
clock timestamps, random identifiers and ephemeral ports, so no public generator can reproduce
them byte for byte. Each document here is a template (tail_templates.jsonl.xz) in which every such
token is a numbered slot, plus a seed (tail_docs.tsv: template index, seed). _tail_render.py turns
(template, seed) into the document; a rendered token has the length and character classes of the
token it stands for and nothing else of it. Templates without slots are the deterministic fixtures of
those tests, unchanged. Every retained byte is explained by public source: ../audit_tail.py checks the
map in tail_sources.tsv and tail_template_sources.tsv. See ../README.md ("Tail") for the rules.
"""
import json
import lzma
from pathlib import Path

from _tail_render import render

HERE = Path(__file__).resolve().parent


def generate():
    templates = []
    for line in lzma.decompress((HERE / 'tail_templates.jsonl.xz').read_bytes()).decode('utf-8').split('\n')[:-1]:
        record = json.loads(line)
        templates.append((record['t'], record['s']))
    for line in (HERE / 'tail_docs.tsv').read_text(encoding='utf-8').split('\n')[:-1]:
        index, seed = line.split('\t')
        template, slots = templates[int(index)]
        yield f'tail#{seed}', render(template, slots, int(seed))
