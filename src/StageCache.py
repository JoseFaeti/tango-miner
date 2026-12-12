# ruff: noqa: N999 -- Preserve established public module names.
"""Cache deterministic stage results without putting cache logic in steps."""
import hashlib
import json
import sys
import tempfile
from dataclasses import replace
from itertools import groupby
from pathlib import Path

from src.Artifact import Artifact
from src.CachePaths import remove_legacy_entries
from src.steps.MergeTokensStep.index import MergeTokensStep
from src.TokenizedSentence import TokenizedSentence
from src.TokenProvenance import TokenComponent


def _pack_token(token):
    values = dict(token)
    pos = values.pop("pos")
    components = values.pop("components", None)
    if not isinstance(pos, (list, tuple)) or any(not isinstance(p, str) for p in pos):
        raise TypeError("Unsupported token POS")
    if any(not isinstance(v, (str, int, float, bool, type(None))) for v in values.values()):
        raise TypeError("Unsupported token field")
    encoded = None if components is None else [
        [c.surface, c.lemma, c.base_form, c.reading, list(c.pos), c.context, c.normalized_form]
        for c in components
    ]
    return [values, pos, isinstance(pos, tuple), encoded]


def _unpack_token(value):
    values, pos, pos_tuple, components = value
    if not isinstance(values, dict) or not isinstance(pos, list) or not isinstance(pos_tuple, bool):
        raise ValueError("Invalid cached token")  # noqa: TRY004 -- Preserve the established ValueError validation contract.
    token = dict(values)
    token["pos"] = tuple(pos) if pos_tuple else pos
    if components is not None:
        token["components"] = tuple(
            TokenComponent(*part[:4], tuple(part[4]), part[5], part[6] if len(part) > 6 else "")
            for part in components
        )
    return token


def _input_key_data(sentences, progress=None):
    """Encode raw inputs compactly while preserving POS and source identities."""
    result = []
    total = len(sentences)
    interval = max(1, min(2000, total // 100))
    for index, sentence in enumerate(sentences):
        if progress and index % interval == 0:
            progress(index, total)
        raw = []
        for token in sentence.tokens:
            # Normal tokenizer output is JSON-native apart from POS tuples.
            # Fall back to the explicit encoding for unusual token structures.
            pos = token["pos"]
            if not isinstance(pos, (tuple, list)):
                raise TypeError("Unsupported token POS")
            for part in pos:
                if not isinstance(part, str):
                    raise TypeError("Unsupported token POS")
            for key, value in token.items():
                if key != "pos" and not isinstance(value, (str, int, float, bool, type(None))):
                    raw.append([1, _pack_token(token)])
                    break
            else:
                if "components" in token:
                    raw.append([1, _pack_token(token)])
                else:
                    raw.append([0, token, isinstance(pos, tuple)])
        result.append([sentence.text, sentence.tag,
                       str(sentence.origin) if sentence.origin is not None else None, raw])
    return result


def _pack_changes(original, merged):
    if len(original) != len(merged):
        raise ValueError("Merge changed sentence count")
    changes = []
    for source, result in zip(original, merged):
        if (source.text, source.tag, source.origin) != (result.text, result.tag, result.origin):
            raise ValueError("Merge changed sentence metadata")
        if source.tokens == result.tokens:
            changes.append(None)
            continue
        positions = {id(token): i for i, token in enumerate(source.tokens)}
        changes.append([positions[id(token)] if id(token) in positions else _pack_token(token)
                        for token in result.tokens])
    return changes


def _unpack_changes(original, changes):
    if not isinstance(changes, list) or len(changes) != len(original):
        raise ValueError("Invalid cached sentence count")
    result = []
    for sentence, tokens in zip(original, changes):
        if tokens is None:
            result.append(sentence)
            continue
        if not isinstance(tokens, list):
            raise ValueError("Invalid cached sentence")  # noqa: TRY004 -- Preserve the established ValueError validation contract.
        restored = []
        for token in tokens:
            if type(token) is int:
                if token < 0 or token >= len(sentence.tokens):
                    raise ValueError("Invalid cached token reference")
                restored.append(sentence.tokens[token])
            else:
                restored.append(_unpack_token(token))
        result.append(TokenizedSentence(sentence.text, sentence.tag, sentence.origin, restored))
    return result


def _bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


# Cache correctness depends on these modules. Update this list if merge logic
# starts calling another project module; upstream token changes are in the key.
MERGE_SOURCE_DEPENDENCIES = (
    "StageCache.py", "Artifact.py", "JMDict.py", "PipelineStep.py", "Parallel.py", "SharedJMDict.py",
    "TokenizedSentence.py", "TokenProvenance.py",
    "steps/MergeTokensStep/index.py", "steps/MergeTokensStep/merger.py",
    "steps/MergeTokensStep/helpers.py", "steps/MergeTokensStep/grammar_guards.py",
    "steps/MergeTokensStep/recovery.py", "steps/ProcessingStep/index.py",
)


def _source_fingerprint(root=None):
    """Fingerprint merge and its project helpers, excluding unrelated stages."""
    root = Path(root) if root is not None else Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for name in MERGE_SOURCE_DEPENDENCIES:
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update((root / name).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


class StageCache:
    """Wrap merging per contiguous source; all other stages run normally."""

    def __init__(self, directory, dependencies, refresh=()):
        self.directory = Path(directory) / "stages" / "merge-v3"
        self.refresh = set(refresh)
        self.dictionary_hash = dependencies.get("files", {}).get("jmdict", {}).get("sha256")
        try:
            self.source_hash = _source_fingerprint()
        except OSError:
            self.source_hash = None
        self.stats = None

    def process(self, step, artifact):
        from src.Grammar import GrammarStep
        if isinstance(step, GrammarStep):
            from src.GrammarCache import GrammarCache
            return GrammarCache(self.directory.parent.parent, self.dictionary_hash, self.refresh).process(step, artifact)
        if not isinstance(step, MergeTokensStep):
            return step.process(artifact)
        self.stats = {"stage": "merge", "unit": "source groups", "hits": 0, "misses": 0, "refreshes": 0,
                      "hit_streams": 0, "miss_streams": 0, "refreshed_streams": 0, "write_failures": 0}
        if step.diagnostics_path is not None or not self.dictionary_hash or not self.source_hash:
            self.stats["disabled_reason"] = ("diagnostics" if step.diagnostics_path is not None
                                             else "dictionary hash unavailable" if not self.dictionary_hash
                                             else "source fingerprint unavailable")
            handler = step._progress_handler
            if handler:
                def report(event):
                    if event.current >= event.total:
                        event = replace(event, message=f"{event.message} Cache disabled: {self.stats['disabled_reason']}.")
                    handler(event)
                step._progress_handler = report
            try:
                return step.process(artifact)
            finally:
                step._progress_handler = handler

        executor = getattr(step, '_parallel_executor', None)
        if executor is not None and len(artifact.data) >= 512:
            result = self._parallel_merge(step, artifact, executor)
            if result is not None:
                return result

        output = []
        def compute(group, *, serial=False):
            handler = step._progress_handler
            executor = getattr(step, '_parallel_executor', None)
            step._progress_handler = None
            if serial:
                step._parallel_executor = None
            try:
                return step.process(Artifact(group, tmpdir=artifact.tmpdir)).data
            finally:
                step._progress_handler = handler
                step._parallel_executor = executor

        for _, sentences in groupby(artifact.data, key=lambda sentence: sentence.origin):
            group = list(sentences)
            try:
                key_data = ["merge-v3", sys.version, self.source_hash, self.dictionary_hash, step.max_lookahead, _input_key_data(group)]
                key = hashlib.sha256(_bytes(key_data)).hexdigest()
            except (TypeError, ValueError, KeyError, AttributeError, RecursionError):
                self.stats["misses"] += 1
                self.stats["miss_streams"] += len(group)
                output.extend(compute(group, serial=True))
                continue
            path = self._path(group)
            forced = bool(self.refresh & {"merge", "all"})
            cached = None if forced else self._load(path, key, group)
            if cached is None:
                self.stats["refreshes" if forced else "misses"] += 1
                self.stats["refreshed_streams" if forced else "miss_streams"] += len(group)
                merged = compute(group)
                if not self._save(path, key, group, merged):
                    self.stats["write_failures"] += 1
            else:
                self.stats["hits"] += 1
                self.stats["hit_streams"] += len(group)
                merged = cached
            output.extend(merged)
            if step._progress_handler and len(output) < len(artifact.data):
                step.progress(len(output), len(artifact.data))
        if step._progress_handler:
            step.done(
                f"{len(output)} token streams merged; cache: {self.stats['hits']} hits, "
                f"{self.stats['misses']} misses, {self.stats['refreshes']} refreshed "
                f"(source groups; {self.stats['hit_streams']} cached streams)."
            )
        return Artifact(output)

    def _parallel_merge(self, step, artifact, executor):
        """Queue independent cache misses across source groups, in input order."""
        from src.Parallel import batches, merge_batch, ordered_map

        groups = []
        keys = set()
        forced = bool(self.refresh & {'merge', 'all'})
        for _, sentences in groupby(artifact.data, key=lambda sentence: sentence.origin):
            group = list(sentences)
            try:
                key_data = ['merge-v3', sys.version, self.source_hash, self.dictionary_hash,
                            step.max_lookahead, _input_key_data(group)]
                key = hashlib.sha256(_bytes(key_data)).hexdigest()
            except (TypeError, ValueError, KeyError, AttributeError, RecursionError):
                return None
            # A later identical group can hit the entry written by the first.
            # Keep the sequential cache path for that uncommon case.
            if self._path(group) in keys:
                return None
            keys.add(self._path(group))
            path = self._path(group)
            cached = None if forced else self._load(path, key, group)
            groups.append((group, path, key, cached))

        missing = [group for group, _, _, cached in groups if cached is None]
        workers = step._parallel_workers
        def group_batches(group):
            size = 1000 if len(missing) >= workers else max(128, min(1000, (len(group) + workers - 1) // workers))
            return batches(group, size)

        arguments = ((chunk, step.dictionary_path, step.max_lookahead, False)
                     for group in missing for _, chunk in group_batches(group))
        results = ordered_map(executor, merge_batch, arguments, workers)
        output = []
        for group, path, key, cached in groups:
            if cached is not None:
                self.stats['hits'] += 1
                self.stats['hit_streams'] += len(group)
                merged = cached
            else:
                status = 'refreshes' if forced and key is not None else 'misses'
                self.stats[status] += 1
                self.stats['refreshed_streams' if status == 'refreshes' else 'miss_streams'] += len(group)
                merged = []
                for _, chunk in group_batches(group):
                    packed_results = next(results)
                    for sentence, (packed, _) in zip(chunk, packed_results):
                        tokens = (list(sentence.tokens) if packed is None else
                                  [sentence.tokens[item] if type(item) is int else item for item in packed])
                        merged.append(TokenizedSentence(sentence.text, sentence.tag, sentence.origin, tokens))
                if key is not None and not self._save(path, key, group, merged):
                    self.stats['write_failures'] += 1
            output.extend(merged)
            if step._progress_handler and len(output) < len(artifact.data):
                step.progress(len(output), len(artifact.data))
        if step._progress_handler:
            step.done(
                f"{len(output)} token streams merged; cache: {self.stats['hits']} hits, "
                f"{self.stats['misses']} misses, {self.stats['refreshes']} refreshed "
                f"(source groups; {self.stats['hit_streams']} cached streams)."
            )
        return Artifact(output)

    def _path(self, group):
        origin = group[0].origin
        identity = str(Path(origin).resolve()) if origin is not None else ''
        return self.directory / (hashlib.sha256(identity.encode('utf-8')).hexdigest() + '.json')

    def _load(self, path, key, original):
        try:
            entry = json.loads(path.read_text(encoding="utf-8"))
            if entry["key"] != key or entry["checksum"] != hashlib.sha256(_bytes(entry["data"])).hexdigest():
                return None
            result = _unpack_changes(original, entry["data"])
            if not isinstance(result, list) or not all(isinstance(s, TokenizedSentence) for s in result):
                return None
            return result
        except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError):
            return None

    def _save(self, path, key, original, result):
        temporary = None
        try:
            data = _pack_changes(original, result)
            entry = {"key": key, "checksum": hashlib.sha256(_bytes(data)).hexdigest(), "data": data}
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(_bytes(entry))
            temporary.replace(path)
            remove_legacy_entries(self.directory.parent / 'merge-v2', '.json')
            return True
        except (OSError, TypeError, ValueError, KeyError, AttributeError, RecursionError):
            return False  # The computed result remains usable.
        finally:
            if temporary is not None:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass
