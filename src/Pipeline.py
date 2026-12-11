# ruff: noqa: N999 -- Preserve established public module names.
import time
from collections.abc import Iterable
from typing import Any

from src.Parallel import ParallelPool
from src.PipelineStep import PipelineStep, ProgressEvent


class Pipeline:
    def __init__(self, steps: Iterable[PipelineStep], on_progress=None, cache=None, on_stage_record=None, profiling=False, workers=1):
        if type(workers) is not int or workers < 1:
            raise ValueError("workers must be a positive integer")
        self.workers = workers
        self.profiling = profiling
        self.performance = {}
        self.steps: list[PipelineStep] = list(steps)
        self.on_progress = on_progress
        self.cache = cache
        self.on_stage_record = on_stage_record
        self.stage_records = []
        self._current_record = None

        for step in self.steps:
            step._progress_handler = self._handle_progress


    def run(self, initial_input: Any) -> Any:
        self.start_time = time.perf_counter()

        data = initial_input
        tmpdir = data.tmpdir

        self.stage_records = []
        self.performance = {}
        self.wait_seconds = 0.0
        cache_dir = (self.cache.directory.parent.parent if self.cache is not None
                     and hasattr(self.cache, 'directory') else None)
        dictionary_hash = getattr(self.cache, 'dictionary_hash', None)
        executor = ParallelPool(self.workers, cache_dir, dictionary_hash) if self.workers > 1 else None
        parallel_steps = [step for step in self.steps
                          if type(step).__name__ in ('GrammarStep', 'MergeTokensStep')]
        last_parallel_step = max((i for i, step in enumerate(self.steps, 1)
                                  if step in parallel_steps), default=0)
        for step in parallel_steps:
            step._parallel_executor = executor
            step._parallel_workers = self.workers
        try:
            for index, step in enumerate(self.steps, 1):
                step.start_time = time.perf_counter()
                record = {"name": type(step).__name__, "status": "running"}
                if isinstance(data.data, (list, dict, tuple)):
                    record["input_count"] = len(data.data)
                self.stage_records.append(record)
                self._current_record = record
                if self.on_stage_record:
                    self.on_stage_record(index, step, record)
                step._performance_enabled = self.profiling
                step._performance_entries = {}
                try:
                    data = self.cache.process(step, data) if self.cache is not None else step.process(data)
                    data.tmpdir = tmpdir
                    record["status"] = "completed"
                    if hasattr(data.data, "__len__"):
                        record["output_count"] = len(data.data)
                    if isinstance(data.data, list) and all(
                        isinstance(item, tuple) and len(item) == 2 and isinstance(item[1], list)
                        for item in data.data
                    ):
                        record["output_sentence_count"] = sum(len(item[1]) for item in data.data)
                    if isinstance(data.data, dict) and type(step).__name__ == "AddDefinitionsStep":
                        record["valid_candidates"] = sum(not stats.invalid and not stats.needs_review for stats in data.data.values())
                        record["review_candidates"] = sum(stats.needs_review and not stats.invalid for stats in data.data.values())
                        record["invalid_candidates"] = sum(stats.invalid for stats in data.data.values())
                        from src.MeaningGroups import summarize_resolutions
                        resolution = summarize_resolutions(data.data)
                        if resolution is not None:
                            record['dictionary_resolution'] = resolution
                except BaseException as exc:
                    record["status"] = "failed"
                    record["error"] = f"{type(exc).__name__}: {exc}"
                    raise
                finally:
                    if executor is not None and index == last_parallel_step:
                        executor.shutdown(wait=True, cancel_futures=True)
                        executor = None
                        for parallel_step in parallel_steps:
                            parallel_step._parallel_executor = None
                    wall_seconds = time.perf_counter() - step.start_time
                    wait_seconds = getattr(step, "wait_seconds", 0.0)
                    self.wait_seconds += wait_seconds
                    record["duration_seconds"] = max(0.0, wall_seconds - wait_seconds)
                    if self.profiling:
                        self.performance[str(index)] = {'name': record['name'], 'entries_seconds': {'total': record["duration_seconds"], **step._performance_entries}}
                    if hasattr(step, "cache_stats"):
                        record["cache"] = dict(step.cache_stats)
                    if self.cache is not None and type(step).__name__ == "MergeTokensStep" and self.cache.stats is not None:
                        record["cache"] = dict(self.cache.stats)
                    if getattr(step, "comparison", None) is not None:
                        record["comparison"] = dict(step.comparison)
                    if hasattr(step, "outcome"):
                        record["anki"] = dict(step.outcome)
                    if type(step).__name__ == "GrammarStep" and record["status"] == "completed":
                        from src.JlptGrammar import detected_points
                        if hasattr(step, 'occurrences') and hasattr(step, 'spans'):
                            try:
                                record["jlpt_points"] = detected_points(step.rules, step.occurrences, step.spans, data.data)
                            except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
                                record["jlpt_error"] = f"{type(exc).__name__}: {exc}"
                        record["grammar_rules"] = {
                            rule.id: {"expression": rule.expression,
                                      "occurrences": step.occurrences[rule.id].count,
                                      "examples": len(step.occurrences[rule.id].examples)}
                            for rule in step.rules
                        }
                    if self.on_stage_record:
                        self.on_stage_record(index, step, record)
                    self._current_record = None
        finally:
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)
            for step in parallel_steps:
                step._parallel_executor = None
            self.end_time = time.perf_counter()
            self.duration = max(0.0, self.end_time - self.start_time - self.wait_seconds)

        return data


    def _handle_progress(self, event: ProgressEvent):
        if self._current_record is not None and event.current >= event.total and event.message:
            self._current_record["message"] = event.message
        if self.on_progress:
            self.on_progress(event.step, event.current, event.total, duration=event.duration, additional_text=event.message)
