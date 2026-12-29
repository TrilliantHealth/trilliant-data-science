### 1.59.20261223

- Fix a `KeyError` in `cache.locking` when concurrent callers miss the same key.

### 1.59.20261222

- Fixed: cancelling a chained future wakes `concurrent.futures.as_completed` and `wait` even if its inner
  future has not reported the cancellation yet.
- Fixed: cancelling a chained future whose inner future has just finished delivers that outcome, rather
  than skipping its translation function.

### 1.59.20261214

- New: `calgitver.clean_calgitver(strict=True)` reads Git on every call, ignoring the `CALGITVER`
  environment variable, and raises if an untracked file that the repository's `.gitignore` files do not
  exclude is present, even if `.git/info/exclude` or a global `core.excludesFile` hides it, or if a
  submodule has changes or untracked files. `calgitver.uncached` and `git.is_clean(untracked=True)` take
  matching keyword-only options. The defaults are unchanged.

### 1.59.20261201

- `partition.derive_partition_min_max` partitions a range of one value, rather than failing an assertion:
  the first partition gets the value and any others are empty.

### 1.59.20261130

- New: `parallel.xf_mapping` takes `executor_cm`, as `yield_all` and `yield_results` do, to bound how
  many of a mapping's thunks run at once instead of one thread per thunk.

### 1.59.20261120

- Fixed: a `ConfigItem` is added to its registry only after it is fully built, so a thread reading the
  registry while another thread creates an item no longer finds one without its `_stack_context`. Two
  threads creating the same name still get a `ConfigNameCollisionError` in one of them.

## 1.59

- Require Python 3.11 or newer.

### 1.58.20261026

- `Lazy` keeps its lock and cached value on a `types.SimpleNamespace` when no storage is given, instead
  of on a function object.

### 1.58.20260924

- Fixed: a config item with a boolean default now reads the word in its environment variable. `bool` is
  not self-parsing - values arrive from the environment as strings, and every non-empty string is truthy
  - so `FOO=false` resolved to `True` and such an item could not be turned off from a shell at all. Both
    the parser inferred from a bool default and an explicitly passed `parse=bool` now use `tobool`. Items
    already passing `parse=config.tobool` are unaffected. An empty value is still treated as unset, so it
    continues to mean "use the default" rather than `False`.

### 1.58.20260921

- New: `log.logger_context_values()` snapshots the context every log line from that point would carry,
  for recording what a piece of work was alongside something other than a log line.

### 1.58

- New: `log.env` carries logger context across a process boundary. A launcher passes
  `log.env.as_env(**context)` in a child's environment and the child's base logger context starts from
  it, so every line it logs is attributable without being told again in-process. Context is inherited by
  the whole process tree; `log.env.suppress(environ, *keys)` returns an environment with some or all of
  it dropped, for a boundary where it should not carry.

### 1.57

- **BREAKING:** `dict_utils.flatten` and `dict_utils.unflatten` are keyed by **tuples of path segments**
  rather than by a separator-joined string. `flatten({"a": {"b": 1}})` now returns `{("a", "b"): 1}`
  instead of `{"a.b": 1}`, and `unflatten` expects those tuple keys. The `sep` parameter is gone from
  both, as is the module-level `DEFAULT_SEP`. A separator can't round-trip: any key containing it
  flattens to a path that unflattens to a different shape, so `{"a.b": 1}` and `{"a": {"b": 1}}` were
  indistinguishable once flattened. Tuples make the segmentation explicit and lossless.

  `flatten_with_str_keys(d, parent_key=None, sep=".")` is the drop-in replacement for callers that do
  want joined string keys - it takes the same `sep` and returns the same `dict[str, Any]` the old
  `flatten` did. `DotDict.flatten()` is a shorthand for it over `self`.

- **BREAKING:** `DotDict(non_mapping)` raises `ValueError` instead of silently returning an empty
  `DotDict`. Positional arguments that aren't `dict`s were dropped on the floor, so a caller passing an
  `attrs` instance, a `NamedTuple`, or a non-`dict` `Mapping` got an empty result and no indication why.

- `DotDict.set_value` creates missing intermediate levels instead of raising `KeyError`. Previously
  `set_value("a.b.c", 1)` required `a.b` to already exist, which made it unusable for building a nested
  structure up from empty - the common case. Note this is a silent behavior change for any caller that
  relied on the `KeyError` to detect an absent path; use `get_value` for that.

- `DotDict.__setattr__` routes dunder names to `object.__setattr__` rather than into the dict, so
  machinery that sets attributes like `__orig_class__` (e.g. subscripted generic instantiation,
  `DotDict[int](...)`) no longer pollutes the mapping with an entry.

### 1.56.20260729

- `progress.report_still_alive` no longer deadlocks when the wrapped block raises. The sentinel that
  stops the reporter thread was only resolved on the success path, so any exception left the executor's
  `__exit__` joining a reporter that never exits - the caller hung forever while "Still working..." lines
  kept logging for work that had already failed. The sentinel now resolves in a `finally`, and the
  exception propagates promptly.

### 1.56

- `cache.locking` accepts `make_cache`, a factory for the backing store (one per decorated function), so
  callers can bound it - e.g. `make_cache=lambda: cachetools.LRUCache(maxsize=2)` when cache keys are
  unbounded over a process's life but only the newest few are ever read. Defaults to an unbounded `dict`,
  so existing behavior is unchanged, and `cachetools` remains deliberately absent from `thds.core`'s
  dependencies - the caller supplies it. `cache_info().maxsize` now reports the backing store's own
  `maxsize` when it has one instead of always `None`.

### 1.55

- `journalist.Journalist` now nests. Entering a second `Journalist` while one is already active no longer
  becomes a no-op; both report independently, each with its own label, aggregate statistics, and log
  line. A single process-global sampler thread does the underlying reads once per tick and folds each
  sample into every active journalist, so nesting adds no thread or sampling overhead. A nested
  journalist's totals scope to its own enter->exit window. Concurrently-active label collisions are
  auto-suffixed (`query`, `query#2`) with a warning; a label freed by a prior journalist's exit is reused
  clean. Public API is unchanged.

### 1.54

- **BREAKING (bugfix):** `futures.chain_futures` no longer takes an `outer_future` argument - it now
  constructs and returns a `_ChainedFuture` (a `concurrent.futures.Future` subclass) that retains its
  inner future and delegates `running()` to it. The old form let the caller pass a bare `Future` as the
  outer, which was only `set_result`-ed when the inner finished, so `running()` reported `False` even
  while the inner work was mid-flight (and there was no way to reach the inner to cancel it). The
  signature change is part of fixing that. The return value is still a real `concurrent.futures.Future`,
  so `as_completed` and `reify_future` are unaffected, and the one in-repo external caller is migrated.
- `futures` gains optional cancellation: a `Cancellable` protocol and `try_cancel(future)` helper with a
  tri-state contract - `True` (cancelled), `False` (supported but couldn't), `None` (not cancellable -
  the future's result already exists). `cancel()` is added to `LazyFuture` (delegates to the realized
  inner), `ResolvedFuture` (always `None`), and `_ChainedFuture` (cancels the inner and reconciles its
  own state so `as_completed`/`.result()` don't hang; returns strict `bool`, translating the inner's
  `None` to `False` to honor the stdlib `Future.cancel()` contract). `PFuture` is deliberately left
  unchanged - it stays the common subset of `concurrent.futures.Future` and does NOT gain `cancel()`.

### 1.53

- Add `core.iterutils` module with generic utilities for working with iterables that aren't available
  e.g. in the standard library `itertools` module.
- Add an `Ord` protocol and `T_Ord` type variable to `core.types` for representing generic orderable
  types.

### 1.52.20260617

- All `JournalistMetrics` fields now default (bugfix). The disk fields shipped in 1.52 as required
  positional fields, which broke downstream code constructing a metrics instance with only the older
  fields. `JournalistMetrics()` is now a valid zero instance, so adding a metric stays additive for
  constructors.

### 1.52

- `Journalist` now samples disk IO (read/write MBps cur/peak + total GB) alongside memory, CPU, and
  network, logged in its own color. System-wide via `psutil.disk_io_counters` (like the network
  counters); no-ops where psutil or disk counters are unavailable. Surfaces local-disk bottlenecks
  (parquet writer flushes, DuckDB spill) that the network metric misses. New `JournalistMetrics` fields:
  `peak_disk_read_mbps`, `total_disk_read_gb`, `peak_disk_write_mbps`, `total_disk_write_gb`.

### 1.51.20260529

- `JournalistMetrics` gains an optional `elapsed_seconds` field (wall-clock duration of the
  Journalist-watched block). Optional + None default so previously-pickled instances deserialize cleanly.

### 1.51.20260420

- `from_uri` with a `file://` URI no longer raises `FileNotFoundError` at construction time. Consistent
  with ADLS and other URI schemes — validation happens at access time.

### 1.51.20260417c

- Add `before_retry` callback to `fretry.retry_sleep` and friends.
- Fix `fretry` retry logs being silently dropped (was using stdlib getLogger).

### 1.51.20260417b

- Fix `JournalistMetrics.peak_rss_gb` when both cgroup and psutil are available: previously took
  `max(cgroup, psutil_tree_sum)`, which picked the psutil value whenever the proc-tree RSS double-counted
  COW-shared pages across forked children (observed: `417 GB` peak on a 256 GB node). Now consistently
  prefers cgroup (the kernel's authoritative container view) when available, matching how the periodic
  log line and `avg_rss_gb` already behaved.

### 1.51.20260417

- `Journalist` self-guards against re-entry within the same process: if one is already active, a second
  `__enter__` logs a debug note and becomes a no-op. Avoids double-counted samples and duplicate log
  lines when a process opportunistically wraps its work in a Journalist (e.g. from an env-var-driven
  activation point) and recursively invokes something that does the same.

## 1.51

- Add `ReentrantBoundedSemaphore` to `concurrency` module. Uses `ContextVar` for depth tracking, so it
  works correctly with both threads and async tasks.

### 1.50.20260225

- Drop Python 3.9 support (`requires-python>=3.10`).

### 1.50.20260107

- Fix `cpus.guarantee()` and `cpus.limit()` bug causing a boolean value to be returned instead of a
  float.

## 1.50

- Add `cpus.guarantee()` and `cpus.limit()` so that we can directly inject this information rather than
  relying on incomplete system APIs for it. I still don't understand why Kubernetes doesn't just inject
  this information into each container...

## 1.49

- Adds `uri_assign` module to provide a remote working 'directory' abstraction, mostly for `Source`.

## 1.48

- Adds `derive_partition_min_max` for calculating the min and max values of a range partition.

## 1.47

- Improve/regularize default logging for `core.parallel`, and add `named=` keyword argument to
  `xf_mapping`.

## 1.46

- adds attribute `.size` to `core.source.Source`.

### 1.45.20250914

- Adds comment about limitations of `yield_all` around yielding results before the input iterable is
  exhausted. Also adds debug log to thunk invocation.

### 1.45.20250908

- Fix a few places where we were doing dynamic things with args, kwargs but not guarding against `func`
  being a valid keyword argument for the underlying function.

### 1.45.20250815

- Adds `thread_debug.py` which can be used to debug what thread you're in and what thread(s) might have
  spawned you.

## 1.45

- Adds `core.progress.report_still_alive` decorator for long-running functions. If your function is still
  executing after N seconds, will log a message saying "still working on that". This is particularly
  useful for preventing log-read timeouts of k8s pods.
- Adds `core.iterators.titrate`. This is particularly useful for avoiding a stampede of elephants in a
  concurrent Pool Executor.

## 1.44

- `core.futures.PFuture` and `core.futures.LazyFuture` are provided to make it possible to provide
  Future-like systems across subprocesses.

## 1.43

- `refcount.Resource` is a new utility that may be useful.

## 1.42

- Adds `thds.core.fp` with `compose` for right-to-left unary fn composition and `pipe` for left-to-right.

## 1.41

- Add `find_project_root` function.

## 1.40

- Support non-stdlib hashing functions being registered for file hashing, and use this capability within
  `core.Source` for any `from_file`-constructed `Source` objects.

## 1.39

- Adds helpers to `core.inspect` for dynamically getting arguments by name, internally using
  `inspect.signature(func).find(*args, **kwargs)`.

## 1.38

- Remove dependencies on `attrs` and `cattrs`, which were lightly used anyway.
- Remove the bulk of the code having to do with reading and writing a `meta.json` file, which we have not
  used for a while. Technically this is a backward incompatible change, but since it required no
  downstream changes I think it's safe enough to pretend that it wasn't.

## 1.37

- `core.scope` now provides a parallel API for AsyncContextManagers, i.e. scopes with `__aenter__` and
  `__aexit__`.

### 1.36

- Adds `core.git.get_repo_root() -> Path`, which returns an absolute Path to the repo-root on your local
  machine

### 1.35.20250416

- Adds util function to `cpus` that returns `4` if `"CI" in os.environ`, and otherwise returns
  `available_cpu_count()`

## 1.35

- Remove patch version from core.

### 1.34.20250415

- Fixes a bug in `timer.Timer` where `secs_per_call` was erroneously being divided by 60, and ensured
  that `calls` was incremented when using the context manager method for time tracking.

### 1.34.20250408

- Fixes bug in `core.source.SourceTree` when `SourceTree.sources` contains only one `Source` - in that
  event, we want the single file's parent directory, not the file itself as the logical root.
- Adds `source.tree_from_directory(dirpath: str | os.PathLike) -> SourceTree` function.

## 1.34

- `requires-python>=3.9`.

## 1.33

- `calgitver.calgitver()` is now `lru_cached`. Which is to say, it is no longer possible to have an
  application get two different results for this; so don't change your git repo while your application is
  running.

## 1.32

- Add `source.tree.SourceTree` dataclass and the related `logical_root` utility, in order to be able to
  represent potentially remote directories deterministically.

### 1.31.20250124

- Print a traceback in `core.parallel.yield_results`, along with the type of the Exception, so that we're
  no longer mystified about what's happening during a very large/long run.

## 1.31

- Adds `scaling` module, which is a way for projects to coordinate on scaling factors using explicit
  stack-local string names, without (over)specifying a shared semantic for what those scaling
  requirements might be.

## 1.30

- Log to a file by default. This will be helpful on developer laptops, but will be especially helpful for
  some deployed use cases where we may need to have configurable log redirection for various reasons.

### 1.29.20241122

- Add support for more callable types in `scope.bound` - hopefully this will help with some obscure
  errors we've seen logged in the past.

## 1.29

- Added `default` to `dict_utils.merge_dict` that allows the user to define other values than just `None`
  when a dictionary does not have a key.
- Added `TimeTracker` to `timer`.

## 1.28

- Make `lazy.Lazy` friendlier, in that it will raise a message suggesting you add parentheses prior to
  your attribute access.

### 1.27.20241021

- Fixes bug in `core.sqlite.upsert.mappings` stemming from the fact that SQLite apparently never reaches
  the `ON CONFLICT DO UPDATE SET...` clause if the row you're trying to upsert would not be an insertable
  row on its own. In other words, if you have a `NOT NULL` constraint on a given column, and you don't
  provide a non-null value for that column because you already know the row exists and you simply want to
  update it, SQLite will raise an `IntegrityError` immediately upon seeing your row, rather than
  attempting the insert, discovering a `UNIQUE` constraint conflict, and applying the `ON CONFLICT`
  clause (as you might otherwise have expected/hoped).

## 1.27

- Add `ThdsJsonFormatter` and `ThdsLogfmter` (which is based on
  <https://github.com/jteppinette/python-logfmter/tree/main>) so that we can have more parsable and
  queryable logs in production. Use `THDS_CORE_LOG_FORMAT` to configure.

## 1.26.20240905

- Fixed bug in `core.parallel.yield_all`, which would run a single-item list twice, rather than only
  running it in the current thread, as intended.

## 1.26

- `core.config` now infers a parser for your `ConfigItem` from the type of its default value, if
  possible. In other words, if your default value is a `Path` object, you do not need to explicitly set
  `parse=Path`, because we can infer that, if the type of your default argument will idempotently 'parse'
  your default value, then it is probably a reasonable approach to trying to parse/coerce any future
  value passed in from the environment or external system.
- Fix bug in design of `core.config`, where we always ran your parser (if any) when using `set_global`,
  which might have been confusing if you had a more complex type for your config.

## 1.25

- Better `__repr__` for `source.Source` and `thunks.Thunk`.

## 1.24

- Added some additional `git` functions: `get_merge_base` and `get_commit_datetime`.

## 1.23

- Adds an optional `custom_merger` parameter to `sqlite.sqlmap.parallel_to_sqlite`, which defaults to
  `sqlite.merge.merge_databases` with all of its defaults partially applied.
- `sqlite.sqlmap.merge_sqlite_dirs` now requires a `merger` parameter.
- These `[custom_]merger` parameters are typed as `ty.Callable[[ty.Iterable[types.StrOrPath]], Path]`.

## 1.22

- Adds a `cache` module with a `locking` decorator that ensures only one invocation of a cached-wrapped
  function runs for each `*args, **kwargs` key.

## 1.21

- Add `atomic_binary_writer` helper context manager, for writing file output with a higher level of
  concurrency safety.

## 1.20

- Added `concurrency.named_lock`.

## 1.19

- Added `tmp.tempdir_same_fs`.

## 1.18

- `link.cheap_copy` affords a way to make an atomic copy of a file with known permissions.

### 1.17.20240209

- Remove remaining race conditions in `core.link:link` - there was a simple solution all along, which is
  to create a temporary link at a random file on the same filesystem as the true destination, and then
  perform `os.rename` on the link!

## 1.17

- New `tmp` module with utilities for getting a temporary Path on the same filesystem as a 'destination'
  path, so that atomic moves from the temp location to your destination are possible.
- Fix bug in `fretry` with interaction between `retry_sleep` and `expo`, which was getting consumed once
  and never performing retries after that.

## 1.16

- New `Source` abstraction for read-only data which may or may not yet be local. Try it with
  `source.from_path` and `source.from_uri`.

## 1.15

- Updated `DotDict` to convert `dict`s inside of `set`s, `list`s, and `tuple`s into `DotDict`s.

  ```python
  dd = DotDict({"letters": [{"a": 1}, {"b": 2}]})
  dd.letters[0].a == 1
  dd.letters[1].b == 2
  ```

## 1.14

- `meta.get_user` no longer logs at the `WARNING` level about pulling the system user as this is "normal"
  behavior in many circumstances. It still logs a `DEBUG` statement.

## 1.13

- Changed the behavior of `DotDict.get_value`. Now, if the path does not exist in the `DotDict` we will
  return `None` instead of raising a `KeyError`.

  ```python
  dd = DotDict({"a": 1, "b": {"c": 2}})
  dd.get_value("b.c") == 2
  dd.get_value("z") == None
  ```

## 1.12

- 'Promote' `exit-after` script from `mops` to `core`, as `thds-exit-after`.

## 1.11

- 'Promote' `link` from the `thds.adls` library as it has no ADLS-specific functionality.

## 1.10

- Add `config` system to `core` that enables a broad range of functionality that can be non-invasively
  integrated into existing applications as desired.

## 1.9

- Added the beginnings of `concurrency.py`, which will be a collection of utilities for sprinkling
  concurrency into our systems with a slightly more opinionated approach.
- `env.temp_env` now has a default of `""` which will result in the current active env being set for the
  duration of the `env.temp_env` context manager.

### 1.8.20230907

- Fix an unfortunate issue where generator functions were not getting wrapped correctly by `scope.bound`,
  leading to the scope never actually getting closed.

## 1.8.20230822

- Fix downstream usage of `get_env` to be `active_env` as originally intended.

## 1.8

- Can configure the level of any Trilliant Health logger by name (usually its module name) via
  newline-separated entries in a text file pointed to by the environment variable `THDS_LOGLEVELS`.

### 1.7.20230803

- Added a `py4j` logging filter relevant to running on Databricks Runtime 11.3.

## 1.7

- `fretry` module for in-house retry decorators.

## 1.6

- Add `env` module that just defines a known set of application-global 'environments' that other
  libraries and applications can use for whatever purposes.

## 1.5.20230707

- Some name format regex clean up in `meta`.

## 1.5

- Added the inverse function, `unflatten`, of `flatten` in `dict_utils`.

## 1.4

- New `Lazy` and `ThreadLocalLazy` implementation, both promoted from `thds.mops`.

## 1.3

- Added a `dict_utils` module, providing useful functions and classes for dictionaries.

## 1.2

- Add `hashing` utility.

### 1.1.20230504030030

- Reworking `thds.core.meta` cattrs (un)structure hooks to work with Python > 3.8.
- Some bug and consistency fixes in `thds.core.meta`.
- Further building out test suite.
