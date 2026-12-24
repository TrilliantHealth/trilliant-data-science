### 3.38.202612232116

- Fixed: cancelling an invocation whose Kubernetes Job cannot be deleted no longer lets another caller
  launch the same work while that Job runs. The caller's future is still cancelled, and the lease is held
  until the Job ends.
- Added `k8s.jobs.request_job_deletion`, which tells a Job that was already gone from one that Kubernetes
  did not delete, and `CancelledWhileRunning` for shims whose cancelled work may still be running.

### 3.38.20261222

- Fixed: reading a slow result no longer delays other calls that are waiting on a lease in the same
  process. Lease polls run on a few worker threads, and each waiting call has at most one poll in flight.

### 3.38.202612212208

- Run summaries collect input URIs during argument serialization, avoiding a second pickle of ordinary
  arguments.

### 3.38.20261221

- Fixed: a shared input registered after an earlier one was freed no longer gets the earlier input's
  upload when Python reuses its id. The runner also drops its records of freed shared inputs, so a
  long-lived runner's memory no longer grows with each one registered.

### 3.38.20261218

- Fixed: a file upload that fails no longer leaves later uploads of the same file waiting forever. Calls
  already waiting on it get its error, a later call tries the upload again, and a successful upload is
  reused.

## 3.38

- `mops.k8s.azure.aad_pod_managed_identity` is deprecated, and mops no longer reads it. It stays
  importable, and a config file that sets it still loads.
- `mops.k8s.azure.namespaces_supporting_workload_identity` is deprecated, and mops no longer reads it. It
  stays importable, and a config file that sets it still loads.
- New config item `mops.k8s.check_service_accounts`, off by default. When it is on, a launch reads the
  Job's ServiceAccount after the job transform and the job provisioner, and raises
  `MissingServiceAccountError` if it does not exist, rather than create a Job whose pods Kubernetes
  refuses and which never fails. Each ServiceAccount found is read once per process, under its own lock,
  with a 5 s connect and 10 s read timeout. `default` is not read. A read that times out or is not
  allowed launches anyway.


## 3.37

- Fixed: `k8s.apply_yaml` imports without `packaging`, which mops does not depend on.
- `apply_yaml`, `create_yaml_template` and `kubectl_apply_file` in `k8s.apply_yaml` take an optional
  `kubeconfig_context`.
- `k8s.launch` calls the callable that the new config item `mops.k8s.job_provisioner` names, with the
  transformed Job and the cluster and namespace it launches to, after it upserts the namespace and before
  it creates the Job. A dry run does not call it.


### 3.36.20261214

- Lease acquisition retries a lease write too slow to confirm before the lease expires, after waiting one
  expiry.

### 3.36.20261211

- A Kubernetes Job that the watch saw and then heard nothing about for
  `mops.k8s.watch.object_stale_seconds` is no longer assumed to have succeeded. mops now requires
  evidence that the Job is gone: the watch saw it deleted, or a direct read returns 404. A Job that is
  still running, or that cannot be read, keeps waiting. `wait_for_job` makes the same check.
- When a watched Job's future resolves after the watch went quiet, mops logs a warning with the time
  since the Job was last seen, the time since the API last answered, the stale threshold, the time since
  the last list, and recent Kubernetes API errors. Watch relists and timeouts now log at INFO.

### 3.36.20261203

- A failed Job whose pod reports a container as OOM-killed now raises `K8sJobOOMKilledError`, a subclass
  of `K8sJobFailedError` whose message names the container and its memory limit, if it has one.

### 3.36.20261202

- Documented the stable Kubernetes console-run label and annotation.

## 3.36

- `MopsFuture.execution_kind` reports computed, memo-hit, or shared work, including lease takeovers.

## 3.35

- Require Python 3.11 or newer.

### 3.34.202611111900

- Fixed: in a pod, the Kubernetes API client now honors `NO_PROXY`. The kubernetes client library reads
  `HTTPS_PROXY` from the environment but drops `NO_PROXY`, so a pod behind a forward proxy sent every API
  server call through the proxy, even when `NO_PROXY` listed the API server.

### 3.34.20261111

- Type checkers accept the `k8s` modules with `kubernetes` 37, whose models declare `metadata`, `spec`
  and `status` as optional. An object missing one now raises a `ValueError` naming the field.

### 3.34.202611031811

- Added `console.publish_queue_root` and `console.read_queue_roots` for run monitoring.

### 3.34.20261103

- Fixed: Kubernetes API calls retry a 429, 500, 502, 503 or 504 response up to five times, backing off
  from 1 to 16 seconds. `mops.k8s.transient_api_error.max_retries` sets the limit. A single gateway error
  while creating a Job used to fail the call at once.
- Fixed: a Job create that is retried and then answered with 409 AlreadyExists uses the existing Job,
  since the earlier attempt may have created it.

### 3.34.20261028

- Fixed: the pytest plugin requires memoized results in CI during conftest loading and collection, not
  only while tests run.
- New: `docs/testing.adoc` describes the plugin and how to narrow or switch it off.

### 3.34.20261026

- Type checkers now see `thds.mops.image.default_config` as `docker_tools`' version, so its `file_ref` no
  longer reads as missing. The fallback used without `docker_tools` is unchanged at runtime.

### 3.34.20261019

- Fixed: a remote exception that cannot be pickled now reaches the caller as an
  `UnpicklableRemoteException` carrying the original type, message, and traceback as text. The caller
  used to see only the pickling error (e.g. `cannot pickle '_thread.RLock' object`).

### 3.34.20260930

- Fixed: an invocation no longer waits while the console describes the run at a blob root. That
  description (the run's metadata file and its day-index pointer) is written on a background thread, so a
  blob store that is slow to answer, or slow to give up, delays only the console.
- Fixed: the console stops writing to a blob root after the first refused write, with one warning. A run
  that reads memoized results from a root it may not write to used to retry every console write there on
  every flush.
- Changed: an ADLS write the caller's role does not allow (`AuthorizationPermissionMismatch`) raises
  `PermissionError` at once, as the local file store does. It was retried as an expired credential for
  about eight minutes before failing.

### 3.34.20260924

- Fixed: the Kubernetes cost observer now exits when the process that started it does. It decided it had
  taken its closing sample by checking whether the last one was stamped within 100ms, but that stamp is
  taken before the Kubernetes call, which never returns that fast - so the loop set its poll interval to
  zero and spun at full rate for the life of the process, polling the cluster and uploading observations
  long after the run that started it had finished.

### 3.34.20260924

- Fixed: a `.mops.toml` (or `MOPS_CONFIG`) file loaded at import now honors TOML tables such as
  `[mops.memo."pkg.mod--func"]`. Previously only top-level dotted keys were read, and every table was
  dropped without a warning.
- Fixed: that file no longer sets other packages' config (e.g. `thds.mops_queue.*`), which failed the
  import of `mops` because those items are not registered yet.

### 3.34.20260923

- Fixed: the log context recorded in result metadata (new in 3.34) is written in a section of its own,
  which readers from 3.33 and earlier skip. In the extra-metadata section they parsed it as command-line
  flags, and a key such as `remote` was an ambiguous option that exited any process reading the result.
  Results written by 3.34 before this fix still do that to those readers.
- Fixed: a log-context key named like a metadata field (`pipeline_id`) no longer overwrites that field
  when a result is read.
- Fixed: a `SystemExit` or `KeyboardInterrupt` escaping an invocation (for instance from `argparse` in an
  in-process invocation) now releases its lease and fails any lease-blocked waiters. Previously the lease
  was maintained until the process exited, so every other caller of that memo waited forever.

### 3.34

- Fixed: the `max_concurrent_network_ops` semaphores (before-invocation and after-invocation) are sized
  on first use rather than at import. An application that raised the limit in its entry point - after
  importing mops, as any entry point does - kept the default of 8, and its orchestrator dispatch was
  capped at roughly 8 invocations per second of ADLS round-trips no matter how many threads it ran.
- Fixed: `RequiredResultNotFound` survives pickling, so a process pool hands the real error back instead
  of a `TypeError` from reconstructing it.
- New: the ADLS and local-file blob stores implement `put_unless_exists` (atomic create-if-absent). This
  is the coordination primitive `thds.mops-queue` builds its work-queue claims on; the capability
  protocol lives there, as its only consumer.
- `mops.k8s.load_configured_job_transform` is now public, so a caller passing `transform_job` can compose
  with the configured default instead of replacing it.
- Fixed: stopping remote lease maintenance now forgets the registration, so a later registration for the
  same writer id in the same process is maintained instead of receiving the stopped callback.
- New: `mops.k8s.jobs.job_was_deleted(name)` reports that the Job watch saw the Job deleted. `get_job` is
  unchanged and still returns the Job's final state after deletion.
- Fixed: listing an ADLS prefix nothing has been written under returns no entries, as the local-file
  store already did, instead of raising the service's path-not-found error; and the listing's
  `modified_at` is timezone-aware UTC, so it compares with `datetime.now(timezone.utc)` as the local-file
  store's already did.
- New: result metadata records the logger context an invocation was tagged with, so a launcher that runs
  many invocations in one process can be read back from any one of their results. Captured when the
  result channel is built, which is before `mops` enters scopes of its own. Caller-provided extra
  metadata wins on a key collision.


### 3.33

- New: Kubernetes runs observed by `mops-console` record an immediate best-effort node-cost estimate,
  labelled as likely low because post-orchestrator and between-run node lifetime is unobserved. A
  detached local observer follows the console run owner across short-lived dispatch workers and writes
  node-time and coverage intervals without requiring a cluster service. Cloud-specific node
  classification and pricing are pluggable; the built-in Azure provider supports regular and spot pools.
  Disable it with `mops.k8s.cost.enabled=false`.

### 3.32.20260919

- Orchestrator pods and worker jobs now inherit `MOPS_METADATA_LOCAL_INVOKED_BY` from whoever launched
  them, so `get_invoked_by()` returns the human who started the pipeline rather than `root@pod-hostname`.

### 3.32

- New: `mops.pure.label_run("nightly-2026-09")` names an orchestrator run; call it before the first
  `mops` invocation. First label wins; a later or conflicting one is logged once and ignored. Unlabelled
  runs are published as `user@host`.
- Each run is pointed at from a day-level index,
  `<blob root>/mops/console/<day>/_index/<HHMMSS>Z--<label>--<run name>`, so one listing shows a day's
  runs. The run metadata file gains a `label` field and is now published to every root a run opens,
  including one that only served memoized results.

### 3.31

- The console's run metadata file (`<script>--by-<user>.toml` at a run's events root) now records
  `hostname`, `platform`, `repo` and `branch` alongside the command, cwd and code version, so a run can
  be traced to the machine and checkout it was started from. `branch` honours `GIT_BRANCH` when a docker
  build set it, since an image has no `.git` to ask.

### 3.30

- New: `peek` - ask whether a memoized result exists (and get it) without computing one. `@pure.magic`
  and `pure.magic.wand` wrappers gain a `.peek(*args, **kwargs)` method returning either the memoized
  value or a `Unmemoized` handle; `MemoizingPicklingRunner.peek` is the runner-level equivalent.
  `Unmemoized.invoke()` performs the call the peek declined to make, filling the `memo_uri` it reports:
  it carries the function memospace the peek resolved (blob root, pipeline id, memospace handlers and
  config, function name and logic keys), so leaving the `pipeline_id_mask` the peek ran under does not
  move the result somewhere else. Only the location is fixed: the shim, and so the runtime the call lands
  on, is resolved when `invoke()` runs, so a handle can be held and invoked later wherever compute is
  available. The arguments hash cannot be carried, because `invoke()` re-serializes to register the
  deferred uploads a peek drops, so an argument mutated in between raises `UnmemoizedContextLost` -
  re-deriving the URI first, so nothing is computed or written at the wrong location. `Unmemoized`
  refuses pickling, so it can never be stored as a memoized value. A peek writes no invocation, result,
  exception, or lease state, reports no console event or run-summary entry (a hit is not a cache hit this
  run made, so polling cannot invent history), and is exempt from `require_all`; `.shared()` arguments
  are the one thing it writes, since their content-addressed bytes upload inline while serializing. See
  docs/peek.adoc.
- `get_results.read_value_or_raise` deserializes a stored result without reporting it, for readers that
  do not represent an invocation. `unwrap_value_or_error` is unchanged.

### 3.29.20260824

- `ListableBlobStore.list` returns `Iterable[BlobListing]` instead of `list[BlobListing]`. ADLS listings
  are paged internally, and the previous `list` return type forced materializing every page before the
  caller saw anything. Callers that index into the result need to wrap in `list()` first.
- Root manifests are now written as `{pid}-{n}.json` (append-only) instead of overwriting `{pid}.json`.
  The previous scheme produced stale reads through the control-file cache when an orchestrator discovered
  a second blob root after writing the first manifest.

### 3.29.20260821

- Fix: cancelling a Kubernetes-backed invocation now settles the job's completion future as cancelled
  after deleting the Job. Previously the future never settled (a deleted Job never reaches a terminal
  state the watch loop could translate), so the invocation lease kept being maintained until process
  exit, and any retry of the same invocation (in a long-lived orchestrator process especially) blocked on
  that lease indefinitely.

### 3.29

- A run that only reads memoized results keeps its console events and summaries locally but writes
  nothing to shared blob storage. The first actual invocation opens the remote side and uploads each
  process's local history from byte zero, including cache hits observed before the miss; processes in a
  shared run learn that gate through the existing local root pointer. Cache-hit events also retain the
  original console run name stored with their result, so a reader can identify the run that performed the
  reused work rather than having only its timestamps.

### 3.28.20260819

- Fix default metadata generator config pointing at removed `th_grafana` module; now points to
  `th_datadog`.
- Cache `load_metadata_generator` per import path so misconfigured generators warn once per process
  instead of per invocation.

### 3.28

- Write a named TOML file at the root of each remote console run directory when the orchestrator first
  uses it. The process that claims the run is the sole writer, including when child dispatch processes
  discover the remote directory. The filename identifies the launched script, while the file records its
  command, arguments, working directory, start time, invoker, code version, process ID, and Python
  runtime.

### 3.27

- **Run events, so in-flight work is visible.** Summary files record only completed invocations, so
  nothing showed what a run was currently doing. Each orchestrator process appends `events-<pid>.jsonl`
  under `.mops/events/<day>/<run name>/`, recording each invocation as it is handed to the shim. Remotes
  write `started` and a terminal event to `<blob root>/mops/console/<day>/<run name>/events/`. The
  interval between invocation and `started` is time spent waiting to be scheduled, which neither side can
  measure alone. A remote's events are one object each and written indented, since they are read by
  people opening them as often as by the console. A `started` event repeats the invocation time from the
  metadata the remote was handed, so an invocation that reached a remote keeps its queue wait even when
  the orchestrator died before publishing its own last events.

- An orchestrator's uploaded event batches are named `.jsonl` rather than `.json`, which is what they are
  \- a remote's single event keeps `.json`. Readers sniff the content either way.

- **Test and CI runs are kept out of the way.** Automated suites produce runs continuously, at a rate
  nobody reads, and a project using `mops` inside its own tests produces them in that project's working
  directory - either way crowding out the runs someone went looking for. A process running under pytest
  (`PYTEST_VERSION` or `PYTEST_CURRENT_TEST`) or a CI host (`CI`) writes to `.mops/events-throwaway/` and
  `<blob root>/mops/console-throwaway/` instead. Both halves move together, so a throwaway run is still a
  whole run - point the console at it with `--events-root` or `--events-uri`. Redirected rather than
  suppressed, so a suite still covers the write path; a break in it would otherwise surface first in
  someone's real run. Set `thds.mops.console.throwaway_runs` to force it from a caller nothing would
  recognise.

- **A remote says where it is running, in its own runtime's terms.** A `started` event carries `runtime`
  (`"k8s"`, `"databricks"`, ...) and a `where` mapping of whatever addresses that execution. `mops` core
  names no runtime: it calls the provider at the dotted import path in `MOPS_RUNTIME_CONTEXT` and records
  the mapping it gets back, so a runtime `mops` has never heard of still reports and a reader that does
  not recognise one still has key/value pairs to show. A shim is a callable on the launching side with no
  remote half, so the launcher exports a name and the remote imports it - the same crossing
  `mops.metadata.extra_generator` already makes. `mops.k8s` and `dbxtend` each ship a provider and set
  the variable, so existing runs keep reporting pod and cluster coordinates with no configuration.

- Emission is fire-and-forget onto a bounded queue drained by one background thread; a full queue drops
  events and logs a count at exit rather than blocking the caller. On by default - two small objects
  across a job lasting minutes to hours is not a cost worth opting into. Silence either half with
  `thds.mops.console.events_dir` (empty) or `thds.mops.console.remote_events`.

- `mops` writes these events and defines their vocabulary; it does not read them back. Folding a stream
  into run state, and everything built on that, belongs to whatever is doing the reading - so a change to
  how runs are displayed does not touch a library every invocation imports.

- `InvocationMetadata` gains `console_run_name`, passed to remotes as `--console-run-name`. Remotes parse
  with `parse_known_args`, so older ones ignore it.

- `lease.read_lease(memo_uri)` and `lease.lease_uri_for(memo_uri)` read a lease without participating in
  it. When a remote dies without reporting, its events simply stop, which looks identical to a remote
  still running; the lease is the only thing that keeps being refreshed. Never raises - a caller
  diagnosing a stuck invocation is told "no information" rather than handed an exception.

- The internal Grafana log-URL metadata generator is now a Datadog one. Grafana is gone, so it wrote
  links to a host that no longer answers. Set `mops.metadata.extra_generator` to point at it; the query
  falls back from the pod to the job name, which catches every pod a job produced.

- The orchestrator publishes its own events to the blob store, batched on a timer
  (`thds.mops.console.upload_interval_seconds`, default 15s), so the stream there is sufficient on its
  own to reconstruct a run. It also emits a `failed` event for invocations no remote ever reported on - a
  shim that raised, or one that exited cleanly having written no result - carrying an error string, since
  there is no pickled exception to read. A `started` event carries namespace and job name alongside the
  pod: a pod name alone cannot be resolved, and only the remote knows the rest. It also repeats the
  invocation time it was handed, so an invocation that reached a remote keeps its queue wait even when
  the orchestrator died before publishing its last events. Memoized hits emit an event too - this run
  never invoked them, so nothing else would ever report them, and to a remote observer they would simply
  not exist. The event is stamped at the moment the cache answered and carries `original_*` timestamps
  from the result's stored metadata, so a reader can also reconstruct when the reused work actually ran.
  Awaited results count as memoized here: computed under another orchestrator's lease, whose remote
  reported to that run rather than this one.

- `ListableBlobStore` names the optional listing capability `AdlsBlobStore` already offered, so a caller
  can check for it rather than assume a concrete implementation; `FileBlobStore` now implements it too.
  Listing returns `BlobListing` in lexicographic order, and an optional `start_at` resumes at a given URI
  instead of re-listing a whole prefix - inclusive of that URI, re-reading one entry rather than risking
  an off-by-one that skips one. No object store can filter a listing by modification time, so resuming is
  by position in the sort order. Nothing on the invocation path lists.

- The orchestrator publishes its own events to the blob store, batched on a timer
  (`thds.mops.console.upload_interval_seconds`, default 15s), so the stream there is sufficient on its
  own to reconstruct a run. It also emits a `failed` event for invocations no remote ever reported on - a
  shim that raised, or one that exited cleanly having written no result - carrying an error string, since
  there is no pickled exception to read. A `started` event carries namespace and job name alongside the
  pod: a pod name alone cannot be resolved, and only the remote knows the rest.

- `ListableBlobStore` names the optional listing capability `AdlsBlobStore` already offered, so a caller
  can check for it rather than assume a concrete implementation; `FileBlobStore` now implements it too.
  Listing returns `BlobListing` in lexicographic order, and an optional `start_at` resumes at a given URI
  instead of re-listing a whole prefix - inclusive of that URI, re-reading one entry rather than risking
  an off-by-one that skips one. No object store can filter a listing by modification time, so resuming is
  by position in the sort order. Nothing on the invocation path lists.

### 3.26.20260801

- Fix a regression introduced with the 3.25 lease waiter: a lease takeover dispatched the invocation
  outside the contextvars context that `submit()` established. Serialization on the takeover thread
  therefore lost the Source hashref map (and the args/kwargs contexts), and the remote failed to unpickle
  any Source argument with `source_from_hashref called without a hashref map context`. All lease-waiter
  work - result checks, lease acquisition, takeover dispatch - now runs in a contextvars snapshot taken
  at submit time. This subsumes the 3.25 deferred-work-only capture, which is removed.
- Invocation serialization now raises on the orchestrator when no hashref context is open, instead of
  silently writing an empty header for the remote to crash on.
- Release the invocation lease when a shim future fails or is cancelled. Previously only the
  result-getting path released it, and that path never runs for a failed shim - so a failed remote job
  left its lease maintained until process exit. The lease could then never expire, and every retry of the
  invocation (including the same process's own) waited on it forever.

### 3.26

- No published API changes; this release is internal GPU support. `require_gpu()`, `ResourceDefinition`
  and the rest of `node_selection` are untouched.


### 3.25

- A lease-blocked `submit()` no longer parks its thread until the lease holder finishes: it returns a
  pending `MopsFuture` immediately, and a single shared daemon thread (`runner/lease_waiter.py`) polls
  every lease-blocked invocation in the process. The future resolves with the other process's result,
  with our own invocation's result after taking over an expired lease (dispatched on a fresh thread), or
  with an exception - including any error encountered while waiting, which previously raised out of
  `submit()` itself. Futures cross process boundaries via pickle in process-pool orchestration patterns,
  and a pending lease-blocked future cannot cross as-is (its waiter daemon dies with the sending
  process), so pickling one: after a lease takeover, delegates to our own invocation's future, which is
  picklable and lazily resumable in the receiving process; while still waiting on another process's live
  lease, blocks until it resolves, exactly as the pre-3.25 `submit()` did.
- Waiting on another process's lease now backs off exponentially (sleeps of 1, 2, 4, 8, 16, then 22s
  repeating) instead of a flat 22s. For a waiter that arrives just as the owner starts, result checks
  therefore land at ~1s, 3s, 7s, 15s, 31s, 53s, and every 22s thereafter (previously 22s, 44s, ...): a
  result the owner produced in 2s is picked up at the 3s check instead of the 22s one, a 10s result at
  15s, and once a wait is long the added latency stays bounded by the 22s cap. (Network time for the
  checks themselves is extra.) The 'still waiting' log line is emitted on the first wait and then at most
  every ~2 minutes, instead of on every poll.
- Rename the invocation "lock" to what it always was: a lease. This is a clean break for the Python API
  and config surface - no deprecated aliases:
  - `thds.mops.pure.core.lock` is now `thds.mops.pure.core.lease`; `LockAcquired` -> `LeaseAcquired`,
    `CannotMaintainLock` -> `CannotMaintainLease`, `LockWasStolenError` -> `LeaseLostError`,
    `make_remote_lock_writer` -> `make_remote_lease_writer`, `add_lock_to_maintenance_daemon` ->
    `add_lease_to_maintenance_daemon`.
  - `pure.no_maintain_locks` -> `pure.no_maintain_leases`; `MAINTAIN_LOCKS` -> `MAINTAIN_LEASES`.
  - config `thds.mops.pure.local.maintain_locks` -> `thds.mops.pure.local.maintain_leases` (env var
    `THDS_MOPS_PURE_LOCAL_MAINTAIN_LEASES`).
  - The on-storage paths are deliberately unchanged (the `lock/` directory under each memo URI, and
    `lock.json` within it): they are a wire format shared with every other mops process that may
    coordinate on the same memo URI, and will only be renamed at a major version.
- When the lease holder is a thread in this same process, the waiter now wakes on the holder's completion
  (via a weakly-held registry, `runner/same_process_in_flight.py`) instead of waiting out the polling
  backoff. Timed polling remains the backstop. Memoization semantics and result identity are unchanged.

### 3.24

- Per-launch cluster + namespace targeting: `k8s.shim`/`k8s.launch` accept `kubeconfig_context=` and
  `namespace=` (a value or a zero-arg callable, defaulting to the existing config items). The target is
  resolved once at launch and threaded through everything downstream, so launches targeting different
  clusters/namespaces coexist in one process, even concurrently - background watcher/log threads no
  longer re-read process-global config.
- API clients are built and TTL-cached per kubeconfig context (`auth.api_client`); watchers are keyed by
  `(cluster, namespace)`. `auth.load_config` remains for external bare-client code.
- Internal `k8s` signatures now take a `K8sTarget`; no known external callers.

### 3.23.20260727

- `MopsFuture.add_done_callback`: fire the registered callback even when the invocation failed or was
  cancelled. Previously the metadata-capturing wrapper read the result tuple first, which re-raises for a
  non-successful invocation - and since `concurrent.futures` only logs a raising callback before moving
  on, the user's callback was silently dropped. Callers awaiting completion through the callback (rather
  than a blocking `.result()`) waited forever for an invocation that had already finished; that also left
  `reify_future`'s outer future pending forever. Metadata capture is now best-effort and the callback
  always runs, with the outcome still reaching the caller via the `MopsFuture` it is handed.

### 3.23

- `pure.inject`: inject precomputed results into the memoization store. `inject.shim_builder(make_value)`
  is a `ShimBuilder` whose shim writes the value produced by `make_value(func, args, kwargs)` at the
  call's memo URI exactly as the remote entry would have written a computed result - so this and all
  future identical calls memo-hit. Injection only happens where real computation would have (after the
  memo check misses, under the invocation lock, with the invocation pickle uploaded), and injected
  results carry a `precomputed_result=true` marker in their result metadata. Also `inject.capturing_shim`
  / `MemoUriCapture` for imperative use, and `inject.write_result` as the underlying primitive. See the
  new section in `docs/advanced_memoization.adoc`.

### 3.22

- `MopsFuture.cancel()` cancels the underlying invocation, delegating down the future chain. Tri-state:
  `True` (cancelled), `False` (supported but couldn't), `None` (the inner doesn't support cancellation,
  e.g. a memo hit or a synchronous shim). For a k8s invocation this deletes the Job (cascading to its pod
  via `propagation_policy="Foreground"`) - the new `k8s.jobs.delete_job` plus a `_CancellableJobFuture`
  that closes over the Job name + namespace, so the name never escapes the k8s layer. A shim without a
  real `cancel()` (samethread, dbxtend today) returns `None`. Like `concurrent.futures.Future.cancel()`,
  cancel never raises: `k8s.jobs.delete_job` returns `False` for ANY delete failure (already-gone,
  forbidden, API error, ...) rather than classifying shim errors, logging a full stack trace (a quiet
  info for the expected already-gone 404) so a failure - e.g. an orchestrator SA lacking `delete` on
  `jobs.batch` - is diagnosable without corrupting the return contract.

### 3.21.20260625

- Fix pod log streaming against `kubernetes-client` 36.x, which reformatted the `read_namespaced_pod_log`
  docstring such that `watch.Watch` stopped detecting `follow` and passed `watch` instead (rejected with
  `ApiTypeError`). A `_PodLogWatch` shim matches either docstring form. Also exclude the broken
  `kubernetes==36.0.0` (auth regression) from the `k8s` extra and dev deps.

### 3.21

- `Magic.submit` / `MemoizingPicklingRunner.submit` now return a `MopsFuture` (a `PFuture` that
  additionally carries `.memo_uri` and `.result_metadata`). Existing callers treating the result as a
  `PFuture` are unaffected. `.result_metadata` is populated when the future resolves, parsed from the
  result-blob header in the same read that produces the value (no extra fetch), and surfaces on memo hits
  too.

### 3.20.20260617

- Fix a race in `future_subprocess_shim` that intermittently produced `NoResultAfterShimSuccess` on
  `main` CI. The shim created a fresh `ProcessPoolExecutor` per call and retained no reference to it,
  leaving the pool's teardown to nondeterministic GC/atexit timing - which could reclaim a worker process
  while it was still flushing its result blob, so the shim exited cleanly but no result was written. The
  shim now runs `subprocess_shim` (a real `python -m thds.mops.pure.core.entry.main` child process) on a
  single-worker `ThreadPoolExecutor` whose lifetime is bounded by the call and shut down
  deterministically once the work completes. Because `subprocess.check_call` returns only after the child
  exits, the result is durable before the future resolves.

## 3.20

- `pure.magic.wand` now returns a callable `Wand` object exposing `.submit()` (returns a `PFuture`) in
  addition to the existing blocking call. `Wand` is now exported from `thds.mops.pure` as public API.
  Backward compatible for all callers that use the result purely as a callable. Overloaded so the return
  type is honest: a runner-building shim (`"samethread"`, `"subprocess"`, or a shim/builder object)
  yields a `Wand` with `.submit()`; `"off"`/`None` yields `Wand | Callable` (the 'off' path returns the
  bare function, which has no `.submit()`).

### 3.19.20260512

- Fix runner re-entry so recursive `@pure.magic` functions memoize each call. Previously the named-set
  bypass in `use_runner` matched calls by `full_name` but never popped the token on consume, so every
  same-named call below an `unwrap_use_runner` context inherited the bypass and ran inline - for a
  recursive function, that meant every recursive sub-call bypassed mops and only the outermost call
  produced a memo URI. The bypass is now a named _stack_ with one-shot semantics: a wrapped call bypasses
  only when its own `full_name` matches the top of the stack, and marks the top consumed on match, so
  recursive sub-calls re-enter the runner normally. The keying preserves the property that calls to other
  wrapped functions from inside an outer mops function's body dispatch through the runner so each gets
  its own memo (the shape exercised by the `unified-asset` integration tests: outer wrapped via
  `pure.magic.wand` at the call site, inner `@pure.magic`-decorated). Also fixes
  `PicklableFunction.__init__` for `__main__` modules to stash whatever `__main__` currently binds under
  the function's name (the wrapper) rather than the raw function, matching how non-`__main__` resolution
  already works.

### 3.19.20260427

- When calling into `mops.k8s` within Kubernetes, don't issue
  `kube_config_path not provided and default location (~/.kube/config) does not exist. Using inCluster Config. This might not work.`
  warnings.
- Demote `mops.k8s.watch` lifecycle messages to `DEBUG`. Watchdog start/heartbeat, watch-loop restarts on
  server-timeout/`ReadTimeoutError`, and "Listed N items" reconnect lines no longer appear at `INFO`.
  Real signals (`Watchdog: No events for ...`, `ProtocolError`, swallowed listing exceptions, the startup
  banner) stay. The `has_waiters` plumbing on `_start_watchdog`, `yield_objects_from_list`, and
  `create_watch_thread` is removed; `UncertainFuturesTracker.has_active_futures` is retained as an
  accessor.

## 3.19

- **Support multi-value node-label requirements in `NodeNarrowing`.** Added a new optional
  `node_affinity: V1NodeAffinity` field on `NodeNarrowing` and a `node_selection.require_node_labels`
  helper for the common "any of these node pools" case. `node_selector` and `node_affinity` compose via
  kubernetes' standard AND semantics. Previously, "any of several pools" could only be approximated with
  tolerations, which are permissive rather than restrictive - pods could drift onto any pool whose
  resources fit.

## 3.18

- **Add optional resource-usage monitoring for remote entry processes.** New config item
  `mops.journalist.log_interval` (env var `MOPS_JOURNALIST_LOG_INTERVAL`): when set to a positive float
  (seconds), the remote entry wraps the runner invocation in a `thds.core.journalist.Journalist` that
  samples RSS, CPU, and network IO across the process tree and logs at the configured interval. Set via a
  k8s shim builder or the project's Dockerfile. Defaults to `0.0` (off). On activation both the env var
  and the in-process config value are cleared so recursively-invoked mops functions do not re-activate.
  Note: `thds.core.journalist` requires `psutil` to actually sample the process tree - projects that
  enable this feature must declare `psutil` as an explicit runtime dependency themselves.

### 3.17.20260330

- **Fix deadlock during serialization**: `_SERIALIZATION_SEMAPHORE` and `_BEFORE_INVOCATION_SEMAPHORE`
  are now reentrant. When `__getstate__` triggers lazy mops calls during pickling, all semaphore slots
  can be held by threads blocked on the same `Lazy` lock while the thread computing the lazy value can't
  acquire a slot. Switching to `ReentrantBoundedSemaphore` lets a thread that already holds a slot
  re-enter without blocking.

### 3.17.20260326

- **Fix ~28s import-time overhead from `inspect.stack()` in `pure.magic`**: `make_magic()` called
  `log.auto()` on every `@pure.magic` decoration to create an error logger with caller attribution.
  `log.auto()` calls `inspect.stack()` → `inspect.getmodule()`, which iterates all `sys.modules` entries
  per stack frame. With 3400+ modules loaded and deep import stacks, each of the ~79 decorations cost
  ~350ms. Moved the `log.auto()` call into the error handler so it only runs on the rare re-decoration
  error path.

- **Defer `calgitver` subprocess calls from import time**: `metadata.py` ran `calgitver.calgitver()` (4
  git subprocesses, ~1s) at module scope to populate `INVOKER_CODE_VERSION`'s default. Deferred the call
  to `get_invoker_code_version()` at runtime. The `lru_cache` on `calgitver()` still ensures the
  subprocesses run at most once per process.

### 3.17.20260324

- **Fix noisy `runpy` RuntimeWarning on subprocess entry**: `MOPS_EXCEPTION_EXIT_CODE` was defined in
  `entry.main`, causing `simple_shims` to import that module at package init time. When
  `python -m thds.mops.pure.core.entry.main` ran, `runpy` found the module already in `sys.modules` and
  emitted a RuntimeWarning on every invocation. Moved the constant to `entry.runner_registry`.

- **Fix `InvalidStateError` race in `UncertainFuturesTracker`**: when many k8s pods complete
  simultaneously, two code paths (batch submit and k8s watch callback) could both resolve the same
  future, raising `InvalidStateError` and killing the pipeline. `interpret()` now guards against
  already-resolved futures.

## 3.17

- **Exit sentinel on user exception**: the `mops` entrypoint now exits with `MOPS_EXCEPTION_EXIT_CODE`
  (46) when the user function raises an exception. The exception is still written to blob storage first,
  so the caller retrieves it normally. The k8s job spec gains a `podFailurePolicy` that fires `FailJob`
  on exit code 46, preventing infrastructure-level retries (mops handles retries at the application
  level). Infrastructure failures producing other exit codes can still be retried via `backoffLimit`.

- **ADLS control cache default location**: moved from `~/.mops-adls-control-cache` to
  `~/.thds/mops/adls-control-cache`. Existing caches at the old location will be ignored (harmless).

## 3.16

- **`pure.magic().shared("arg_name", ...)`**: marks named function arguments for content-addressed
  serialization. Large objects passed to many concurrent invocations were previously re-pickled per
  thread through the GIL. With `.shared()`, the object is pickled once, uploaded to a content-addressed
  URI, and every invocation embeds a ~170-byte URI stub instead. Zero overhead when not configured. See
  `docs/optimizations.adoc` for details.

### 3.15.20260317

- **Serialization throttle**: limits concurrent `serialize_args_kwargs` calls via a semaphore (default 8,
  configurable via `mops.max_concurrent_serialization`). Pickling is GIL-bound, so hundreds of threads
  pickling simultaneously just convoy — each thread's wall-clock time inflates (20s+ observed) without
  improving total throughput. Also adds `@on_slow` instrumentation to `check_if_result_exists`,
  `acquire_lock`, and `upload_invocation_and_deps` to surface slow network calls. `on_slow` now works as
  both a decorator and a context manager.

## 3.15

- Embed hashref map in invocation file header. When a `mops` function takes `Source` arguments, the
  orchestrator now writes the full hash→(uri, size) map as a JSON header in the invocation file. The
  remote side resolves all Sources from this map during unpickling — zero additional blob downloads per
  hashref. Removes the per-hash `.txt` file infrastructure entirely.

### 3.14.20260225

- Drop Python 3.9 support (`requires-python>=3.10`). Remove `importlib_metadata` compat shim in favor of
  stdlib `importlib.metadata`.

### 3.14.20260223

- Silences k8s watch lifecycle logs (loop restarts, watchdog heartbeats, ReadTimeoutErrors) when no
  futures are active. These logs are useful while jobs are running but become noise in long-lived
  containers (e.g. Demand Forecast) that finish their `mops` work and then keep running. The watcher
  thread continues operating normally — only the log level changes from `info` to `debug`.

### 3.14.20260206

- Pins pickle protocol to 4 for all cache-key-affecting serialization. Python 3.14 changed
  `pickle.DEFAULT_PROTOCOL` from 4 to 5, which produced different cache key hashes for identical
  arguments, orphaning caches generated on earlier Pythons. Once Python 3.9 support is dropped, consider
  upgrading to protocol 5 — but that will require a coordinated cache migration since all existing hashes
  will change.

## 3.14

- **Grafana log URL metadata** (TH-only): Result metadata files now include a `grafana_logs` URL that
  links directly to relevant logs in Grafana for k8s jobs. This makes debugging pipeline failures much
  easier - just click the link to see logs with the correct time range and pod filter pre-populated. The
  metadata also includes `k8s_pod_name`, `k8s_job_name`, `k8s_namespace`, `k8s_image`,
  `k8s_cpus_guarantee`, `k8s_cpus_limit`, `k8s_memory_guarantee`, and `k8s_memory_limit` for debugging
  context.
- Adds `mops.metadata.extra_generator` config option for custom metadata generators. Set this to a dotted
  import path (e.g., `mymodule.my_generator`) pointing to a function with signature
  `(ResultMetadata) -> dict[str, str]`. The returned key-value pairs are included in both the result file
  and metadata file, making them visible in `mops-inspect` output via `ResultMetadata.extra`.
- Adds `mops.k8s.job_transform` config option for customizing k8s Job objects before launch. Set this to
  a dotted import path pointing to a function with signature `(V1Job) -> V1Job`. TH users get
  `embed_thds_auth` configured by default; OSS users can configure their own auth embedding or leave
  empty for no transformation.
- Passes `MOPS_K8S_JOB_NAME`, `MOPS_K8S_MEMORY_GUARANTEE`, and `MOPS_K8S_MEMORY_LIMIT` environment
  variables to k8s jobs for use by metadata generators.

### 3.13.20260128

- Prevents output path collisions when multiple executions of the same function run concurrently. Each
  execution now writes outputs to a unique `<run_id>/` subdirectory (format: `YYMMDDHHmm-TwoWords`, e.g.,
  `2601271523-SkirtBus`). This fixes `HashMismatchError` that could occur when k8s ran a Job twice and
  the second run overwrote the first run's output files. The run_id also appears in metadata filenames
  and `ResultMetadata` for debugging correlation.
- Adds `docs/debugging.adoc` covering storage structure, run IDs, metadata files, and diagnosing race
  conditions.

### 3.13.20260120

- Fixes URI duplication bug in `parse_memo_uri` where passing just the runner name (e.g., "mops2-mpf")
  instead of a full prefix would cause incorrect slicing, corrupting extracted pipeline IDs and causing
  path duplication in output URIs. The function now auto-detects whether the input is a full prefix or a
  runner name and handles both correctly.

### 3.13.20260114

- Refreshes kubernetes config during k8s batching atexit handler. This fixes a bug where the python SDK
  deletes the SSL cert file in its own atexit handler and the k8s shim then uses a stale config
  referencing this file.

## 3.13

- Exposes a more low-level `k8s.batching.add_to_batch` function, which can be used within a shim builder,
  allowing further control over how a batch is run, e.g. determining pod cpu count from individual
  invocation args.

### 3.12.20251222

- Negative `CONTROL_CACHE_TTL_IN_SECONDS` values now result in the control cache being bypassed
  completely. This avoids a race condition where the lockfile is overwritten by the local runner after
  the remote runner reads the remote hash but _before_ it downloads the file, resulting in a
  `HashMismatchError`.

## 3.12

- Replaces the `DISABLE_CONTROL_CACHE` config with `CONTROL_CACHE_TTL_IN_SECONDS`. The functionality of
  `DISABLE_CONTROL_CACHE` can mostly be achieved by setting `CONTROL_CACHE_TTL_IN_SECONDS` to 0, except
  that it results in cache items being refreshed.

## 3.11

- `mops-inspect` now has `--diff-summary` and `--diff-picked`. Use `--diff-summary` to diff a given URI
  against any local run summary (by default the most recent, using `.mops/summary`), prioritizing memo
  URIs that have a long prefix match (usually the same pipeline id and function name). Use `p` to 'pick'
  URIs into a file for later re-comparison. Use `--diff-picked` with that file as input (so you can
  provide the file to other people or record your debugging work).

### 3.10.20251114

- Store and unpickle `Source.size` in the absence of a `hashref`. This is a backwards-incompatible change
  for mops functions taking source objects without hashes as arguments.

## 3.10

- New API: `pure.magic.wand` has been added to supersede uses of `pure.magic.deco` for dynamic use cases.
  The idea is to capture your intended dynamic config (shim, blob root, pipeline id) at the time of
  function wrapping, backed up by the _current_ global/magic config at the time of decoration - so this
  avoids the bug we tried to work around in 3.9.20251021 where multiple users of the same function shared
  the same config path and therefore shim.

### 3.9.20251021

- Recognizing the potential for bugs when users call `pure.magic.deco` dynamically on the same function
  for different use cases from different parts of the application, we now raise an Exception when we
  detect the impending creation of a `Magic` object registered to the exact same fully qualified name as
  a previously-registered one, plus a user affordance to set the `config_path` manually (on the call to
  `.deco`) so that you can keep these dynamic uses in different parts of the config tree (and not step on
  each other's shims, etc.).

  This change may be experienced as backward-incompatible for some users, but as it was masking a bug in
  their code, and we believe the instances to be relatively few, we are not considering this to be a
  breaking change in `mops` itself.

### 3.9.20251006

- Updates extension of `core.source`, allowing storing and unpickling `Source.size` via `hashref`s.

### 3.9.20250929

- `k8s`: During garbage collection of stale Uncertain Futures, don't iterate over them while also
  potentially calling `.remove()` from time to time, because this will lead to
  `Runtime Error:  OrderedDict mutated during iteration`.
- `k8s`: Catch `mops` code exceptions within the `watch` event loop and log them without killing the
  thread.

### 3.9.20250908

- Don't raise errors when serializing _relative_ Paths that are not an existing file. This will allow
  relative Paths to be passed through _representing_ something (like an output directory) without
  requiring the user to jump through a `str` hoop.

### 3.9.20250902

- Fixes release of leases/locks when a shim raises an Exception.

### 3.9.20250815

- Adds more debugging info (mostly about the current thread) to lock writers. Hopefully this allows us to
  figure out which CI tests do not have proper `pure.results.require_all()` wrappers.

### 3.9.20250807

- Upload result sources using deferred work. A consequence of this is that these uploads are now
  multithreaded.

### 3.9.20250730

- Reintroduce pre-shim lock maintenance that was removed in 3.9 because of the inefficiency it posed to
  heavy users of FutureShims.
- Make lock maintenance much more efficient (2 orders of magnitude fewer threads required) so that we
  re-enable pre-shim lock maintenance.

### 3.9.20250729

- Tighten up some places where lack of orchestrator lock/lease maintenance could lead to multiple
  invocations continuing to work all the way through the writing of the final result. This will not
  prevent all such cases but it will prevent a majority of them.

## 3.9

- `MemoizingPicklingRunner` and `pure.magic` now provide an Executor-like interface, wherein you can
  `.submit(fn, *args, **kwargs)` and receive an abstract `PFuture` as soon as the function has been
  invoked via the shim - if and only if the underlying shim itself returns a `PFuture`. This should
  hopefully unlock additional scaling in cases where there are many thousands of functions being run in
  parallel.

### 3.8.20250714

- Make `deferred_work` use a restricted `ThreadPoolExecutor` so that we never spawn thousands of threads
  to deal with lots of `Source` objects and writing their hashrefs. I imagine we should eventually batch
  these...

### 3.8.20250709

- Only error on duplicate remote URIs when returning `core.Source` objects where the URI was not provided
  and we have generated one.

### 3.8.20250609

- Uses `core.inspect.bind_arguments` internally.

### 3.8.20250602

- Now raising an error instead of silently overwriting when duplicate basenames are used as output
  `Source`s. See [docs](docs/optimizations.adoc#thds.core.source) for details.

### 3.8.20250529

- Restore previous values for log watching timeouts in `mops.k8s`.

### 3.8.20250516

- Removed stack-local context that will not mask nested pipeline ids defined in the various ways they may
  be desired to function.

### 3.8.20250425

- Fix incompatibility with Python 3.12+ because of backward-incompatible change made by
  `importlib.metadata` in Python 3.12.

## 3.8

- Adds `calls` API to `pure.magic` and `MemoizingPicklingRunner`, which serves as a way to have inner
  `function-logic-key`s invalidate memoization for functions which are known to call them.

## 3.7

- `requires-python>=3.9`.

### 3.6.20250409

- Fixes a bug in Kubernetes Job name generation when no user prefix was supplied.

### 3.6.20250328

- Fixes a bug where `mops.pure.magic` config would not be correctly loaded when it was a `__mask` config.

## 3.6

- [New `pure.magic` API for `mops`](docs/magic.adoc). A collection of lessons learned and long wished-for
  bits of developer-friendliness.
- `BlobStore` implementations can now be registered dynamically, or as a `thds.mops.pure.blob_stores`
  entrypoint (via `importlib.metadata`). As before, a BlobStore is chosen by matching a URI.
- `mops` summary files will be output in the `.mops/summary` directory, to make room for other usage of
  that directory in the future. Technically this is a 'breaking' change, but in practice it will make no
  difference to current users.
- Renaming the `Shell/Builder` concept to `Shim/Builder`, to distance ourselves from other technical
  concepts that people commonly associate with the word shell.

## 3.5

- Never completely clear the cache of previously-observed K8s Objects during `watch`. Instead, manually
  track the times of updates we receive from the API, both overall and per object. Previously seen
  objects can now eventually go stale, but we'll see fewer false 'disappearances' when the K8s API is
  under heavy load.
- Improve a few internal names and an exception message.

### 3.4.20241204

- Fix bug where a `Source` object created using `from_file(a_path, uri='adls://...')` did not properly
  force an upload inside the mops machinery during return from a remote invocation.

### 3.4.20241126

- Fix long-standing bug in how we interpreted the Kubernetes Job status object, occasionally leading to
  false positive 'Job failed' errors. Apparently this has been
  [a point of confusion](https://github.com/kubernetes/kubernetes/issues/68712#issuecomment-499716681) in
  the Kubernetes community as well, which makes me feel slightly better.

## 3.4

- All `source.Source` objects that can be found in return values are added to the output mops run summary
  files, so that `mops-summarize` can print them for you, and so that you can, e.g., write your own `jq`
  scripts to somehow process every Source object and its URI.

## 3.3

- Can log a fraction of the Kubernetes pods launched. Non-determinstic.

## 3.2

- Improve lock/lease behavior so that the remote runners will exit early if they detect an intervening
  acquirer. This will prevent rare (but observed) scenarios wherein dying orchestrators, relinquishing
  their leases while their remote is still pending scheduling on a cluster somewhere, end up leading to
  multiple parallel invocations that race to completion, potentially overwriting each others' results in
  a manner that can lead to unstable memoization akin to a merge conflict.

## 3.1

- Supports automatically discovering `function-logic-key` in first-class function objects passed as
  arguments to a wrapped function. In other words, `function-logic-key` is no longer only for the
  top-level function, but can be used to annotate anything that is an argument (direct or indirect) to
  the top-level function. Note that `mops` still cannot discover which functions your (non-argument)
  functions call, as this is ultimately akin to the halting problem.

# 3.0

- BREAKING: Completely remove SrcFile and DestFile and all associated code.
- Embed metadata in `result` and `exception` payloads, including who invoked the function, when, and what
  version of the code was run. Track some metadata from the original invocation.
- Embed returned metadata into the mops summary files.
- Report on some of the metadata via the `mops-summarize` tool, including average runtimes for the actual
  invocations.

## 2.13

- Forward-compatibility shims for upcoming mops 3.0.
- content-type is now added to the mops control files when uploaded to ADLS.

### 2.12.20241015

- Fix bug where we relied on a semantic version being part of the package, which was guaranteed only by a
  specific upstream part of `thds.core`, and was a bad tradeoff.

### 2.12.20241009

- We had previously begun to allow you to specify a `service_account_name` for your `mops.k8s`-launched
  Kubernetes image - but we did not directly apply the magic incanation that would allow you to make use
  of our `orchestrator` service account and its intended cluster role. This release fixes that issue by
  automagically applying the correct role (and binding).

## 2.12

- `pure.require_all_results` now supports a message to be presented to the user in case the results do
  not exist. Additionally, it supports providing an environment variable which can be set to disable the
  check for that particular case. The message, if provided, and a note about the option to override with
  environment variable, will be included in the exception that is raised.

### 2.11.20241001

- Fix bug in `image.py` where we wouldn't build the upstream Docker image (if configured) in its own
  virtual environment.

### 2.11.20240927

- Fix bug where, when not finding required results, we only uploaded the `invocation` and did not do the
  deferred work upon which that invocation relied to be intelligible.

### 2.11.20240906

- Fix bug where `deferred_work` made mops itself not re-entrant within a threadlocal_shell, because the
  same deferred work context for the parent call was still open when the child call was run remotely.

### 2.11.20240905

- Fix bug where `threadlocal_shell` (`memoize_in`) was not performing deferred work by moving that
  deferred work to where it really belonged, in the MemoizingPicklingRunner, immediately prior to calling
  the shell.
- Reduce the surface area for confusion around mops bugs by not transmitting remote-side exceptions back
  to the orchestrator when it was actually mops code that failed somehow.

## 2.11

- Optimize Path and Source uploads, so that in cases of memoized results (very common!), we do not need
  to talk to Azure/ADLS _at all_ until it's time to check to see if there is already a result. And if
  there is, then we completely skip writing hash refs and uploading Paths (which obviously must have
  already been uploaded in the past if there's a result). Even though those uploads would in most cases
  have been optimized by `thds.adls` to a check of existing, matching bytes, that check is plenty slow
  enough to be noticed by a human user, and it's quite silly to bother when the memoized result is about
  to be discovered.
- Use a local cache for control files (mainly, `result` files) so that we can look up results without
  needing to make a network hop. This cuts out the last perceptible effects of `mops` on retrieval of
  known results.

## 2.10

- Factored `mops._utils.human_b64` and the module's corresponding tests out into a new library `humenc`,
  which `mops` now depends on.

## 2.9

- `mops` now coordinates pending function invocations globally - in other words, it has become a
  (rudimentary) DAG runner that requires no code changes to opt into.

## 2.8

- `image.default_config` will now always attempt a local image build if a remote build is attempted and
  does not happen because the repository is dirty.

### 2.7.20240617

- Fix a bug where the old Azure Managed Identity (`aadpodidbinding=ds-standard`) was incorrectly not
  being enabled for users not on The List.

## 2.7

- Introduced a `mops-summarize` CLI tool to generate function usage summary reports for pipeline runs.
  The summarizer can aggregate logs from a given pipeline run directory and generate a concise report,
  including function execution details and memoized functions cache hits.

## 2.6

- `ImageFileRef` (and the `default_config` constructor for it) now default to ensuring that there is an
  up-to-date Docker image built for your `k8s`-enabled `mops` functions. It even builds the Docker image
  remotely, so that you don't have to use `docker` or push large layers to Azure Container Registry.

## 2.5

- Support new hash-based `Source` representation from `thds.core`, intended to replace both Paths and
  SrcFile/DestFile for future representation of read-only data across remote function boundaries in
  `mops`. Fully optimized to avoid unnecessary uploads (unlike `Path`), requires no temp files (unlike
  `SrcFile`), and avoids ceremony associated with context managers (unlike both `SrcFile` and
  `DestFile`).

### 2.4.20241217

- Fixed a bug where a username including capital letters or underscores would result in an error when the
  Kubernetes namespace was chosen.
- Refactored the `mops.config` system to use `thds.core.config`.

## 2.4

- Invocation-derived output AdlsFqns have changed to retain file extensions so they'll be more
  user-friendly when downloaded. This is not backward-incompatible in general, but is an observable
  change in existing behavior.
- New `pure.adls.rdest` `DestFile` creator that builds on top of `invocation_output_fqn` with some "do
  what I mean" behavior. This is in a working state but is not guaranteed to provide maximal
  forward-memoizability (its serialized representations or automatic ADLS location determination could
  change).
- `src_from_dest` no longer forces upload if there was no Runner involved.
- `pipeline-id-mask` in function docstrings will now get applied automatically as long as no other mask
  has been defined. This reduces the boilerplate necessary to use the pipeline id mask concept.
- You can globally register handlers that can modify the
  [pipeline memospace](docs/memoization.adoc#memospace-parts) for a programatically-derived subset of
  functions. See `pure.add_pipeline_memospace_handlers` and the provided default implementation,
  `pure.matching_mask_pipeline_id`, which is meant to allow you to override/mask the pipeline id using
  regexes that `re.match` (not `fullmatch`) the fully qualified module path for your functions, e.g.
  `thds.myapp.thing_a`.
- Fixed a bug where `SrcFile` would get serialized improperly the second time it was serialized within a
  given application, because some of its local-only state was not properly being excluded from the
  serialization.

## 2.3

- `KeyedLocalRunner` provides a memoizing-only interface that acts like a memo-key-selector over top of
  `MemoizingPicklingRunner`. See [Advanced Memoization](docs/advanced_memoization.adoc) for details.

## 2.2

- `invocation_output_fqn` now uses the active storage root (corresponding to the memoization root) by
  default, rather than requiring an argument.
- (Not sure if this version was ever actually released as 2.2...)

### 2.1.20230920

- Enable memoization of functions inside the module named `__main__` when the function is called in the
  same process as the original orchestrator. This enables writing simple one-file scripts that make use
  of memoization alone.

## 2.1

- Unique names for functions from `mops.pure.core.memo.unique_name_for_function` now separates module
  from function name with "--" instead of ":", because the presence of the latter in URIs can cause
  issues for Spark read/writes.

# 2.0

Cleaning up a lot of old cruft. No big fancy new features.

Many renames.

- `mops.remote` was renamed to `mops.pure`.
- `@pure_remote` decorator factory is now `@use_runner`.
- `mops.k8s.image_ref` is now `mops.image`.
- `mops.remote.remote_file` is now `mops.srcdest`.
- `mops.remote.adls_remote_files` is now `mops.pure.adls`.

## 1.8.0

- `MemoizingPickledFunctionRunner` now supports lazy `storage_root` configuration.
- Exceptions are now pickled using `tblib`, so the orchestrator-side stack trace should look a lot more
  meaningful.

## 1.7.0

- `pure_remote` functions can now be called inside other `pure_remote` functions and they will transfer
  control via the runner rather than being called directly. This would technically be a
  backward-incompatible change (although there are no current cases of this being used at Trilliant
  Health), so this behavior must be enabled via a flag on the `pure_remote` call itself. In a 2.0
  release, this behavior will be the default, and a method to disable it will be provided.

### 1.6.3

- Fix bug where `memoize_in` got broken in 1.6.2 and apparently I had no tests on it? Not sure how this
  didn't break downstream applications but apparently it did not.

### 1.6.2

- Allow marking a function as remote-runnable when you're already inside a remote context.

  This is not generally recommended because it would be inefficient for one remote runner to call another
  remote runner and wait for it.

  However, there are cases where `memoize_in` would be able to take advantage of this behavior at no
  efficiency loss, and the technical implementation is quite simple.

### 1.6.1

- Make `kubernetes` an optional dependency, via the `k8s` extra.

## 1.6

- Experimental API for ADLS Src/DestFiles, along with improved stability of serialization (and therefore
  improved memoization of functions using them). I am not yet committing to backward compatiblity for the
  things exported from `_src2` and `_dest2`, , but it is reasonably likely this will serve as the basis
  for `mops 2.0` and the elimination of the current `adls_remote_files` implementation.

## 1.5

Minor features providing bootstrapping defaults for general use across the monorepo.

- Add `pipeline_id_mask` decorator, such that libraries can set a default `pipeline_id` for an exported
  function that provides a known result, and so that applications can choose to override a library's
  `pipeline_id_mask` using the same decorator.
- `k8s_shell` will now accept a callable that returns the container name, so that this can be lazily
  deferred to the time of use.
- Add `std_docker_build_push_develop` helper to create a lazy-docker-image-building default approach to
  go along with the `k8s_shell` interface. This can be plugged in by applications to prevent accidentally
  running without rebuilding. See
  [`mldemo`](https://github.com/TrilliantHealth/ds-monorepo/blob/53d0bb8c33923e847a0ef4dde5632471fb44665e/apps/mldemo/src/mldemo/k8s_choose_image.py#L13)
  for an example of this usage.

### 1.4.1

- Makes SrcFiles deterministically serializable in most cases, and always validates ADLS SrcFiles upon
  creation, even if they're remote. This is done in the service of greater reuse of memoized results.

## 1.4

Big changes to consistency and usability of memoization.

- Note that this release makes changes to AdlsPickleRunner internals as well as standard ADLS locations
  for function invocations and other blobs, so runs using previous versions of `mops` will not be able to
  take advantage of memoization across the upgrade, and Docker images for the remote workers executing
  `mops`-powered functions must be rebuilt. It remains backward-compatible with existing code.

- Upload shared blobs (Paths and Named objects) to content-hash-addressed locations in ADLS, in order to
  simplify data sharing and move toward greater possibility for trivial memoization.

- Calls to a PickleRunner-wrapped function can be configured as using memoized results from a previous
  run, such that identical arguments will result in retrieving those results even if the function has
  been moved or renamed, or a different pipeline id is being used for the rest of the run. This is
  configurable per-function as documented in the README.

- Embed base64-encoded `md5` checksum in serialized Src and DestFiles wherever we have access to that
  information. This will help us move toward more universal memoization, and would also uncover subtle
  bugs caused by files on ADLS being modified by some external process. MD5 is used because this is what
  Azure natively supports, and is acceptable because we are not using this for security purposes, but
  instead to avoid edge cases and improve user experience.

### 1.3.20230302160033

- Added custom Exception `BlobNotFoundError` to capture type hint, SA, container, and path when we are
  unable to fetch a blob from ADLS. We observed errors in Demand Forecast where blobs were missing, but
  it was difficult to understand what was going on since the only context we had were the native Azure
  SDK errors, which contain none of this information.

### 1.3.20230301002409

- Made a limit of `tempfile` name length in `remote.remote_file` of 150 characters.

### 1.3.20230227170917

- `ImageFileRef` makes sure to resolve Path on creation so that the semantics do not change after a later
  `os.chdir`.

### 1.3.20230222215430

- K8s Image Pull Backoff warnings will not die because of nil `last_timestamp` on event object.

### 1.3.20230220012057

- Fix image name inference for `std_find_image_full_tag` and add unit tests.

## 1.3

- Add tooling and CLI for launching arbitrary temporary/orchestrator pods from partial YAML.
- Add `krsync` wrapper to same CLI.

## 1.2

- Support Azure Workload Identity in known namespaces as provisioned by
  [Trilliant Health infrastructure](https://github.com/TrilliantHealth/engineering-infra/blob/main/engineering-stable/datascience/identities.tf#L4).
- `AdlsPickleRunner` now shares an underlying `FileSystemClient` across all parallel threads, leading to
  significant (5-7x) speedup when dealing with large (100+) numbers of parallel threads all trying to
  talk to the same storage account.
- `AdlsPickleRunner` can automatically re-run exceptions, assuming that intentional re-runs on the same
  pipeline id indicate that errors experienced by remote functions were transient. This behavior is
  configurable at the time of constructing the pickle runner, and is turned off by default.
- fix incorrect environment variable name `TRILLML_NO_K8S_LOGS` - is now `MOPS_NO_K8S_LOGS` as documented
  in the [README](src/thds/mops/k8s/README.md).
- Improvements to our handling of K8s API errors when attempting to watch lists of things (e.g. Jobs)
  that may change very rapidly.

## 1.1

- New `ImagePullBackOff` watcher utility available for integration with applications.
- Tiny file-based image-name-sharing abstraction intended for use in local development.
- Fix some odd bugs in `remote.remote_file` where `DestFiles` weren't correctly getting uploaded before
  exit.

# 1.0

Initial re-release as `mops`.

# Ancient History (`trilliant-ml-ops`) versions below

## 30000003.7.0

- Optimistically fetch result or error from ADLS tmp path for each remote function execution even if the
  shell wrapper raises an Exception. This will work because the set of _actual_ failures is a strict
  subset of the set of _apparent_ failures, and actual failures can be reliably detected by the
  non-existence of any result/error payload at the intended path.

## 30000003.6.0

- Support building a shell dynamically based on the function being wrapped.

## 30000003.5.0

- Add new scripting utilities that wrap `docker build` for our applications.

## 30000003.4.0

- Add `inspect-pipenv` `pipenv` environment inspection tool for my own use.

## 30000003.3.0

- Automatically bump open file limits to reduce management load on users.

## 30000003.2.0

- Patch `joblib` batching to 10x performance with thousands of small tasks.
- Use K8s SDK Waiters to reduce load on K8s API by several orders of magnitude.
- Improve locked caching for AdlsPickleRunner.
- Improved logging for Job launch/completion.
- Fix additional issues with pipeline results reuse.

### 30000003.1.2

- Fix reuse of previous results with matching pipeline id.

### 30000003.1.1

- Tolerate empty directories when listing in ADLS.
- Fix logging message.
- Fix export of AdlsDirectory.

## 30000003.1.0

- Cache pipeline root list results at the beginning of a remote pipeline function invocation to reduce
  excess ADLS usage.
- New `tempdir` helper that provides the intended semantics for returning a `pathlib.Path` from a remote
  function.
- New `YieldingMapWithLen` helper to provide serialization of Thunk creation in order to reduce peak
  memory pressure. Something that was useful for Demand Forecast but I suspect will be useful elsewhere
  also.
- Fix automatic namespace selection within PyCharm/VSCode (now correctly uses your username instead of
  `root`).
- Workaround for joblib memory view issue.
- Improvements for Azure credential usage that will hopefully reduce the amount of throttling we get from
  ADLS. The Azure Python SDK is a total disaster, but this is Python and we can fix anything!!

### 30000003.0.1

- Added some K8s toleration and labeling helpers.
- Only request MD5 of remote ADLS file if the local one is below a size threshold; this is mostly a hack
  to increase overall speed.

# 30000003.0.0

Changed stored format for various serialized objects, including pickled paths.

Added ability to have the AdlsPickleRunner do one-time pickling of specific named objects.

Provide a basic `joblib` backend that can use AdlsPickleRunner.

# 30000002.0.0

Changed stored format for ADLS-driven SrcFile and DestFile (specifically, the uploader). This is a
backwards-incompatible change, so Docker images using this library must be rebuilt, and old cached
results will not be able to be loaded.
