"""Provides an abstraction for launching Docker images on Kubernetes and waiting until they finish."""

import importlib
import os
import threading
import typing as ty
import uuid
from functools import partial

from kubernetes import client

from thds import core
from thds.mops.pure.core import metadata
from thds.mops.pure.core.metadata import EXTRA_METADATA_GENERATOR
from thds.mops.pure.runner.simple_shims import samethread_shim
from thds.termtool.colorize import colorized

from . import config, cost, counts, job_future, logging, narrow, runtime_context
from ._shared import logger
from .auth import api_client, require_service_account, upsert_namespace
from .node_selection import NodeNarrowing, ResourceDefinition
from .retry import k8s_sdk_retry
from .target import K8sTarget, Resolvable, resolve_target

JobTransform = ty.Callable[["client.models.V1Job"], "client.models.V1Job"]
JobProvisioner = ty.Callable[["client.models.V1Job", K8sTarget], None]

JOB_TRANSFORM = core.config.item("mops.k8s.job_transform", default="")
# Dotted import path to a callable that transforms the V1Job before launch.
# Signature: (V1Job) -> V1Job. Used for auth embedding (e.g., Azure Workload Identity).
# If not set, the job is launched without transformation.
# TH users get this configured via east_config.toml to point to thds_std.embed_thds_auth.

JOB_PROVISIONER = core.config.item("mops.k8s.job_provisioner", default="")
# Dotted import path to a callable that creates objects in the cluster that the Job needs, such as a
# role binding for its service account. Signature: (V1Job, K8sTarget) -> None.
# `launch` calls it with the transformed Job after it upserts the namespace and before it creates the
# Job, and not on a dry run, so it is the place for side effects that a transform must not have.


def _identity_transform(v1_job_body: "client.models.V1Job") -> "client.models.V1Job":
    return v1_job_body


def load_configured_job_transform() -> JobTransform:
    """Load the configured job transform function, or return identity transform."""
    import_path = JOB_TRANSFORM()
    if not import_path:
        return _identity_transform

    try:
        module_path, func_name = import_path.rsplit(".", 1)
        module = importlib.import_module(module_path)
        return ty.cast(JobTransform, getattr(module, func_name))
    except (ValueError, ImportError, AttributeError) as e:
        logger.warning(f"Failed to load job transform '{import_path}': {e}")
        return _identity_transform


def _configured_job_provisioner() -> ty.Optional[JobProvisioner]:
    import_path = JOB_PROVISIONER()
    if not import_path:
        return None
    # A path that does not import raises, where the job transform's falls back to no transform: a
    # launch without its provisioner lacks objects it needs in the cluster, and fails later and less
    # clearly.
    module_path, func_name = import_path.rsplit(".", 1)
    return ty.cast(JobProvisioner, getattr(importlib.import_module(module_path), func_name))


LAUNCHED = colorized(fg="white", bg="green")


def sanitize_str(name: str) -> str:
    # you can't have anything other than lowercase alphanumeric characters or dashes.
    # you can't start with a dash. I don't know if you can end with a dash, but i see no point to that.
    return "".join([c if c.isalnum() or c == "-" else "-" for c in name.lower()]).strip("-")


def construct_job_name(user_prefix: str, job_num: str) -> str:
    # we want some consistency here, but also some randomness in case the prefixes don't exist or aren't unique.
    mops_name_part = "-".join([sanitize_str(job_num), str(uuid.uuid4())[:8]])
    if len(mops_name_part) > 63:
        # this should be _unlikely_, because having a job num longer than even 20 digits would be an impossibly large
        # number of jobs. but just in case, we'll truncate it to the last 63 characters.
        mops_name_part = mops_name_part[-63:]  # prefer the most random part, to avoid collisions

    user_prefix = sanitize_str(user_prefix)
    if user_prefix and len(mops_name_part) < 62:
        name = f"{user_prefix[: 63 - 1 - len(mops_name_part)]}-{mops_name_part}"
    else:
        name = mops_name_part
    name = sanitize_str(name)
    assert len(name) <= 63, f"Job name `{name}` is too long ({len(name)}); max length is 63 characters."
    return name


_SIMULTANEOUS_LAUNCHES = threading.BoundedSemaphore(20)
JOB_NAME = core.stack_context.StackContext("job_name", "")


def _create_job(
    target: K8sTarget, body: client.models.V1Job, retried: bool = False
) -> client.models.V1Job:
    """`retried` means an earlier create was sent, and may have created the Job before it failed."""
    with _SIMULTANEOUS_LAUNCHES:
        batch_api = client.BatchV1Api(api_client=api_client(target.kubeconfig_context))
        try:
            return batch_api.create_namespaced_job(namespace=target.namespace, body=body)
        except client.exceptions.ApiException as ex:
            if not (retried and ex.status == 409):
                raise

            job_name = narrow.name_of(body)
            logger.info(f"Job {job_name} already exists after a retried create")
            return batch_api.read_namespaced_job(name=job_name, namespace=target.namespace)


@core.scope.bound
def launch(  # noqa: C901
    container_image: str,
    args: ty.Sequence[str],
    *,
    node_narrowing: ty.Optional[NodeNarrowing] = None,
    container_name: str = "jobcontainer",
    env_vars: ty.Optional[ty.Mapping[str, str]] = None,
    # arguments below are for launching; arguments above are for
    # building.  these should get separated in a future change.
    name_prefix: str = "",
    full_name: str = "",
    dry_run: bool = False,
    suppress_logs: bool = False,
    transform_job: ty.Optional[JobTransform] = None,
    # If None, loads from config (mops.k8s.job_transform). TH users get embed_thds_auth via
    # east_config.toml. OSS users can configure their own or leave empty for no transform.
    service_account_name: str = "",
    namespace: Resolvable = None,
    kubeconfig_context: Resolvable = None,
    # ^ per-launch targeting: a value, a zero-arg callable (e.g. a config item), or None to
    # read the mops config items. Resolved exactly once, below - the job creation, watch,
    # and log threads all inherit the resolved target rather than re-reading ambient config.
) -> core.futures.LazyFuture[bool]:
    """Launch a Kubernetes job.

    Required parameters are the container_image and the arguments to
    that image, just as if you were running this directly with Docker.

    Returns a Future that will resolve to True when the Job completes successfully, or
    raise K8sJobFailedError if the Job fails.

    `name_prefix` is an optional parameter for debugging/developer
    convenience. A generated suffix will be added to it.
    """
    if not container_image:
        raise ValueError("container_image (the fully qualified Docker tag) must not be empty.")

    target = resolve_target(kubeconfig_context, namespace)

    full_name = full_name or JOB_NAME()
    # in certain cases, it may be necessary to set the job name
    # via a StackContext, so we check that here, and prefer it over name_prefix.

    if full_name and name_prefix:
        raise ValueError("You cannot specify both full_name and name_prefix; use one or the other.")

    if not full_name:
        name = construct_job_name(
            "-".join([name_prefix, str(os.getpid())]), counts.to_name(counts.inc(counts.LAUNCH_COUNT))
        )
    else:
        name = full_name

    core.scope.enter(core.log.logger_context(job=name))
    node_narrowing = node_narrowing or dict()

    # TODO move this entire function out to be separately callable
    @k8s_sdk_retry()
    def assemble_base_job() -> client.models.V1Job:
        logger.debug(f"Assembling job named `{name}` on image `{container_image}`")
        logger.debug("Populating job object ...")
        v1_job_body = client.V1Job(api_version="batch/v1", kind="Job")
        logger.debug("Setting object meta ...")
        v1_job_body.metadata = client.V1ObjectMeta(namespace=target.namespace, name=name)

        v1_job_body.status = client.V1JobStatus()
        logger.debug("Creating pod template ...")
        pod_template = client.V1PodTemplate()

        pod_template.template = client.V1PodTemplateSpec(metadata=client.V1ObjectMeta(labels=dict()))
        # we make empty labels just in case a later transformer wants to add some.

        logger.debug("Applying environment variables ...")
        env_list = [
            client.V1EnvVar(name="MOPS_IMAGE_RECURSIVE_REF", value=container_image),
            # by setting these, things will be 'reentrant' if it is necessary to launch jobs within this job.
        ]

        def add_env_var(name: str, value: ty.Any) -> None:
            env_list.append(client.V1EnvVar(name=name, value=str(value)))

        if env_vars is not None:
            for env_name, env_value in env_vars.items():
                add_env_var(env_name, env_value)

        add_env_var(config.k8s_namespace_env_var_key(), target.namespace)
        add_env_var("MOPS_K8S_JOB_NAME", name)
        add_env_var("MOPS_RUNTIME_CONTEXT", runtime_context.PROVIDER)
        if console_run := os.getenv("THDS_MOPS_CONSOLE_RUN_NAME", ""):
            add_env_var("THDS_MOPS_CONSOLE_RUN_NAME", console_run)
            add_env_var(
                "THDS_MOPS_CONSOLE_RUN_OWNER_PID", os.getenv("THDS_MOPS_CONSOLE_RUN_OWNER_PID", "0")
            )
        # so the remote can say where it is running without mops core knowing what a pod is.
        # Pass the extra_metadata_generator config to the remote side via env var.
        # This is needed because east_config.toml is only loaded on the local side
        # (when thds_std is imported). Only set if configured - OSS users won't have this.
        if extra_meta_gen := EXTRA_METADATA_GENERATOR():
            add_env_var("MOPS_METADATA_EXTRA_GENERATOR", extra_meta_gen)
        add_env_var("MOPS_METADATA_LOCAL_INVOKED_BY", metadata.get_invoked_by())

        logger.debug("Creating container definition ...")
        logger.debug("Setting container CPU/RAM requirements ...")
        v1_container_args: dict[str, ty.Any] = dict(
            args=args,
            name=container_name,
            image=container_image,
            env=env_list,
            image_pull_policy="Always",  # default is IfNotPresent, which leads to staleness when reusing a tag.
            # https://kubernetes.io/docs/concepts/containers/images/#updating-images
        )

        assert node_narrowing is not None
        resource_requests: ResourceDefinition = node_narrowing.get("resource_requests", dict())  # type: ignore[pyrefly:bad-assignment]  # legacy
        resource_limits: ResourceDefinition = node_narrowing.get("resource_limits", dict())  # type: ignore[pyrefly:bad-assignment]  # legacy
        if resource_requests or resource_limits:
            v1_container_args["resources"] = client.V1ResourceRequirements(
                requests={k: str(v) for k, v in resource_requests.items()},
                limits={k: str(v) for k, v in resource_limits.items()},
            )
            if resource_requests:
                if cpu_request := resource_requests.get("cpu"):
                    add_env_var(core.cpus.GUARANTEE.envname, cpu_request)
                if memory_request := resource_requests.get("memory"):
                    add_env_var("MOPS_K8S_MEMORY_GUARANTEE", memory_request)
            if resource_limits:
                if cpu_limit := resource_limits.get("cpu"):
                    add_env_var(core.cpus.LIMIT.envname, cpu_limit)
                if memory_limit := resource_limits.get("memory"):
                    add_env_var("MOPS_K8S_MEMORY_LIMIT", memory_limit)

        container = client.V1Container(**v1_container_args)
        logger.debug("Creating podspec definition ...")
        node_affinity = node_narrowing.get("node_affinity")
        pod_template.template.spec = client.V1PodSpec(
            containers=[container],
            restart_policy="Never",
            node_selector=node_narrowing.get("node_selector", dict()),
            affinity=client.V1Affinity(node_affinity=node_affinity) if node_affinity else None,
            tolerations=node_narrowing.get("tolerations", list()),
            service_account_name=service_account_name,
        )

        logger.debug("Creating job definition ...")
        from thds.mops.pure.core.entry.runner_registry import MOPS_EXCEPTION_EXIT_CODE

        v1_job_body.spec = client.V1JobSpec(
            backoff_limit=config.k8s_job_retry_count(),
            completions=1,
            ttl_seconds_after_finished=config.k8s_job_cleanup_ttl_seconds_after_completion(),
            template=pod_template.template,
            pod_failure_policy=client.V1PodFailurePolicy(
                rules=[
                    client.V1PodFailurePolicyRule(
                        action="FailJob",
                        on_exit_codes=client.V1PodFailurePolicyOnExitCodesRequirement(
                            operator="In",
                            values=[MOPS_EXCEPTION_EXIT_CODE],
                        ),
                    ),
                ]
            ),
        )
        logger.debug("Finished creating base job definition ...")
        return cost.add_to(v1_job_body)

    def job_with_all_transforms() -> client.models.V1Job:
        actual_transform = (
            transform_job if transform_job is not None else load_configured_job_transform()
        )
        return actual_transform(assemble_base_job())

    provision_job = _configured_job_provisioner()
    # ^ loaded before a dry run returns, so that a dry run also fails on a path that does not import
    if dry_run:
        job_with_all_transforms()
        logger.info("Dry run assembly successful; not launching...")
        return core.futures.LazyFuture(partial(core.futures.ResolvedFuture, True))

    cost.ensure_started(target)

    @k8s_sdk_retry()
    def prepare_job() -> client.models.V1Job:
        with _SIMULTANEOUS_LAUNCHES:
            upsert_namespace(target.namespace, target.kubeconfig_context)
            # we do the job transform after actually upserting the namespace so that
            # the transform can use the namespace if necessary.
            job = job_with_all_transforms()
            if provision_job:
                provision_job(job, target)
            return job

    body = prepare_job()
    # after the transform, which may choose the ServiceAccount, and the provisioner, which may
    # create it. Outside prepare_job's launch slot, so launches stalled on one ServiceAccount's
    # read cannot hold every slot; a slot is taken only for the read itself.
    if config.check_service_accounts():
        k8s_sdk_retry()(require_service_account)(
            target.namespace,
            narrow.pod_spec(body).service_account_name or "",
            target.kubeconfig_context,
            read_slot=_SIMULTANEOUS_LAUNCHES,
        )
    job = k8s_sdk_retry(lambda _: ((target, body), dict(retried=True)))(_create_job)(target, body)
    logger.info(LAUNCHED(f"Job {name} launched!") + f" on {container_image}")
    return core.futures.make_lazy(_launch_logs_and_create_future)(  # see below for implementation
        narrow.name_of(job),
        num_pods_expected=len(narrow.pod_spec(job).containers),
        namespace=target.namespace,
        kubeconfig_context=target.kubeconfig_context,
        # ^ the resolved target rides along as args (captured now, eagerly) because this
        # future realizes later, on threads where ambient config must not be consulted.
        suppress_logs=suppress_logs,
    )


# this function has to be a top level def because it will sometimes be transferred across process boundaries,
# and Python/pickle in its infinite wisdom does not allow nested functions to be pickled.
# (its params stay pickle-friendly primitives for the same reason.)
def _launch_logs_and_create_future(
    job_name: str,
    *,
    num_pods_expected: int,
    namespace: str,
    kubeconfig_context: str = "",
    suppress_logs: bool,
) -> core.futures.PFuture[bool]:
    if not suppress_logs:
        logging.maybe_start_job_thread(
            job_name, K8sTarget(kubeconfig_context, namespace), num_pods_expected
        )
    return job_future.make_job_completion_future(
        job_name, namespace=namespace, kubeconfig_context=kubeconfig_context
    )


def create_lazy_job_logging_future(
    job_name: str, *, namespace: str = "", kubeconfig_context: str = "", num_pods_expected: int = 1
) -> core.futures.LazyFuture[bool]:
    target = resolve_target(kubeconfig_context or None, namespace or None)
    # ^ resolved eagerly - the LazyFuture realizes later.
    return core.futures.make_lazy(_launch_logs_and_create_future)(
        job_name,
        num_pods_expected=num_pods_expected,
        namespace=target.namespace,
        kubeconfig_context=target.kubeconfig_context,
        suppress_logs=False,
    )


def shim(
    container_image: ty.Union[str, ty.Callable[[], str]],
    disable_remote: ty.Callable[[], bool] = lambda: False,
    **outer_kwargs: ty.Any,
) -> ty.Callable[[ty.Sequence[str]], core.futures.LazyFuture[bool]]:
    """Return a closure that can launch the given configuration and run a mops pure function.

    Now supports callables that return a container image name; the
    goal being to allow applications to perform this lazily on the
    first actual use of the k8s runtime shim. The passed callable will be
    called each time, so if you want it to be called only once, you'll
    need to wrap it yourself.

    Supports an optional callable argument `disable_remote` which when evaluated to True
    causes the mops pure function to be run in a local shell.
    """
    assert "args" not in outer_kwargs, (
        "Passing 'args' as a keyword argument will cause conflicts with the closure."
    )

    if disable_remote():
        return samethread_shim  # type: ignore[pyrefly:bad-return]

    if isinstance(container_image, str):
        get_container_image: ty.Callable[[], str] = lambda: container_image  # noqa: E731
    else:
        get_container_image = container_image

    def launch_container_on_k8s_with_args(
        args: ty.Sequence[str], **inner_kwargs: ty.Any
    ) -> core.futures.LazyFuture[bool]:
        assert "args" not in inner_kwargs
        return launch(
            get_container_image(),
            ["python", "-m", "thds.mops.pure.core.entry.main", *args],
            **{**outer_kwargs, **inner_kwargs},
        )

    return launch_container_on_k8s_with_args
