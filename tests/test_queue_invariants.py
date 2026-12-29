import random

from dataclasses import dataclass
from uuid import UUID, uuid4

import pytest

from common.constants import (
    PENDING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
    JobStatus,
    worker_heartbeat_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    JobAlreadyExistsError,
    JobOwnershipError,
)

from common.worker_registry import (
    WorkerRegistry,
    WorkerLeaseLostError,
)

from common.retry_policy import RetryPolicy

from common.delayed_queue import DelayedRetryQueue

from common.dead_letter_queue import DeadLetterQueue

from common.recovery import JobRecovery


# ==================================================
# Test infrastructure
# ==================================================


@dataclass(frozen=True)
class InvariantSystem:

    queue: TaskQueue

    delayed_queue: DelayedRetryQueue

    dlq: DeadLetterQueue

    registry: WorkerRegistry

    worker_ids: tuple[UUID, UUID]


@pytest.fixture
def invariant_system(redis_db):

    retry_policy = RetryPolicy(
        base_delay_seconds=60,
        max_delay_seconds=60,
        multiplier=2,
    )

    delayed_queue = DelayedRetryQueue(
        redis_db,
        retry_policy=retry_policy,
    )

    queue = TaskQueue(
        redis_db,
        delayed_queue=delayed_queue,
    )

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=120,
    )

    worker_a = uuid4()

    worker_b = uuid4()

    registry.register(worker_a)

    registry.register(worker_b)

    return InvariantSystem(
        queue=queue,
        delayed_queue=delayed_queue,
        dlq=DeadLetterQueue(redis_db),
        registry=registry,
        worker_ids=(
            worker_a,
            worker_b,
        ),
    )


# ==================================================
# Test helpers
# ==================================================


def submit_job(
    system: InvariantSystem,
    *,
    max_attempts: int = 3,
    value: int = 10,
) -> Job:

    return system.queue.enqueue(
        Job(
            type="add",
            data={
                "a": value,
                "b": 20,
            },
            max_attempts=max_attempts,
        )
    )


def claim_expected_job(
    system: InvariantSystem,
    worker_id: UUID,
    expected_job_id: UUID,
) -> Job:

    job = system.queue.claim_job(
        worker_id
    )

    assert job is not None

    assert job.id == expected_job_id

    assert job.status == JobStatus.RUNNING

    assert job.worker_id == worker_id

    assert job.claim_token is not None

    return job


def complete_job(
    system: InvariantSystem,
    job: Job,
    result=30,
) -> Job:

    assert job.worker_id is not None

    assert job.claim_token is not None

    return system.queue.complete_job(
        job_id=job.id,
        worker_id=job.worker_id,
        claim_token=job.claim_token,
        result=result,
    )


def fail_job(
    system: InvariantSystem,
    job: Job,
) -> Job:

    assert job.worker_id is not None

    assert job.claim_token is not None

    return system.queue.fail_job(
        job_id=job.id,
        worker_id=job.worker_id,
        claim_token=job.claim_token,
        error="Invariant test failure",
    )


def make_retry_due(
    redis_db,
    system: InvariantSystem,
    job_id: UUID,
):

    """
    Make an existing delayed retry immediately due.

    Only used with the isolated test Redis instance.
    """

    assert (
        system.delayed_queue.get_retry_at_ms(
            job_id
        )
        is not None
    )

    seconds, microseconds = redis_db.time()

    now_ms = (
        seconds * 1000
        + microseconds // 1000
    )

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job_id): now_ms - 1,
        },
    )


# ==================================================
# Test 1: Duplicate enqueue and FIFO consistency
# ==================================================


def test_duplicate_enqueue_and_fifo_invariant(
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    first_job = submit_job(
        system,
        value=10,
    )

    assert_queue_invariants()

    with pytest.raises(
        JobAlreadyExistsError
    ):

        system.queue.enqueue(
            first_job
        )

    assert_queue_invariants()

    second_job = submit_job(
        system,
        value=15,
    )

    assert_queue_invariants()

    first_claimed_job = claim_expected_job(
        system,
        worker_a,
        first_job.id,
    )

    assert_queue_invariants()

    second_claimed_job = claim_expected_job(
        system,
        worker_b,
        second_job.id,
    )

    assert_queue_invariants()

    assert first_claimed_job.attempts == 1

    assert second_claimed_job.attempts == 1

    complete_job(
        system,
        first_claimed_job,
        result=30,
    )

    complete_job(
        system,
        second_claimed_job,
        result=35,
    )

    assert_queue_invariants()

    assert system.queue.get_stats() == {
        "pending": 0,
        "running": 0,
        "done": 2,
        "failed": 0,
        "total": 2,
    }


# ==================================================
# Test 2: Completed job is terminal
# ==================================================


def test_completed_job_terminal_invariant(
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    submitted_job = submit_job(
        system
    )

    running_job = claim_expected_job(
        system,
        worker_a,
        submitted_job.id,
    )

    assert_queue_invariants()

    completed_job = complete_job(
        system,
        running_job,
    )

    assert completed_job.status == JobStatus.DONE

    assert completed_job.result == 30

    assert_queue_invariants()

    # An already completed job must not
    # be acknowledged a second time.

    with pytest.raises(
        JobOwnershipError
    ):

        complete_job(
            system,
            running_job,
            result=999,
        )

    # It must not transition from DONE
    # to FAILED either.

    with pytest.raises(
        JobOwnershipError
    ):

        fail_job(
            system,
            running_job,
        )

    # No worker should be able to claim it.

    assert (
        system.queue.claim_job(worker_b)
        is None
    )

    unchanged_job = system.queue.get_job(
        submitted_job.id
    )

    assert unchanged_job == completed_job

    assert_queue_invariants()


# ==================================================
# Test 3: Delayed retry promotion consistency
# ==================================================


def test_delayed_promotion_invariant(
    redis_db,
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    submitted_job = submit_job(
        system
    )

    running_job = claim_expected_job(
        system,
        worker_a,
        submitted_job.id,
    )

    delayed_job = fail_job(
        system,
        running_job,
    )

    assert delayed_job.status == JobStatus.PENDING

    assert delayed_job.attempts == 1

    assert_queue_invariants()

    retry_at = (
        system.delayed_queue.get_retry_at_ms(
            submitted_job.id
        )
    )

    assert retry_at is not None

    # The scheduler must not promote a job
    # whose scheduled retry time is in the future.

    assert not (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    assert (
        system.queue.claim_job(worker_b)
        is None
    )

    assert (
        system.delayed_queue.get_retry_at_ms(
            submitted_job.id
        )
        == retry_at
    )

    assert_queue_invariants()

    # Simulate the retry deadline becoming due.

    make_retry_due(
        redis_db,
        system,
        submitted_job.id,
    )

    assert (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    assert_queue_invariants()

    # Repeated promotion must not create
    # a duplicate ready queue entry.

    assert not (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(submitted_job.id)
    ]

    assert_queue_invariants()

    retried_job = claim_expected_job(
        system,
        worker_b,
        submitted_job.id,
    )

    assert retried_job.attempts == 2

    completed_job = complete_job(
        system,
        retried_job,
    )

    assert completed_job.status == JobStatus.DONE

    assert_queue_invariants()


# ==================================================
# Test 4: Retry exhaustion consistency
# ==================================================


def test_retry_budget_exhaustion_invariant(
    redis_db,
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    submitted_job = submit_job(
        system,
        max_attempts=3,
    )

    assert_queue_invariants()

    for attempt in range(1, 4):

        running_job = claim_expected_job(
            system,
            worker_a,
            submitted_job.id,
        )

        assert running_job.attempts == attempt

        assert_queue_invariants()

        transitioned_job = fail_job(
            system,
            running_job,
        )

        assert transitioned_job.attempts == attempt

        assert_queue_invariants()

        if attempt < 3:

            assert (
                transitioned_job.status
                == JobStatus.PENDING
            )

            make_retry_due(
                redis_db,
                system,
                submitted_job.id,
            )

            assert (
                system.delayed_queue.promote_due_job(
                    submitted_job.id
                )
            )

            assert_queue_invariants()

        else:

            assert (
                transitioned_job.status
                == JobStatus.FAILED
            )

            assert redis_db.sismember(
                DEAD_LETTER_QUEUE_KEY,
                str(submitted_job.id),
            )

    assert (
        system.queue.claim_job(worker_b)
        is None
    )

    assert not (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    assert system.queue.get_stats() == {
        "pending": 0,
        "running": 0,
        "done": 0,
        "failed": 1,
        "total": 1,
    }

    assert_queue_invariants()


# ==================================================
# Test 5: Stale claim-token rejection
# ==================================================


def test_stale_claim_token_invariant(
    redis_db,
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, _ = system.worker_ids

    submitted_job = submit_job(
        system
    )

    first_claim = claim_expected_job(
        system,
        worker_a,
        submitted_job.id,
    )

    fail_job(
        system,
        first_claim,
    )

    assert_queue_invariants()

    make_retry_due(
        redis_db,
        system,
        submitted_job.id,
    )

    assert (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    # The SAME worker claims the job again.

    second_claim = claim_expected_job(
        system,
        worker_a,
        submitted_job.id,
    )

    assert second_claim.attempts == 2

    assert (
        first_claim.worker_id
        == second_claim.worker_id
    )

    assert (
        first_claim.claim_token
        != second_claim.claim_token
    )

    assert_queue_invariants()

    # The first execution's token is now stale.

    with pytest.raises(
        JobOwnershipError
    ):

        complete_job(
            system,
            first_claim,
            result=999,
        )

    with pytest.raises(
        JobOwnershipError
    ):

        fail_job(
            system,
            first_claim,
        )

    unchanged_job = system.queue.get_job(
        submitted_job.id
    )

    assert unchanged_job == second_claim

    assert_queue_invariants()

    # Only the current execution can complete it.

    completed_job = complete_job(
        system,
        second_claim,
        result=30,
    )

    assert completed_job.status == JobStatus.DONE

    assert completed_job.result == 30

    assert_queue_invariants()


# ==================================================
# Test 6: Worker failure and recovery consistency
# ==================================================


def test_worker_recovery_invariant(
    redis_db,
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    submitted_job = submit_job(
        system,
        max_attempts=3,
    )

    original_claim = claim_expected_job(
        system,
        worker_a,
        submitted_job.id,
    )

    assert_queue_invariants()

    # Simulate expiry of worker A's heartbeat.

    redis_db.delete(
        worker_heartbeat_key(
            worker_a
        )
    )

    assert (
        system.registry.is_registered_and_dead(
            worker_a
        )
    )

    recovery = JobRecovery(
        redis_db,
        system.registry,
        delayed_queue=system.delayed_queue,
    )

    recovery.recover_worker(
        worker_a
    )

    recovered_job = system.queue.get_job(
        submitted_job.id
    )

    assert recovered_job is not None

    assert recovered_job.status == JobStatus.PENDING

    assert recovered_job.attempts == 1

    assert recovered_job.worker_id is None

    assert recovered_job.claim_token is None

    assert (
        system.registry
        .is_registered_and_dead(worker_a)
        is False
    )

    registered_workers = {
        str(worker_id)
        for worker_id in (
            system.registry.list_registered_workers()
        )
    }

    assert str(worker_a) not in registered_workers

    assert str(worker_b) in registered_workers

    assert_queue_invariants()

    make_retry_due(
        redis_db,
        system,
        submitted_job.id,
    )

    assert (
        system.delayed_queue.promote_due_job(
            submitted_job.id
        )
    )

    recovered_claim = claim_expected_job(
        system,
        worker_b,
        submitted_job.id,
    )

    assert recovered_claim.attempts == 2

    assert (
        recovered_claim.claim_token
        != original_claim.claim_token
    )

    assert_queue_invariants()

    # The expired worker must not be able
    # to acknowledge the recovered execution.

    with pytest.raises(
        (
            WorkerLeaseLostError,
            JobOwnershipError,
        )
    ):

        complete_job(
            system,
            original_claim,
            result=999,
        )

    assert (
        system.queue.get_job(submitted_job.id)
        == recovered_claim
    )

    completed_job = complete_job(
        system,
        recovered_claim,
    )

    assert completed_job.status == JobStatus.DONE

    assert_queue_invariants()


# ==================================================
# Test 7: Redrive history consistency
# ==================================================


def test_redrive_history_invariant(
    redis_db,
    invariant_system,
    assert_queue_invariants,
):

    system = invariant_system

    worker_a, worker_b = (
        system.worker_ids
    )

    source_job = submit_job(
        system,
        max_attempts=1,
    )

    running_job = claim_expected_job(
        system,
        worker_a,
        source_job.id,
    )

    failed_job = fail_job(
        system,
        running_job,
    )

    assert failed_job.status == JobStatus.FAILED

    assert_queue_invariants()

    replacement_id = system.dlq.redrive(
        source_job.id
    )

    assert replacement_id != source_job.id

    replacement_job = system.queue.get_job(
        replacement_id
    )

    assert replacement_job is not None

    assert (
        replacement_job.status
        == JobStatus.PENDING
    )

    assert replacement_job.attempts == 0

    assert replacement_job.data == source_job.data

    assert replacement_job.type == source_job.type

    assert (
        replacement_job.max_attempts
        == source_job.max_attempts
    )

    # Redrive must not mutate the source job.

    assert (
        system.queue.get_job(source_job.id)
        == failed_job
    )

    assert redis_db.hget(
        REDRIVEN_JOBS_KEY,
        str(source_job.id),
    ) == str(replacement_id)

    assert_queue_invariants()

    # Repeated redrive returns the same replacement.

    repeated_id = system.dlq.redrive(
        source_job.id
    )

    assert repeated_id == replacement_id

    assert system.queue.get_stats()["total"] == 2

    assert_queue_invariants()

    replacement_claim = claim_expected_job(
        system,
        worker_b,
        replacement_id,
    )

    completed_job = complete_job(
        system,
        replacement_claim,
    )

    assert completed_job.status == JobStatus.DONE

    assert (
        system.queue.get_job(source_job.id)
        == failed_job
    )

    assert system.queue.get_stats() == {
        "pending": 0,
        "running": 0,
        "done": 1,
        "failed": 1,
        "total": 2,
    }

    assert_queue_invariants()


# ==================================================
# Tests 8-10: Randomized operation sequences
# ==================================================


@pytest.mark.parametrize(
    "seed",
    [
        7,
        42,
        2026,
    ],
)
def test_randomized_queue_invariants(
    redis_db,
    invariant_system,
    assert_queue_invariants,
    seed,
):

    system = invariant_system

    rng = random.Random(seed)

    operation_count = 80

    for step in range(operation_count):

        jobs = assert_queue_invariants()

        # Use creation-time ordering for consistent
        # selection rather than Redis set ordering.

        ordered_jobs = sorted(
            jobs.values(),
            key=lambda job: job.created_at,
        )

        ready_ids = redis_db.lrange(
            PENDING_QUEUE_KEY,
            0,
            -1,
        )

        delayed_ids = set(
            redis_db.zrange(
                DELAYED_QUEUE_KEY,
                0,
                -1,
            )
        )

        dead_letter_ids = set(
            redis_db.smembers(
                DEAD_LETTER_QUEUE_KEY
            )
        )

        running_jobs = [
            job
            for job in ordered_jobs
            if job.status == JobStatus.RUNNING
        ]

        delayed_jobs = [
            job
            for job in ordered_jobs
            if str(job.id) in delayed_ids
        ]

        dead_letter_jobs = [
            job
            for job in ordered_jobs
            if str(job.id) in dead_letter_ids
        ]

        busy_workers = {
            job.worker_id
            for job in running_jobs
        }

        idle_workers = [
            worker_id
            for worker_id in system.worker_ids
            if worker_id not in busy_workers
        ]

        available_operations = [
            "enqueue"
        ]

        if ready_ids and idle_workers:

            available_operations.append(
                "claim"
            )

        if running_jobs:

            available_operations.extend(
                [
                    "complete",
                    "fail",
                ]
            )

        if delayed_jobs:

            available_operations.append(
                "promote"
            )

        if dead_letter_jobs:

            available_operations.append(
                "redrive"
            )

        operation = rng.choice(
            available_operations
        )

        try:

            if operation == "enqueue":

                submit_job(
                    system,
                    max_attempts=rng.randint(
                        1,
                        3,
                    ),
                    value=step,
                )

            elif operation == "claim":

                worker_id = rng.choice(
                    idle_workers
                )

                claim_expected_job(
                    system,
                    worker_id,
                    UUID(ready_ids[0]),
                )

            elif operation == "complete":

                job = rng.choice(
                    running_jobs
                )

                result = (
                    job.data["a"]
                    + job.data["b"]
                )

                complete_job(
                    system,
                    job,
                    result=result,
                )

            elif operation == "fail":

                job = rng.choice(
                    running_jobs
                )

                fail_job(
                    system,
                    job,
                )

            elif operation == "promote":

                job = rng.choice(
                    delayed_jobs
                )

                make_retry_due(
                    redis_db,
                    system,
                    job.id,
                )

                assert (
                    system.delayed_queue.promote_due_job(
                        job.id
                    )
                )

            elif operation == "redrive":

                job = rng.choice(
                    dead_letter_jobs
                )

                system.dlq.redrive(
                    job.id
                )

            # Verify every invariant after
            # each randomly selected operation.

            assert_queue_invariants()

        except Exception as exc:

            raise AssertionError(
                "Randomized invariant test failed. "
                f"Seed: {seed}, "
                f"Step: {step}, "
                f"Operation: {operation}"
            ) from exc

    assert_queue_invariants()