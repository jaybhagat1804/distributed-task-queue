import time

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Barrier, Lock, local
from typing import TypeVar
from uuid import UUID, uuid4

import pytest

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
    JobStatus,
    worker_heartbeat_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    ClaimContentionError,
    JobAlreadyExistsError,
    JobOwnershipError,
)

from common.worker_registry import WorkerRegistry

from common.retry_policy import RetryPolicy

from common.delayed_queue import DelayedRetryQueue

from common.dead_letter_queue import DeadLetterQueue

from common.recovery import JobRecovery


# ==================================================
# Test configuration
# ==================================================


CONCURRENT_PARTICIPANTS = 8

BARRIER_TIMEOUT_SECONDS = 10

FUTURE_TIMEOUT_SECONDS = 60

T = TypeVar("T")


# ==================================================
# Test infrastructure
# ==================================================


@dataclass(frozen=True)
class RaceSystem:

    queue: TaskQueue

    delayed_queue: DelayedRetryQueue

    dlq: DeadLetterQueue

    registry: WorkerRegistry


@pytest.fixture
def race_system(redis_db):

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

    return RaceSystem(
        queue=queue,
        delayed_queue=delayed_queue,
        dlq=DeadLetterQueue(redis_db),
        registry=registry,
    )


# ==================================================
# Concurrent execution helper
# ==================================================


def run_concurrently(
    operation: Callable[[int], T],
    participants: int = CONCURRENT_PARTICIPANTS,
) -> list[T]:

    """
    Release multiple threads together and
    collect their results.
    """

    barrier = Barrier(participants)

    def synchronized_operation(
        participant: int,
    ) -> T:

        barrier.wait(
            timeout=BARRIER_TIMEOUT_SECONDS
        )

        return operation(
            participant
        )

    with ThreadPoolExecutor(
        max_workers=participants
    ) as executor:

        futures = [
            executor.submit(
                synchronized_operation,
                participant,
            )
            for participant in range(participants)
        ]

        return [
            future.result(
                timeout=FUTURE_TIMEOUT_SECONDS
            )
            for future in futures
        ]


# ==================================================
# Queue helpers
# ==================================================


def register_workers(
    system: RaceSystem,
    count: int,
) -> list[UUID]:

    workers = []

    for _ in range(count):

        worker_id = uuid4()

        system.registry.register(
            worker_id
        )

        workers.append(worker_id)

    return workers


def submit_job(
    system: RaceSystem,
    *,
    value: int = 10,
    max_attempts: int = 3,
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
    system: RaceSystem,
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
    system: RaceSystem,
    job: Job,
    result,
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
    system: RaceSystem,
    job: Job,
) -> Job:

    assert job.worker_id is not None

    assert job.claim_token is not None

    return system.queue.fail_job(
        job_id=job.id,
        worker_id=job.worker_id,
        claim_token=job.claim_token,
        error="Concurrent execution failure",
    )


def make_retry_due(
    redis_db,
    system: RaceSystem,
    job_id: UUID,
):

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
# Test 1: Concurrent duplicate enqueue
# ==================================================


def test_concurrent_duplicate_enqueue(
    redis_db,
    race_system,
    assert_queue_invariants,
):

    system = race_system

    job = Job(
        type="add",
        data={
            "a": 10,
            "b": 20,
        },
        max_attempts=3,
    )

    def enqueue_job(
        participant: int,
    ) -> Job | None:

        try:

            return system.queue.enqueue(
                job
            )

        except JobAlreadyExistsError:

            return None

    results = run_concurrently(
        enqueue_job
    )

    accepted_jobs = [
        result
        for result in results
        if result is not None
    ]

    rejected_count = sum(
        result is None
        for result in results
    )

    assert len(accepted_jobs) == 1

    assert rejected_count == (
        CONCURRENT_PARTICIPANTS - 1
    )

    assert accepted_jobs[0].id == job.id

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(job.id)
    ]

    assert system.queue.get_stats() == {
        "pending": 1,
        "running": 0,
        "done": 0,
        "failed": 0,
        "total": 1,
    }

    assert_queue_invariants()


# ==================================================
# Test 2: Multiple workers claim the same job
# ==================================================


def test_concurrent_single_job_claim(
    redis_db,
    race_system,
    assert_queue_invariants,
    monkeypatch,
):

    system = race_system

    workers = register_workers(
        system,
        CONCURRENT_PARTICIPANTS,
    )

    submitted_job = submit_job(
        system
    )

    # Force all workers to observe the same
    # pending queue head before attempting
    # the atomic claim operation.

    head_barrier = Barrier(
        CONCURRENT_PARTICIPANTS
    )

    thread_state = local()

    observations_lock = Lock()

    observed_heads = []

    original_lindex = redis_db.lindex

    def synchronized_lindex(
        name,
        index,
    ):

        value = original_lindex(
            name,
            index,
        )

        if (
            name == PENDING_QUEUE_KEY
            and index == 0
            and not getattr(
                thread_state,
                "head_observed",
                False,
            )
        ):

            thread_state.head_observed = True

            with observations_lock:

                observed_heads.append(
                    value
                )

            head_barrier.wait(
                timeout=BARRIER_TIMEOUT_SECONDS
            )

        return value

    monkeypatch.setattr(
        redis_db,
        "lindex",
        synchronized_lindex,
    )

    def claim_job(
        participant: int,
    ) -> Job | None:

        worker_id = workers[participant]

        try:

            return system.queue.claim_job(
                worker_id
            )

        except ClaimContentionError:

            return None

    results = run_concurrently(
        claim_job
    )

    # Confirm that every competitor observed
    # the exact same pending queue head.

    assert observed_heads == [
        str(submitted_job.id)
    ] * CONCURRENT_PARTICIPANTS

    successful_claims = [
        result
        for result in results
        if result is not None
    ]

    assert len(successful_claims) == 1

    claimed_job = successful_claims[0]

    assert claimed_job.id == submitted_job.id

    assert claimed_job.attempts == 1

    assert claimed_job.status == JobStatus.RUNNING

    assert claimed_job.worker_id in workers

    assert claimed_job.claim_token is not None

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.lrange(
        PROCESSING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(submitted_job.id)
    ]

    assert_queue_invariants()

    completed_job = complete_job(
        system,
        claimed_job,
        result=30,
    )

    assert completed_job.status == JobStatus.DONE

    assert_queue_invariants()


# ==================================================
# Test 3: Concurrent batch processing
# ==================================================


def test_concurrent_batch_processing(
    redis_db,
    race_system,
    assert_queue_invariants,
):

    system = race_system

    worker_count = 4

    job_count = 40

    workers = register_workers(
        system,
        worker_count,
    )

    submitted_jobs = [
        submit_job(
            system,
            value=index,
        )
        for index in range(job_count)
    ]

    expected_results = {
        job.id: job.data["a"] + job.data["b"]
        for job in submitted_jobs
    }

    assert_queue_invariants()

    def process_jobs(
        participant: int,
    ) -> list[UUID]:

        worker_id = workers[participant]

        completed_ids = []

        deadline = (
            time.monotonic()
            + 30
        )

        while True:

            if time.monotonic() >= deadline:

                raise TimeoutError(
                    "Concurrent worker did not finish."
                )

            try:

                job = system.queue.claim_job(
                    worker_id
                )

            except ClaimContentionError:

                time.sleep(0.001)

                continue

            if job is None:

                # Distinguish an empty queue
                # from a transient unsuccessful claim.

                if redis_db.llen(
                    PENDING_QUEUE_KEY
                ) == 0:

                    break

                time.sleep(0.001)

                continue

            assert job.status == JobStatus.RUNNING

            assert job.worker_id == worker_id

            assert job.claim_token is not None

            assert job.attempts == 1

            result = (
                job.data["a"]
                + job.data["b"]
            )

            completed_job = complete_job(
                system,
                job,
                result=result,
            )

            assert (
                completed_job.status
                == JobStatus.DONE
            )

            completed_ids.append(
                completed_job.id
            )

        return completed_ids

    results = run_concurrently(
        process_jobs,
        participants=worker_count,
    )

    completed_ids = [
        job_id
        for worker_results in results
        for job_id in worker_results
    ]

    assert len(completed_ids) == job_count

    assert len(set(completed_ids)) == job_count

    assert set(completed_ids) == set(
        expected_results.keys()
    )

    for job_id, expected_result in (
        expected_results.items()
    ):

        job = system.queue.get_job(
            job_id
        )

        assert job is not None

        assert job.status == JobStatus.DONE

        assert job.attempts == 1

        assert job.result == expected_result

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert system.queue.get_stats() == {
        "pending": 0,
        "running": 0,
        "done": job_count,
        "failed": 0,
        "total": job_count,
    }

    assert_queue_invariants()


# ==================================================
# Test 4: Concurrent completion acknowledgements
# ==================================================


def test_concurrent_completion_acknowledgements(
    redis_db,
    race_system,
    assert_queue_invariants,
):

    system = race_system

    worker_id = register_workers(
        system,
        count=1,
    )[0]

    submitted_job = submit_job(
        system
    )

    running_job = claim_expected_job(
        system,
        worker_id,
        submitted_job.id,
    )

    assert_queue_invariants()

    def acknowledge_completion(
        participant: int,
    ) -> Job | None:

        try:

            return complete_job(
                system,
                running_job,
                result=100 + participant,
            )

        except JobOwnershipError:

            return None

    results = run_concurrently(
        acknowledge_completion
    )

    successful_completions = [
        result
        for result in results
        if result is not None
    ]

    assert len(successful_completions) == 1

    winner = successful_completions[0]

    assert winner.status == JobStatus.DONE

    final_job = system.queue.get_job(
        submitted_job.id
    )

    assert final_job == winner

    assert final_job.result in range(
        100,
        100 + CONCURRENT_PARTICIPANTS,
    )

    assert final_job.attempts == 1

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert_queue_invariants()


# ==================================================
# Tests 5-6: Completion versus failure race
# ==================================================


@pytest.mark.parametrize(
    "max_attempts",
    [
        1,
        3,
    ],
)
def test_concurrent_complete_vs_fail(
    redis_db,
    race_system,
    assert_queue_invariants,
    max_attempts,
):

    system = race_system

    worker_id = register_workers(
        system,
        count=1,
    )[0]

    submitted_job = submit_job(
        system,
        max_attempts=max_attempts,
    )

    running_job = claim_expected_job(
        system,
        worker_id,
        submitted_job.id,
    )

    assert_queue_invariants()

    def competing_acknowledgement(
        participant: int,
    ) -> Job | None:

        try:

            if participant == 0:

                return complete_job(
                    system,
                    running_job,
                    result=30,
                )

            return fail_job(
                system,
                running_job,
            )

        except JobOwnershipError:

            return None

    results = run_concurrently(
        competing_acknowledgement,
        participants=2,
    )

    successful_transitions = [
        result
        for result in results
        if result is not None
    ]

    assert len(successful_transitions) == 1

    final_job = system.queue.get_job(
        submitted_job.id
    )

    assert final_job is not None

    assert final_job == (
        successful_transitions[0]
    )

    assert final_job.attempts == 1

    if results[0] is not None:

        # Completion won the race.

        assert final_job.status == JobStatus.DONE

        assert final_job.result == 30

        assert final_job.error is None

    elif max_attempts == 1:

        # Failure won and exhausted the retry budget.

        assert final_job.status == JobStatus.FAILED

        assert redis_db.sismember(
            DEAD_LETTER_QUEUE_KEY,
            str(submitted_job.id),
        )

    else:

        # Failure won and scheduled a retry.

        assert final_job.status == JobStatus.PENDING

        assert (
            system.delayed_queue.get_retry_at_ms(
                submitted_job.id
            )
            is not None
        )

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert_queue_invariants()


# ==================================================
# Test 7: Concurrent delayed-job promotion
# ==================================================


def test_concurrent_delayed_job_promotion(
    redis_db,
    race_system,
    assert_queue_invariants,
):

    system = race_system

    worker_id = register_workers(
        system,
        count=1,
    )[0]

    submitted_job = submit_job(
        system,
        max_attempts=3,
    )

    running_job = claim_expected_job(
        system,
        worker_id,
        submitted_job.id,
    )

    delayed_job = fail_job(
        system,
        running_job,
    )

    assert delayed_job.status == JobStatus.PENDING

    assert_queue_invariants()

    make_retry_due(
        redis_db,
        system,
        submitted_job.id,
    )

    def promote_job(
        participant: int,
    ) -> bool:

        return (
            system.delayed_queue.promote_due_job(
                submitted_job.id
            )
        )

    results = run_concurrently(
        promote_job
    )

    assert results.count(True) == 1

    assert results.count(False) == (
        CONCURRENT_PARTICIPANTS - 1
    )

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(submitted_job.id)
    ]

    assert redis_db.zcard(
        DELAYED_QUEUE_KEY
    ) == 0

    promoted_job = system.queue.get_job(
        submitted_job.id
    )

    assert promoted_job is not None

    assert promoted_job.status == JobStatus.PENDING

    assert promoted_job.attempts == 1

    assert_queue_invariants()


# ==================================================
# Tests 8-9: Concurrent worker recovery
# ==================================================


@pytest.mark.parametrize(
    "max_attempts",
    [
        1,
        3,
    ],
)
def test_concurrent_worker_recovery(
    redis_db,
    race_system,
    assert_queue_invariants,
    max_attempts,
):

    system = race_system

    worker_id = register_workers(
        system,
        count=1,
    )[0]

    submitted_job = submit_job(
        system,
        max_attempts=max_attempts,
    )

    running_job = claim_expected_job(
        system,
        worker_id,
        submitted_job.id,
    )

    assert running_job.attempts == 1

    assert_queue_invariants()

    # Simulate worker heartbeat expiry.

    redis_db.delete(
        worker_heartbeat_key(
            worker_id
        )
    )

    assert (
        system.registry.is_registered_and_dead(
            worker_id
        )
    )

    # Each participant has its own JobRecovery
    # instance, representing an independent reaper.

    recoveries = [
        JobRecovery(
            redis_db,
            system.registry,
            delayed_queue=system.delayed_queue,
        )
        for _ in range(CONCURRENT_PARTICIPANTS)
    ]

    def recover_worker(
        participant: int,
    ):

        return recoveries[
            participant
        ].recover_worker(
            worker_id
        )

    run_concurrently(
        recover_worker
    )

    recovered_job = system.queue.get_job(
        submitted_job.id
    )

    assert recovered_job is not None

    assert recovered_job.attempts == 1

    assert recovered_job.worker_id is None

    assert recovered_job.claim_token is None

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert worker_id not in (
        system.registry.list_registered_workers()
    )

    if max_attempts == 1:

        assert recovered_job.status == JobStatus.FAILED

        assert redis_db.scard(
            DEAD_LETTER_QUEUE_KEY
        ) == 1

        assert redis_db.zcard(
            DELAYED_QUEUE_KEY
        ) == 0

    else:

        assert recovered_job.status == JobStatus.PENDING

        assert redis_db.zcard(
            DELAYED_QUEUE_KEY
        ) == 1

        assert redis_db.scard(
            DEAD_LETTER_QUEUE_KEY
        ) == 0

        assert (
            system.delayed_queue.get_retry_at_ms(
                submitted_job.id
            )
            is not None
        )

    assert_queue_invariants()

    # Repeated recovery must not change
    # an already recovered job.

    recovery = JobRecovery(
        redis_db,
        system.registry,
        delayed_queue=system.delayed_queue,
    )

    recovery.recover_worker(
        worker_id
    )

    unchanged_job = system.queue.get_job(
        submitted_job.id
    )

    assert unchanged_job == recovered_job

    assert_queue_invariants()


# ==================================================
# Test 10: Concurrent DLQ redrive
# ==================================================


def test_concurrent_dlq_redrive(
    redis_db,
    race_system,
    assert_queue_invariants,
):

    system = race_system

    worker_id = register_workers(
        system,
        count=1,
    )[0]

    submitted_job = submit_job(
        system,
        max_attempts=1,
    )

    running_job = claim_expected_job(
        system,
        worker_id,
        submitted_job.id,
    )

    failed_job = fail_job(
        system,
        running_job,
    )

    assert failed_job.status == JobStatus.FAILED

    assert_queue_invariants()

    def redrive_job(
        participant: int,
    ) -> UUID:

        return system.dlq.redrive(
            submitted_job.id
        )

    replacement_ids = run_concurrently(
        redrive_job
    )

    # Every request must return the same
    # replacement UUID.

    assert len(replacement_ids) == (
        CONCURRENT_PARTICIPANTS
    )

    assert len(set(replacement_ids)) == 1

    replacement_id = replacement_ids[0]

    assert replacement_id != submitted_job.id

    replacement_job = system.queue.get_job(
        replacement_id
    )

    assert replacement_job is not None

    assert (
        replacement_job.status
        == JobStatus.PENDING
    )

    assert replacement_job.attempts == 0

    assert replacement_job.data == failed_job.data

    assert replacement_job.type == failed_job.type

    assert (
        system.queue.get_job(submitted_job.id)
        == failed_job
    )

    assert redis_db.hlen(
        REDRIVEN_JOBS_KEY
    ) == 1

    assert redis_db.hget(
        REDRIVEN_JOBS_KEY,
        str(submitted_job.id),
    ) == str(replacement_id)

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(replacement_id)
    ]

    assert redis_db.scard(
        DEAD_LETTER_QUEUE_KEY
    ) == 0

    assert system.queue.get_stats() == {
        "pending": 1,
        "running": 0,
        "done": 0,
        "failed": 1,
        "total": 2,
    }

    assert_queue_invariants()