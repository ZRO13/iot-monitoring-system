"""


Nota pedagógica: en un sistema productivo esto sería Redis o una tabla en
Postgres compartida entre réplicas (porque el cliente podría hacer polling
contra una réplica distinta a la que creó el job). Aquí usamos un dict en
memoria por simplicidad del proyecto académico, y lo documentamos como
limitación conocida (ver docs/informe.md, sección "Limitaciones y mejoras").
"""
import asyncio
from datetime import datetime, timezone

from shared.models import ProcessingJob, JobStatus


class JobStore:
    def __init__(self):
        self._jobs: dict[str, ProcessingJob] = {}
        self._lock = asyncio.Lock()

    async def create(self, reading_id: str) -> ProcessingJob:
        job = ProcessingJob(reading_id=reading_id, status=JobStatus.QUEUED)
        async with self._lock:
            self._jobs[job.job_id] = job
        return job

    async def get(self, job_id: str) -> ProcessingJob | None:
        async with self._lock:
            return self._jobs.get(job_id)

    async def update_status(
        self, job_id: str, status: JobStatus, result: dict | None = None, error: str | None = None
    ) -> ProcessingJob | None:
        async with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            job.status = status
            job.result = result
            job.error = error
            job.updated_at = datetime.now(timezone.utc)
            return job

    async def list_recent(self, limit: int = 50) -> list[ProcessingJob]:
        async with self._lock:
            jobs = sorted(self._jobs.values(), key=lambda j: j.created_at, reverse=True)
            return jobs[:limit]


job_store = JobStore()
