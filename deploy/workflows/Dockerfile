# Runner for post-storage workflows. Build context: the repository root.
# Keep the version equal to prefect-server in deploy/docker-compose.yml and to pyproject.toml.
FROM prefecthq/prefect:3.9.8-python3.13
COPY sdk/python/pyproject.toml sdk/python/README.md /src/sdk/
COPY sdk/python/src/ /src/sdk/src/
COPY deploy/workflows/pyproject.toml deploy/workflows/requirements.txt /src/workflows/
COPY deploy/workflows/src/ /src/workflows/src/
# One command, so a requirement that conflicts with the pinned Prefect version fails the build.
RUN pip install --no-cache-dir /src/sdk /src/workflows -r /src/workflows/requirements.txt
WORKDIR /workflows
CMD ["python", "-m", "telemetrix_workflows.serve", "flows"]
