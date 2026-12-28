FROM python:3.12-slim

WORKDIR /app

# Install uv.
RUN pip install uv

# Copy the files uv needs to install dependencies.
COPY services/pipeline-platform-api/pyproject.toml \
     services/pipeline-platform-api/uv.lock \
     ./

RUN uv sync --locked --no-dev --no-install-project

# Copy the FastAPI code.
COPY services/pipeline-platform-api/src ./src

COPY data-pipelines/dags/pipeline_lib /app/dags/pipeline_lib

# Tell Python where to find the API package and pipeline_lib.
ENV PYTHONPATH=/app/src:/app/dags

CMD ["/app/.venv/bin/uvicorn", "pipeline_platform_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
