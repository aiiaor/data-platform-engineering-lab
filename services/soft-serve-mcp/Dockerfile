FROM ghcr.io/openai/tunnel-client:v0.0.23 AS tunnel
FROM python:3.12-slim
WORKDIR /app
COPY --from=tunnel /usr/bin/tunnel-client /usr/local/bin/tunnel-client
RUN pip install --no-cache-dir uv==0.14.0
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY server.py platform_client.py ./
ENV PATH="/app/.venv/bin:$PATH"
USER 10001:10001
CMD ["tunnel-client", "run", "--mcp.command=command=/app/.venv/bin/mcp run /app/server.py:mcp,channel=main"]
