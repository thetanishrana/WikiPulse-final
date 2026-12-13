FROM python:3.11.12-slim
RUN useradd --create-home --uid 1000 app
ENV PIP_ROOT_USER_ACTION=ignore
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY common/ common/
COPY ingest/ ingest/
USER app
# config.yaml is mounted at runtime (see docker-compose.yml); data/ is a bind mount that uid 1000 must be able to write.
