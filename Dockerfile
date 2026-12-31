FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd -r app && mkdir /data && chown app /data
USER app
ENV SYNC_DB_PATH=/data/cursor-sync.db
ENTRYPOINT ["cursor-sync"]
CMD ["run"]
