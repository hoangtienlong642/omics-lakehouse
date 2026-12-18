# Superset 6.1.0 (Task 17) + the drivers this project needs: Postgres for Superset's own metadata,
# Trino for the Gold marts. Installed into the image's venv with uv (as the image itself does).
FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary==2.9.13 "trino[sqlalchemy]==0.340.0"
USER superset
