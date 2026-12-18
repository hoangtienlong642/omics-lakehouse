#!/bin/bash
# Entry point for a Spark standalone daemon. SPARK_WORKLOAD selects the role.
# Worker size comes from SPARK_WORKER_CORES / SPARK_WORKER_MEMORY, which the Worker
# reads itself; SPARK_DAEMON_MEMORY sizes the daemon JVM (not the executors).
set -eo pipefail
. /opt/spark/bin/load-spark-env.sh

case "${SPARK_WORKLOAD:-}" in
  master)
    # exec: the JVM becomes PID 1's child-free process, so `docker stop` is a clean SIGTERM.
    # Logs go to stderr via log4j and are collected by `docker logs`.
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
      --host "${SPARK_MASTER_HOST}" \
      --port "${SPARK_MASTER_PORT}" \
      --webui-port "${SPARK_MASTER_WEBUI_PORT:-8080}"
    ;;
  worker)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
      --webui-port "${SPARK_WORKER_WEBUI_PORT:-8081}" \
      "spark://${SPARK_MASTER_HOST}:${SPARK_MASTER_PORT}"
    ;;
  *)
    echo "SPARK_WORKLOAD must be 'master' or 'worker' (got '${SPARK_WORKLOAD:-}')" >&2
    exit 2
    ;;
esac
