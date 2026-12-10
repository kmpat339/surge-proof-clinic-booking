# Prometheus with the project's scrape config baked in. Data lives in the task and is
# lost on redeploy; results are exported per run instead.
FROM prom/prometheus:v3.5.0
COPY prometheus.yml /etc/prometheus/prometheus.yml
CMD ["--config.file=/etc/prometheus/prometheus.yml", \
     "--storage.tsdb.path=/prometheus", \
     "--storage.tsdb.retention.time=2d", \
     "--web.enable-lifecycle"]
