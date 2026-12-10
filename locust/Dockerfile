# Load generator image: the suite inside the official Locust image. Used by run.sh when
# Locust isn't installed locally, and by the in-region load generator on EC2.
FROM locustio/locust:2.47.0
COPY --chown=locust:locust . /mnt/locust
WORKDIR /mnt/locust
ENTRYPOINT ["locust", "-f", "/mnt/locust/locustfile.py"]
