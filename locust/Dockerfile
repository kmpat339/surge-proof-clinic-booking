# Load generator image: the suite inside the official Locust image, plus boto3 to upload
# results. ./setup.sh loadtest runs it as a one-off ECS task inside the VPC (cloud.sh);
# run.sh uses the plain locustio/locust image when Locust isn't installed locally.
FROM locustio/locust:2.47.0
USER root
RUN pip install --no-cache-dir boto3==1.42.0
COPY --chown=locust:locust . /mnt/locust
USER locust
WORKDIR /mnt/locust
ENTRYPOINT ["/mnt/locust/cloud.sh"]
