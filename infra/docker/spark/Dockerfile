FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir PyYAML==6.0.3 kafka-python==3.0.9
COPY --chown=spark:spark infra/docker/hadoop/conf/ /opt/hadoop-conf/
USER spark
WORKDIR /opt/project
