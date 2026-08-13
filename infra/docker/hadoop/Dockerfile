FROM apache/hadoop:3.4.2-lean

USER root
RUN mkdir -p /data/hdfs/namenode /data/hdfs/datanode \
    && chown -R hadoop:hadoop /data/hdfs
COPY --chown=hadoop:hadoop infra/docker/hadoop/conf/ /opt/hadoop/etc/hadoop/
COPY --chmod=755 --chown=hadoop:hadoop infra/docker/hadoop/start-hdfs.sh /opt/hadoop-start.sh
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
USER hadoop
