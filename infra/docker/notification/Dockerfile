FROM python:3.12-slim

WORKDIR /opt/project
COPY infra/docker/notification/requirements.txt /tmp/notification-requirements.txt
RUN pip install --no-cache-dir -r /tmp/notification-requirements.txt
CMD ["python", "-m", "src.notifications.service"]

