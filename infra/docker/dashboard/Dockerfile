FROM python:3.12-slim

WORKDIR /opt/project
COPY dashboards/requirements.txt /tmp/dashboard-requirements.txt
RUN pip install --no-cache-dir -r /tmp/dashboard-requirements.txt
CMD ["streamlit", "run", "dashboards/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
