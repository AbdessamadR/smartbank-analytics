
FROM smartbank-spark-delta:4.2.0-4.4.1

USER root

RUN apt-get update && apt-get install -y python3.10-venv \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN python3 -m venv /opt/streamlit-venv

RUN /opt/streamlit-venv/bin/pip install --no-cache-dir --upgrade pip

RUN /opt/streamlit-venv/bin/pip install --no-cache-dir \
    streamlit \
    pandas \
    plotly

ENV PATH="/opt/streamlit-venv/bin:${PATH}"

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
