FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# SUMO ikilisinin ihtiyac duydugu sistem kutuphaneleri (arayuz acilmasa da baglidir).
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /uygulama
COPY requirements.txt .
RUN pip install -r requirements.txt \
    && sumo --version | head -1

COPY simulator.py deney.py ./

CMD ["python", "simulator.py"]
