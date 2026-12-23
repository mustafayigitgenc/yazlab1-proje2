FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /uygulama
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY kural_motoru.py madqn.py karar_servisi.py ./

CMD ["python", "karar_servisi.py"]
