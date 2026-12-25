# Hafif Python imajı
FROM python:3.12-slim
WORKDIR /app
# Önce gerekli kütüphaneler kurulur
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Producer kodu kopyalanır
COPY producer.py .
ENV PYTHONUNBUFFERED=1
# Kapsayıcı açılınca çalışacak komut
CMD ["python", "producer.py"]
