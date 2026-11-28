# One image, three roles. Set ROLE to generator, transform or dashboard.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
# The one dependency ships as a wheel in wheels/, so the build works without access to PyPI.
COPY wheels ./wheels
RUN pip install --no-cache-dir --no-index --find-links=wheels -r requirements.txt
COPY reeferwatch ./reeferwatch
ENV PYTHONUNBUFFERED=1 ROLE=transform RW_DASH_HOST=0.0.0.0
EXPOSE 8765
CMD ["python", "-m", "reeferwatch"]
