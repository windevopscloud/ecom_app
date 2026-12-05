# One Dockerfile for every service. Build from the repo root:
#   docker build -f docker/Dockerfile --build-arg SERVICE=catalog -t <registry>/ecom-catalog:<tag> .
FROM public.ecr.aws/docker/library/python:3.12-slim

ARG SERVICE
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY libs/ecom_common /tmp/ecom_common
COPY services/${SERVICE}/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt /tmp/ecom_common && rm -rf /tmp/ecom_common /tmp/requirements.txt

COPY services/${SERVICE}/app /srv/app

# RDS CA bundle, so Postgres connections can use sslmode=verify-full (build needs internet access)
RUN python -c "import urllib.request as u; u.urlretrieve('https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem', '/etc/ssl/rds-global-bundle.pem')" \
    && chmod 644 /etc/ssl/rds-global-bundle.pem

RUN useradd --system --uid 10001 --no-create-home app
USER 10001

EXPOSE 8080
# access lines are not written: the Istio ingress gateway already logs every request as JSON
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
