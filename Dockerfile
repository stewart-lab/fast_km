## base image with Debian + Python 3.12
FROM python:3.12

## install apptainer and prerequisites
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl gnupg uidmap \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://github.com/apptainer/apptainer/releases/download/v1.5.0-rc.2/apptainer_1.5.0.rc.2-trixie+_amd64.deb -o /tmp/apptainer.deb \
    && apt-get update \
    && apt-get install -y /tmp/apptainer.deb \
    && rm /tmp/apptainer.deb

## copy Python library requirements file into Docker image
COPY requirements.txt /app/requirements.txt

## set working directory
WORKDIR /app

## install python package requirements
RUN pip install --upgrade pip
RUN pip install -q -r requirements.txt

# install sqlite3, mostly for debugging
RUN apt-get update && apt-get install -y sqlite3

## copy source code into Docker image.
## this is done last to take advantage of Docker layer caching
## so that we don't have to reinstall packages if only source code changes.
COPY src /app/src
COPY app.py /app/app.py
COPY scripts /app/scripts

## run the app on running the container
ENTRYPOINT ["python", "-u", "app.py"]