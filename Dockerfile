FROM python:latest
WORKDIR /data
#COPY main.py ./
COPY requirements.txt ./
#COPY .env ./
RUN /usr/local/bin/python -m pip install --upgrade pip
RUN pip install -r requirements.txt

CMD [ "python3", "./main.py"]

