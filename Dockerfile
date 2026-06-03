FROM python:3.11

WORKDIR /app
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1
ENV TZ=Asia/Shanghai

RUN pip config set global.index-url https://mirrors.aliyun.com/pypi/simple/ && \
    pip config set install.trusted-host mirrors.aliyun.com

RUN ln -snf /usr/share/zoneinfo/${TZ} /etc/localtime && echo ${TZ} > /etc/timezone

RUN pip install --no-cache-dir "fastapi[standard]"
RUN pip install --no-cache-dir httpx

WORKDIR /app
COPY . .

EXPOSE 8818

CMD ["fastapi", "run", "main.py", "--port", "8818"]
