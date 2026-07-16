FROM python:3.10-slim
WORKDIR /app
RUN pip install flask requests
COPY . .
CMD ["python", "node.py"]