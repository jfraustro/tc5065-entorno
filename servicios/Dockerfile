# Sistemas simulados, servidor MCP y página de estado: una sola imagen para los tres servicios
FROM python:3.12-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /app
COPY simulados.py mcp_server.py estado.py ./
COPY datos ./datos
