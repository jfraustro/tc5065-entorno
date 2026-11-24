# Contenedor workspace: libretas, servicio y pipelines del alumno (mapa §3.2).
# Se construye sobre la imagen del servidor de Prefect para compartir sus capas y su versión.
FROM prefecthq/prefect:3.8.8-python3.12
RUN pip install --no-cache-dir \
    jupyterlab==4.6.4 httpx==0.28.1 tenacity==9.2.1 pydantic==2.14.0 pytest==9.1.1 \
    fastapi==0.143.0 "uvicorn[standard]==0.54.0" faker==40.43.0
# Sin la ventana de «noticias de Jupyter», que pregunta en inglés al abrir JupyterLab
RUN jupyter labextension disable "@jupyterlab/apputils-extension:announcements"
ENV HOME=/tmp/inicio
WORKDIR /entorno/trabajo
