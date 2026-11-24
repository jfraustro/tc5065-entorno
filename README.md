# Entorno del curso. Automatización y orquestación de flujos de trabajo

Este repositorio levanta, con un solo comando, todo lo que usarás en el curso:

| Servicio | Para qué | En tu navegador |
|---|---|---|
| **Página de estado** | Revisa que todo funcione y prepara tu n8n | <http://localhost:8080> |
| **n8n** | Construir flujos | <http://localhost:5678> |
| **Sistemas simulados** | El ERP, el CRM, la pasarela de pagos y el modelo de lenguaje de Refacciones del Bajío | <http://localhost:8000/docs> |
| **JupyterLab** | Libretas y tu servicio en Python | <http://localhost:8888> |
| **Tu servicio** | El que construyes en el Lab 3 (semana 6), cuando lo arrancas | <http://localhost:8001/docs> |
| **Prefect** | Orquestar pipelines (módulo 4) | <http://localhost:4200> |
| **Servidor MCP** | Herramientas del caso (módulo 3) | — |

La guía paso a paso, con video, está en el módulo **Primeros pasos** de Canvas. Aquí va lo
esencial.

## Dos maneras de usarlo

- **En tu equipo**, con Docker Desktop: necesitas 8 GB de RAM, 10 GB libres y permisos para
  instalar programas.
- **En GitHub Codespaces**, si tu equipo no cumple con eso o no puedes instalar programas: todo
  corre en la nube y solo usas el navegador.

## Levantarlo en tu equipo

1. **Antes de Docker (solo Windows).** Docker Desktop usa WSL2, la parte de Windows que corre
   programas de Linux. **No necesitas instalar Ubuntu ni ninguna distribución.**
   - Abre el Administrador de tareas → **Rendimiento** → **CPU** y revisa que diga
     «Virtualización: Habilitada». Casi siempre viene así; si dice «Deshabilitada», se activa
     desde el BIOS de tu equipo (busca «Intel VT-x» o «AMD-V» junto con el modelo de tu equipo).
   - Si al instalar o abrir Docker Desktop te dice que falta WSL o la plataforma de máquina
     virtual, abre **PowerShell como administrador** y corre estos dos comandos (el segundo
     solo si Docker lo pide); luego reinicia el equipo:

     ```
     wsl --install --no-distribution
     Enable-WindowsOptionalFeature -Online -FeatureName VirtualMachinePlatform
     ```

     La documentación de Docker lo explica también:
     <https://docs.docker.com/desktop/setup/install/windows-install/>
2. Instala Docker Desktop y ábrelo. Cuando te pida iniciar sesión, puedes elegir uso personal.
   Espera a que su motor aparezca en verde.
3. Clona este repositorio con GitHub Desktop.
4. En GitHub Desktop, elige **Repository → Open in Terminal** (en Windows abre PowerShell; o
   abre una terminal en la carpeta) y escribe:

   ```
   docker compose up -d
   ```

   La primera vez descarga las imágenes (más de 1 GB) y puede tardar; después arranca en
   segundos.
5. Abre <http://localhost:8080>. Verás **Tu n8n** en rojo hasta que crees tu cuenta de n8n con el
   formulario de esa misma página: es lo esperado. El formulario prepara también la llave de API
   y las credenciales de los sistemas simulados, y entonces todo pasa a verde.
6. **Evidencia de la semana 1:** una captura de la página de estado con todo en verde.

La interfaz de n8n está en inglés (por ejemplo, *Execute workflow* o *Import from file...*): el
material del curso te dice qué hace cada botón.

## Levantarlo en Codespaces

En la página de este repositorio en GitHub, elige **Code → Codespaces → Create codespace**. El
entorno se levanta solo y abre la página de estado. Sigue desde el paso 5.

## Lo básico de Docker

```
docker compose ps                 qué está corriendo
docker compose logs -f n8n        ver el registro de un servicio (Ctrl+C para salir)
docker compose restart n8n        reiniciar un servicio
docker compose down               apagar; tus flujos se conservan
docker compose down -v            apagar y BORRAR los datos de n8n y Prefect
```

## ¿Desde dónde llamas?

| Si llamas desde… | usa |
|---|---|
| tu navegador | `localhost` y el puerto de la tabla de arriba |
| un nodo de n8n, una libreta o tu servicio en Python | el nombre del servicio: `http://erp:8000`, `http://n8n:5678`, `http://prefect:4200`, `http://mcp:8100` |

## Si un puerto ya está ocupado

Si otro programa ya usa uno de los puertos, crea en esta carpeta un archivo llamado `.env` con
el puerto que quieras usar en su lugar, por ejemplo:

```
PUERTO_N8N=5679
```

Las variables son `PUERTO_N8N`, `PUERTO_PREFECT`, `PUERTO_SIMULADOS`, `PUERTO_MCP`,
`PUERTO_JUPYTER`, `PUERTO_SERVICIO` y `PUERTO_ESTADO`. Después, `docker compose up -d` otra vez.

## Dónde va tu trabajo

- `trabajo/`: tus libretas y archivos. JupyterLab abre la carpeta de todo el entorno (con `trabajo/` y
  `equipo/` adentro): guarda ahí lo tuyo y no cambies `compose.yaml` ni las carpetas `servicios/` y
  `workspace/`.
- `equipo/`: aquí clonas el repositorio de tu equipo (semana 2).

Ninguna de las dos se sube a este repositorio.

---

Refacciones del Bajío es una empresa ficticia. Las llaves y contraseñas de los sistemas
simulados son de práctica y solo funcionan dentro de este entorno.
