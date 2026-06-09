# Guía de Ejecución - EduData Lakehouse

Este documento detalla los pasos para poner en marcha el entorno y ejecutar el pipeline de datos.

## 1. Prerrequisitos
- Docker Desktop instalado.

## 2. Puesta en Marcha del Entorno
Levanta el contenedor de Spark/Jupyter y espera a que la instalación de dependencias finalice (aprox. 30 segundos).
```bash
docker-compose down && docker-compose up -d
```

## 3. Ejecución del Pipeline (Modo Terminal)

Ejecuta los scripts en orden secuencial:

### Paso 1: Carga Bronze (Ingesta Raw)
```bash
docker exec -it spark-edudata /opt/conda/bin/python3 /opt/scripts/bronze_load_matriculas.py
```

### Paso 2: Procesamiento Silver (Calidad y Cuarentena)
```bash
docker exec -it spark-edudata /opt/conda/bin/python3 /opt/scripts/bronze_to_silver_matriculas.py
```

### Paso 3: Agregación Gold (KPIs de Negocio)
```bash
docker exec -it spark-edudata /opt/conda/bin/python3 /opt/scripts/silver_to_gold_matriculas.py
```

## 4. Visualización y Dashboard (Modo Jupyter)

1. Accede a: [http://localhost:8889](http://localhost:8889).
2. Abre la carpeta `scripts/` y selecciona el archivo **`Mi_Dashboard.ipynb`**.
3. Ejecuta las celdas para visualizar las tablas por capas y los gráficos de ingresos.

---
**Nota sobre persistencia:** Los datos se almacenan en la carpeta local `data/`. Delta Lake permite el historial de versiones (Time Travel) en cada tabla generada.
