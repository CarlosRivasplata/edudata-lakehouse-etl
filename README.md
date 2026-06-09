# Plataforma de Formación Online “EduData” - Arquitectura Lakehouse

## 1. Objetivo del proyecto
Implementar un flujo de datos **Lakehouse** completo para una plataforma educativa, automatizando la ingesta, limpieza, validación y análisis de matriculaciones diarias.

### Stack Tecnológico
- **Procesamiento**: PySpark 3.5.0
- **Almacenamiento**: Delta Lake 3.2.0 (Bronze, Silver, Gold)
- **Infraestructura**: Docker & Docker Compose
- **Visualización**: [JupyterLab - Ver Dashboard Interactivo](./scripts/Mi_Dashboard.ipynb) 📊

---

## 2. Arquitectura del Pipeline

El flujo de datos sigue el patrón Medallion:

| Capa | Descripción | Formato |
|---|---|---|
| **Bronze** | Datos crudos (Raw) cargados directamente desde CSV. | Delta Lake |
| **Silver** | Datos limpios con reglas de calidad aplicadas y gestión de cuarentena. | Delta Lake |
| **Gold** | Agregación de KPIs de negocio (Ingresos y Alumnos por Curso). | Delta Lake (Partitioned) |

---

## 3. Reglas de Negocio y Calidad (Capa Silver)

Para garantizar la integridad de los datos, se aplican las siguientes reglas:
1. **Validación de Edad**: Alumnos menores de 18 años son enviados a cuarentena.
2. **Validación de Importe**: Matrículas con importe <= 0 son rechazadas.
3. **Deduplicación**: Se identifican duplicados por `id_matricula` y por la combinación de `nombre/curso/fecha` (caso ID 24).
4. **Razones de Rechazo**: Los registros en cuarentena incluyen una columna descriptiva con los motivos del rechazo.

---

## 4. Estructura del Proyecto

```text
.
├── input/                  # Datos de entrada (CSV)
├── scripts/                # Lógica ETL y Visualización
│   ├── bronze_load_matriculas.py
│   ├── bronze_to_silver_matriculas.py
│   ├── silver_to_gold_matriculas.py
│   └── Mi_Dashboard.ipynb  # Ver Dashboard interactivo
├── data/                   # Almacenamiento Delta (generado)
├── docker-compose.yml      # Configuración del entorno
├── EJECUCION.md            # Guía de pasos para despliegue
└── README.md
```

---

## 5. Visualización de Resultados
Puedes ver el resultado final del procesamiento y los KPIs generados directamente en el Dashboard:
👉 **[Abrir Mi_Dashboard.ipynb](./scripts/Mi_Dashboard.ipynb)**

---

## 6. Resultados Esperados
- **Capa Silver**: Filtrado exitoso de registros problemáticos (IDs 4, 12, 23, 24).
- **Capa Gold**: Reporte de ingresos particionado por fecha para máxima eficiencia analítica.
- **Cuarentena**: Trazabilidad completa de registros rechazados con motivos detallados.
