# Pipeline ETL con API Real, PySpark y Delta Lake (Databricks)

Pipeline de ingeniería de datos bajo **Arquitectura Medallón** ejecutado en **Databricks**, consumiendo tipos de cambio financieros reales desde la API REST pública de Frankfurter (`api.frankfurter.app`) y procesando capas **Bronze $\rightarrow$ Silver $\rightarrow$ Gold** con **PySpark** y **Delta Lake**.

---

## Arquitectura Medallón

```text
[API REST Frankfurter] (Tipos de cambio diarios 2025: USD -> EUR, GBP, JPY, BRL, MXN)
         │
         ▼  requests + timeout + raise_for_status()
[BRONZE: bronze_tipos_cambio] (1,280 filas crudas + _ingested_at + _source en Delta Lake)
         │
         ▼  PySpark: to_date(), cast(decimal(12,4)), upper(trim()), dropDuplicates()
[SILVER: silver_tipos_cambio] (Datos tipados, validados y sin duplicados)
         │
         ▼  PySpark: groupBy().agg() + Window.partitionBy().lag() + broadcast() Join
[GOLD: gold_resumen_mensual_divisas] (Métricas mensuales, variación MoM % y catálogo de monedas)
```

---

## Técnicas de Ingeniería Aplicadas

1. **Capa Bronze (Ingesta Resiliente e Inmutable):**
   * Consumo de API REST con `requests` (`timeout=15` y `raise_for_status()`).
   * Aplanado de JSON anidado a DataFrame distribuido de PySpark.
   * Columnas de auditoría técnica (`_ingested_at`, `_source`) persistidas en formato **Delta Lake** (`.saveAsTable()`), garantizando transacciones ACID y Time Travel.
2. **Capa Silver (Calidad y Tipado Estricto):**
   * Conversión de fechas (`DateType`) y montos (`decimal(12,4)`).
   * Normalización de strings con `upper(trim())`, filtrado de valores válidos (`> 0`) y deduplicación por clave de negocio (`fecha`, `moneda_base`, `moneda_destino`).
3. **Capa Gold (Modelado Analítico y Optimización):**
   * Agregaciones mensuales (`avg`, `min`, `max`).
   * **Window Functions:** Cálculo de tasa promedio del mes anterior (`lag()`) y variación porcentual mes a mes (`variacion_mom_pct`) particionado por divisa.
   * **Broadcast Join:** Cruce optimizado con dimensión pequeña de divisas (`dim_monedas`) evitando shuffles innecesarios en el clúster.

---

## Estructura del Repositorio

```text
pipeline-etl-api-pyspark-medallion/
├── notebooks/
│   └── 01_etl_medallion_api.ipynb   # Notebook exportado desde Databricks con salidas ejecutadas
├── .gitignore
└── README.md
```

---
