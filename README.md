# Productos de Datos con Databricks: Batch y Telemetría

Implementación del Taller 1 del curso **Ingeniería de Datos e IA con Databricks (19.ª edición)**. El proyecto desarrolla dos productos de datos usando Databricks Free Edition, Unity Catalog, PySpark, Spark SQL, Delta Lake, arquitectura medallón y orquestación con Jobs.

- **Comercial:** procesamiento incremental batch de clientes, productos y ventas.
- **Telemetría:** procesamiento de lecturas IoT por llegada de archivos, mediante Structured Streaming con `availableNow` (microprocesamiento por eventos, no un stream continuo).
- **Consumo:** dashboard AI/BI con una página para cada producto.

## Estructura del repositorio

```text
Databricks_ProductosDeDatos/
├── README.md
├── evidencias/
└── ProductosDeDatos/
    ├── Comercial/
    │   └── resources/
    │       ├── notebook/
    │       │   ├── 0.Nb_Configuracion.ipynb
    │       │   ├── 1.Nb_Bronce_Comercial.ipynb
    │       │   ├── 2.1.Nb_Plata_Clientes_SCD2.ipynb
    │       │   ├── 2.2.Nb_Plata_Productos_SCD2.ipynb
    │       │   ├── 2.3.Nb_Plata_Ventas.ipynb
    │       │   ├── 3.Nb_Oro_Comercial.ipynb
    │       │   └── 9.Nb_Reiniciar_Comercial.ipynb
    │       └── job/
    │           └── Job_Comercial.job.yml
    ├── Telemetria/
    │   └── resources/
    │       ├── notebook/
    │       │   ├── 0.Nb_Configuracion.ipynb
    │       │   ├── 1.Nb_Bronce_Telemetria.ipynb
    │       │   ├── 2.Nb_Plata_Telemetria.ipynb
    │       │   ├── 3.Nb_Oro_Telemetria.ipynb
    │       │   └── 9.Nb_Reiniciar_Telemetria.ipynb
    │       └── job/
    │           └── Job_Telemetria.job.yml
    └── dashboard/
        └── Dashboard_ProductosDeDatos.lvdash.json
```

## 1. Arquitectura

```mermaid
flowchart LR
    A[CSV en Unity Catalog Volumes] --> B[Bronce: datos originales]
    B --> C[Plata: limpieza y deduplicación]
    C --> D[Oro: métricas]
    D --> E[Dashboard AI/BI]
```

Se utiliza una organización por dominios en dos catálogos independientes (`comercial` y `telemetria`), con esquemas `landing`, `bronce`, `plata` y `oro`. Los archivos de origen se reciben en volúmenes de Unity Catalog y las tablas procesadas se almacenan en Delta Lake. Los notebooks utilizan parámetros de catálogo y rutas de volumen. Bronce conserva los datos originales con metadatos de archivo e ingesta; Plata normaliza y valida; Oro prepara las métricas de negocio y de monitoreo.

## 2. Producto Comercial — Batch

### Capas y lógica

| Capa | Objetos / procesamiento |
| --- | --- |
| Landing | `/Volumes/comercial/landing/archivos/` con subdirectorios `clientes`, `productos` y `ventas`. |
| Bronce | `comercial.bronce.clientes`, `productos` y `ventas`. Ingesta incremental con `COPY INTO`, metadatos y evolución de esquema de `marca`. |
| Plata | Clientes y productos con historial SCD tipo 2 mediante `MERGE`, limpieza, validación y deduplicación. Ventas asociadas a la versión vigente a la fecha de la transacción. Tablas de control para identificar los archivos procesados. |
| Oro | `ventas_diarias`, `ventas_por_ciudad`, `ranking_productos` y `clientes_top`. |

La dimensión SCD2 conserva versiones históricas mediante intervalos de vigencia y el indicador de versión actual. Se incorporó la columna `Marca` al llegar archivos de productos con una nueva estructura.

### Orquestación

```mermaid
flowchart TD
    A[Bronce_Comercial] --> B{Hay_Archivos_Nuevos}
    B -->|true| C[Plata_Clientes_SCD2]
    B -->|true| D[Plata_Productos_SCD2]
    C --> E[Plata_Ventas]
    D --> E
    E --> F[Oro_Comercial]
    B -->|false| G[Finalizar sin reprocesar Plata ni Oro]
```

- Job: [Job_Comercial](ProductosDeDatos/Comercial/resources/job/Job_Comercial.job.yml).
- Parámetro: `catalogo=comercial`.
- Programación: cada 24 horas, a las 06:00 (America/Lima).
- La condición evalúa el valor `archivos_cargados` de Bronce. Sin nuevos archivos las tareas posteriores quedan excluidas.
- Si Bronce termina pero una tarea posterior falla, conviene reparar esa ejecución para reintentar las tareas pendientes, en lugar de crear una nueva ejecución que pueda omitirlas por falta de archivos nuevos.

### Validación

Consulta ejecutada con los diez días de datos. Todos los indicadores mostrados coincidieron con el resultado esperado:

| Indicador | Obtenido | Esperado |
| --- | ---: | ---: |
| Registros Bronce clientes | 100 | 100 |
| Registros Bronce productos | 100 | 100 |
| Registros Bronce ventas | 100 | 100 |
| Versiones SCD2 de clientes | 64 | 64 |
| Clientes vigentes | 37 | 37 |
| Versiones SCD2 de productos | 47 | 47 |
| Productos vigentes | 19 | 19 |
| Ventas válidas | 70 | 70 |
| Unidades vendidas | 207 | 207 |
| Monto total | 3 530 000 | 3 530 000 |

![Validación Comercial](evidencias/06_comercial_validacion.png)

**Pruebas adicionales:**

- [Configuración original del Job y horario](evidencias/01_comercial_job_programado.png).
- [Cinco tareas completadas exitosamente](evidencias/02_comercial_tareas_exitosas.png) (flujo anterior a la condición).
- Evolución del esquema: [antes](evidencias/03_comercial_esquema_antes.png), [después](evidencias/04_comercial_esquema_despues.png) y [registros con marca](evidencias/05_comercial_evolucion_marca.png).
- [Validación tras reejecutar el Job](evidencias/07_comercial_validacion_reejecucion.png): se mantienen las diez métricas.
- [Nueva condición sin archivos](evidencias/08_comercial_condicion_sin_archivos.png): Bronce y la condición terminan; el flujo posterior se excluye.

## 3. Producto Telemetría — Procesamiento por llegada de archivos

| Capa | Objetos / procesamiento |
| --- | --- |
| Landing | `/Volumes/telemetria/landing/eventos/` con los CSV de lecturas. |
| Bronce | `telemetria.bronce.lecturas`. Structured Streaming con esquema explícito y trigger `availableNow`. |
| Plata | `telemetria.plata.lecturas`. Validación y normalización de lecturas; `foreachBatch` y `MERGE` por `LecturaId` para evitar duplicados. Temperatura válida entre −40 y 80 °C, y alerta térmica cuando supera 30 °C. |
| Oro | `ultima_lectura_dispositivo`, `tendencia_lecturas` y `resumen_10_minutos`. Funciones de ventana y métricas por sensor. |

Los checkpoints de Bronce y Plata se mantienen por separado en el volumen `telemetria.bronce.checkpoints`, de modo que cada flujo conserva su propio progreso.

### Orquestación

```mermaid
flowchart TD
    A[Llegada de CSV al volumen] --> B[Bronce_Telemetria]
    B --> C[Plata_Telemetria]
    C --> D[Oro_Telemetria]
```

- Job: [Job_Telemetria](ProductosDeDatos/Telemetria/resources/job/Job_Telemetria.job.yml).
- Parámetro: `catalogo=telemetria`.
- Trigger: File arrival en `/Volumes/telemetria/landing/eventos/`.
- Intervalo mínimo entre triggers: 1 minuto; espera tras el último cambio: 0 minutos.
- Se observaron cuatro ejecuciones automáticas exitosas (algunas agrupando archivos) y una quinta ejecución manual exitosa para comprobar idempotencia.

### Validación

| Indicador | Obtenido | Esperado |
| --- | ---: | ---: |
| Archivos procesados | 10 | 10 |
| Registros Bronce | 200 | 200 |
| Lecturas válidas únicas en Plata | 160 | 160 |
| Lecturas descartadas por temperatura inválida | 20 | 20 |
| Dispositivos | 4 | 4 |
| Alertas térmicas | 65 | 65 |
| Últimas lecturas en Oro | 4 | 4 |

![Validación Telemetría](evidencias/11_telemetria_validacion.png)

| Dispositivo | Lecturas válidas | Alertas |
| --- | ---: | ---: |
| sensor-01 | 40 | 20 |
| sensor-02 | 40 | 13 |
| sensor-03 | 40 | 18 |
| sensor-04 | 40 | 14 |

Evidencias: [trigger File arrival](evidencias/09_telemetria_trigger_file_arrival.png), [ejecuciones automáticas y manual](evidencias/10_telemetria_ejecuciones.png), [alertas por sensor](evidencias/12_telemetria_alertas_por_sensor.png). La ejecución manual sin archivos nuevos conservó los conteos finales.

## 4. Dashboard AI/BI

El archivo [Dashboard_ProductosDeDatos.lvdash.json](ProductosDeDatos/dashboard/Dashboard_ProductosDeDatos.lvdash.json) conserva la definición exportada del dashboard, con conjuntos de datos de Oro y dos páginas.

**Comercial:** monto total, ventas, unidades vendidas, evolución diaria, ventas por ciudad y ranking de productos.

![Dashboard Comercial](evidencias/13_dashboard_comercial.png)

**Telemetría:** lecturas válidas, alertas, dispositivos, evolución de temperatura, alertas por sensor y estado actual.

![Dashboard Telemetría](evidencias/14_dashboard_telemetria.png)

## 5. Replicación en Databricks

1. Conectar GitHub con Databricks y clonar este repositorio como Git folder.
2. Ejecutar el notebook de configuración (`0.Nb_Configuracion`) de cada producto para preparar los catálogos, esquemas, volúmenes y tablas según corresponda.
3. Obtener del material del curso los 40 CSV del taller (30 comerciales y 10 de telemetría). Cargar los archivos en sus volúmenes y rutas respectivas. Los datos fuente no se redistribuyen en este repositorio.
4. Crear o configurar los Jobs tomando como referencia los archivos `.job.yml`. Ajustar los paths de notebooks, parámetros, permisos y demás referencias específicas del workspace de destino.
5. Ejecutar Comercial con los archivos disponibles; habilitar el trigger de Telemetría antes de cargar sus CSV para probar la llegada automática.
6. Verificar los conteos de Bronce, Plata y Oro y reejecutar sin archivos nuevos para comprobar la idempotencia.
7. Importar el archivo `.lvdash.json` como dashboard AI/BI y seleccionar un SQL warehouse disponible. Revisar acceso a los catálogos y datasets.
8. Pausar los triggers cuando finalicen las pruebas para evitar ejecuciones innecesarias.

**Notas de portabilidad:** los YAML documentan la configuración exportada de los Jobs. El repositorio no es por sí solo un bundle de despliegue completo: no contiene un `databricks.yml` raíz. No reutilizar literalmente identificadores ni rutas de usuario de otro workspace. El JSON contiene la definición del dashboard, no su publicación ni permisos.

## 6. Reinicio controlado

Los notebooks numerados con 9 permiten preparar nuevas pruebas. Utilizan el parámetro `alcance` (NINGUNO, ORO o PROCESAMIENTO) y una confirmación explícita (`confirmar=SI`). Mantienen los archivos de landing; un reinicio de procesamiento puede eliminar tablas y, en Telemetría, checkpoints. Revisar el alcance y el catálogo antes de habilitar una operación destructiva. El reinicio destructivo no forma parte de las pruebas de ejecución aquí documentadas.

## Tecnologías

- Databricks Free Edition / cómputo serverless
- Unity Catalog y Volumes
- Apache Spark, PySpark y Spark SQL
- Delta Lake: COPY INTO, MERGE, schema evolution, SCD tipo 2
- Structured Streaming: availableNow, foreachBatch, checkpoints
- Lakeflow Jobs, dependencias, parámetros y triggers
- AI/BI Dashboards y GitHub

## Autor

Jorge Bedoya — Taller académico de Ingeniería de Datos e IA con Databricks.

Las capturas se presentan como evidencias de las pruebas. En algunas se recortaron o se ocultaron identificadores y datos personales antes de incluirlas en el repositorio.
