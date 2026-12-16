# ETL Symmetry + BioStar X

Carga automática de los reportes CSV semanales de control de acceso (**Symmetry** y **BioStar X / BioStation 3**) a **BigQuery**, pasando por el Google Sheet **ETL_Symmetry**. Ambos formatos conviven en la **misma carpeta de Google Drive**, utilizan el **mismo flujo ETL** y convergen en las **mismas tablas de BigQuery** sin requerir cambios de esquema ni en el portal web.

```text
Carpeta Drive (CSV Symmetry o BioStar X)
   └─► Apps Script (lunes 12:00 o "Procesar ahora")
          ├─► Detecta formato por encabezados (SYMMETRY | BIOSTAR)
          ├─► Sheet "Transaccional" (normalizado a 11 columnas)
          ├─► BigQuery: symmetry.transacciones_staging
          └─► BigQuery: symmetry.transacciones (deduplicado por id_transaccion)
                 │
                 ├─► ¿No llegó ningún CSV? → correo a responsable + revisión diaria
                 └─► Control_Archivos · Log · Errores · Schema_DB · Portal web · Correo
```

---

## Contenido del repositorio

| Archivo | Propósito |
|---|---|
| `Code.gs` | Script principal de Apps Script con soporte unificado para **Symmetry** y **BioStar X** |
| `Portal.html` | Portal web de monitoreo, logs, errores, estadísticas y consulta de registros en BigQuery |
| `appsscript.json` | Manifiesto de Apps Script (zona horaria `America/Bogota`, runtime `V8`, biblioteca `OAuth2` v43) |
| `esquema.sql` | Definición de referencia del dataset `g4s-shared-tz1.symmetry` y sus 3 tablas en BigQuery |
| `Arquitectura_ETL_Symmetry.pdf` | Resumen visual de la arquitectura original |
| `CodeV2.gs` / `README (1).md` | Versión previa de respaldo (solo Symmetry clásico) |
| `REPORTE SYMMETRY 08-15 SEP.csv` | CSV de ejemplo del formato clásico de Symmetry (`49,041` transacciones) |
| `REPORTE SYMMETRY PRUEBA.csv` | CSV de ejemplo del nuevo sistema BioStar X / BioStation 3 (`1,951` accesos exitosos) |

---

## Hallazgos en el nuevo reporte (`REPORTE SYMMETRY PRUEBA.csv`)

Al analizar las **16,686 filas de datos** del archivo de ejemplo de BioStar X (rango `2026-12-14 10:46:44` a `2026-12-16 17:05:33`, codificación UTF-8 con BOM), se identificaron las siguientes diferencias frente al reporte clásico de Symmetry:

1. **Encabezados y estructura plana (sin desfase de filas)**:
   - Columnas del CSV: `Date,Door,Device,User Group,User,Event`.
   - A diferencia de Symmetry (donde cada transacción venía partida en fila A de nombres y fila B de transacción), en BioStar X cada fila representa un evento individual de la bitácora.
2. **Mezcla de eventos de bitácora (ruido operativo vs. accesos reales)**:
   - De las **16,686 filas** crudas, únicamente **1,951** corresponden a accesos exitosos (`1:N authentication succeeded (Face)`).
   - Las **14,735 filas restantes** no son transacciones de acceso válidas:
     - **14,465** eventos físicos de puerta o estado de servicio (`Door closed`: 3,215; `Door opened`: 3,215; `Door locked`: 2,398; `Forced door opened`: 2,181; `Door unlocked`: 1,951; `Held door opened`: 1,297; `Hard anti-passback violation detected`: 178; eventos de servicio `BioStar X ...`: 30).
     - **219** intentos denegados o fallidos (`178` `Access denied (Hard Anti-passback)` y `41` `Authentication failed (Timeout)`).
     - **51** eventos administrativos de usuarios (`36` `User enrollment succeeded`, `12` `User partial update succeeded`, `3` `User deletion succeeded`).
3. **Columna `Door` vacía en las autenticaciones**:
   - En las **1,951** filas de `1:N authentication succeeded (Face)`, la columna `Door` viene completamente vacía (`0` filas con puerta directa).
   - La columna `Device` sí identifica el equipo lector en el 100 % de esos eventos y tiene relación 1 a 1 con `Door` en las filas físicas de puerta del mismo CSV:
     - `BioStation 3 538195275 (172.16.50.26)` → `Salida puerta principal` (753 accesos)
     - `BioStation 3 538195285 (172.16.50.25)` → `Entrada puerta principal` (790 accesos)
     - `BioStation 3 538195270 (190.85.240.154)` → `Puerta ala Derecha` (408 accesos)
4. **Columna `User` concatenada y problemas de codificación (*mojibake*)**:
   - El usuario viene concatenado como `cedula(Nombre Completo)`, por ejemplo `80505258(Santiago Cuellar Restrepo)` (con nombres completos de 2 a 5 palabras).
   - Existen IDs cortos no estándar en algunos registros (por ejemplo `6(ANA MIRELLA PEREZ MACIAS)` y `2(Edison Estiven Ayala Rodriguez)`), y eventos administrativos sin paréntesis (`3014889167`).
   - Se detectaron **14 usuarios distintos** con doble codificación (*mojibake*, UTF-8 interpretado previamente como Windows-1252) dentro de un archivo UTF-8 válido, por ejemplo `GarzÃ³n`, `PeÃ±a`, `RodrÃ­guez`, `NiÃ±o`.
5. **Ausencia de `id_transaccion`**:
   - BioStar X no incluye un identificador secuencial equivalente a `Text8` de Symmetry.
   - Tanto `leerYValidarTransaccional_()` en Apps Script como el esquema de BigQuery (`INT64`) requieren un entero positivo numérico de hasta **18 dígitos** (`/^\d{1,18}$/`).
6. **Formato de fecha listo para BigQuery**:
   - La columna `Date` viene en formato `YYYY-MM-DD HH:MM:SS` (`2026-12-16 17:05:33`), compatible directamente con `DATETIME` de BigQuery.

---

## Cómo se resolvió en `Code.gs`

El nuevo `Code.gs` conserva intacta la máquina de estados, el esquema de 11 columnas de la hoja `Transaccional` / `transacciones_staging` y las 12 columnas de `symmetry.transacciones`:

1. **Detección automática de formato (`detectarFormatoCsv_`)**:
   - Al leer los encabezados en `organizarRegistros_()`, decide automáticamente si aplica `organizarSymmetry_()` o `organizarBioStar_()`.
   - Si el CSV no corresponde a ninguno de los dos formatos, lanza `errorFatal_` detallando las columnas esperadas para ambos sistemas.
2. **Filtrado de eventos sin afectar el umbral de errores (`esEventoAccesoBioStar_`)**:
   - Solo procesa eventos de autenticación/acceso exitoso (`1:N authentication succeeded`, `1:1 authentication succeeded`, `Access granted` y equivalentes en español).
   - Los eventos de puerta, denegados y administrativos se contabilizan aparte en `Log` (`eventos_descartados`, `accesos_denegados`, `eventos_admin`, `eventos_puerta_sistema`) sin contarse como `rechazadas`, evitando falsas alarmas sobre `CONFIG.UMBRAL_ERRORES` (`0.01`).
3. **Generación determinística de `id_transaccion` (`generarIdBioStar_`)**:
   - Calcula `SHA-256` (`Utilities.computeDigest`) sobre la clave canónica:
     `BIOSTAR|<fecha_hora>|<cedula_o_usuario>|<serial_dispositivo>|<evento_normalizado>`
   - Toma los primeros 8 bytes sin signo usando aritmética entera en dos bloques decimales (`hi` de 8 dígitos y `lo` de 9 dígitos, base `1e9`, compatible con el parser de Apps Script) y proyecta el resultado al rango **`900000000000000000` – `999999999999999999`** (18 dígitos positivos, menor que `INT64_MAX` y compatible con `/^\d{1,18}$/`).
   - Garantiza **cero colisión** con los IDs de Symmetry (8–9 dígitos) y **100 % de idempotencia** si se suben reportes semanales con fechas traslapadas (BigQuery los detecta en `ya_existian_bq`).
4. **Resolución de `lugar` en 3 niveles (`construirMapaPuertasBioStar_` y `resolverLugarBioStar_`)**:
   - **Nivel 1**: Usa `Door` de la misma fila si viene diligenciado.
   - **Nivel 2**: Primera pasada sobre el CSV para mapear cada `Device` (y su serial numérico, tolerando cambios de IP) contra las puertas observadas en los eventos físicos; si un dispositivo tuviera más de una puerta asociada, desempata por cercanía temporal (`0, +1, +2, -1` s) con `Door unlocked`.
   - **Nivel 3**: Respaldo en `CONFIG.MAPA_DISPOSITIVOS_BIOSTAR` para reportes exportados únicamente con eventos de autenticación. Si aparece un lector nuevo desconocido, usa el texto de `Device` y registra una advertencia en `Log` sin detener la carga.
5. **Limpieza de `User` y *mojibake* (`repararMojibake_`, `parsearUsuarioBioStar_`, `separarNombreCompleto_`)**:
   - Repara automáticamente secuencias de doble codificación (`Ã¡` → `á`, `Ã±` → `ñ`, etc.) sin afectar texto UTF-8 válido.
   - Separa `cedula` antes de `(` y divide el nombre completo agrupando partículas compuestas (`de`, `del`, `la`, `las`, `los`, `da`, `do`, `dos`, `das`, `san`, `santa`, `van`, `von`, `mc`, `mac`), asignando las últimas 2 unidades a `apellidos` y las anteriores a `nombres`.

### Mapeo unificado hacia Sheet / BigQuery

| Columna destino (`Transaccional` / BigQuery) | Origen en **Symmetry** | Origen en **BioStar X** |
|---|---|---|
| `id_transaccion` (`INT64`) | `Text8` (entero nativo de 8–9 dígitos) | Hash determinístico `SHA-256` de 18 dígitos (`900000000000000000`–`999999999999999999`) |
| `cedula` (`STRING`) | `Text10` sin puntos ni espacios | Prefijo antes de `(` en `User` (normalizado sin puntos ni espacios) |
| `nombres` (`STRING`) | `DataCardHolderTransactions_FirstName` | Primeras unidades del nombre dentro de `(...)` en `User` |
| `apellidos` (`STRING`) | `DataCardHolderTransactions_LastName` | Últimas 2 unidades (con partículas agrupadas) dentro de `(...)` en `User` |
| `fecha_hora` (`DATETIME`) | `TransactionTime` convertido a `YYYY-MM-DD HH:MM:SS` | `Date` validado en `YYYY-MM-DD HH:MM:SS` |
| `fecha_hora_original` (`STRING`) | Texto original de `TransactionTime` | Texto original de `Date` |
| `lugar` (`STRING`) | `Text6` | `Door` directo o resuelto desde `Device` / `MAPA_DISPOSITIVOS_BIOSTAR` |
| `sentido` (`STRING`) | Derivado de `lugar` (`ENTRADA` / `SALIDA` / `OTRO`) | Derivado de `lugar` (`ENTRADA` / `SALIDA` / `OTRO`) |
| `id_carga`, `archivo_origen`, `fila_origen` | Metadatos de control del ETL | Metadatos de control del ETL |

### Resultados de verificación sobre los archivos reales

| Archivo probado | Formato detectado | Filas crudas | Válidas cargadas | Rechazadas | Descartadas / detalle |
|---|---|---|---|---|---|
| `REPORTE SYMMETRY PRUEBA.csv` | `BIOSTAR` | 16,686 | **1,951** | 0 | 14,735 (`219` denegados/fallidos, `51` admin, `14,465` puerta/sistema); `790` `ENTRADA`, `753` `SALIDA`, `408` `OTRO`; `1,951` IDs únicos determinísticos |
| `REPORTE SYMMETRY 08-15 SEP.csv` | `SYMMETRY` | 166,241 | **49,041** | 0 | `5,002` sin cédula; compatibilidad 100 % preservada |

---

## Lo que debe saber al operar esta nueva estructura

1. **`Puerta ala Derecha` queda clasificada como `sentido = 'OTRO'`**:
   - `sentido_()` determina `ENTRADA` o `SALIDA` buscando las palabras `entrada` o `salida` dentro de `lugar`. Como la puerta se llama `Puerta ala Derecha`, sus 408 eventos quedan como `OTRO`. Si operativamente corresponde siempre a una entrada o a una salida, conviene renombrar la puerta en BioStar X o ajustar el nombre en `CONFIG.MAPA_DISPOSITIVOS_BIOSTAR` (si se exporta sin filas de puerta) / la regla de `sentido_()`.
2. **Separación heurística en nombres de 3 palabras**:
   - BioStar X entrega el nombre completo en una sola cadena. Con 4 o 5 palabras la separación estándar (2 nombres + 2 apellidos) acierta, pero con **3 palabras** (p. ej. `Diana Patricia Duran` frente a `Santiago Cuellar Restrepo`) no es posible distinguir sin un diccionario externo si tiene 2 nombres o 2 apellidos; con la regla actual (`Diana` / `Patricia Duran`), el buscador del portal sigue funcionando igual porque consulta sobre `CONCAT(nombres, ' ', apellidos)`.
3. **Control semanal con dos reportes en la misma carpeta**:
   - `controlSemanal_()` marca la semana como cubierta en cuanto detecta **al menos un CSV válido** desde la última confirmación. Si una semana llega primero el reporte de Symmetry y se retrasa el de BioStar X (o viceversa), no se enviará recordatorio automático por el segundo archivo faltante.
4. **IDs cortos o atípicos en BioStar X**:
   - Algunos usuarios del biométrico tienen identificadores internos cortos en lugar de cédula (observados en el CSV de prueba: `6(ANA MIRELLA PEREZ MACIAS)` y `2(Edison Estiven Ayala Rodriguez)`).
5. **Cómo distinguir Symmetry vs. BioStar X en BigQuery**:
   - Sin modificar columnas en BigQuery, puede filtrar por rango de `id_transaccion` o por `archivo_origen`:
     ```sql
     SELECT
       CASE WHEN id_transaccion >= 900000000000000000 THEN 'BIOSTAR_X' ELSE 'SYMMETRY' END AS sistema,
       COUNT(*) AS transacciones
     FROM `g4s-shared-tz1.symmetry.transacciones`
     GROUP BY sistema;
     ```
6. **Nuevas lectoras biométricas en el futuro**:
   - Si agregan más equipos BioStation y exportan el log completo (incluyendo eventos de puerta), `Code.gs` resolverá la puerta automáticamente.
   - Si exportan reportes filtrados solo con eventos de autenticación, agreguen el serial numérico del nuevo equipo y el nombre de su puerta en `CONFIG.MAPA_DISPOSITIVOS_BIOSTAR` dentro de `Code.gs`.
7. **Precaución al abrir resultados en Excel**:
   - Los IDs generados para BioStar X tienen **18 dígitos**. Si abre un CSV o exporta `id_transaccion` en Excel como número, Excel trunca la precisión a 15 dígitos. En Google Sheets (`Transaccional`) el ETL fuerza formato texto (`@`) para evitar pérdidas.

---

## Instalación / Actualización en Apps Script

### Si va a actualizar un proyecto existente desde `CodeV2.gs`
1. Abra el Google Sheet **ETL_Symmetry** → **Extensiones → Apps Script**.
2. Reemplace el contenido de `Code.gs` (o `Código.gs`) por el contenido completo de [`Code.gs`](Code.gs) y guarde (`Ctrl + S`).
3. No necesita recrear las tablas de BigQuery ni cambiar `Portal.html` ni `appsscript.json`.
4. *(Opcional)* Ejecute `instalar()` o pulse **Actualizar** en la pestaña de esquema si desea refrescar las descripciones documentales de la hoja `Schema_DB`.
5. Si ya publicó el portal web, vaya a **Implementar → Gestionar implementaciones → ✏️ → Versión: Nueva versión** para conservar la misma URL.

### Si instala desde cero
1. **BigQuery y credenciales**:
   - Proyecto configurado: `g4s-shared-tz1` · Dataset: `symmetry` (región `US`).
   - En Apps Script → **Configuración del proyecto → Propiedades de la secuencia de comandos**, verifique la propiedad `GOOGLE_CLOUD_CREDS` con el JSON completo de la cuenta de servicio (`tz1-bigquery@g4s-shared-tz1.iam.gserviceaccount.com`).
   - En **Bibliotecas (+)**, verifique la biblioteca `OAuth2` (ID `1B7FSrk5Zi6L1rSxxTDgDEUsPzlukDsi4KGuTMorsTQHhGBzBkMun4iDF`, versión `43`, identificador `OAuth2`).
2. **Archivos del proyecto**: cargue `Code.gs`, `Portal` (`Portal.html`) y `appsscript.json`.
3. **Verificación e instalación**:
   - Ejecute `probarConexion()` para validar la llave OAuth2 y acceso a BigQuery.
   - Ejecute `instalar()` para asegurar las hojas (`Transaccional`, `Control_Archivos`, `Log`, `Errores`, `Schema_DB`), las tablas en BigQuery y el disparador semanal (`MONDAY` a las `12:00`).

---

## Flujo y configuración (`CONFIG` en `Code.gs`)

### Ciclo de estados por archivo
1. `RECIBIDO` → detectado en Drive con huella `md5` no duplicada.
2. `ORGANIZADO` → parseado (Symmetry o BioStar X), validado y escrito en la hoja `Transaccional`.
3. `ENVIADO` → subido en tramos NDJSON (`50,000` filas por tramo) a `symmetry.transacciones_staging`.
4. `CONSOLIDADO` → insertado en `symmetry.transacciones` solo si `id_transaccion` no existe aún.
5. `VERIFICADO` → conteo cruzado entre `staging` y tabla final sin duplicados.
6. `COMPLETADO` → hoja `Transaccional` limpia, CSV movido a `PROCESADOS`, auditoría registrada en `symmetry.cargas` y notificación enviada.

### Parámetros principales de `CONFIG`

| Parámetro | Valor por defecto | Descripción |
|---|---|---|
| `PROJECT_ID` | `'g4s-shared-tz1'` | Proyecto de Google Cloud donde vive BigQuery |
| `DATASET` / `UBICACION_BQ` | `'symmetry'` / `'US'` | Dataset y región en BigQuery |
| `UMBRAL_ERRORES` | `0.01` | Máximo 1 % de transacciones rechazadas permitido |
| `DIA_EJECUCION` / `HORA_EJECUCION` | `'MONDAY'` / `12` | Día y hora de la revisión semanal (re-ejecutar `instalar()` si cambia) |
| `MAX_RECORDATORIOS` | `4` | Días consecutivos de recordatorio si falta el CSV |
| `EMAIL_RESPONSABLE_CARGA` | `''` | Correos separados por coma para avisar cuando falte el archivo |
| `MOVER_ARCHIVOS` | `true` | Mueve los CSV a `PROCESADOS`, `CON_ERROR` o `DUPLICADOS` |
| `MASCARAR_CEDULA` | `false` | Oculta dígitos de la cédula en la pestaña *Ver registros* del portal |
| `MAPA_DISPOSITIVOS_BIOSTAR` | `{ '538195275': ..., '538195285': ..., '538195270': ... }` | Respaldo de serial/dispositivo → puerta para CSV filtrados de BioStar X |
