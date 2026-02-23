# Instagram Comments Pipeline

Script principal: `instagram_comments_pipeline.py`

Pipeline para:
- seleccionar los **5 videos más recientes** de un perfil de Instagram con **más de 100 comentarios** (`>100`)
- extraer comentarios y guardarlos en CSV
- usar fallback de actores de Apify para posts
- intentar extracción de comentarios con sesión autenticada de Instagram (cookies locales) para superar el límite de 15 comentarios del actor público

## Qué hace exactamente

1. Obtiene posts recientes del perfil (Apify actor de posts).
2. Si ese actor está bloqueado por alquiler (`403 actor-is-not-rented`), usa un fallback de perfil.
3. Filtra solo videos con `>100` comentarios.
4. Ordena por recientes y toma **máximo 5**.
5. Intenta sacar comentarios con `instaloader` + cookies de tu navegador (Instagram autenticado).
6. Si falla ese método, cae a `apify/instagram-comment-scraper` (normalmente limitado a ~15 comentarios por post).
7. Exporta:
   - `output/instagram_posts.csv`
   - `output/instagram_comments.csv`
   - JSONs crudos en `output/raw/`

## Requisitos

- Python 3.11+ (probado en 3.13)
- Cuenta de Apify con `APIFY_TOKEN`
- (Recomendado) sesión iniciada en Instagram en Chrome para extraer más comentarios
- macOS (el proyecto actual usa `browser-cookie3` para leer cookies locales del navegador)

## Instalación

```bash
python3 -m venv .venv
./.venv/bin/python -m pip install -r requirements.txt
```

## Configuración

1. Crea tu archivo de entorno:

```bash
cp .env.example .env
```

2. Edita `./.env` y define al menos:
- `APIFY_TOKEN`
- `INSTAGRAM_PROFILE_URL` (o `INSTAGRAM_USERNAME`)

## Ejecución

```bash
./.venv/bin/python instagram_comments_pipeline.py
```

## Variables de entorno (resumen)

### Obligatorias
- `APIFY_TOKEN`
- `INSTAGRAM_PROFILE_URL` o `INSTAGRAM_USERNAME`

### Selección de posts
- `POSTS_LIMIT`: ventana de búsqueda de posts candidatos (recomendado `100+`).
  El script **siempre** termina seleccionando hasta **5 videos** con `>100` comentarios.

### Instagram autenticado (recomendado)
- `INSTAGRAM_COOKIE_BROWSER`: navegador desde donde leer cookies (`chrome` por defecto)
- `INSTAGRAM_INCLUDE_REPLIES`: `false` por defecto (recomendado para que el conteo se parezca más al visible del post)
- `INSTALOADER_COMMENT_RETRY_ATTEMPTS`: reintentos si Instagram rate-limita (default `3`)
- `INSTALOADER_COMMENT_RETRY_SLEEP_SECONDS`: espera entre reintentos (default `180`)

### Timeouts / reintentos (Apify)
- `DELAY_BETWEEN_POSTS_SECONDS`
- `APIFY_TIMEOUT_SECONDS`
- `RETRY_ATTEMPTS`
- `RETRY_BACKOFF_SECONDS`

### Salidas
- `OUTPUT_POSTS_CSV`
- `OUTPUT_COMMENTS_CSV`
- `RAW_OUTPUT_DIR`

## Importante: por qué a veces no coincide con el conteo visible de Instagram

Aunque el script ya no limita artificialmente los comentarios, Instagram puede no exponer todos los comentarios a una sesión dada por:
- comentarios ocultos / moderados
- restricciones de visibilidad
- anti-bot / rate limits / respuestas transitorias (`565`, `572`, `Please wait...`)
- checkpoint/challenge de la cuenta usada en el navegador

En esos casos el CSV puede quedar por debajo del número visible del post (por ejemplo `596` visibles vs `443` extraídos).

## Troubleshooting rápido

### 1) Sale `checkpoint_required`
- Abre Instagram en el navegador configurado (`chrome` por defecto)
- Completa el challenge/checkpoint
- Vuelve a ejecutar el script

### 2) Solo salen ~15 comentarios por post
- El scraper autenticado de Instagram no pudo usarse y el script cayó al fallback de Apify
- Revisa logs buscando:
  - `Comentarios autenticados con sesión local de Instagram...`
  - `checkpoint_required`
  - `Please wait a few minutes...`

### 3) `403 actor-is-not-rented` en actor de posts
- Es esperado si no tienes alquilado el actor principal
- El script ya usa fallback automático para posts

## Estado del repositorio

`.gitignore` ya cubre:
- `.env`
- `.venv/`
- `output/`
- caches de Python
