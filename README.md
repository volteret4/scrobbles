# scrobbles

Descarga todo tu historial de escuchas de **ListenBrainz** y lo guarda en una base SQLite (`lastfm_stats.db`) que otros programas pueden leer sin volver a pedírselo a la API.

**[Instalación](#instalación)** · **[Uso](#uso)** · [Documentación](https://volteret4.github.io/docs/proyectos/scrobbles/)

Antes se llamaba `lastfm_scrobbles` y también bajaba de Last.fm. Desde diciembre de 2026 la API de Last.fm solo deja leer con cuenta Pro, pero sigue aceptando scrobbles. Si enlazas tu cuenta de ListenBrainz con la de Last.fm, las dos tienen el mismo historial, así que basta con ListenBrainz. Si tu base ya tenía escuchas de Last.fm, se quedan.

- **Incremental y reanudable:** la primera vez baja todo (con un historial largo, puede llevar un buen rato); después solo lo nuevo. Si se corta, sigue donde iba.
- **Sin duplicados:** la misma canción del mismo artista en un margen de 2 minutos es una sola escucha, también contra las que ya estaban en la base.
- **Géneros:** los de cada artista, de MusicBrainz.
- **Resúmenes en JSON:** `lastfm_stats.json` (totales, tops, escuchas por mes, hora y día de la semana) y `lastfm_detail.json` (detalle por artista, disco y género), listos para una web de estadísticas.

## Instalación

Necesitas Docker y una cuenta de [ListenBrainz](https://listenbrainz.org/).

```bash
git clone https://github.com/volteret4/scrobbles.git && cd scrobbles && cp .env.example .env
```

Rellena `.env` y arranca:

```bash
mkdir -p datos && docker compose up -d --build
```

**Actualización automática:** el compose trae su propia [Ofelia](https://github.com/mcuadros/ofelia), que lanza `extraer_scrobbles.py` cada noche a las 00:00 (trabajo `scrobbles-daily`, el mismo horario que en tumtumpa). Para cambiar la hora, edita la etiqueta `ofelia.job-exec.scrobbles-daily.schedule` (`seg min hora día mes día-semana`); para desactivarla, `docker compose stop ofelia`. Esta Ofelia solo ve los contenedores de este repo y necesita el socket de Docker en solo lectura. El resultado de cada ejecución se ve en su log:

```bash
docker compose logs -f ofelia
```

Si prefieres no usar Ofelia, `SYNC_EVERY_HOURS=24` hace que el propio servicio sincronice al arrancar y cada 24 horas.

Para sincronizar a mano en cualquier momento:

```bash
curl -X POST -H 'Content-Type: application/json' -d '{"job":"scrobbles-daily"}' http://127.0.0.1:8797/api/jobs/run
```

Sin Docker:

```bash
pip install -r requirements.txt && python3 extraer_scrobbles.py
```

## Uso

La sincronización corre sola cada noche. Los datos quedan en `datos/`: consulta la base con cualquier programa de SQLite (hay un ejemplo abajo) o conéctala a los proyectos de [«Quién la usa»](#quién-la-usa). El servicio responde en el puerto 8797.

## La base de datos

| Tabla | Contenido |
|---|---|
| `scrobbles` | Una fila por escucha: `artist_id`, `album_id`, `track`, `ts` (Unix), `ts_iso`, `source` (`listenbrainz`, o `lastfm` en las escuchas antiguas) |
| `artists` | `name`, `name_normalized`, `mbid` |
| `albums` | `artist_id`, `name`, `mbid` |
| `genres`, `artist_genres` | Géneros de cada artista |
| `sync_state` | Por dónde va cada servicio |

Ejemplo: tus 10 discos más escuchados.

```bash
sqlite3 datos/lastfm_stats.db "SELECT ar.name, al.name, COUNT(*) n FROM scrobbles s JOIN albums al USING(album_id) JOIN artists ar ON ar.artist_id = al.artist_id GROUP BY album_id ORDER BY n DESC LIMIT 10"
```

Otros programas deben abrirla en solo lectura: en Docker, montando la carpeta con `:ro`.

## Quién la usa

- [ya_lo_tengo](https://github.com/volteret4/ya_lo_tengo): el icono ♫ de «cuántas veces lo has escuchado».
- [lastfm_explorer](https://github.com/volteret4/lastfm_explorer): buscador de tu historial por fecha, género, sello…
- [dieta_sonora](https://github.com/volteret4/dieta_sonora): sus estadísticas.

Es un módulo de [tumtumpa](https://volteret4.github.io/tumtumpa-web/), y funciona igual por separado.

## Variables

| Variable | Para qué |
|---|---|
| `LB_USERNAME`, `LB_TOKEN` | ListenBrainz (token solo si es privado) |
| `MB_CONTACT` | Contacto para MusicBrainz, que lo pide en cada consulta |
| `SYNC_EVERY_HOURS` | Sincronización sin Ofelia, cada N horas (0, por defecto, la desactiva) |
| `LASTFM_DB`, `LASTFM_JSON`, `LASTFM_DETAIL_JSON` | Dónde se escriben (en Docker, en `/data`) |

Si prefieres no tener las claves en claro, `sops_env.py` descifra un `.encrypted.env` hecho con [SOPS](https://github.com/getsops/sops) al lanzarlo fuera de Docker.
