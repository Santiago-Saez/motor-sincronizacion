# Motor de sincronización cliente-servidor (offline-first)

Sincronización por deltas con bitácora local, reloj híbrido (HLC) y resolución de conflictos por campo con LWW.

## Archivos

- `sync_engine.py` — motor (relojes, `Store`, `Server`, `Client`).
- `demo_three_clients.py` — simulación de tres clientes offline editando el mismo registro.

## Requisitos

Python 3.10+, sin dependencias.

## Uso

```bash
python3 demo_three_clients.py
```

## Cómo funciona

1. **Bitácora con reloj lógico:** cada escritura local (`set` / `delete`) genera una `Operation` con `HLCTimestamp(wall, counter, node)` y se guarda en `Client.oplog`. `tick()` en eventos locales, `receive()` al observar marcas remotas.
2. **Deltas desde el último cursor:** el servidor asigna un `seq` global creciente a cada operación (`Server.log`). El cliente guarda `server_cursor` y sincroniza con `push(pendientes) + pull(deltas desde cursor)`. Idempotente (los ecos propios no se duplican).
3. **Conflictos por campo (LWW + marca híbrida):** cada campo guarda `{value, hlc, node}`. Gana el `hlc` mayor según el orden total `(wall, counter, node)`, lo que garantiza convergencia. Si dos nodos escriben sin haberse visto y dentro de la ventana de skew (`CONCURRENCY_WINDOW_MS = 5000`), se resuelve por LWW **pero se marca** `conflict = {needs_review: True, reason, perdedor, ganador}` para el usuario. Casos irresolubles por tiempo (misma marca con distinto valor, o `delete` vs `update` concurrente) también quedan marcados.
4. **Tumbas + GC:** `delete()` crea una tumba (`Operation(kind=DELETE, field=None)`). El registro se oculta si `tumba.hlc > max(campos)` pero se conserva para propagar el borrado. `Store.gc_tombs(now_ms, retention_ms)` purga las tumbas vencido el plazo.

## Ejemplo (salida real de la demo)

Tres clientes parten de `{'nombre': 'Ana', 'telefono': '111', 'email': 'ana@x.com'}`,
se desconectan, editan el mismo registro y se reconectan. Estado final convergente:

```
A: contacto-1 = {'nombre': 'Ana Fernández', 'telefono': '333', 'email': 'ana.c@x.com'}  [revisar: nombre, telefono, email]
B: contacto-1 = {'nombre': 'Ana Fernández', 'telefono': '333', 'email': 'ana.c@x.com'}  [revisar: nombre, telefono, email]
C: contacto-1 = {'nombre': 'Ana Fernández', 'telefono': '333', 'email': 'ana.c@x.com'}  [revisar: nombre, telefono, email]
```

Ganadores LWW por campo:

| campo    | ganador           | hlc               | marca                        |
|----------|-------------------|-------------------|------------------------------|
| nombre   | `Ana Fernández` (B) | `1700000001200:0@B` | `escritura_concurrente_lww` |
| telefono | `333` (C)           | `1700000001400:0@C` | `escritura_concurrente_lww` |
| email    | `ana.c@x.com` (C)   | `1700000001400:1@C` | `escritura_concurrente_lww` |

La demo además muestra tumbas: `delete` de C oculta el registro en todos (`None`) y el GC pasado el plazo lo purga del servidor.

## API mínima

```python
from sync_engine import Server, Client

server = Server(retention_ms=30_000)
a = Client("A")

a.set("contacto-1", "nombre", "Ana")  # escritura offline
a.sync(server)                        # push + pull por deltas
print(a.read("contacto-1"))

a.delete("contacto-1")
a.sync(server)
server.gc(now_ms=...)                 # recolección pasado el plazo
```

## Por qué converge

El merge es conmutativo/asociativo por campo: el ganador solo depende del orden total del HLC, no del orden de llegada. Tras intercambiar todos los deltas, todos los nodos ven el mismo conjunto de operaciones y eligen el mismo ganador por campo.
