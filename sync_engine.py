"""
Motor de sincronización cliente-servidor para datos offline.

Propiedades:
- Bitácora (oplog) local con reloj lógico híbrido (HLC).
- Sincronización por deltas desde el último cursor conocido.
- Resolución por campo con Last-Writer-Wins (LWW) sobre HLC;
  conflictos concurrentes quedan marcados para revisión del usuario.
- Borrados como tumbas (tombstones) con recolección de basura (GC).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Reloj lógico híbrido (HLC)
# ---------------------------------------------------------------------------

@dataclass(order=True, frozen=True)
class HLCTimestamp:
    """Marca de tiempo híbrida. Orden total: (wall, counter, node)."""
    wall: int      # ms de reloj físico
    counter: int   # parte lógica
    node: str = field(compare=True)  # desempate determinista

    def __str__(self) -> str:  # pragma: no cover
        return f"{self.wall}:{self.counter}@{self.node}"


class HLCClock:
    """Reloj híbrido por nodo."""

    def __init__(self, node: str, start_wall: int = 0):
        self.node = node
        self.last = HLCTimestamp(wall=start_wall, counter=0, node=node)
        self.phys = start_wall

    def set_phys(self, wall_ms: int) -> None:
        self.phys = max(self.phys, wall_ms)

    def tick(self) -> HLCTimestamp:
        """Evento local: avanza el reloj."""
        wall = max(self.phys, self.last.wall)
        if wall == self.last.wall:
            counter = self.last.counter + 1
        else:
            counter = 0
        self.last = HLCTimestamp(wall=wall, counter=counter, node=self.node)
        return self.last

    def receive(self, remote: HLCTimestamp) -> HLCTimestamp:
        """Actualiza el reloj al observar una marca remota (para convergencia)."""
        wall = max(self.phys, self.last.wall, remote.wall)
        if wall == self.last.wall == remote.wall:
            counter = max(self.last.counter, remote.counter) + 1
        elif wall == self.last.wall:
            counter = self.last.counter + 1
        elif wall == remote.wall:
            counter = remote.counter + 1
        else:
            counter = 0
        self.last = HLCTimestamp(wall=wall, counter=counter, node=self.node)
        return self.last


# ---------------------------------------------------------------------------
# Operaciones y versiones por campo
# ---------------------------------------------------------------------------

SET = "SET"
DELETE = "DELETE"  # tumba a nivel de registro (field=None)


@dataclass(frozen=True)
class Operation:
    node: str
    hlc: HLCTimestamp
    record: str
    field: Optional[str]   # None => tumba del registro
    value: Any              # None si DELETE
    kind: str               # SET | DELETE
    base: Optional[HLCTimestamp] = None  # HLC que el emisor había visto
    seq: int = 0            # cursor global (lo asigna el servidor)


@dataclass
class FieldVersion:
    value: Any
    hlc: HLCTimestamp
    node: str
    conflict: Optional[dict] = None  # marcado para el usuario si hubo concurrencia


@dataclass
class Record:
    fields: Dict[str, FieldVersion] = field(default_factory=dict)
    tomb: Optional[FieldVersion] = None


def _is_deleted(rec: Record) -> bool:
    if rec.tomb is None:
        return False
    if not rec.fields:
        return True
    newest_field = max(v.hlc for v in rec.fields.values())
    return rec.tomb.hlc > newest_field


# ---------------------------------------------------------------------------
# Almacén con merge LWW por campo (compartido por cliente y servidor)
# ---------------------------------------------------------------------------

class Store:
    """Estado materializado + función de merge. Sin E/S: reutilizable."""

    CONCURRENCY_WINDOW_MS = 5_000  # dos escrituras dentro de la ventana => concurrentes

    def __init__(self):
        self.records: Dict[str, Record] = {}

    # -- lectura -----------------------------------------------------------
    def read(self, record: str) -> Optional[Dict[str, Any]]:
        rec = self.records.get(record)
        if rec is None or _is_deleted(rec):
            return None
        return {k: v.value for k, v in rec.fields.items()}

    def read_verbose(self, record: str) -> Optional[Dict[str, FieldVersion]]:
        rec = self.records.get(record)
        if rec is None or _is_deleted(rec):
            return None
        return dict(rec.fields)

    def is_deleted(self, record: str) -> bool:
        rec = self.records.get(record)
        return rec is not None and _is_deleted(rec)

    # -- merge --------------------------------------------------------------
    def merge(self, op: Operation) -> Tuple[bool, bool]:
        """Aplica una operación con LWW por campo.

        Devuelve (ganó_la_entrante, quedó_marcada_para_revisión).
        """
        rec = self.records.setdefault(op.record, Record())
        if op.kind == DELETE:
            assert op.field is None
            return self._merge_tomb(rec, op)
        return self._merge_field(rec, op)

    def _merge_field(self, rec: Record, op: Operation) -> Tuple[bool, bool]:
        cur = rec.fields.get(op.field)  # type: ignore[arg-type]
        if cur is None:
            rec.fields[op.field] = FieldVersion(op.value, op.hlc, op.node)  # type: ignore[index]
            return True, False
        if op.hlc == cur.hlc and op.value != cur.value:
            # Misma marca, distinto contenido: irresoluble por tiempo -> gana
            # desempate por nodo pero SE MARCA para el usuario.
            winner = min(
                [cur, FieldVersion(op.value, op.hlc, op.node)],
                key=lambda v: v.node,
            )
            loser = cur if winner is not cur else FieldVersion(op.value, op.hlc, op.node)
            winner.conflict = {
                "needs_review": True,
                "reason": "misma_marca_hlc_valor_distinto",
                "perdedor": {"value": loser.value, "hlc": str(loser.hlc), "node": loser.node},
                "ganador": {"value": winner.value, "hlc": str(winner.hlc), "node": winner.node},
            }
            rec.fields[op.field] = winner  # type: ignore[index]
            return (winner.node == op.node and winner.value == op.value), True
        if op.hlc > cur.hlc:
            concurrent = self._concurrent(op, cur)
            nv = FieldVersion(op.value, op.hlc, op.node)
            if concurrent:
                # LWW resuelve, pero se deja marca para el usuario.
                nv.conflict = {
                    "needs_review": True,
                    "reason": "escritura_concurrente_lww",
                    "perdedor": {"value": cur.value, "hlc": str(cur.hlc), "node": cur.node},
                    "ganador": {"value": nv.value, "hlc": str(nv.hlc), "node": nv.node},
                }
            rec.fields[op.field] = nv  # type: ignore[index]
            return True, concurrent
        # La entrante pierde; si era concurrente, marcamos al ganador actual.
        if self._concurrent(op, cur) and cur.conflict is None:
            cur.conflict = {
                "needs_review": True,
                "reason": "escritura_concurrente_lww",
                "perdedor": {"value": op.value, "hlc": str(op.hlc), "node": op.node},
                "ganador": {"value": cur.value, "hlc": str(cur.hlc), "node": cur.node},
            }
            return False, True
        return False, False

    def _merge_tomb(self, rec: Record, op: Operation) -> Tuple[bool, bool]:
        nv = FieldVersion(value=None, hlc=op.hlc, node=op.node)
        cur = rec.tomb
        if cur is None or op.hlc > cur.hlc:
            concurrent = any(self._concurrent(op, v) for v in rec.fields.values())
            if concurrent:
                nv.conflict = {
                    "needs_review": True,
                    "reason": "delete_vs_update_concurrente",
                    "detalle": "borrado concurrente con actualización; LWW decide visibilidad",
                }
            rec.tomb = nv
            return True, concurrent
        return False, False

    @classmethod
    def _concurrent(cls, op: Operation, cur: FieldVersion) -> bool:
        """Heurística de concurrencia: el emisor no vio al ganador actual
        (base distinta) y las marcas están dentro de la ventana de skew."""
        if op.node == cur.node:
            return False  # mismo nodo => secuencia causal, no concurrente
        if op.base is not None and op.base == cur.hlc:
            return False  # vio al ganador => overwrite secuencial
        return abs(op.hlc.wall - cur.hlc.wall) <= cls.CONCURRENCY_WINDOW_MS

    # -- basura ---------------------------------------------------------------
    def gc_tombs(self, now_ms: int, retention_ms: int) -> List[str]:
        """Elimina tumbas más viejas que el plazo. Devuelve registros purgados."""
        purged = []
        for rid, rec in list(self.records.items()):
            if rec.tomb is not None and _is_deleted(rec):
                if now_ms - rec.tomb.hlc.wall >= retention_ms:
                    del self.records[rid]
                    purged.append(rid)
        return purged


# ---------------------------------------------------------------------------
# Servidor: cursor global + log de deltas
# ---------------------------------------------------------------------------

class Server:
    def __init__(self, retention_ms: int = 30_000):
        self.store = Store()
        self.log: List[Operation] = []  # índice == seq-1
        self.clock = HLCClock("server")
        self.retention_ms = retention_ms

    @property
    def cursor(self) -> int:
        return len(self.log)

    def push(self, ops: List[Operation]) -> int:
        """Recibe deltas del cliente, los mezcla y les asigna cursor global."""
        for op in ops:
            self.clock.receive(op.hlc)
            won, _ = self.store.merge(op)
            if won or True:  # el log conserva todo para auditoría/deltas
                self.log.append(Operation(
                    node=op.node, hlc=op.hlc, record=op.record,
                    field=op.field, value=op.value, kind=op.kind,
                    base=op.base, seq=len(self.log) + 1,
                ))
        return self.cursor

    def deltas(self, since_cursor: int) -> Tuple[List[Operation], int]:
        assert 0 <= since_cursor <= self.cursor
        return list(self.log[since_cursor:]), self.cursor

    def gc(self, now_ms: int) -> List[str]:
        return self.store.gc_tombs(now_ms, self.retention_ms)


# ---------------------------------------------------------------------------
# Cliente: bitácora local + cursor del servidor
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, node: str, start_wall: int = 0):
        self.node = node
        self.clock = HLCClock(node, start_wall)
        self.store = Store()
        self.oplog: List[Operation] = []     # bitácora local con reloj lógico
        self.server_cursor = 0               # último cursor conocido
        self._pushed = 0                     # ops ya subidas

    # -- escrituras locales (offline-first) ----------------------------------
    def set(self, record: str, fld: str, value: Any) -> Operation:
        cur = self.store.records.get(record)
        base = cur.fields.get(fld).hlc if cur and fld in cur.fields else None
        op = Operation(self.node, self.clock.tick(), record, fld, value, SET, base)
        self.oplog.append(op)
        self.store.merge(op)
        return op

    def delete(self, record: str) -> Operation:
        op = Operation(self.node, self.clock.tick(), record, None, None, DELETE, None)
        self.oplog.append(op)
        self.store.merge(op)
        return op

    def pending(self) -> List[Operation]:
        return list(self.oplog[self._pushed:])

    # -- sincronización por deltas --------------------------------------------
    def sync(self, server: Server) -> dict:
        """push(pendientes) + pull(deltas desde cursor). Idempotente."""
        out = server.push(self.pending())
        self._pushed = len(self.oplog)
        deltas, cursor = server.deltas(self.server_cursor)
        applied = 0
        for op in deltas:
            if op.node == self.node and op.hlc in {o.hlc for o in self.oplog}:
                # eco de lo que ya tengo: solo avanzo el reloj, no duplico
                self.clock.receive(op.hlc)
                continue
            self.clock.receive(op.hlc)
            self.store.merge(op)
            self.oplog.append(op)  # la bitácora replica lo remoto
            applied += 1
        self._pushed = len(self.oplog)
        self.server_cursor = cursor
        return {"pushed_to": out, "pulled": len(deltas), "applied": applied,
                "cursor": self.server_cursor}

    # -- lectura ----------------------------------------------------------------
    def read(self, record: str):
        return self.store.read(record)

    def state(self, record: str) -> str:
        v = self.read(record)
        if v is None:
            return f"{self.node}: {record} = <ELIMINADO/tumba>"
        flags = ""
        rec = self.store.records[record]
        conflicted = [f for f, fv in rec.fields.items() if fv.conflict]
        if conflicted:
            flags = f"  [revisar: {', '.join(conflicted)}]"
        return f"{self.node}: {record} = {v}{flags}"
