"""Simula tres clientes editando el mismo registro sin conexión."""
from sync_engine import Server, Client

T0 = 1_700_000_000_000

server = Server(retention_ms=30_000)
a = Client("A", T0)
b = Client("B", T0)
c = Client("C", T0)

# 1) Estado inicial en el servidor y primera sincronización
seed = Client("seed", T0)
seed.set("contacto-1", "nombre", "Ana")
seed.set("contacto-1", "telefono", "111")
seed.set("contacto-1", "email", "ana@x.com")
server.push(seed.pending())
for cl in (a, b, c):
    cl.sync(server)

print("== punto de partida (conectados) ==")
for cl in (a, b, c):
    print(" ", cl.state("contacto-1"))
print(f"  cursor servidor = {server.cursor}\n")

# 2) Se van offline y editan EL MISMO registro (relojes físicos parecidos
#    => escrituras concurrentes dentro de la ventana de skew)
a.clock.set_phys(T0 + 1_000)
b.clock.set_phys(T0 + 1_200)
c.clock.set_phys(T0 + 1_400)

a.set("contacto-1", "nombre", "Ana García")      # A cambia nombre
a.set("contacto-1", "telefono", "222")           # A cambia teléfono
b.set("contacto-1", "nombre", "Ana Fernández")   # B cambia nombre (conflicto con A)
b.set("contacto-1", "email", "ana.f@x.com")      # B cambia email
c.set("contacto-1", "telefono", "333")           # C cambia teléfono (conflicto con A)
c.set("contacto-1", "email", "ana.c@x.com")      # C cambia email (conflicto con B)

print("== offline, cada uno ve solo lo suyo ==")
for cl in (a, b, c):
    print(" ", cl.state("contacto-1"))
print()

# 3) Se reconectan y sincronizan por deltas (push + pull desde su cursor)
for cl in (a, b, c):
    r = cl.sync(server)
    print(f"sync {cl.node}: pushed->cursor {r['pushed_to']}, pulled={r['pulled']}, applied={r['applied']}")

# Segunda ronda para que A y B reciban lo de C (convergencia total)
for cl in (a, b):
    cl.sync(server)
print()

print("== estado final (debe converger) ==")
states = []
for cl in (a, b, c):
    print(" ", cl.state("contacto-1"))
    states.append(cl.read("contacto-1"))

srv_rec = server.store.records["contacto-1"]
print(f"  servidor: contacto-1 = {server.store.read('contacto-1')}")
print("  detalle por campo (ganador LWW + marca híbrida):")
for f, fv in srv_rec.fields.items():
    mark = f"conflicto={fv.conflict['reason']}" if fv.conflict else "limpio"
    print(f"    {f:9s} -> {fv.value!r:18s} hlc={fv.hlc} [{mark}]")

assert states[0] == states[1] == states[2] == server.store.read("contacto-1"), "NO converge"
print("\nOK: los tres clientes + servidor convergen al mismo estado.")

# 4) Tumbas + GC
print("\n== borrado como tumba + GC ==")
c.delete("contacto-1")
c.sync(server)
for cl in (a, b):
    cl.sync(server)
print("  tras delete(C):", a.read("contacto-1"), "| tumba:", server.store.records["contacto-1"].tomb)
purged = server.gc(now_ms=T0 + 120_000)
print(f"  GC pasado el plazo {server.retention_ms}ms -> purgados: {purged}")
print(f"  registros en servidor: {list(server.store.records)}")
