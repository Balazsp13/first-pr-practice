# Állapotgép-keretrendszer — tervezési döntések

Ez a dokumentum azt írja le, **miért így** épül fel a `workflow/` csomag.
A cél: háttérben futó, több lépéses folyamatok (pipeline-ok) megbízható
végrehajtása retry-jal, időzítéssel és visszagörgetéssel.

## 1. Mit old meg és mit nem

**Megoldja:** hosszan futó folyamat állapotának perzisztálása, lépések
újrapróbálása, időzített ébresztés, külső eseményre várakozás, hibás folyamat
visszagörgetése, teljes audit-napló, több worker párhuzamos futása.

**Nem célja:** elosztott tranzakció, exactly-once kézbesítés (ilyen nincs),
big-data mennyiségű esemény, vizuális folyamatszerkesztő. Ezek vagy
lehetetlenek, vagy külön termék.

## 2. Az alapmodell: négyféle állapot

A legtöbb hiba abból ered, hogy a klasszikus „action az átmeneten" modellben
nem egyértelmű, mi történik újrapróbáláskor. Itt ezért **a munka az
állapothoz tartozik**, nem az átmenethez:

| Fajta | Mit jelent | Ki mozdítja tovább |
|---|---|---|
| `action` | dolgozó lépés, van handlere | a handler által visszaadott esemény |
| `wait` | parkolópálya | külső `send()` vagy timeout |
| `compensate` | saga-visszagörgetés | a motor, ha elfogytak a kompenzációk |
| `final` / `failed` | végállapot | senki |

Ennek a következménye a legfontosabb tulajdonság: **egy összeomlás utáni
helyreállítás = „lépj be újra ugyanabba az állapotba"**. Nem kell kitalálni,
hogy egy félbemaradt átmenet meddig jutott.

## 3. A végrehajtás szerződése

```
claim (lízing)  ->  handler futtatása  ->  új állapot + történet mentése
```

Egy tick = egy lépés = egy mentés. Ebből következik:

* **at-least-once**: ha a processz a handler után, mentés előtt hal meg, a
  lépés újra lefut. Ezért kap minden handler **stabil idempotencia-kulcsot**
  (`{run_id}:{állapot}`), amivel a külső rendszer deduplikálhat. Ez a kulcs
  retry esetén *nem* változik — pont ez a lényege.
* **a döntés tiszta, a hatás nem**: az átmenet-feloldás (`resolve_transition`)
  mellékhatásmentes függvény, így külön tesztelhető a handlerek futtatásától.
* **a handler nem ír közvetlenül állapotot**: `Result(event, patch)`-t ad
  vissza, a kontextus-módosítást a motor alkalmazza a mentéssel együtt.

## 4. Retry: politika, nem elszórt `try/except`

A `RetryPolicy` a lépéshez van kötve, nem globális. Három dolgot rögzít:

* **mennyit** (`max_attempts`),
* **mennyit várjon** (exponenciális backoff `max_backoff` plafonnal,
  jitterrel — a jitter nélkül minden elakadt futás egyszerre ébredne fel és
  megismételné a terhelési csúcsot),
* **mire** (`retry_on`). Ez a legfontosabb és leggyakrabban kihagyott elem:
  hálózati hibát érdemes újrapróbálni, validációs hibát soha. Utóbbi azonnal
  a dead letterbe kerül, nem éget el négy próbálkozást.

Ha elfogytak a próbálkozások, a motor a fenntartott `__failed__` eseményt
küldi. Ezt **kötelező lekezelni** — vagy átmenettel, vagy a workflow
`failure_state` mezőjével. A validáció nem enged át olyan definíciót, ahol
egy lépés hibaága a semmibe vezet.

## 5. Időzítés: egyetlen mező

Nincs külön timer-tábla. Minden időzítés az `available_at` oszlopba kerül:
a backoff, a `wait` állapot timeoutja és az azonnali folytatás is. A worker
lekérdezése emiatt mindig ugyanaz marad:

```sql
WHERE status IN ('running','waiting') AND available_at <= now
```

Ez egyetlen indexszel (`status, available_at`) kiszolgálható, és nincs benne
külön ütemező, ami elromolhat.

## 6. Párhuzamosság: lízing + optimista zárolás

Két, egymást kiegészítő védelem:

* **lízing** (`leased_until`, `lease_owner`): a felvett futáshoz más worker
  nem nyúl. Ha a worker összeomlik, a lízing **magától lejár** — nincs
  ragadós zár, nincs kézi felszabadítás.
* **`revision`**: minden mentés ellenőrzi, hogy közben más nem írta-e felül a
  futást. Ütközéskor `ConcurrencyError`, a tick kihagyja a futást — a
  következő körben újra próbálja.

Postgresen ugyanez a séma `SELECT ... FOR UPDATE SKIP LOCKED`-kal még
hatékonyabb; az absztrakció miatt a motor nem változik.

## 7. Saga: visszagörgetés a történetből

Minden `action` állapothoz megadható `compensation`. Ha a folyamat
`compensate` állapotba kerül, a motor a **sikeresen lefutott lépéseket
fordított sorrendben** kompenzálja, lépésenként külön mentéssel — így a
visszagörgetés is retry-zik és túlél egy újraindulást. A kompenzáció külön
idempotencia-kulcsot kap (`...:compensate`), hogy ne ütközzön az eredeti
hívással.

## 8. A validáció az első védvonal

A definíció tiszta adat, ezért indulás előtt teljesen ellenőrizhető. A motor
elutasítja azt a workflow-t, amelyben:

* deklarált kimenetre (`emits`) nincs átmenet — **ez akadályozza meg a
  csendben elnyelt ágakat**;
* nincs lekezelve a hibaág;
* van elérhetetlen állapot vagy kivezetés nélküli `wait`;
* timeout van átmenet nélkül (vagy fordítva);
* ugyanarra az eseményre két őrfeltétel nélküli átmenet van;
* nincs elérhető sikeres végállapot.

Ezek a hibák így deploykor derülnek ki, nem hajnali háromkor.

## 9. Verziózás

A futás eltárolja, melyik `version`-nel indult, és **végig azzal fut**. Új
verzió publikálása így nem töri el a félig kész folyamatokat; a régi
definíciót addig kell regisztrálva tartani, amíg fut belőle példány.

## 10. Megfigyelhetőség

A `history` tábla append-only, és minden érdemi eseményt rögzít
(`step_started`, `retry_scheduled`, `step_failed`, `transition`,
`compensation_succeeded`, ...). Ez egyszerre audit-napló, hibakeresési
eszköz és a kompenzáció alapja. Külön logolás nélkül is megválaszolható a
„miért itt áll ez a rendelés?" kérdés.

## 11. Tesztelhetőség

A motor sehol nem hívja a `datetime.now()`-t közvetlenül: a `ManualClock`-kal
a backoff és a timeout determinisztikusan, valódi várakozás nélkül
tesztelhető. A `drain()` addig futtat, amíg van azonnali munka — ettől egy
teljes pipeline tesztje pár sor.

## 12. Ajánlott munkafolyamat-minták

1. **Egy lépés = egy külső hívás.** Ha egy handler két rendszert hív, az
   újrapróbálás felemás állapotot hagy maga után.
2. **A handler legyen idempotens** — használd a kapott kulcsot.
3. **A kontextus kicsi legyen**: azonosítók és döntéshez kellő adatok, ne
   teljes payloadok. A nagy adat a saját tárhelyén marad, a kontextusba a
   hivatkozás kerül.
4. **Nevezd az állapotokat a folyamat nyelvén** (`awaiting_delivery`), ne
   technikai lépésekként (`step3`).
5. **Minden `wait` kapjon timeoutot**, kivéve ha tényleg örökre várhat.
6. **Tervezd meg a dead lettert**: hová kerül, ki nézi, hogyan lehet
   újraindítani. A `failed` állapot nem szemetes, hanem munkasor.

## 13. Bővítési pontok

Az alábbiak szándékosan nem kerültek bele, de az absztrakciók készen állnak rá:

* **Postgres-tároló** (`Store` protokoll implementálása, `SKIP LOCKED`).
* **Párhuzamos ágak (fork/join)** — ehhez a `Run` gyerekfutásokat kapna, és
  egy `join` állapotfajta várná meg őket.
* **Al-workflow hívás** (egy lépés, ami másik workflow-t indít és bevárja).
* **Metrikák**: a `_log` egyetlen pontja, ahonnan Prometheus-számlálók
  kivezethetők.
* **Admin CLI / API**: futás újraindítása dead letterből, kontextus javítása,
  elakadt futások listája (a `list_runs` már kész).
* **Diagram-generálás**: a definíció tiszta adat, Mermaid-rajz pár sor belőle.
