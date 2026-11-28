# nelt

**Relational applications in Nelua.**

Nelt is a framework for building applications whose tables are programmable interfaces. A relation
can describe stored records, a remote dataset, a directory, or a device. Its implementation decides
how to read and change that data. A database supplies SQL and a query planner; Nelt supplies the
application behavior.

The project combines independently usable libraries with a standalone application host. Its design
takes Rails' conventions and application composition, Algernon's single-file workflow, and Nelua's
native compilation. PostgreSQL and SQLite share an application contract, with storage and cache
policies declared alongside the code. HTTP, optional Lua, templates, and background work belong to
the same project.

> **Status: design stage.** This repository contains a design specification and a runnable
> [compiler example](examples/comptime-routing.nelua). There is no Nelt CLI or database adapter yet.
> The Depot application below is a DSL design study. Its syntax, libraries, and commands still need
> implementation. The first implementation will use ordinary Nelua APIs.

[The application](#the-application) · [Storage and caching](#storage-and-caching) · [Compile-time construction](#compile-time-construction) · [PostgreSQL and SQLite](#postgresql-and-sqlite) · [First implementation](#first-implementation)

## The application

`depot.nelua` manages warehouse stock and reservations for multiple tenants. It exposes writable
tables and HTTP routes, keeps stock and reservations consistent under concurrent requests, and
records events for delivery after commit. A retry of an HTTP reservation request must return its
original result without reserving more stock. Its opening declarations select compatible hosts,
authoritative storage, and two cache layers for reporting.

**DSL design study:** this is proposed Nelt syntax, not a program that today's Nelua compiler can
run. Implementing it requires an application and query compiler as well as the framework libraries.
Names such as `Context`, `transaction`, and `outbox` describe contracts to implement. In particular,
`<comptime>` does not give arbitrary blocks compile-time semantics; Nelt would have to define and
lower every such block. A [working example](#a-working-compiler-example) below demonstrates the
smaller foundation already supported by the fork.

```lua
#syntax 'nelt.syntax'
require 'nelt'

app Depot do
  compatibility <comptime> do
    target postgres, sqlite
    require atomic, savepoints, conditional_writes
    require unique_constraints, check_constraints, foreign_keys
  end

  config <comptime> {
    schema = 'depot',
    page_limit = 200,
    reservation_limit = 1000000
  }

  -- Standalone execution selects one provider with --storage.
  -- An extension uses private backing tables in its host transaction.
  storage db do
    standalone sqlite from runtime.env('DEPOT_DB', 'depot.db')
    standalone postgres from runtime.required('DATABASE_URL')
    embedded from host.transaction
  end

  cache Reports do
    source db
    layer memory capacity 16 MiB ttl 2 seconds
    layer sqlite from runtime.env('DEPOT_CACHE', 'depot-cache.db')
      capacity 256 MiB ttl 30 seconds

    key db.identity, context.tenant_id, context.actor_id,
      context.authorization_epoch, query.fingerprint, query.arguments
    freshness at_most 30 seconds
    invalidate after commit Warehouse, Stock
    inside transaction bypass
    on cache_error bypass
  end

  relation Warehouse stored in db do
    tenant_id: int64
    id: int64 generated
    name: string
    description: string?
    primary tenant_id, id
    unique tenant_id, name
    check #name > 0
  end

  relation Stock stored in db do
    tenant_id: int64
    warehouse_id: int64
    sku: string
    on_hand: int64 = 0
    reserved: int64 = 0
    reorder_at: int64 = 5

    primary tenant_id, warehouse_id, sku
    foreign tenant_id, warehouse_id references Warehouse(tenant_id, id)
    check #sku > 0
    check on_hand >= 0 and reserved >= 0 and reserved <= on_hand
    check reorder_at >= 0

    computed available: int64 = on_hand - reserved
    index tenant_id, warehouse_id
  end

  relation Reservation stored in db do
    tenant_id: int64
    id: uuid generated
    warehouse_id: int64
    sku: string
    units: int64
    reference: string
    state: string = 'held'
    created_at: timestamp = now()

    primary tenant_id, id
    unique tenant_id, reference
    foreign tenant_id, warehouse_id, sku
      references Stock(tenant_id, warehouse_id, sku)
    check units > 0 and units <= config.reservation_limit
    check #reference > 0
    check state == 'held' or state == 'released'
    index tenant_id, created_at
  end

  -- Policies apply to every exposed read and write, including named queries.
  policy Warehouse, Stock do
    tenant tenant_id from context.tenant_id
    allow select to 'stock.read'
    allow insert, update, delete to 'stock.manage'
  end

  policy Reservation do
    tenant tenant_id from context.tenant_id
    allow select to 'stock.read'
    allow insert to 'stock.reserve'
    allow update to 'stock.release'
  end

  outbox Events stored in db do
    Reserved(tenant_id: int64, reservation_id: uuid, units: int64)
    Released(tenant_id: int64, reservation_id: uuid)
  end

  operation Reserve(
    ctx: Context, warehouse: int64, item: string,
    units: int64, reference: string
  ): Reservation do
    ctx:require('stock.reserve')
    check units > 0 and units <= config.reservation_limit
      else fail.invalid('units outside the permitted range')

    transaction db do
      -- Test availability and change it in the same storage operation.
      local changed = update db.Stock
        set reserved = reserved + units
        where tenant_id == ctx.tenant_id
          and warehouse_id == warehouse and sku == item
          and available >= units
      end
      check changed == 1 else fail.conflict('stock unavailable')

      local row = db.Reservation:insert {
        tenant_id = ctx.tenant_id,
        warehouse_id = warehouse, sku = item,
        units = units, reference = reference
      }
      Events:append(Reserved(ctx.tenant_id, row.id, units))
      return row
    end
  end

  operation Release(ctx: Context, reservation_id: uuid): Reservation do
    ctx:require('stock.release')

    transaction db do
      local changed = update db.Reservation
        set state = 'released'
        where tenant_id == ctx.tenant_id
          and id == reservation_id and state == 'held'
      end
      local row = db.Reservation:tenant(ctx.tenant_id):get(reservation_id)
        or_fail fail.not_found('reservation')

      if changed == 1 then
        local restored = update db.Stock
          set reserved = reserved - row.units
          where tenant_id == ctx.tenant_id
            and warehouse_id == row.warehouse_id and sku == row.sku
            and reserved >= row.units
        end
        check restored == 1 else fail.integrity('reservation balance')
        Events:append(Released(ctx.tenant_id, row.id))
      end
      return row
    end
  end

  query LowStock(ctx: Context, warehouse: int64, limit: uint32 = 50) do
    from Stock as s
    join Warehouse as w on
      s.tenant_id == w.tenant_id and s.warehouse_id == w.id
    where s.warehouse_id == warehouse and s.available <= s.reorder_at
    select {
      warehouse = w.name, sku = s.sku,
      available = s.available, reserved = s.reserved
    }
    order by s.available asc, s.sku asc
    take min(limit, config.page_limit)
  end

  local function in_stock(available: int64): boolean
    return available > 0
  end

  -- Public writes enter these routes. db.* is private storage access;
  -- operations use it without recursively calling their own SQL routes.
  mutations <comptime> do
    Warehouse.insert only (name, description) => db.Warehouse.insert
    Warehouse.update only (name, description) => db.Warehouse.update
    Warehouse.delete => db.Warehouse.delete

    Stock.insert only (warehouse_id, sku, on_hand, reorder_at)
      => db.Stock.insert
    Stock.update only (on_hand, reorder_at) => db.Stock.update
    Stock.delete => db.Stock.delete

    Reservation.insert only (warehouse_id, sku, units, reference)
      => Reserve(context, new.warehouse_id, new.sku, new.units, new.reference)
    Reservation.update only (state) when new.state == 'released'
      => Release(context, old.id)
  end

  routes <comptime> do
    mount Warehouse at '/warehouses' expose index, show, create, update, delete

    GET '/warehouses/:warehouse/low-stock'
      => LowStock(context, path.warehouse, query.limit default 50)
      authorize 'stock.read'
      cache Reports
    GET '/reservations/:id'
      => Reservation.get(context, path.id)

    POST '/reservations'
      => Reserve(context, body.warehouse_id, body.sku, body.units, body.reference)
      authorize 'stock.reserve'
      idempotent header('Idempotency-Key') in db

    POST '/reservations/:id/release' => Release(context, path.id)

    errors invalid => 400, forbidden => 403, not_found => 404, conflict => 409
    errors otherwise => 500 with generic_message
  end

  -- Run explicitly in the standalone host or a companion worker.
  worker DeliverEvents every 1 second do
    local url = runtime.required('DEPOT_WEBHOOK_URL')
    for delivery in Events:claim(limit = 1, lease = 30 seconds) do
      local response = http.post_json(url, delivery.event, {
        idempotency_key = delivery.id,
        timeout = 5 seconds
      })
      if response.ok then delivery:ack() end
      -- Unacknowledged deliveries become eligible when their leases expire.
    end
  end

  expose postgres do
    schema config.schema
    table Warehouse as 'warehouses' writable
    table Stock as 'stock' writable
    table Reservation as 'reservations' writable
    function LowStock as 'low_stock'
    function in_stock immutable
  end

  expose sqlite do
    table Warehouse as 'warehouses' writable
    table Stock as 'stock' writable
    table Reservation as 'reservations' writable
    table_function LowStock as 'low_stock'
    function in_stock deterministic
  end

  expose native do
    operation Reserve, Release
    query LowStock
  end
end
```

The schema, operations, and exposure declarations live together. The host supplies authenticated
context and storage. `Context` is injected into SQL and HTTP calls; it is never decoded from their
public arguments. The application supplies the rules.

- **Tenant identity comes from the host.** Clients cannot assign `tenant_id`. Read policies apply
  before joins, aggregates, and limits; native operation calls require the same trusted context as
  SQL and HTTP calls.
- **Reservations consume stock atomically.** A conditional update succeeds only while enough stock
  remains. A failed insert, constraint check, or event append rolls the operation back. Releasing an
  already released reservation does not replenish stock twice.
- **HTTP retries have durable receipts.** The idempotency wrapper authenticates and authorizes
  first, then serializes requests by tenant, actor, operation, and key. It stores the normalized
  input and original result in the same transaction as the write. Reusing a key with different input
  is a conflict. Ordinary SQL inserts retain their uniqueness behavior.
- **Events are committed data.** The worker claims only committed events, acknowledges with lease
  ownership, and delivers at least once. A consumer must deduplicate by event ID; a crash after
  sending and before acknowledgment can cause a repeat delivery.
- **Writes are explicitly bounded.** Clients can manage stock, but cannot assign `reserved`, change
  a reservation's identity, or delete its history. Private backing storage enforces checks,
  uniqueness, and restrictive foreign keys. Every public write still passes through policy and
  mutation dispatch.

`transaction db` joins an existing host transaction and uses a savepoint for the operation. In
standalone execution it opens a transaction when needed. Returning from an operation never commits a
caller's SQL transaction. The host must provide the declared guarantees before mounting this
application.

### The SQL interface

Assume warehouse `7` contains stock for `sensor-v4`. With the PostgreSQL extension mounted and an
authorized tenant context established, the intended interface is:

```sql
BEGIN;

INSERT INTO depot.reservations (warehouse_id, sku, units, reference)
VALUES (7, 'sensor-v4', 3, 'order-1042')
RETURNING id, state;

SELECT warehouse, sku, available
FROM depot.low_stock(7, 20);

UPDATE depot.reservations
SET state = 'released'
WHERE reference = 'order-1042';

ROLLBACK;
```

The final rollback must undo the stock changes, reservation, and pending events. The SQLite target
exposes the same application operations through virtual tables; its SQL spelling and result features
follow SQLite's interface.

## Storage and caching

`storage db` declares alternatives for one authoritative store. A standalone application selects
SQLite or PostgreSQL at startup. An embedded application binds to its database host's current
transaction. The choice does not change the relation definitions or operation bodies, and switching
providers is an explicit deployment and data-migration decision.

The `Reports` cache serves the HTTP low-stock report through three steps: process memory, a local
SQLite cache file, then the selected authoritative store. The SQLite cache is disposable derived
data and can sit in front of either provider.

| Declaration | Contract |
| --- | --- |
| Layer order and capacity | Try layers in declaration order, promote hits, and evict within the stated entry-byte budgets. |
| Scoped keys | Include source identity, tenant, actor, current authorization epoch, and typed arguments. The query fingerprint covers its expression, projection, and schema. Authorization runs before lookup. |
| Freshness | Measure age from the start of the source read's snapshot and carry its deadline through every layer. Query completion and promotion never renew source age. The report may be up to 30 seconds old; an expired entry or fill cannot be served. |
| Commit invalidation | Record invalidation with the authoritative write and publish it after commit. Invalidation can shorten the freshness window; it does not promise immediate agreement across processes. |
| Failure and transactions | Cache failures fall through to the source. Source failures are reported. Mutation checks and reads in an existing caller transaction bypass the cache; uncommitted data is never published. |

Caching is enabled on the HTTP route explicitly. An uncached fill opens its own source read
transaction. The SQL export of `LowStock` uses the database's authoritative transaction view.
Reservations always check live stock. A report's freshness policy therefore cannot decide whether a
write is allowed.

An invalidation lost to a process crash must be recoverable from the durable record. Changes made
outside Nelt need a change feed for early eviction; the freshness bound still applies without one. A
failed refresh cannot extend an entry's lifetime or turn the cache into a writable fallback
database.

The compiler can validate the cache graph, its typed keys, and the queries it serves. File paths,
connections, entries, leases, and eviction remain runtime work. Static descriptors hold resource
IDs; generated initialization resolves their runtime bindings.

## Compile-time construction

Nelt targets [Spaceghost's Nelua fork][nelua], documented at [nelua.tech](https://nelua.tech/). The
language provides three distinct tools for building the framework:

| Mechanism | Proposed use |
| --- | --- |
| Syntax extensions | Parse declarations such as `relation` and `routes`, then lower them into ordinary Nelua syntax trees. |
| Typed compile-time evaluation | Validate static descriptor values and construct column maps, capability sets, route lookup data, and cache policy metadata. |
| Lua preprocessing and type inspection | Generate records, typed accessors, codecs, dispatch functions, and host callback bindings. |

These mechanisms have different boundaries. [Syntax extension builders][syntax-extension-source]
run after parsing and before type analysis, and return ordinary Nelua syntax trees. They can emit
preprocessor constructs for later type-aware generation, but cannot directly resolve types at the
parsing stage. [Preprocessing and analysis][preprocessor-source] then proceed incrementally as
nodes are visited.

The example's SQL-shaped `from`, `where`, `select`, and `update` forms require a query expression
model with column resolution, parameter binding, type checks, and SQL NULL semantics. Parsing those
words does not supply that model. Similarly, named arguments, default operation parameters, and
units such as `16 MiB` are proposed syntax to lower explicitly. The complete application DSL is a
substantial frontend, and is not a prerequisite for the initial library implementation.

The fork's [CTFE evaluator][ctfe] supports scalar values, strings, enums, fixed arrays, and ordinary
records. It currently excludes pointer-bearing records, optionals, variants, closures, dynamic
containers, and external I/O. Route descriptions therefore carry stable handler IDs; preprocessing
connects those IDs to generated functions. Nullable application rows and runtime callbacks are
separate from the data evaluated by CTFE.

The proposed `routes <comptime>` block describes static route structure; the block itself is not a
native Nelua construct. Request paths, credentials, query parameters, and payloads are runtime
values. Likewise, `now()` would run when a record is created; a database URL or webhook secret would
be read by the host at runtime. Transaction completion, error propagation, cache expiry, and event
delivery require runtime implementations. Compile-time checks can validate declared capabilities;
adapter tests must establish whether the host actually provides them.

### A working compiler example

[`examples/comptime-routing.nelua`](examples/comptime-routing.nelua) uses ordinary Nelua syntax and
the built-in Lua preprocessor. It was compiled and run with [Spaceghost/nelua at
`0ee4de2`][verified-compiler]. It contains:

- A typed cache policy with two fixed layers, validated by a `<comptime>` function.
- Route descriptions checked for duplicate method/path pairs by the Lua preprocessor.
- A dispatcher generated as direct calls to ordinary typed handler functions.

With that compiler available as `nelua`, run:

```sh
nelua examples/comptime-routing.nelua
```

Expected output:

```text
comptime configuration and generated routing OK
```

Two negative checks were also verified: adding a duplicate `GET /stock` route fails compilation,
and setting a layer's TTL to 31 seconds with a maximum age of 30 fails compile-time evaluation.

This example establishes configuration validation and exact method/path dispatch. Its handlers
return test status codes; it does not implement an HTTP server, database access, or cache storage.
The cache validator checks configuration values. Enforcing freshness still requires runtime
timestamps and expiry behavior.

### Routes in both directions

HTTP routing selects an operation from a method and path. Relational routing selects one from a
table, mutation kind, and permitted set of changed columns. Both produce typed calls into
application code.

For the example, compilation should check that every route names a valid operation, supplies its
required arguments, and returns an encodable result. It should reject duplicate or ambiguous paths
and overlapping mutation rules. The generated HTTP dispatcher must distinguish an unknown path from
an unsupported method and parse path parameters with bounds checks.

A static route map needs no runtime discovery. Host APIs still require initialization: a SQLite
extension, for example, must register its generated callbacks with each connection. Compile-time
construction removes the work that can be known beforehand.

The compiler also generates the schema descriptors used by adapters, documentation, and
introspection. A schema fingerprint detects a changed interface; an explicit migration determines
how stored data changes. The planned syntax layer lowers to public library APIs so applications can
use ordinary Nelua where it reads better.

## Libraries and hosts

The implementation will keep the libraries, adapters, and executable in one repository. Each layer
has a defined responsibility, keeping the application core usable on its own.

| Layer | Responsibility |
| --- | --- |
| Schema and expressions | Column types, nullable values, validation, projections, and query expressions. |
| Relations and operations | Cursors, reads, writes, policies, and explicit error results. |
| Storage and transactions | Provider capabilities, transaction enlistment, migrations, and durable events. |
| Database adapters | Planner integration, host values, memory ownership, callbacks, and error translation. |
| Application host | Configuration, HTTP, templates, optional Lua, workers, development reload, and packaging. |

Applications can grow from one file into modules without changing these contracts. A mount supplies
its own namespace, configuration, storage, and identity mapping. Native mounts in one process share
an address space; namespacing alone provides no isolation from faulty or untrusted native code.

The intended development interface is:

```sh
nelt serve depot.nelua --storage sqlite
nelt sql depot.nelua --storage postgres
nelt build depot.nelua --target sqlite
nelt build depot.nelua --target postgres
nelt inspect depot.nelua --emit c,sql,routes
```

These commands are design targets. The server build includes its selected HTTP and worker
facilities. An extension build includes the selected database adapter and application logic. A
native library exposes typed calls through a generated C ABI. Compiler Lua runs at build time;
embedding a Lua interpreter is a separate application choice.

## PostgreSQL and SQLite

The interfaces below exist in the host projects. **All Nelt integrations remain planned.**

| Target | Integration path | Boundary |
| --- | --- | --- |
| PostgreSQL | [Foreign data wrappers][pg-fdw] for tables; separate extension functions for scalar and set-returning calls. | Write callbacks support insert, update, and delete. The adapter must implement transaction handling and build against the selected PostgreSQL major version. |
| SQLite | [Virtual tables][sqlite-vtab] for relations; [application-defined functions][sqlite-functions] for scalar, aggregate, and window calls. | `xUpdate` handles writes. Transaction and savepoint callbacks are separate obligations. Table-valued functions use the virtual-table interface. |

The compatibility declaration selects a portable type contract. The initial mappings proposed for
stored values are:

| Nelt type | PostgreSQL | SQLite | Required behavior |
| --- | --- | --- | --- |
| `int64` | `bigint` | `INTEGER` | Checked signed 64-bit values. |
| `boolean` | `boolean` | `INTEGER` | Accept only true/false or the adapter's checked 0/1 representation. |
| `string` | `text` | `TEXT` | Valid UTF-8, no embedded NUL in the portable profile, explicit comparison rules. |
| `uuid` | `uuid` | 16-byte `BLOB` | One canonical byte representation across codecs. |
| `timestamp` | `timestamptz` | `INTEGER` | UTC microseconds; SQLite uses the Unix epoch. Validate the shared range and precision. |

`T?` maps to SQL NULL. An omitted field in a patch is distinct from a field explicitly set to NULL.
Generated columns, identities, and tenant fields are assigned by their declared rules. Unsupported
mappings fail validation rather than being silently coerced.

DuckDB and browser builds remain follow-on adapters, each requiring its own conformance tests.
[minipg][minipg] is an experimental way to package PostgreSQL using [Hyper9][hyper9]. Its [current
manual][minipg-manual] lists third-party extensions as pending custom-image support, so hosting
Nelt's FDW there remains separate work.

### Writes have a contract

A provider declares its actual capabilities: supported mutations, stable row identity, atomicity,
savepoints, isolation, and any batch or pushdown operations. The adapter verifies them against the
application and host requirements. It must refuse a mount or operation whose guarantees cannot be
met.

An FDW callback does not make an external service transactional. An independent connection to
another database does not automatically join the caller's transaction. The reservation example
requires backing storage that participates in the host transaction; a remote API or physical device
would need a different contract, such as a committed command queue.

Constraints must be enforced by the provider or generated storage layer. Foreign-table or
virtual-table declarations alone do not establish the example's uniqueness, foreign keys, or
concurrency guarantees. A multi-row SQL statement must also retain the host's failure semantics:
rejecting one row cannot leave earlier rows committed independently.

For updates, `only` describes permitted logical value changes. SQLite's [write
callback][sqlite-vtab] can receive a complete replacement row, so the adapter compares normalized
old and new values to protect other columns. It does not promise to distinguish an omitted column
from an assignment that leaves its value unchanged. Identity and tenant values remain immutable.

### Queries keep their meaning

An adapter may push a predicate, projection, ordering, or limit into a provider only when the
provider can preserve the host's semantics. Remaining predicates stay with the host. A limit cannot
be pushed below filtering that still needs to run.

The conformance contract includes SQL NULL behavior, collation, numeric range, timestamps,
cancellation, and row lifetime. A Nelua optional represents a nullable value; SQL comparisons still
require three-valued logic. Type conversion must report an unsupported or lossy mapping. It must
never silently narrow a column because another host has a smaller type.

## First implementation

The first release should demonstrate one relation in native Nelua, SQLite, and PostgreSQL, with the
same verified read and write behavior. Work proceeds in five increments:

1. **Schema and native kernel.** Ordinary Nelua APIs for typed descriptors, explicit errors, cursor
   ownership, and generated accessors. Pin the Nelua compiler revision and retain generated C for
   inspection. Establish each generated call's library equivalent before introducing syntax.
2. **SQLite adapter.** Reads, scalar functions, virtual-table writes, transaction rollback, and
   savepoints. Check results against ordinary SQLite tables containing the same data.
3. **PostgreSQL adapter.** FDW scans and mutations, extension functions, memory contexts, error
   boundaries, and transaction enlistment. Check results against ordinary PostgreSQL tables.
4. **The Depot application.** Implement its behavior in one file using ordinary Nelua APIs, add
   HTTP dispatch and durable workers, and test concurrent reservations, tenant boundaries, retries,
   and crashes around event delivery. Add concise syntax where its lowering has been demonstrated.
5. **Layered reads.** Implement the declared memory and SQLite caches against both providers. Test
   expiry through promotions, authorization changes, rolled-back writes, lost invalidations, and
   source failure. Additional hosts follow this compatibility baseline.

Tests must cover failed multi-row writes, outer rollback, savepoint rollback, and two callers
competing for the last available unit. Generated adapters should agree with independent reference
tables; having two generated adapters share the same bug is insufficient.

For small native kernels, follow Nelua's [C-hosted and runtime-free guidance][runtime-free]: pass
storage explicitly, retain ABI checks, and audit the generated object. The complete database or
server still has its own runtime and allocations. Disabling Nelua's GC alone proves neither
allocation freedom nor safe host integration.

Measure scan and mutation overhead against equivalent handwritten C extensions, including
allocations, startup, binary size, and compilation time. Report the workload, compiler, host
version, and hardware with every result. Performance claims begin with reproducible measurements.

## Foundations

[Nelua][nelua] supplies the language and compiler. [Rails][rails] informs the library conventions and composition of applications. [Algernon][algernon] informs the standalone host and single-file development experience. PostgreSQL and SQLite supply the first database interfaces.

[nelua]: https://github.com/Spaceghost/nelua
[ctfe]: https://github.com/Spaceghost/nelua/blob/master/docs/pages/comptime.md
[verified-compiler]: https://github.com/Spaceghost/nelua/commit/0ee4de241eb4e34a85bb71e5a08e8ccb5867e329
[syntax-extension-source]: https://github.com/Spaceghost/nelua/blob/0ee4de241eb4e34a85bb71e5a08e8ccb5867e329/lualib/nelua/syntaxext.lua
[preprocessor-source]: https://github.com/Spaceghost/nelua/blob/0ee4de241eb4e34a85bb71e5a08e8ccb5867e329/lualib/nelua/preprocessor.lua
[runtime-free]: https://github.com/Spaceghost/nelua/blob/master/docs/pages/runtime-free.md
[pg-fdw]: https://www.postgresql.org/docs/current/fdw-callbacks.html
[sqlite-vtab]: https://sqlite.org/vtab.html
[sqlite-functions]: https://sqlite.org/appfunc.html
[minipg]: https://github.com/progrium/minipg
[minipg-manual]: https://github.com/progrium/minipg/blob/main/MANUAL.md
[hyper9]: https://github.com/progrium/hyper9
[rails]: https://guides.rubyonrails.org/engines.html
[algernon]: https://github.com/xyproto/algernon
