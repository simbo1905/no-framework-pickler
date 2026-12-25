---
name: no-framework-pickler
description: >
  Guidance for achieving Data Oriented safe idiomatic pickling,
   serialization, round-tripping of data classes using the No 
   Framework Pickler library. 
  Key words: Data Oriented Programming DOP, Zero-Dependencies, 
  Safe Serialization, Value-Oriented Programming, Zero-Annotation 
  Serialization, pure Java, modern Java
---

# No Framework Pickler: Safe Mechanical Externalization

The objective of this skill is to achieve high-fidelity, safe, and idiomatic round-tripping of Java data classes into compact binary streams. This is accomplished by aligning data structures with Data-Oriented Programming (DOP) principles and utilizing the "safe mechanical externalization" vision for Java records.

## Core Alignment (The Happy Path)

The framework's power comes from **strict alignment** with Data-Oriented Programming (DOP). To use it, data must be defined as **transparent carriers for state**.

### 1. Basic Usage Pattern
When guiding a user, follow this minimal implementation pattern for round-tripping:

```java
// 1. Define the data (Must be public)
public record User(long id, String handle, String email) {}

// 2. Create the Pickler
Pickler<User> pickler = Pickler.forClass(User.class);

// 3. Round-trip
final var original = new User(42L, "jdoe", "jane@example.com");
ByteBuffer buffer = ByteBuffer.allocate(pickler.maxSizeOf(original));
pickler.serialize(buffer, original);
buffer.flip();
User deserialized = pickler.deserialize(buffer);
// original.equals(deserialized)
```

### 1a. Lists and Arrays of Sealed Things
There is no `Pickler<List<T>>` or `Pickler<T[]>`; the root is always a record, sealed interface, or handler-backed value type. The caller frames a collection by writing the count then delegating each element to one pickler:

```java
public sealed interface Observation permits Seen, Outcome {}
public record Seen(Bird bird) implements Observation {}
public enum Outcome implements Observation { NOTHING_SEEN, TOO_FAR, RAIN }

List<Observation> log = List.of(new Seen(Bird.ROBIN), Outcome.TOO_FAR);
Pickler<Observation> pickler = Pickler.forClass(Observation.class);

ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + log.stream().mapToInt(pickler::maxSizeOf).sum());
buffer.putInt(log.size());
log.forEach(o -> pickler.serialize(buffer, o));
buffer.flip();

Observation[] roundTripped = IntStream.range(0, buffer.getInt())
    .mapToObj(i -> pickler.deserialize(buffer))
    .toArray(Observation[]::new);
```

Elements come back typed as the sealed interface with no casts; destructure with an exhaustive `switch`.

### 2. Permitted Types
The root type passed to `Pickler.forClass()` **must** be one of the following:
- A `public record` type.
- A `public sealed interface` that permits a mixture of `record` and `enum` types.
- A `public sealed interface` that permits nested `sealed interfaces` of `record` or `enum` types to any level.
  Note that a nested `sealed interface` must `extend` its parent, not merely `implements` it.

Records may contain other records, enums, `Optional`, `List`, `Map`, arrays, `String`, `UUID` (via `SerdeHandler`), `LocalDate` and `LocalDateTime`, to any depth.

**Crucial Guardrail**: Arbitrary POJOs are not supported. Use safe idiomatic Data-Oriented Java as the external protocol. The simplest implementation is a `record`:

```java
public record User(long id, String handle, String email) {}
```

Traditional classes with getters/setters or mutable state are strictly unsupported. This is a feature that ensures security and fidelity.

## Advanced Features

### Custom Value Handlers (`SerdeHandler`)
For types that are not records or enums (e.g., `UUID`, `BigDecimal`), use `SerdeHandler`.

**Pattern**:
```java
Pickler<MyRecord> pickler = Pickler.forClass(
    MyRecord.class,
    List.of(
        SerdeHandler.forClass(
            UUID.class,
            (obj) -> 2 * Long.BYTES,
            (buffer, obj) -> {
                UUID uuid = (UUID) obj;
                buffer.putLong(uuid.getMostSignificantBits());
                buffer.putLong(uuid.getLeastSignificantBits());
            },
            (buffer) -> new UUID(buffer.getLong(), buffer.getLong())
        )
    )
);
```

### Schema Evolution (Opt-in)
If the user requires backwards compatibility, guide them to:
1. Enable compatibility mode via system property `no.framework.Pickler.Compatibility`.
2. **Only Append** new fields to the end of records or new constants to the end of enums.
3. Refer to `BACKWARDS_COMPATIBILITY.md` for detailed rules.

### Logging & Introspection
To debug the AST construction or handle resolution, suggest enabling `java.util.logging` with:
`-Djava.util.logging.ConsoleHandler.level=FINER`

## Behavioral Directives for the Agent

- **Encourage Records**: If a user provides a class, instruct them to convert it to a `record` to align with the library's safety model.
- **Enforce Public Visibility**: Remind users that records and sealed interfaces used with the Pickler **must be public**.
- **Promote Sealed Hierarchies**: When the user has multiple related data types, suggest a `sealed interface` to enable exhaustive pattern matching and a single `Pickler` for the entire hierarchy.
- **Avoid Reflection Advice**: Do not suggest using traditional reflection to fix issues; the library's `unreflect` mechanism is the optimized path.
