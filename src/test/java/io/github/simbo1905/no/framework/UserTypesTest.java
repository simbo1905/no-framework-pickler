// SPDX-FileCopyrightText: 2025 Simon Massey
// SPDX-License-Identifier: Apache-2.0
//
package io.github.simbo1905.no.framework;

import io.github.simbo1905.LoggingControl;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.Arrays;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

public class UserTypesTest {

  @BeforeAll
  static void setupLogging() {
    LoggingControl.setupCleanLogging();
  }

  // 6. UserTypesTest
  // Purpose: Test enums, records, interfaces, and recursive structures
  @SuppressWarnings("unused")
  public enum Priority {LOW, MEDIUM, HIGH}

  public record ComplexRecord(String name, int value) {
  }

  public sealed interface Animal permits Dog, Cat {
  }

  public record Dog(String name) implements Animal {
  }

  public record Cat(String name) implements Animal {
  }

  public record EnumTypesRecord(ArrayTypesTest.Color color, Priority priority) {
  }

  public record RecordTypesRecord(ArrayTypesTest.SimpleRecord simple, ComplexRecord complex) {
  }

  public record InterfaceTypesRecord(Animal animal) {
  }

  // Recursive record for tree structure
  public record TreeNode(String value, TreeNode left, TreeNode right) {
  }

  public record RecursiveTypesRecord(TreeNode tree) {
  }


  @Test
  void testEnumTypes() {
    final var record = new EnumTypesRecord(ArrayTypesTest.Color.GREEN, Priority.HIGH);
    final var pickler = Pickler.forClass(EnumTypesRecord.class);
    final var maxSizeOfRecord = pickler.maxSizeOf(record);
    final ByteBuffer buffer = ByteBuffer.allocate(maxSizeOfRecord + 64); // Add some extra space for safety
    final int bytesWritten = pickler.serialize(buffer, record);
    assertThat(bytesWritten).isLessThanOrEqualTo(maxSizeOfRecord);
    buffer.flip();
    final var deserialized = pickler.deserialize(buffer);
    assertThat(deserialized).isEqualTo(record);
  }

  @Test
  void testRecordTypes() {
    final var record = new RecordTypesRecord(new ArrayTypesTest.SimpleRecord(123), new ComplexRecord("test", 456));
    final var pickler = Pickler.forClass(RecordTypesRecord.class);
    final var maxSizeOfRecord = pickler.maxSizeOf(record);
    final ByteBuffer buffer = ByteBuffer.allocate(maxSizeOfRecord + 64); // Add some extra space for safety
    final int bytesWritten = pickler.serialize(buffer, record);
    assertThat(bytesWritten).isLessThanOrEqualTo(maxSizeOfRecord);
    buffer.flip();
    final var deserialized = pickler.deserialize(buffer);
    assertThat(deserialized).isEqualTo(record);
  }

  @Test
  void testInterfaceTypes() {
    final var pickler = Pickler.forClass(InterfaceTypesRecord.class);

    final var record1 = new InterfaceTypesRecord(new Dog("Fido"));
    final var maxSizeOfRecord1 = pickler.maxSizeOf(record1);
    final ByteBuffer buffer1 = ByteBuffer.allocate(maxSizeOfRecord1 + 64);
    final int bytesWritten1 = pickler.serialize(buffer1, record1);
    assertThat(bytesWritten1).isLessThanOrEqualTo(maxSizeOfRecord1);
    buffer1.flip();
    final var deserialized1 = pickler.deserialize(buffer1);
    assertThat(deserialized1).isEqualTo(record1);

    final var record2 = new InterfaceTypesRecord(new Cat("Whiskers"));
    final var maxSizeOfRecord2 = pickler.maxSizeOf(record2);
    final ByteBuffer buffer2 = ByteBuffer.allocate(maxSizeOfRecord2 + 64);
    final int bytesWritten2 = pickler.serialize(buffer2, record2);
    assertThat(bytesWritten2).isLessThanOrEqualTo(maxSizeOfRecord2);
    buffer2.flip();
    final var deserialized2 = pickler.deserialize(buffer2);
    assertThat(deserialized2).isEqualTo(record2);
  }

  @Test
  void testRecursiveTypes() {
    final var tree = new TreeNode("root", new TreeNode("left", null, null), new TreeNode("right", null, null));
    final var record = new RecursiveTypesRecord(tree);
    final var pickler = Pickler.forClass(RecursiveTypesRecord.class);
    final var maxSizeOfRecord = pickler.maxSizeOf(record);
    final ByteBuffer buffer = ByteBuffer.allocate(maxSizeOfRecord + 64); // Add some extra space for safety
    final int bytesWritten = pickler.serialize(buffer, record);
    assertThat(bytesWritten).isLessThanOrEqualTo(maxSizeOfRecord);
    buffer.flip();
    final var deserialized = pickler.deserialize(buffer);
    // TreeNode has circular dependency - should use standard ManySerde
    assertThat(pickler).isInstanceOf(ManySerde.class);
    assertThat(deserialized).isEqualTo(record);
  }

  // Linear dependency test types (no cycles)
  public record Address(String street, String city, String zip) {}
  public record Customer(String name, String email, Address address) {}
  public record Product(String sku, String name, double price) {}
  public record OrderItem(Product product, int quantity) {}
  public record Order(Customer customer, OrderItem[] items, String orderDate) {}

  @Test
  void testLinearDependencyOptimization() {
    // This hierarchy has NO circular dependencies - should be optimized
    final var address = new Address("123 Main St", "Springfield", "12345");
    final var customer = new Customer("John Doe", "john@example.com", address);
    final var product = new Product("SKU001", "Widget", 19.99);
    final var orderItem = new OrderItem(product, 2);
    final var order = new Order(customer, new OrderItem[]{orderItem}, "2024-01-15");
    
    final var pickler = Pickler.forClass(Order.class);
    
    // Should use optimized ManySerde with immutable maps (Map.copyOf)
    assertThat(pickler).isInstanceOf(ManySerde.class);
    final var manySerde = (ManySerde<?>) pickler;
    
    // Test serialization/deserialization works correctly
    final var maxSizeOfRecord = pickler.maxSizeOf(order);
    final ByteBuffer buffer = ByteBuffer.allocate(maxSizeOfRecord + 64);
    final int bytesWritten = pickler.serialize(buffer, order);
    assertThat(bytesWritten).isLessThanOrEqualTo(maxSizeOfRecord);
    buffer.flip();
    final var deserialized = pickler.deserialize(buffer);
    assertThat(deserialized.customer()).isEqualTo(order.customer());
    assertThat(deserialized.orderDate()).isEqualTo(order.orderDate());
    assertArrayEquals(deserialized.items(), order.items());
  }

  // Circular dependency test types
  public record NodeA(String name, NodeB nodeB) {}
  public record NodeB(String name, NodeA nodeA) {}

  @Test
  void testCircularDependencyFallback() {
    // This hierarchy has circular dependencies - should use standard resolution
    final var nodeA = new NodeA("A", null);
    final var nodeB = new NodeB("B", nodeA);
    final var updatedNodeA = new NodeA("A", nodeB);
    
    final var pickler = Pickler.forClass(NodeA.class);
    
    // Should use standard ManySerde with lazy resolution
    assertThat(pickler).isInstanceOf(ManySerde.class);
    
    // Test basic functionality (even though we can't serialize circular refs)
    assertThat(pickler.maxSizeOf(updatedNodeA)).isGreaterThan(0);
  }

  /// A sealed interface can be the root type of a pickler. There is no top-level List or array pickler,
  /// so a collection of sealed things is framed by writing the count then delegating each element to
  /// the one Pickler<Bird> which dispatches on the concrete record's type signature.
  @Test
  void testListOfSealedInterfaceRoot() {
    List<Bird> animals = List.of(
        new Robin("Fido"),
        new BigBird("Big Bird", 2)
    );

    Pickler<Bird> pickler = Pickler.forClass(Bird.class);

    // size: a count prefix + each element's pessimistic maximum size
    int size = Integer.BYTES + animals.stream().mapToInt(pickler::maxSizeOf).sum();
    ByteBuffer buffer = ByteBuffer.allocate(size);

    // write the count ourselves; the pickler handles one element at a time
    buffer.putInt(animals.size());
    animals.forEach(animal -> pickler.serialize(buffer, animal));
    buffer.flip();

    // read the count back then each element arrives as the interface type - no casts
    int count = buffer.getInt();
    List<Bird> roundTripped = IntStream.range(0, count)
        .mapToObj(i -> pickler.deserialize(buffer))
        .toList();

    assertThat(roundTripped).containsExactlyElementsOf(animals);

    // exhaustive pattern match straight back into the concrete records
    List<String> described = roundTripped.stream().map(animal -> switch (animal) {
      case BigBird(String name, int wingspan) -> name + " wingspan=" + wingspan;
      case Robin(String name) -> name + " robin";
    }).toList();
    assertThat(described).containsExactly("Fido robin", "Big Bird wingspan=2");
  }

  /// The same framing works when the sealed hierarchy mixes records and an enum: the one Pickler<Species>
  /// dispatches to an EnumSerde or a RecordSerde depending on the concrete type signature on the wire.
  @Test
  void testListOfSealedInterfaceMixingRecordAndEnum() {
    List<Species> things = List.of(
        new Predator("Eagle", 2.1),
        Flightless.PENGUIN,
        new Predator("Alicorn", 9.9),
        Flightless.OSTRICH
    );

    Pickler<Species> pickler = Pickler.forClass(Species.class);

    int size = Integer.BYTES + things.stream().mapToInt(pickler::maxSizeOf).sum();
    ByteBuffer buffer = ByteBuffer.allocate(size);

    buffer.putInt(things.size());
    things.forEach(thing -> pickler.serialize(buffer, thing));
    buffer.flip();

    int count = buffer.getInt();
    List<Species> roundTripped = IntStream.range(0, count)
        .mapToObj(i -> pickler.deserialize(buffer))
        .toList();

    assertThat(roundTripped).containsExactlyElementsOf(things);

    // exhaustive pattern match: record pattern and enum constant in the same switch
    List<String> described = roundTripped.stream().map(thing -> switch (thing) {
        case Predator(String name, double wingspan) -> name + " wingspan=" + wingspan;
        case Flightless.PENGUIN -> "penguin";
        case Flightless.OSTRICH -> "ostrich";
    }).toList();
    assertThat(described).containsExactly("Eagle wingspan=2.1", "penguin", "Alicorn wingspan=9.9", "ostrich");
  }

  public sealed interface Species permits Predator, Flightless {}
  public record Predator(String name, double wingspan) implements Species {}
  public enum Flightless implements Species { PENGUIN, OSTRICH }

  /// Same framing again, but the record leaf carries a UUID component supplied by a SerdeHandler.
  /// The custom handler list is passed to forClass and reached through the sealed dispatch for each element.
  @Test
  void testListOfSealedInterfaceWithCustomHandler() {
    List<TaggedAnimal> animals = List.of(
        new TaggedPredator(UUID.fromString("00000000-0000-0000-0000-000000000001"), "Eagle"),
        TaggedFlightless.PENGUIN,
        new TaggedPredator(UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"), "Alicorn")
    );

    // UUID is not a record so it needs a handler: two longs on the wire, fixed 16 bytes
    final SerdeHandler uuidHandler = SerdeHandler.forClass(
        UUID.class,
        100, // unique positive marker
        obj -> 2 * Long.BYTES,
        (buffer, obj) -> {
          UUID id = (UUID) obj;
          buffer.putLong(id.getMostSignificantBits());
          buffer.putLong(id.getLeastSignificantBits());
        },
        buffer -> new UUID(buffer.getLong(), buffer.getLong())
    );

    Pickler<TaggedAnimal> pickler = Pickler.forClass(TaggedAnimal.class, Map.of(), List.of(uuidHandler));

    int size = Integer.BYTES + animals.stream().mapToInt(pickler::maxSizeOf).sum();
    ByteBuffer buffer = ByteBuffer.allocate(size);

    buffer.putInt(animals.size());
    animals.forEach(animal -> pickler.serialize(buffer, animal));
    buffer.flip();

    int count = buffer.getInt();
    List<TaggedAnimal> roundTripped = IntStream.range(0, count)
        .mapToObj(i -> pickler.deserialize(buffer))
        .toList();

    assertThat(roundTripped).containsExactlyElementsOf(animals);

    // the UUID survives the trip and the record/enum switch stays exhaustive with no casts
    List<String> described = roundTripped.stream().map(animal -> switch (animal) {
        case TaggedPredator(UUID id, String name) -> name + " id=" + id;
        case TaggedFlightless.PENGUIN -> "penguin";
        case TaggedFlightless.OSTRICH -> "ostrich";
    }).toList();
    assertThat(described).containsExactly(
        "Eagle id=00000000-0000-0000-0000-000000000001",
        "penguin",
        "Alicorn id=ffffffff-ffff-ffff-ffff-ffffffffffff"
    );
  }

  public sealed interface TaggedAnimal permits TaggedPredator, TaggedFlightless {}
  public record TaggedPredator(UUID id, String name) implements TaggedAnimal {}
  public enum TaggedFlightless implements TaggedAnimal { PENGUIN, OSTRICH }

  /// A sealed hierarchy that mixes a plain record and a record with two components
  public sealed interface Bird permits Robin, BigBird {}
  public record Robin(String name) implements Bird {}
  public record BigBird(String name, int wingspan) implements Bird {}

  /// The README example: a list of records whose third component is itself a small union
  /// "a bird, or one of the reasons nothing was seen". The root is the plain Report record.
  @Test
  void testListOfRecordsWithUnionComponent() {
    List<Report> log = List.of(
        new Report("Kew", LocalDate.of(2025, 1, 6), new Seen(Waterfowl.ROBIN)),
        new Report("Kew", LocalDate.of(2025, 1, 6), Outcome.TOO_FAR),
        new Report("Richmond", LocalDate.of(2025, 1, 6), new Seen(Waterfowl.SWAN)));

    Pickler<Report> pickler = Pickler.forClass(Report.class);

    ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + log.stream().mapToInt(pickler::maxSizeOf).sum());
    buffer.putInt(log.size());
    log.forEach(report -> pickler.serialize(buffer, report));
    buffer.flip();

    Report[] roundTripped = IntStream.range(0, buffer.getInt())
        .mapToObj(i -> pickler.deserialize(buffer))
        .toArray(Report[]::new);

    assertThat(roundTripped).containsExactlyElementsOf(log);

    List<String> described = Arrays.stream(roundTripped).map(report -> switch (report.observation()) {
      case Seen(Waterfowl bird) -> report.place() + " on " + report.day() + ": " + bird;
      case Outcome.NOTHING_SEEN -> "nothing seen";
      case Outcome.TOO_FAR -> "too far";
      case Outcome.RAIN -> "rain";
    }).toList();
    assertThat(described).containsExactly("Kew on 2025-01-06: ROBIN", "too far", "Richmond on 2025-01-06: SWAN");
  }

  public enum Waterfowl { ROBIN, WREN, SWAN }

  public sealed interface Observation permits Seen, Outcome {}
  public record Seen(Waterfowl bird) implements Observation {}
  public enum Outcome implements Observation { NOTHING_SEEN, TOO_FAR, RAIN }

  public record Report(String place, LocalDate day, Observation observation) {}

  /// The root may be a sealed interface that itself permits another sealed interface; the element's type
  /// signature still leads to the concrete leaf record or enum from the one Pickler<Habitat>.
  @Test
  void testListOfNestedSealedInterfaceRoot() {
    List<Habitat> habitats = List.of(
        new Nest("oak", 3),
        Weather.STORMY,
        new Pond(false, true),
        Weather.CALM
    );

    Pickler<Habitat> pickler = Pickler.forClass(Habitat.class);

    int size = Integer.BYTES + habitats.stream().mapToInt(pickler::maxSizeOf).sum();
    ByteBuffer buffer = ByteBuffer.allocate(size);

    buffer.putInt(habitats.size());
    habitats.forEach(habitat -> pickler.serialize(buffer, habitat));
    buffer.flip();

    int count = buffer.getInt();
    List<Habitat> roundTripped = IntStream.range(0, count)
        .mapToObj(i -> pickler.deserialize(buffer))
        .toList();

    assertThat(roundTripped).containsExactlyElementsOf(habitats);

    List<String> described = roundTripped.stream().map(habitat -> switch (habitat) {
        case Nest(String tree, int eggs) -> "nest in " + tree + " eggs=" + eggs;
        case Pond(boolean reeds, boolean frogs) -> "pond reeds=" + reeds + " frogs=" + frogs;
        case Weather.STORMY -> "stormy";
        case Weather.CALM -> "calm";
    }).toList();
    assertThat(described).containsExactly("nest in oak eggs=3", "stormy", "pond reeds=false frogs=true", "calm");
  }

  public sealed interface Habitat permits Nest, Water, Weather {}
  public record Nest(String tree, int eggs) implements Habitat {}
  public sealed interface Water extends Habitat permits Pond {}
  public record Pond(boolean reeds, boolean frogs) implements Water {}
  public enum Weather implements Habitat { STORMY, CALM }
}
