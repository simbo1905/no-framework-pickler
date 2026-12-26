
# No Framework Pickler

> **文档：** [English](https://simbo1905.github.io/no-framework-pickler/) · [AI Skill](https://github.com/simbo1905/no-framework-pickler/blob/main/.agents/skills/no-framework-pickler/SKILL.md)

No Framework Pickler 是一个极小的序列化库，使用现代惯用数据导向 Java (Data Oriented Java) 运行时生成优雅、快速且类型安全的序列化器 —— 非常适合为现代 Java 构建优雅的消息协议。

> [Records] 也是安全、机械化外部化（序列化、封送至和来自 JSON 或 XML...）的自然契合点 ... 如果一个类是一个状态向量的透明载体，并且该状态向量的组件本身可以被外部化为所需编码，那么该载体就可以被安全地、机械地封送和解封，且保证保真度，而无需像内置序列化那样绕过构造函数带来的安全性和完整性风险。事实上，透明载体无需为了支持外部化而做任何特殊处理；外部化框架可以使用其解构模式来解构对象，并使用其构造函数来重建对象，而这些已经是公开的。 ... 
>
> — **Brian Goetz**, Java 语言架构师, *Data Classes and Sealed Types for Java*, OpenJDK Amber 设计笔记 (2019)

No Framework Pickler 是这一愿景的直接实现。它利用密封 trait (sealed traits) 仅允许 records、enums 和 value types 的数据导向特性。这避免了原始内置 Java 序列化中绕过构造函数或放宽安全限制所带来的安全性和完整性风险。

No Framework Pickler 使用 records 的“安全”反射来解析公开的规范构造函数以及所有公开的组件访问器。在可用时，它可以将方法访问器 `unreflect` 为直接方法调用。这使其像手写代码一样安全且快速。这是在构建时执行的元编程魔法。嘘... 保密。如果世界意识到 Java 能够做到这一点，他们将再也不看 POJO 了。

数据导向编程技术:

```java
/// 使用 Java 的新数据导向编程范式，定义一个密封接口及其允许的 record 类型:
public sealed interface TreeNode permits TreeNode.InternalNode, TreeNode.LeafNode, TreeNode.TreeEnum {
  record LeafNode(int value) implements TreeNode {
  }

  record InternalNode(String name, TreeNode left, TreeNode right) implements TreeNode {
  }

  enum TreeEnum implements TreeNode {EMPTY}

  static TreeNode empty() {
    return TreeEnum.EMPTY;
  }

  /// 密封接口允许在 switch 表达式中进行穷尽式模式匹配
  static boolean areTreesEqual(TreeNode l, TreeNode r) {
    return switch (l) {
      case TreeEnum.EMPTY -> r == TreeEnum.EMPTY;
      case LeafNode(var v1) -> r instanceof LeafNode(var v2) && v1 == v2;
      case InternalNode(String n1, TreeNode i1, TreeNode i2) ->
          r instanceof InternalNode(String n2, TreeNode j1, TreeNode j2) &&
              n1.equals(n2) &&
              areTreesEqual(i1, j1) &&
              areTreesEqual(i2, j2);
    };
  }
}

// 用于高性能序列化的 ByteBuffer 
ByteBuffer buffer = ByteBuffer.allocate(1024);

// 给定一个节点树:
final var rootNode = new TreeNode.InternalNode("Root",
    new TreeNode.InternalNode("Branch1",
        new TreeNode.LeafNode(42),
        new TreeNode.LeafNode(99)),
    new TreeNode.InternalNode("Branch2",
        new TreeNode.LeafNode(123),
        TreeNode.empty()));

// 为密封接口创建类型安全的 pickler:
Pickler<TreeNode> treeNodePickler = Pickler.forClass(TreeNode.class);

// 当我们将节点树序列化到 ByteBuffer 并将其重新加载出来时:
treeNodePickler.serialize(buffer, rootNode);
buffer.flip();

TreeNode deserializedRoot = treeNodePickler.deserialize(buffer);

// 它优雅且安全地重建了整个树结构
if(TreeNode.areTreesEqual(rootNode, deserializedRoot) ){
    System.out.println("树是相等的!");
}
```

**No Framework Pickler 即 Java** —— 仅需一行代码即可为 records 的密封接口层级创建类型安全的 pickler。无需注解。无需构建时步骤。无需映射到常规代码的生成数据结构。无需特殊的配置文件。它就是 Java Records 和 Sealed Interfaces。

**No Framework Pickler 非常快速** —— 因为它通过对 Java records 的公开构造函数和公开组件访问器使用 JDK 的 `unreflect`，从而在热路径上避免了深度反射。这项工作在构建类型安全 pickler 时仅执行一次。随后使用缓存的 [直接方法句柄 (Direct Method Handles)](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/invoke/MethodHandleInfo.html#directmh) 来执行实际工作。在某些工作负载下，它比标准 Java 序列化快 2 倍，同时生成的二进制负载仅为 0.5 倍大小。

**No Framework Pickler 更安全** —— 比包括 JDK 序列化在内的许多替代方案更安全。Pickler 在创建 pickler 时解析常规 Java 代码将采取的合法路径，而不是在读取二进制数据时解析。线上的错误数据绝不会导致产生具有未定义行为的错误构建数据结构。

**No Framework Pickler ❤️ 数据导向编程** —— 你可以获得开箱即用的穷尽式 switch 语句，因为没有任何代码库应该被遗忘。像在 2025 年一样去解构你的紧凑二进制消息吧。

你获得了内置 JDK 序列化的所有便利，而没有任何缺点；只需将 Java records 作为你的主要数据类。Java enum 类型同样受支持。还提供了一个插件机制来支持 "value" 类型，并带有一个映射 `java.util.UUID` 的示例。Java 语言正朝着允许定义由 JVM 优化的自定义值类型的方向发展，如果和当这些特性出现时，我们可以将它们插件到此库中。

## 项目目标

No Framework Pickler 基于以下核心原则设计:

- **零依赖**: 无外部库、框架或构建时依赖
- **零注解**: 直接使用 Java 类型系统，无需任何注解
- **现代 Java 优先**: 为 Java 21+ 构建，利用 records、密封接口和模式匹配
- **数据导向编程**: 将不可变数据结构 (records) 与行为 (静态方法) 分离
- **类型安全**: 编译时保证，热路径上无反射
- **性能**: 通过直接方法句柄实现快速序列化和紧凑的二进制格式
- **简洁**: 单行 API (`Pickler.forClass()`)，无需配置文件或代码生成
- **安全设计**: 仅使用合法的 Java 构建路径，不允许从不受信任的数据创建任意对象
- **安全高于速度**: 无 `Unsafe` 技巧，仅对 record 组件的公开方法和公开构造函数进行浅层反射
- **安全高于空间**: 在可能的地方设置防护栏，并在选择可能导致记录组件在源代码中具有相同类型而导致数据交换时提供明确的“此处有龙”警告。

## 使用方法

No Framework Pickler 要求传递给 `Pickler.forClass()` 的根类型必须是:

- 一个 `record` 类型
- 一个允许 mixture (混合) `record` 或 `enum` 类型的 `sealed interface`
- 一个允许 mixture `record` 或 `enum` 类型或嵌套 `sealed interfaces` 的 `sealed interface` (支持任意深度)。Record 可以包含其他 record、enum、`Optional`、`List`、`Map`、数组、`String`、`UUID` (通过 `SerdeHandler`)、`LocalDate` 和 `LocalDateTime`，支持任意深度。
  请注意，嵌套的 `sealed interface` 必须继承 (`extend`) 其父接口，而不仅仅是实现 (`implements`) 它。
- 一个值类型（例如 `UUID`），此时需要提供自定义的 `SerdeHandler`

唯一的例外是 `SerdeHandler`：作为 record 组件使用的自定义值类型，可以通过向 `Pickler.forClass()` 传入 handler 列表来获得支持。详见下文的 `SerdeHandler` 部分。

### 基础 Record 序列化

```java
/// 定义一个使用 enum 的 record。它 **必须** 是公开的
public record Month(Season season, String name) {
}

/// 定义一个没有字段、因此没有自定义构造函数的简单 enum。它 **必须** 是公开的
public enum Season {SPRING, SUMMER, FALL, WINTER}

// 创建一个实例
var december = new Month(Season.WINTER, "December");

// 为包含 enum 的 record 类型获取 pickler
Pickler<Month> pickler = Pickler.forClass(Month.class);

// 计算大小并分配 buffer
int size = pickler.maxSizeOf(december);
ByteBuffer buffer = ByteBuffer.allocate(size);

// 序列化到 ByteBuffer
pickler.serialize(buffer, december);
buffer.flip();

// 从 ByteBuffer 反序列化
Month deserializedMonth = pickler.deserialize(buffer);

// 验证反序列化的 enum 值
if(!deserializedMonth.equals(december)){
  throw newAssertionError("不应到达此处");
}
```

### 序列化密封类型的列表

不存在 `Pickler<List<T>>` 或 `Pickler<T[]>`。pickler 的根类型必须是 record、密封接口或通过 handler 支持的值类型，
因此集合由调用方来封装：先写入数量，再由同一个 pickler 逐个处理每个元素。由于根类型是密封的，元素可以是其允许的
record 与 enum 的任意混合。

```java
public enum Bird { ROBIN, WREN, SWAN }

public sealed interface Observation permits Seen, Outcome {}
public record Seen(Bird bird) implements Observation {}
public enum Outcome implements Observation { NOTHING_SEEN, TOO_FAR, RAIN }

public record Report(String place, LocalDate day, Observation observation) {}

List<Report> log = List.of(
    new Report("Kew", LocalDate.of(2025, 1, 6), new Seen(Bird.ROBIN)),
    new Report("Kew", LocalDate.of(2025, 1, 6), Outcome.TOO_FAR),
    new Report("Richmond", LocalDate.of(2025, 1, 6), new Seen(Bird.SWAN)));

Pickler<Report> pickler = Pickler.forClass(Report.class);

ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + log.stream().mapToInt(pickler::maxSizeOf).sum());
buffer.putInt(log.size());
log.forEach(report -> pickler.serialize(buffer, report));
buffer.flip();

Report[] roundTripped = IntStream.range(0, buffer.getInt())
    .mapToObj(i -> pickler.deserialize(buffer))
    .toArray(Report[]::new);

assertThat(roundTripped).containsExactlyElementsOf(log);
```

同样的方式也适用于以密封接口为根类型：`Pickler<Observation> pickler = Pickler.forClass(Observation.class)`，
然后写入数量并逐个序列化每个 `Observation`。

## 安全性

本库通过以下方式默认保证安全:

1. 当创建 Pickler 实例时，使用 `unreflect` 方法为构造函数和组件访问器创建 [直接方法句柄 (Direct Method Handles)](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/invoke/MethodHandleInfo.html#directmh)
2. 使用 JDK 的 `ByteBuffer` 类读写二进制数据，确保字节由 JDK 验证
3. 字符串明确使用由 ByteArray `readUtf8` 方法验证的 UTF8 字节
4. Pickler 在创建 pickler 时解析密封接口层级中所有 records 的合法允许类名，而不是在反序列化时解析
5. 包含 records 的向前和向后兼容性逻辑。这默认是禁用的，因此必须显式启用它。

## 模式演进

No Framework Pickler 提供 **选择性 (opt-in)** 的向后兼容性，比 JDK 序列化更严格，因为我们不将组件名称写入线缆。这保持了线缆格式的紧凑，但需要谨慎的模式演进。

### 兼容模式

有关兼容模式的详细信息，请参阅 [BACKWARDS_COMPATIBILITY-CN.md](BACKWARDS_COMPATIBILITY-CN.html)。

## 使用自定义 Handler 创建 Pickler

使用 `SerdeHandler.forClass(...)` 工厂方法，在传递给 `Pickler` 的列表中流畅地定义 handler。

```java
// 要序列化的 record 实例。
final var originalRecord = new EventRecord(UUID.randomUUID(), 404);

// 创建 pickler，在列表中提供自定义 handlers。
final var pickler = Pickler.forClass(
    EventRecord.class,
    List.of(
        // 在列表中流畅地定义 UUID 的 handler。
        SerdeHandler.forClass(
            UUID.class,
            // Sizer: UUID 始终是两个 longs。
            (obj) -> 2 * Long.BYTES,
            // Writer: 写入最高和最低有效位。
            (buffer, obj) -> {
              UUID uuid = (UUID) obj;
              buffer.putLong(uuid.getMostSignificantBits());
              buffer.putLong(uuid.getLeastSignificantBits());
            },
            // Reader: 读取两个 longs 并重建 UUID。
            (buffer) -> {
              long most = buffer.getLong();
              long least = buffer.getLong();
              return new UUID(most, least);
            }
        )
    )
);

// 执行序列化和反序列化往返。
final ByteBuffer buffer = ByteBuffer.allocate(pickler.maxSizeOf(originalRecord));
pickler.serialize(buffer, originalRecord);
buffer.flip();

final var deserializedRecord = pickler.deserialize(buffer);

// 验证结果。
assertEquals(originalRecord, deserializedRecord);
```

通过提供 `SerdeHandler`，框架的类型发现和序列化逻辑将自动在任何 record 结构中使用您为 `UUID` 提供的自定义实现。

## 日志记录

您可以使用 `java.util.logging` 框架启用日志记录。有针对 SLF4J 和 Log4j2 的桥接。pickler 测试使用 `java.util.logging.ConsoleHandler` 将消息记录在 `INFO`、`FINE`、`FINER` 和 `FINEST` 级别。您可以通过设置系统属性 `java.util.logging.ConsoleHandler.level` 来启用它。您可以使用以下级别运行单元测试以查看输出:

```shell
mvn test -Dtest=RefactorTests,MachinaryTests -Djava.util.logging.ConsoleHandler.level=FINER
```

## 许可证

SPDX-FileCopyrightText: 2025 Simon Massey  
SPDX-License-Identifier: Apache-2.0

## 欢迎增强智能 (AI)

AI 作为 **增强智能 (Augmented Intelligence)** 在这里非常受欢迎。鼓励那些增强 *人类 + 代理协作* 的贡献。如果您想建议新的代理工作流、提示词模式或改进工具/验证/内省，请通过独立 PR 提交对 `AGENTS.md` 的修改。您的想法至关重要。

在提交 Issue 或 PR 时，请使用“深度研究”工具对您的提案进行健全性检查。然后 **在提交之前** 将您的提交通过一个强大的模型运行，提示词如下:

> "请评审 AGENTS.md, README.md 以及 `**/*.md 以及此草案 PR/Issue，检查是否存在漏洞，以及为什么它可能不足、不完整、缺乏具体示例、重复之前的 issue 或 PR，或者不符合项目目标或非目标。"

请将该模型评审的输出附在您的 Issue 或 PR 中。

## 致谢

本库使用了 Gil Tene (Azul Systems) 编写的 ZigZag-encoded LEB128-64b9B "varint" 功能。原始实现可见于 [github.com/HdrHistogram/HdrHistogram](https://github.com/HdrHistogram/HdrHistogram/blob/ad76bb512b510a37f6a55fdea32f8f3dd3355771/src/main/java/org/HdrHistogram/ZigZagEncoding.java)。
ZigZagEncoding 已在 [CC0 1.0 Universal](http://creativecommons.org/publicdomain/zero/1.0/) 下发布到公共领域。

## 安装 (Installation)

已发布到 [Maven Central](https://central.sonatype.com/artifact/io.github.simbo1905/no-framework-pickler)。
[Central 页面](https://central.sonatype.com/artifact/io.github.simbo1905/no-framework-pickler/versions)
列出了其他构建工具的依赖片段；所有版本均不可变。

**Maven**

```xml
<dependency>
    <groupId>io.github.simbo1905</groupId>
    <artifactId>no-framework-pickler</artifactId>
    <version>0.4.4</version>
</dependency>
```

**Gradle (Groovy DSL)**

```groovy
implementation 'io.github.simbo1905:no-framework-pickler:0.4.4'
```

**Gradle (Kotlin DSL)**

```kotlin
implementation("io.github.simbo1905:no-framework-pickler:0.4.4")
```

**sbt**

```scala
libraryDependencies += "io.github.simbo1905" % "no-framework-pickler" % "0.4.4"
```
