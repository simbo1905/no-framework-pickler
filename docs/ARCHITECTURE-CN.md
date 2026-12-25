
# No Framework Pickler 架构

## 项目概述

**No Framework Pickler** 是一个轻量级的、零依赖的 Java 21+ 序列化库，为包含值类型以及容器类型的 records 生成类型安全、紧凑且快速的序列化器。这包括像 `UUID`、`String`、`enum` 等值类型，以及 optionals、arrays、lists 和 maps 等容器类型。

所有反射操作都在 Meta 阶段（构建时）在 `Pickler.forClass(Class<?})` 中通过 records 的公开 API 完成。该库在 Object 阶段（运行时）的“热路径”上避免深度反射，以保证性能。它也不应在 Object 阶段进行 map 查找或其他可以通过 final 变量实现的 switch 语句。

这种构建过程解析公开的方法句柄并将其“反反射”为直接方法句柄。然后它创建函数代理链，在运行时无需进一步反射。这是通过以下方式构建的类型特定序列化器：

- 为 record 组件的参数化类型构建 **抽象语法树 (AST)**
- 使用 **多阶段编程**，在 `Pickler.forClass(Class<?})` 构建期间的 meta 阶段执行 **静态语义分析**，以构建类型结构的 **抽象语法树 (AST)** 表示
- 通过 **静态语义分析** 保持类型安全保证

实现采用结构标签和具体类型的并行序列来表示类型结构。

## 递归类型分析算法

分析对 Java 的 `Type` 层级执行 **递归下降解析**:

1. **容器识别**: 识别参数化类型 (List\<T\>, Map\<K,V\>, Optional\<T\>) 和数组 (T[])
2. **递归分解**: 递归分析类型参数至任意深度
3. **AST 构建**: 构建结构标签和具体类型的并行序列
4. **终止**: 到达原始类型/用户定义类型的叶子节点

## 抽象语法树 (AST) 构建与形式文法

**静态语义分析** 实现 Java Type 层级的 **递归下降解析**，以构建 **抽象语法树 (AST)**，该树表示参数化类型的嵌套容器结构。这种 AST 构建实现了 **编译时特化**，通过 **多阶段编程** 实现。

AST 在实现层面区分值类型和容器类型:

- **ValueNode**: 表示逻辑值而非容器（数组、列表、map、optional ...）
  - **PrimitiveValueNode**: 表示 Java 原始类型 (`int.class`, `boolean.class` 等)
  - **RefValueNode**: 表示引用类型，包括装箱原始类型 (`Integer.class`, `Boolean.class`)、`String`, `UUID`, enums, records, and interfaces
- **Containers**: 表示数组、列表、optionals 和 maps
  - **ArrayNode**: 表示数组 (例如 `int[]`, `Integer[]`)
  - **ListNode**: 表示列表 (例如 `List<String>`)
  - **OptionalNode**: 表示可选类型 (例如 `Optional<Double>`)
  - **MapNode**: 表示映射 (例如 `Map<String, Integer>`)

在运行时，我们还区分内置类型和用户类型。对于用户类型，我们支持 records、enums 以及这些类型的嵌套密封接口。

## 可读的 AST 文法（带括号表示法）

## EBNF 文法

```ebnf
TypeStructure ::= TypeExpression

TypeExpression ::= ValueType | ContainerExpression

ContainerExpression ::= ArrayExpression 
                     | ListExpression 
                     | OptionalExpression 
                     | MapExpression

ArrayExpression ::= 'ARRAY(' TypeExpression ')'

ListExpression ::= 'LIST(' TypeExpression ')'

OptionalExpression ::= 'OPTIONAL(' TypeExpression ')'

MapExpression ::= 'MAP(' TypeExpression ',' TypeExpression ')'

ValueType ::= PrimitiveType | ReferenceType

PrimitiveType ::= 'BOOLEAN' | 'BYTE' | 'SHORT' | 'CHARACTER' 
                | 'INTEGER' | 'LONG' | 'FLOAT' | 'DOUBLE'

ReferenceType ::= BoxedPrimitive | BuiltInValueBased | UserType | CustomValueBased

BoxedPrimitive ::= 'BOOLEAN' | 'BYTE' | 'SHORT' | 'CHARACTER' 
                 | 'INTEGER' | 'LONG' | 'FLOAT' | 'DOUBLE'

BuiltInValueBased ::= 'STRING' | 'LOCAL_DATE' | 'LOCAL_DATE_TIME'

UserType ::= 'ENUM' | 'RECORD' | 'INTERFACE'

CustomValueBased ::= <用户定义的值类型及其自定义 handler>
```

注意，我们在 AST 中捕获实际的具体类型。这意味着在运行时我们可以理解 INTEGER 是原始类型还是引用类型。这对于空安全性 (null-safety) 和默认值处理至关重要。当我们运行 `toTreeString` 时，我们输出 `getClassSimpleName()`。

## 示例与树结构

### 简单示例

- `boolean` $ightarrow$ `boolean` (原始)
- `Boolean` $ightarrow$ `Boolean` (引用)
- `int[]` $ightarrow$ `ARRAY(int)` (原始数组)
- `Integer[]` $ightarrow$ `ARRAY(Integer)` (引用数组)
- `List<String>` $ightarrow$ `LIST(String)`
- `Optional<Double>` $ightarrow$ `OPTIONAL(Double)` (引用类型)
- `Map<String, Integer>` $ightarrow$ `MAP(String, Integer)` (Java maps 使用引用类型和自动装箱)

### 嵌套示例

- `List<Double>[]` $ightarrow$ `ARRAY(LIST(Double))`
- `Optional<String[]>` $ightarrow$ `OPTIONAL(ARRAY(String))`
- `Map<String, List<Integer>>` $ightarrow$ `MAP(String, LIST(Integer))`
- `List<Optional<Boolean>>` $ightarrow$ `LIST(OPTIONAL(Boolean))`
- `List<double[]>` $ightarrow$ `LIST(ARRAY(double))`

### 复杂嵌套示例

`List<Map<String, Optional<Integer[]>[]>>`

分解如下:

- 外层容器: `List<...>`
- 内部容器: `Map<String, Optional<Integer[]>[]>`
- Map 键: `String`
- Map 值: `Optional<Integer[]>[]`
- 内部数组: `Optional<Integer[]>`
- 内部 Optional: `Integer[]`
- 内部数组: `int`

**树表示:**

```text
LIST(
  MAP(
    String,
    ARRAY(
      OPTIONAL(
        ARRAY(Integer)
      )
    )
  )
)```

## 测试用例生成

使用此文法，可以系统地生成测试用例:

### 深度 1 (仅针对具有原始类型的类型)
- `TypeExpr.PrimitiveValueType.BOOLEAN`
- ... (重复所有原始类型) ..
- `TypeExpr.RefValueType.STRING`
- `TypeExpr.RefValueType.UUID`

### 深度 2 (单个容器)
- `ARRAY(P)` 针对每个值类型 P
- `LIST(P)` 针对每个值类型 P
- `OPTIONAL(P)` 针对每个值类型 P
- `MAP(P1, P2)` 针对每对值类型 P1, P2

### 深度 3 (嵌套容器)
- `ARRAY(LIST(P))` $ightarrow$ `List<P>[]`
- `LIST(ARRAY(P))` $ightarrow$ `List<P[]>`
- `OPTIONAL(MAP(P1, P2))` $ightarrow$ `Optional<Map<P1, P2>>`
- `MAP(P, LIST(P))` $ightarrow$ `Map<P, List<P>>`
- 等等

## 此表示法的优势

1. **清晰的嵌套**: 括号清晰地显示了包含关系
2. **显式元数**: MAP 始终恰好有 2 个参数
3. **易于解析**: 人类和机器都能轻松理解结构
4. **直接映射**: 每个表达式直接映射到 Java 通用语法
5. **测试生成**: 可以系统地枚举直到给定深度的所有可能的类型组合
6. **原始 vs 引用**: 区分原始类型和引用类型，允许 null-safety 优化。

## 缓冲区分配与 maxSizeOf 策略

**maxSizeOf 方法是一个可选的热路径**。虽然 serialize/deserialize 总是处于热路径，但 maxSizeOf 的使用取决于应用程序的缓冲区分配策略:

1. **固定缓冲区池**: 具有可预测消息大小的应用程序可以预分配固定大小的缓冲区并重复使用它们。这些应用程序从不调用 maxSizeOf。
2. **动态分配**: 具有可变消息大小的应用程序（遵循幂律分布，大多数消息 <1KB 但偶尔存在“巨型”消息）受益于 maxSizeOf，以避免:
    - 为所有消息预分配巨型缓冲区（浪费内存，增加 GC 压力）
    - 缓冲区溢出异常（由于分配不足）
3. **性能考虑**: 当可选的 maxSizeOf 被使用时，为了保持速度，它对最大尺寸进行悲观估计。这避免了一些运行时技术，例如 Long[] 的 ZigZag 编码可能会对所用尺寸产生剧烈影响。

## 线性依赖优化

NFP 能够自动检测类型层级是否没有循环依赖，并应用 **线性依赖优化** 以获得显著的性能提升:

### 优化策略

1. **依赖分析**: 构建所有 record 类型的完整依赖图
2. **循环检测**: 使用 DFS 检查图是否为 DAG (有向无环图)
3. **自动路径选择**:
    - **无循环**: 使用具有直接解析的优化不可变 map (查找速度快 2 倍)
    - **有循环**: 回退到延迟解析方法

### 性能收益

- **线性层级**: Map 查找速度快 2 倍
- **循环层级**: 标准性能 (无退化)
- **自动**: 无需 API 更改 - 透明地应用优化

### 示例

**优化路径** (电子商务领域):
```java
record Address(String street, String city, String zip) {}
record Customer(String name, String email, Address address) {}  
record Order(Customer customer, List<OrderItem> items, String date) {}
// 依赖关系: Address ← Customer ← Order (线性, 已优化)
```

**标准路径** (自引用):
```java  
record TreeNode(String value, TreeNode left, TreeNode right) {}
// 依赖关系: TreeNode ← TreeNode (循环, 标准解析)
```

用户可以通过 INFO 级别日志查看优化决策:
- `"Linear dependency optimization applied for MyType"`
- `"Circular dependencies detected for MyType - using standard resolution"`

完。
