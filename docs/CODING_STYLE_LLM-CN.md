
# Java DOP 编码标准

> **翻译未完成：** 本页尚未包含英文版的文档示例、日志记录、Maven 工具、单例模式、案例研究和 JEP 引用章节。请参阅[英文原文](CODING_STYLE_LLM.html)获取完整内容。

此文件是 CODING_STYLE.md 的 Gen AI 摘要，旨在减少上下文窗口的 token 消耗。阅读原文件以获取完整细节。

重要: 我们执行 TDD，因此所有代码必须包含针对性的单元测试。
重要: 永远不要禁用为尚未编写的逻辑而编写的测试，我们执行红-绿-重构 (Red-Green-Refactor) 编码。

## 核心原则 ##

* 为所有数据结构使用 Records。为协议使用密封接口 (sealed interfaces)。
* 优先使用以 Records 为参数的静态方法。
* 默认使用 package-private 作用域。
* 按功能分包 (Package-by-feature)，而非按层分包。
* 创建更少且内聚的宽包（功能模块或作为协议的 records）。
* 仅在需要跨包访问时使用 public。
* 使用 JEP 467 Markdown 文档示例: `/// 好的 markdown` 而非传统的 `/** 坏的 html *`。
* 应用数据导向编程 (DOP) 原则，避免 OOP。
* 使用 Stream 操作而非传统循环。永远不要使用带有可变循环变量的 `for(;;)`，请使用 `Arrays.setAll`。
* 优先使用穷尽性的解构 switch 表达式而非 if-else 语句。
* 使用基于 Records 和密封接口的解构 switch 表达式。
* 在 record 解构和 switch 表达式中使用匿名变量。
* 对局部变量、参数和解构字段使用 `final var`。
* 为内聚的文件使用 JEP 371 “局部类和接口”。

## 数据导向编程 ##

* 将数据 (不可变 Records) 与行为 (绝不要使用工具类，始终使用静态方法) 分离。
* 使用不可变的泛型数据结构 (maps, lists, sets) 并在构造函数中采取防御性复制。
* 编写不修改状态的纯函数。
* 利用 Java 21+ 特性:
  * Records 用于不可变数据
  * 模式匹配用于结构分解
  * 密封类用于穷尽式 switches
  * 虚拟线程用于并发处理

## 包结构 ##

* 将默认 (package-private) 访问作为标准。默认情况下不要使用 'private' 或 'public'।
* 将 public 限制在真正的跨包 API。
* 优先使用 package-private 静态方法。默认情况下不要使用 'private' 或 'public'।
* 将 private 限制在与安全相关的代码。
* 避免反模式: 模版化 OOP、过度分层、过度使用依赖注入。

## 常量和魔数 ##

* **绝不使用魔数** - 始终使用 enum 常量。
* **绝不要针对已知类型编写大型 if-else-if 语句** - 这将无法保证穷尽性，并且在添加新类型时会产生 bug。使用基于 bounded sets (如 enum 值或密封接口 permits) 的穷尽性 switch 语句。
* **线缆协议标记**: 使用 `Constants.TYPE.wireMarker()` 而非硬编码的负数如 `-2`。
* **类型标记**: 使用 `Constants.TYPE.marker()` 而非硬编码的正数如 `2`。
* **类型查找**: 使用 `Constants.fromMarker(byte)` 进行反向查找。
* **示例**:
  * ❌ `ZigZagEncoding.putInt(buffer, -2)`
  * ✅ `ZigZagEncoding.putInt(buffer, Constants.BOOLEAN.wireMarker())`

## 函数式风格 ##

* 结合 Records + 静态方法实现函数式编程。
* 强调不可变性和显式状态转换。
* 减少包数量以提高可测试性。
* 使用函数模块实现代数数据类型 (ADT) 模式。
* 现代 Stream 编程
* 使用 Stream API 而非传统循环。
* 编写声明式而非命令式代码。
* 链式操作无需中间变量。
* 在整个处理过程中支持不可变性。
* 示例: `IntStream.range(0, 100).filter(i -> i % 2 == 0).sum()` 而非计数循环。
* 在函数式风格中始终使用 final 变量。
* 优先使用具有自文档命名且为 `final` 的 `var`，而非 `int i` 或 `String s`。
* 避免仅在方法顶部添加新功能以实现提前返回。简单的守护语句 (guard statement) 是可以的。但通常应针对输入进行模式匹配以执行不同操作。添加特例逻辑是一种应避免的代码异味。

## 使用 JEP 467 Markdown 文档 ##

重要: 您绝对不能编写以 `/**` 开始并以 `*` 结束的 JavaDoc 注释。
重要: 您必须使用 “JEP 467: Markdown 文档注释”，它们以 `///` 开始。

## 断言和输入验证 ##

1. 在公开 API 入口点，使用 `Objects.assertNonNull()` 来确保输入合法。
2. 在之后仅应传递有效数据的内部方法中，使用 `assert` 来确保数据有效。
3. 通常可以使用 `orElseThrow()`，因此使用 `assert` 的唯一原因是为错误消息添加更多日志。
4. 考虑使用 `Object` 和 `Arrays` 等提供的验证。
