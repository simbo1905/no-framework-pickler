
# Framework Pickler 中的向后兼容性

## 项目概述

当 `DISABLED` 时（这是我们的默认模型，使该功能变为可选）：

- 我们在 pickler 创建时计算类型签名的哈希值:
  - `records` 使用 record 类全名、组件类型和名称之 SHA256 的前 8 个字节
  - `enums` 使用 enum 类全名和 enum 常量名称之 SHA256 的前 8 个字节
- 预计算的哈希值被写入为 `long` 值
- 写入的 `long` 在反序列化时被读回并与本地预计算的版本比较
- 运行时检查为 `long != long`，这是一个快速的原始操作。
- 如果不匹配，这将抛出异常。

这意味着您默认是安全的，且写入和读取 `long` 的成本远低于将所有字段名称或 enum 常量名称写入线缆的成本。

当 `ENABLED` 模式启用时:

- 您必须提供一个额外的 `Map<Class<?>,Long>`，提供旧代码库写入的替代类型签名。
- 您可以使用 `pickler.typeSignature(MyRecord.class)` 来查找旧的原始类型签名。
- 然后您必须构造一个新的 pickler，在工厂方法中传递替代类型签名的 map，例如:
  `var p = Pickler.forClass(Animals.class, Map.of( Penguin.class, long1, Alicorn.class, long2 ));`。
- **仅在** record 定义的末尾 **追加** 新组件字段（这避免了下面详细描述的所有问题）。
- **仅在** enum 定义的末尾 **追加** 新 enum 常量（这避免了下面详细描述的所有问题）。
- **绝不要更改 record 组件类型**，因为这会导致反序列化错误（就像 JDK 序列化一样）。
- **组件重命名对 records 有效**（不像 JDK 序列化那样写入名称）。
- **Enum 常量重命名对 records 有效**（不像 JDK 序列化那样写入名称）。
- **绝不要重新排列现有字段**，因为这会导致静默数据损坏（不像 JDK 序列化那样写入名称）。

当启用时，`ENABLED` 模式灵感来自 JDK 序列化行为，但对 record 组件使用默认值，然而因为我们不写入字段名称，这只能在 **追加** 新字段到 record 定义末尾时起作用。

与 JDK 序列化的不同之处在于：

- `java.io.ObjectInputStream`:
  - 对重命名的 `enum` 常量或 `record` 组件快速失败。
  - 对重新排列 `enum` 常量或 `record` 没有问题。
- No Framework Pickler:
  - 如果重新排列的记录具有不同的原始或泛型类型，则快速失败。
  - 对重命名的 `enum` 常量或 `record` 组件没有问题，只要不重新排列它们。
- No Framework Pickler 仅在重新排列的值具有不同原始或泛型类型时快速失败。
- No Framework Pickler 无法检测具有相同原始或泛型类型的重新排列的值。

## 兼容模式

兼容模式在 `CompatibilityMode.java` 中处理。兼容模式可通过系统属性 `no.framework.Pickler.Compatibility` 设置。默认值为 `DISABLED`。

- **DISABLED**: 安全模式，为默认模式。严格没有向后兼容性。模式不匹配时快速失败。
- **ENABLED**: 选择性模式。模拟 JDK 序列化功能，但存在一个风险点。
- 如果您选择加入，**绝不要**在源文件中重新排列现有字段或 enum 常量，以避免在反序列化时“交换”组件或 enum 常量这一风险点。

完。
