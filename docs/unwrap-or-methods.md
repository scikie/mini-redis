# Rust 中 Option/Result 的默认值处理方法

## 概述

Rust 提供了一系列方法来处理 `Option` 和 `Result` 中的空值或错误情况。`unwrap_or` 系列方法允许在值为 `None` 或 `Err` 时提供默认值，避免了 `match` 的繁琐和 `unwrap` 的 panic 风险。

## 核心方法对比

| 方法 | 计算时机 | 适用类型 | 使用场景 |
|------|----------|----------|----------|
| `unwrap_or` | 立即计算 | Option / Result | 默认值开销小 |
| `unwrap_or_else` | 延迟计算 | Option / Result | 默认值开销大或有副作用 |
| `unwrap_or_default` | 立即计算 | Option<T: Default> | 类型实现了 Default |
| `unwrap` | - | Option / Result | 确定有值时 |
| `expect` | - | Option / Result | 确定有值且需要自定义 panic 信息 |

## unwrap_or

提供默认值，**立即计算**默认值（即使不需要）。

### Option 版本

```rust
let some: Option<i32> = Some(10);
let none: Option<i32> = None;

assert_eq!(some.unwrap_or(0), 10);   // 返回 10，0 被忽略
assert_eq!(none.unwrap_or(0), 0);    // 返回默认值 0

// 字符串示例
let name: Option<&str> = None;
let display_name = name.unwrap_or("匿名用户");
```

### Result 版本

```rust
let ok: Result<i32, &str> = Ok(100);
let err: Result<i32, &str> = Err("出错了");

assert_eq!(ok.unwrap_or(0), 100);
assert_eq!(err.unwrap_or(0), 0);  // Err 时返回默认值
```

### 注意：立即计算的陷阱

```rust
fn expensive_default() -> i32 {
    println!("计算默认值...");  // 这行总会执行！
    42
}

let some: Option<i32> = Some(10);
let result = some.unwrap_or(expensive_default());
// 输出: "计算默认值..."，即使有值也会调用函数

// 正确做法：使用 unwrap_or_else 延迟计算
let result = some.unwrap_or_else(|| expensive_default());
// 不输出，函数不会被调用
```

## unwrap_or_else

接收闭包，**延迟计算**默认值（只在需要时调用）。

### Option 版本

```rust
let none: Option<i32> = None;
let result = none.unwrap_or_else(|| {
    println!("计算默认值");
    42
});
assert_eq!(result, 42);

// 带参数的闭包（使用上下文变量）
let fallback = 100;
let result = none.unwrap_or_else(|| fallback * 2);
```

### Result 版本

闭包接收错误值作为参数：

```rust
let err: Result<i32, String> = Err("无效输入".to_string());

let result = err.unwrap_or_else(|e| {
    println!("错误: {}", e);  // 可以记录错误
    0
});
assert_eq!(result, 0);

// 根据错误类型返回不同默认值
let err: Result<i32, i32> = Err(404);
let result = err.unwrap_or_else(|code| {
    if code == 404 { -1 } else { -2 }
});
```

### 实际应用示例

```rust
struct Config {
    timeout: Option<u64>,
}

impl Config {
    fn get_timeout(&self) -> u64 {
        self.timeout.unwrap_or_else(|| {
            println!("使用默认超时");
            30  // 默认 30 秒
        })
    }
}
```

## unwrap_or_default

使用类型的 `Default` trait 提供默认值。

```rust
let none: Option<i32> = None;
assert_eq!(none.unwrap_or_default(), 0);  // i32 默认值是 0

let none: Option<String> = None;
assert_eq!(none.unwrap_or_default(), "");  // String 默认值是空字符串

let none: Option<Vec<i32>> = None;
assert_eq!(none.unwrap_or_default(), vec![]);  // Vec 默认值是空 vec

// 自定义类型需要实现 Default
#[derive(Debug, Default)]
struct User {
    name: String,
    age: u32,
}

let none: Option<User> = None;
let user = none.unwrap_or_default();
// user = User { name: "", age: 0 }
```

### 与 unwrap_or 的对比

```rust
let none: Option<String> = None;

// 两者等价，但 unwrap_or_default 更简洁
let s1 = none.unwrap_or(String::new());
let s2 = none.unwrap_or_default();  // 推荐

// 对于复杂类型
let none: Option<HashMap<String, i32>> = None;
let map = none.unwrap_or_default();  // 返回空的 HashMap
```

## unwrap 和 expect

当确定值存在时使用，否则会 panic。

### unwrap

```rust
let some: Option<i32> = Some(42);
assert_eq!(some.unwrap(), 42);

let none: Option<i32> = None;
// none.unwrap();  // panic: called `Option::unwrap()` on a `None` value
```

### expect

提供自定义 panic 信息，更易于调试：

```rust
let some: Option<i32> = Some(42);
assert_eq!(some.expect("应该有值"), 42);

let none: Option<i32> = None;
// none.expect("配置文件中必须提供端口号");  
// panic: 配置文件中必须提供端口号
```

### 使用建议

```rust
// 不推荐：panic 信息不明确
let port = config.port.unwrap();

// 推荐：清晰的错误信息
let port = config.port.expect("配置文件缺少 port 字段");

// 更好：优雅处理
let port = config.port.unwrap_or(8080);
```

## 相关方法：map_or 系列

### map_or

映射值或提供默认值：

```rust
let some: Option<i32> = Some(5);
let none: Option<i32> = None;

// 对 Some 中的值应用函数，None 返回默认值
assert_eq!(some.map_or(0, |x| x * 2), 10);
assert_eq!(none.map_or(0, |x| x * 2), 0);

// 等价于
let result = some.map(|x| x * 2).unwrap_or(0);
```

### map_or_else

延迟计算默认值：

```rust
let none: Option<i32> = None;

let result = none.map_or_else(
    || { println!("计算默认值"); 0 },  // None 时的处理
    |x| x * 2                           // Some 时的处理
);
```

### 实际应用

```rust
struct User {
    name: Option<String>,
}

impl User {
    fn display_name(&self) -> String {
        self.name.clone().map_or("匿名".to_string(), |name| {
            if name.is_empty() { "匿名".to_string() } else { name }
        })
    }
}
```

## 相关方法：or 系列

### or

返回自身或另一个 Option/Result：

```rust
let a: Option<i32> = Some(1);
let b: Option<i32> = Some(2);
let c: Option<i32> = None;

assert_eq!(a.or(b), Some(1));   // a 有值，返回 a
assert_eq!(c.or(b), Some(2));   // a 无值，返回 b

// 链式调用实现多级回退
let primary: Option<i32> = None;
let secondary: Option<i32> = None;
let fallback: Option<i32> = Some(100);

let result = primary.or(secondary).or(fallback);
assert_eq!(result, Some(100));
```

### or_else

延迟计算备选值：

```rust
let none: Option<i32> = None;

let result = none.or_else(|| {
    println!("计算备选值");
    Some(42)
});
assert_eq!(result, Some(42));
```

## 组合使用模式

### 模式 1：多级默认值

```rust
fn get_config() -> Option<String> {
    // 优先级：环境变量 > 配置文件 > 默认值
    std::env::var("MY_CONFIG").ok()
        .or_else(|| read_config_file())
        .or_else(|| Some("default_value".to_string()))
}
```

### 模式 2：链式处理

```rust
fn process(input: Option<i32>) -> String {
    input
        .map(|x| x * 2)
        .map_or("N/A".to_string(), |x| format!("结果: {}", x))
}
```

### 模式 3：与 ? 运算符配合

```rust
fn calculate(config: Option<Config>) -> Result<i32, String> {
    let config = config.ok_or("缺少配置")?;
    Ok(config.value)
}
```

### 模式 4：结合 and_then

```rust
fn parse_and_validate(input: Option<&str>) -> Option<i32> {
    input
        .and_then(|s| s.parse().ok())  // 解析
        .and_then(|n| if n > 0 { Some(n) } else { None })  // 验证
        .or(Some(1))  // 无效时默认为 1
}
```

## 完整对比表

### Option 方法

| 方法 | Some(v) 返回 | None 返回 | 计算 |
|------|--------------|-----------|------|
| `unwrap_or(def)` | v | def | 立即 |
| `unwrap_or_else(f)` | v | f() | 延迟 |
| `unwrap_or_default()` | v | Default::default() | 立即 |
| `unwrap()` | v | panic | - |
| `expect(msg)` | v | panic(msg) | - |
| `map_or(def, f)` | f(v) | def | 立即 |
| `map_or_else(def, f)` | f(v) | def() | 延迟 |
| `or(opt)` | Some(v) | opt | 立即 |
| `or_else(f)` | Some(v) | f() | 延迟 |

### Result 方法

| 方法 | Ok(v) 返回 | Err(e) 返回 | 计算 |
|------|-----------|-------------|------|
| `unwrap_or(def)` | v | def | 立即 |
| `unwrap_or_else(f)` | v | f(e) | 延迟 |
| `unwrap()` | v | panic | - |
| `expect(msg)` | v | panic(msg) | - |

## 最佳实践

### 1. 选择正确的方法

```rust
// 简单默认值 - unwrap_or
let timeout = config.timeout.unwrap_or(30);

// 复杂默认值 - unwrap_or_else
let conn = pool.get().unwrap_or_else(|_| create_new_connection());

// 类型有 Default - unwrap_or_default
let list: Option<Vec<i32>> = None;
let items = list.unwrap_or_default();

// 确定有值 - expect（提供上下文）
let port = args.port.expect("CLI parser 应该保证 port 存在");
```

### 2. 避免立即计算陷阱

```rust
// 错误
let result = opt.unwrap_or(expensive_computation());  // 总会调用

// 正确
let result = opt.unwrap_or_else(|| expensive_computation());

// 或者如果值是静态的
const DEFAULT: i32 = 42;
let result = opt.unwrap_or(DEFAULT);
```

### 3. 提供有意义的默认值

```rust
// 不好的默认值
let port = config.port.unwrap_or(0);  // 0 不是有效端口

// 好的默认值
let port = config.port.unwrap_or(8080);  // 常见的默认端口
```

## 总结

- `unwrap_or`：简单、直接，适合廉价的默认值
- `unwrap_or_else`：延迟计算，适合昂贵或有副作用的默认值
- `unwrap_or_default`：简洁，要求类型实现 `Default`
- `unwrap`/`expect`：确定有值时使用，`expect` 信息更明确
- `or`/`or_else`：提供备选的 Option/Result，实现多级回退
