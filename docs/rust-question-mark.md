# Rust 中 `?` 运算符详解

## 概述

`?` 是 Rust 中的**错误传播运算符**（也称 try 运算符），用于简化 `Result` 和 `Option` 的错误处理。它本质上是 `match` 的语法糖，将错误提前返回给调用者，避免深层嵌套。

## 核心语义

`?` 的行为可以理解为两步：

1. **成功时**：提取 `Ok(v)` 中的 `v`（或 `Some(v)` 中的 `v`），继续执行
2. **失败时**：提前从当前函数返回 `Err(e)`（或 `None`）

等价展开：

```rust
// 使用 ?
let value = expr?;

// 等价于
let value = match expr {
    Ok(v) => v,
    Err(e) => return Err(e),
};

// Option 版本
let value = match expr {
    Some(v) => v,
    None => return None,
};
```

## 基本用法

### 1. 用于 Result

```rust
use std::fs;
use std::io;

fn read_file(path: &str) -> io::Result<String> {
    let content = fs::read_to_string(path)?;  // 出错时自动 return Err
    Ok(content)
}

// 不使用 ? 的写法
fn read_file_verbose(path: &str) -> io::Result<String> {
    match fs::read_to_string(path) {
        Ok(content) => Ok(content),
        Err(e) => Err(e),
    }
}
```

### 2. 用于 Option

```rust
fn get_first_char(s: &str) -> Option<char> {
    let c = s.chars().next()?;  // None 时自动 return None
    Some(c)
}

// 不使用 ? 的写法
fn get_first_char_verbose(s: &str) -> Option<char> {
    match s.chars().next() {
        Some(c) => Some(c),
        None => None,
    }
}
```

### 3. 链式调用

`?` 最大的优势是消除嵌套，实现链式调用：

```rust
use std::fs::File;
use std::io::{self, Read};

// 使用 ? - 简洁清晰
fn read_username_from_file(path: &str) -> io::Result<String> {
    let mut s = String::new();
    File::open(path)?.read_to_string(&mut s)?;
    Ok(s)
}

// 不使用 ? - 嵌套地狱
fn read_username_from_file_nested(path: &str) -> io::Result<String> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) => return Err(e),
    };
    let mut s = String::new();
    match file.read_to_string(&mut s) {
        Ok(_) => Ok(s),
        Err(e) => Err(e),
    }
}
```

## 类型约束

### 函数返回类型必须兼容

`?` 会从当前函数提前返回，因此函数的返回类型必须与 `?` 作用的类型匹配：

```rust
// 正确：返回 Result，? 作用于 Result
fn valid() -> Result<i32, std::io::Error> {
    let n: i32 = "42".parse().map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(n)
}

// 错误：函数返回 i32，但 ? 需要返回 Result
// fn invalid() -> i32 {
//     let n: i32 = "42".parse()?;  // 编译错误！
//     n
// }
```

### 错误类型的自动转换（From）

`?` 会自动调用 `From::from()` 进行错误类型转换：

```rust
use std::fs::File;
use std::io;
use std::num::ParseIntError;

fn read_and_parse(path: &str) -> io::Result<i32> {
    let content = fs::read_to_string(path)?;  // io::Error -> io::Error (直接传递)
    let n: i32 = content.trim().parse().map_err(|e: ParseIntError| {
        io::Error::new(io::ErrorKind::InvalidData, e)  // 手动转换
    })?;
    Ok(n)
}

// 更简洁的方式：定义自定义错误类型实现 From
use std::error::Error;
use std::fmt;

#[derive(Debug)]
enum MyError {
    Io(io::Error),
    Parse(ParseIntError),
}

impl fmt::Display for MyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MyError::Io(e) => write!(f, "IO error: {}", e),
            MyError::Parse(e) => write!(f, "Parse error: {}", e),
        }
    }
}

impl Error for MyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            MyError::Io(e) => Some(e),
            MyError::Parse(e) => Some(e),
        }
    }
}

impl From<io::Error> for MyError {
    fn from(e: io::Error) -> Self {
        MyError::Io(e)
    }
}

impl From<ParseIntError> for MyError {
    fn from(e: ParseIntError) -> Self {
        MyError::Parse(e)
    }
}

// ? 会自动调用 From::from() 转换错误类型
fn read_and_parse_clean(path: &str) -> Result<i32, MyError> {
    let content = fs::read_to_string(path)?;  // io::Error 自动转为 MyError::Io
    let n: i32 = content.trim().parse()?;      // ParseIntError 自动转为 MyError::Parse
    Ok(n)
}
```

### Result 与 Option 混用

`?` 不能直接在 Result 函数中作用于 Option，反之亦然：

```rust
// 错误：函数返回 Result，但 ? 作用于 Option
// fn mixed() -> Result<i32, std::io::Error> {
//     let v: Option<i32> = Some(42);
//     let n = v?;  // 编译错误！Option 的 None 无法转为 io::Error
//     Ok(n)
// }

// 解决方式 1：使用 ok_or 转换
fn mixed_ok_or() -> Result<i32, std::io::Error> {
    let v: Option<i32> = Some(42);
    let n = v.ok_or(std::io::Error::new(std::io::ErrorKind::NotFound, "not found"))?;
    Ok(n)
}

// 解决方式 2：使用 ok_or_else 延迟构造错误
fn mixed_ok_or_else() -> Result<i32, String> {
    let v: Option<i32> = None;
    let n = v.ok_or_else(|| "value not found".to_string())?;
    Ok(n)
}
```

## 在 main 函数中使用

Rust 1.26+ 允许 `main` 函数返回 `Result`：

```rust
use std::fs;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let content = fs::read_to_string("config.toml")?;
    println!("{}", content);
    Ok(())
}
```

`Box<dyn std::error::Error>` 是通用错误类型，几乎所有错误都能通过 `?` 的 `From` 转换自动归入其中。

## 在异步代码中使用

`?` 在 async fn 中同样适用：

```rust
use tokio::fs;
use std::io;

async fn read_config(path: &str) -> io::Result<String> {
    let content = fs::read_to_string(path).await?;  // 注意：? 在 .await 之后
    Ok(content)
}

// 链式异步调用
async fn process(path: &str) -> io::Result<()> {
    let content = fs::read_to_string(path).await?;
    let parsed = parse_content(&content)?;
    save_result(parsed).await?;
    Ok(())
}

fn parse_content(content: &str) -> io::Result<Vec<String>> {
    // 同步解析
    Ok(vec![content.to_string()])
}

async fn save_result(data: Vec<String>) -> io::Result<()> {
    // 异步保存
    Ok(())
}
```

## 与 try! 宏的关系

`?` 是 `try!` 宏的替代品（Rust 1.13 引入，`try!` 在 2018 edition 后废弃）：

```rust
// 旧写法（已废弃）
fn old_style() -> Result<i32, std::io::Error> {
    let n = try!("42".parse().map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e)));
    Ok(n)
}

// 新写法
fn new_style() -> Result<i32, std::io::Error> {
    let n = "42".parse().map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(n)
}
```

## 在 mini-redis 中的应用

### 1. 命令处理中的错误传播

```rust
// src/connection.rs
impl Connection {
    pub async fn read_command(&mut self) -> crate::Result<Option<Command>> {
        // 每一步都可能出错，? 自动传播
        let line = self.readline().await?;        // 读行出错则返回
        let frame = self.parse_frame(line)?;      // 解析出错则返回
        let command = Command::from_frame(frame)?; // 命令无效则返回
        Ok(Some(command))
    }
}
```

### 2. 异步 I/O 操作

```rust
// src/connection.rs 中读取数据的典型模式
async fn read_frame(&mut self) -> Result<Option<Frame>, Error> {
    let n = self.stream.read_buf(&mut self.buffer).await?;  // IO 错误传播
    
    if n == 0 {
        return Ok(None);
    }
    
    let frame = Frame::parse(&self.buffer[..])?;  // 解析错误传播
    Ok(Some(frame))
}
```

### 3. 服务器主循环

```rust
// src/server.rs 中处理连接
async fn run(&self) -> crate::Result<()> {
    loop {
        let (socket, addr) = self.listener.accept().await?;  // 接受连接失败则返回
        
        // 处理连接...
        let handler = self.process(socket, addr)?;
        
        if let Err(e) = handler.await {
            // 单个连接的错误不影响服务器
        }
    }
}
```

## 实际使用模式总结

### 模式 1：快速失败（Fail Fast）

```rust
fn process(data: &str) -> Result<Output, Error> {
    let step1 = step_one(data)?;     // 任何步骤失败立即返回
    let step2 = step_two(&step1)?;
    let step3 = step_three(&step2)?;
    Ok(step3)
}
```

### 模式 2：结合 map_err 自定义错误

```rust
fn process(path: &str) -> Result<Data, MyError> {
    let content = fs::read_to_string(path)
        .map_err(|e| MyError::Io(e))?;
    let parsed = parse(&content)
        .map_err(|e| MyError::Parse(e))?;
    Ok(parsed)
}
```

### 模式 3：Option 链式处理

```rust
fn get_config_value(key: &str) -> Option<String> {
    let config = load_config()?;           // None 则返回
    let section = config.get("database")?; // None 则返回
    let value = section.get(key)?;         // None 则返回
    Some(value.clone())
}
```

### 模式 4：与 match 配合精细控制

```rust
fn process(data: &str) -> Result<Output, Error> {
    let value = match parse(data) {
        Ok(v) => v,
        Err(e) if e.is_recoverable() => default_value(),  // 可恢复错误用默认值
        Err(e) => return Err(e),                           // 不可恢复才传播
    };
    Ok(transform(value))
}

// Rust 2024 edition 可用 let-else
fn process_v2(data: &str) -> Result<Output, Error> {
    let Ok(value) = parse(data) else {
        return Err(Error::ParseFailed);
    };
    Ok(transform(value))
}
```

## 常见陷阱

### 1. 在不兼容的返回类型中使用

```rust
// 错误
fn foo() -> Result<i32, std::io::Error> {
    let n: i32 = "abc".parse()?;  // parse 返回 ParseIntError，不是 io::Error
    Ok(n)                          // 编译错误！
}

// 修正：手动转换
fn foo_fixed() -> Result<i32, std::io::Error> {
    let n: i32 = "abc".parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(n)
}
```

### 2. 混淆 ? 与 unwrap

```rust
// unwrap：出错时 panic，不可恢复
let n: i32 = "abc".parse().unwrap();  // 可能 panic！

// ?：出错时返回，可恢复
fn safe() -> Result<i32, ParseIntError> {
    let n: i32 = "abc".parse()?;  // 出错时优雅返回 Err
    Ok(n)
}
```

### 3. 在闭包中使用

```rust
// 普通闭包中可以使用 ?，只要闭包返回类型兼容
let result: Result<Vec<i32>, _> = ["1", "2", "3"]
    .iter()
    .map(|s| s.parse::<i32>())  // 不能在这里用 ?，因为闭包返回类型不是 Result
    .collect();                  // 用 collect 收集所有结果

// 返回 Result 的闭包中可以使用 ?
let result: Result<Vec<i32>, _> = ["1", "2", "3"]
    .iter()
    .map(|s| -> Result<i32, ParseIntError> { Ok(s.parse()?) })
    .collect();
```

## 总结

| 场景 | `?` 的行为 |
|------|-----------|
| `Result::Ok(v)` | 提取 `v`，继续执行 |
| `Result::Err(e)` | 自动 `return Err(From::from(e))` |
| `Option::Some(v)` | 提取 `v`，继续执行 |
| `Option::None` | 自动 `return None` |

**理解 `?` 的关键**：

1. **它是提前返回**：不是"忽略错误"，而是"把错误交给调用者处理"
2. **依赖 From trait**：错误类型自动转换，减少样板代码
3. **函数签名约束**：返回类型必须匹配，编译器会在不匹配时报错
4. **替代 try! 宏**：更简洁、更通用
