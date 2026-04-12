// 【知识点：客户端CLI入口文件】
// 这是mini-redis客户端命令行工具的入口点
// 它提供了一系列Redis命令(GET, SET, PUBLISH, SUBSCRIBE, PING)的CLI接口
// 用户可以通过命令行与mini-redis服务器交互

use mini_redis::{clients::Client, DEFAULT_PORT};

// 【知识点：bytes crate】
// bytes crate提供了高效的不可变字节串类型Bytes
// 它被广泛用于异步Rust网络编程中，因为它可以零拷贝共享数据
use bytes::Bytes;

// 【知识点：clap派生宏】
// Parser用于主命令结构体，Subcommand用于子命令枚举
// 这两个宏配合使用可以构建具有多级子命令的CLI工具
use clap::{Parser, Subcommand};

// 【知识点：标准库类型】
// ParseIntError: 字符串解析为整数时的错误类型
// str: 字符串切片操作模块
// Duration: 时间持续时间类型，用于设置键的过期时间
use std::num::ParseIntError;
use std::str;
use std::time::Duration;

// 【知识点：Cli结构体 - 命令行参数定义】
// #[derive(Parser)]让这个结构体成为命令行解析器
// #[command(...)]属性配置应用基本信息
#[derive(Parser, Debug)]
#[command(
    name = "mini-redis-cli",
    version,
    author,
    about = "Issue Redis commands"
)]
struct Cli {
    // 【知识点：clap子命令】
    // #[clap(subcommand)]标记这是一个子命令字段
    // 它的类型是Command枚举，每个枚举变体代表一个子命令
    // 用户可以这样调用：mini-redis-cli get mykey 或 mini-redis-cli set mykey value
    #[clap(subcommand)]
    command: Command,

    // 【知识点：clap参数选项】
    // #[arg(...)]配置参数的各种属性：
    // - id = "hostname": 内部标识符，也用于生成help文本
    // - long: 创建长选项(--host)，用户可以使用--host指定
    // - default_value: 默认值"127.0.0.1"，如果用户不提供就使用这个
    // 用户可以这样调用：mini-redis-cli --host 192.168.1.1 get mykey
    #[arg(id = "hostname", long, default_value = "127.0.0.1")]
    host: String,

    // 【知识点：clap带类型默认值的参数】
    // default_value_t: 带类型的默认值(DEFAULT_PORT通常是6379)
    // 与default_value不同，default_value_t不需要字符串解析
    // long表示这是一个长选项--port
    #[arg(long, default_value_t = DEFAULT_PORT)]
    port: u16,
}

// 【知识点：Command枚举 - 子命令定义】
// #[derive(Subcommand)]让这个枚举成为子命令集合
// 每个枚举变体代表一个Redis命令
// 变体中的字段就是该命令需要的参数
#[derive(Subcommand, Debug)]
enum Command {
    // 【知识点：Ping命令】
    // 测试与服务器连接的命令
    // msg: Option<Bytes> - 可选的自定义消息
    // 如果提供消息，服务器会原样返回；否则返回"PONG"
    Ping {
        /// Message to ping
        msg: Option<Bytes>,
    },
    /// Get the value of key.
    // 【知识点：Get命令】
    // 获取指定键的值
    // key: String - 要获取的键名
    // 如果键不存在，返回nil
    Get {
        /// Name of key to get
        key: String,
    },
    /// Set key to hold the string value.
    // 【知识点：Set命令】
    // 设置键值对，可选过期时间
    // key: String - 键名
    // value: Bytes - 要存储的值
    // expires: Option<Duration> - 可选的过期时间
    // value_parser = duration_from_ms_str: 自定义解析函数，将字符串解析为Duration
    Set {
        /// Name of key to set
        key: String,

        /// Value to set.
        value: Bytes,

        /// Expire the value after specified amount of time
        #[arg(value_parser = duration_from_ms_str)]
        expires: Option<Duration>,
    },
    ///  Publisher to send a message to a specific channel.
    // 【知识点：Publish命令】
    // 向指定频道发布消息（发布-订阅模式）
    // channel: String - 频道名称
    // message: Bytes - 要发布的消息内容
    // 所有订阅该频道的客户端都会收到这个消息
    Publish {
        /// Name of channel
        channel: String,

        /// Message to publish
        message: Bytes,
    },
    /// Subscribe a client to a specific channel or channels.
    // 【知识点：Subscribe命令】
    // 订阅一个或多个频道（发布-订阅模式）
    // channels: Vec<String> - 频道名称列表，可以订阅多个频道
    // 订阅后会持续监听消息，直到连接断开
    Subscribe {
        /// Specific channel or channels
        channels: Vec<String>,
    },
}

/// Entry point for CLI tool.
///
/// The `[tokio::main]` annotation signals that the Tokio runtime should be
/// started when the function is called. The body of the function is executed
/// within the newly spawned runtime.
///
/// `flavor = "current_thread"` is used here to avoid spawning background
/// threads. The CLI tool use case benefits more by being lighter instead of
/// multi-threaded.
// 【知识点：tokio::main(flavor = "current_thread")】
// flavor = "current_thread"指定使用单线程运行时
// 这与服务器的多线程运行时不同，因为CLI工具通常只执行一次操作
// 单线程运行时更轻量，不需要创建额外的线程池
// 适合不需要高并发的场景，如命令行工具
#[tokio::main(flavor = "current_thread")]
async fn main() -> mini_redis::Result<()> {
    // Enable logging
    tracing_subscriber::fmt::try_init()?;

    // Parse command line arguments
    let cli = Cli::parse();

    // Get the remote address to connect to
    let addr = format!("{}:{}", cli.host, cli.port);

    // Establish a connection
    let mut client = Client::connect(&addr).await?;

    // Process the requested command
    match cli.command {
        Command::Ping { msg } => {
            let value = client.ping(msg).await?;
            if let Ok(string) = str::from_utf8(&value) {
                println!("\"{}\"", string);
            } else {
                println!("{:?}", value);
            }
        }
        Command::Get { key } => {
            if let Some(value) = client.get(&key).await? {
                if let Ok(string) = str::from_utf8(&value) {
                    println!("\"{}\"", string);
                } else {
                    println!("{:?}", value);
                }
            } else {
                println!("(nil)");
            }
        }
        Command::Set {
            key,
            value,
            expires: None,
        } => {
            client.set(&key, value).await?;
            println!("OK");
        }
        Command::Set {
            key,
            value,
            expires: Some(expires),
        } => {
            client.set_expires(&key, value, expires).await?;
            println!("OK");
        }
        Command::Publish { channel, message } => {
            client.publish(&channel, message).await?;
            println!("Publish OK");
        }
        Command::Subscribe { channels } => {
            if channels.is_empty() {
                return Err("channel(s) must be provided".into());
            }
            let mut subscriber = client.subscribe(channels).await?;

            // await messages on channels
            while let Some(msg) = subscriber.next_message().await? {
                println!(
                    "got message from the channel: {}; message = {:?}",
                    msg.channel, msg.content
                );
            }
        }
    }

    Ok(())
}

// 【知识点：自定义参数解析函数】
// 这是一个自定义的解析函数，用于将命令行字符串解析为Duration类型
// clap允许使用value_parser属性指定自定义解析逻辑
// 函数签名：fn(&str) -> Result<T, E>，其中T是目标类型，E是错误类型
// 
// 参数:
//   src: &str - 用户输入的字符串（毫秒数）
// 返回:
//   Result<Duration, ParseIntError> - 成功返回Duration，失败返回解析错误
//
// 使用示例:
//   mini-redis-cli set mykey myvalue 5000  # 5000毫秒后过期
fn duration_from_ms_str(src: &str) -> Result<Duration, ParseIntError> {
    // parse::<u64>()将字符串解析为64位无符号整数
    let ms = src.parse::<u64>()?;
    // Duration::from_millis将毫秒数转换为Duration
    Ok(Duration::from_millis(ms))
}
