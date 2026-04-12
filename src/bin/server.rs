//! mini-redis server.
//!
//! This file is the entry point for the server implemented in the library. It
//! performs command line parsing and passes the arguments on to
//! `mini_redis::server`.
//!
//! The `clap` crate is used for parsing arguments.

// 【知识点：模块导入】
// 导入mini_redis库中的server模块和默认端口常量
// server模块包含实际的服务器实现逻辑
use mini_redis::{server, DEFAULT_PORT};

// 【知识点：clap派生宏 - Parser】
// clap是一个强大的命令行参数解析库
// Parser派生宏可以自动生成命令行解析代码，无需手动编写
// 它会根据结构体字段自动生成--help文档和参数解析逻辑
use clap::Parser;

// 【知识点：tokio网络编程 - TcpListener】
// tokio::net::TcpListener是异步版本的TCP监听器
// 它允许服务器异步地接受传入的TCP连接
// 与标准库的TcpListener不同，tokio版本不会阻塞线程
use tokio::net::TcpListener;

// 【知识点：tokio信号处理】
// tokio::signal模块提供异步信号处理功能
// 这里用于捕获Ctrl+C信号以实现优雅关闭
use tokio::signal;

// 【知识点：条件编译 - cfg属性】
// #[cfg(feature = "otel")]是Rust的条件编译属性
// 只有当启用了"otel"特性时，下面的代码才会被编译
// 这用于可选的OpenTelemetry分布式追踪功能

#[cfg(feature = "otel")]
// To be able to set the XrayPropagator
use opentelemetry::global;
#[cfg(feature = "otel")]
// To configure certain options such as sampling rate
use opentelemetry::sdk::trace as sdktrace;
#[cfg(feature = "otel")]
// For passing along the same XrayId across services
use opentelemetry_aws::trace::XrayPropagator;
#[cfg(feature = "otel")]
// The `Ext` traits are to allow the Registry to accept the
// OpenTelemetry-specific types (such as `OpenTelemetryLayer`)
use tracing_subscriber::{
    fmt, layer::SubscriberExt, util::SubscriberInitExt, util::TryInitError, EnvFilter,
};

// 【知识点：tokio::main宏】
// tokio::main是一个过程宏(procedural macro)，它将main函数包装在Tokio运行时中
// 它会自动创建并启动Tokio异步运行时，让我们的main函数可以使用async/await语法
// 默认情况下它会创建多线程运行时(worker线程数等于CPU核心数)
// 注意：不需要手动创建runtime，这个宏帮我们处理了所有细节
#[tokio::main]
pub async fn main() -> mini_redis::Result<()> {
    // 【知识点：日志初始化】
    // 初始化tracing日志系统，根据是否启用了otel特性调用不同的实现
    // 必须在程序早期调用，否则日志事件不会被捕获
    set_up_logging()?;

    // 【知识点：clap命令行解析】
    // Cli::parse()会自动解析命令行参数
    // 它会读取std::env::args()并根据Cli结构体的定义解析参数
    // 如果参数无效或用户请求--help，程序会自动打印帮助信息并退出
    let cli = Cli::parse();
    
    // 【知识点：默认值处理】
    // unwrap_or用于处理Option类型，如果没有提供端口则使用默认端口
    // DEFAULT_PORT是在mini_redis库中定义的常量(通常是6379)
    let port = cli.port.unwrap_or(DEFAULT_PORT);

    // 【知识点：TCP监听器的创建与绑定】
    // TcpListener::bind()创建一个TCP套接字并绑定到指定地址
    // 格式!宏(format!)将IP地址和端口组合成"127.0.0.1:6379"这样的字符串
    // .await表示这是一个异步操作，线程可以在等待时处理其他任务
    // 绑定成功后，服务器就可以开始接受连接了
    let listener = TcpListener::bind(&format!("127.0.0.1:{}", port)).await?;

    // 【知识点：服务器启动与信号处理】
    // server::run()启动服务器的主循环，传入监听器和关闭信号
    // signal::ctrl_c()创建一个异步信号监听器，等待用户按下Ctrl+C
    // 这是一种"优雅关闭"模式：服务器在信号到来时会完成当前请求后再关闭
    server::run(listener, signal::ctrl_c()).await;

    Ok(())
}

// 【知识点：clap派生宏 - derive(Parser)】
// #[derive(Parser)]告诉clap为这个结构体生成命令行解析器
// #[command(...)]属性配置命令行应用的基本信息：
// - name: 程序名称（显示在帮助中）
// - version: 版本号（从Cargo.toml自动读取）
// - author: 作者信息（从Cargo.toml自动读取）
// - about: 程序描述（显示在帮助中）
#[derive(Parser, Debug)]
#[command(name = "mini-redis-server", version, author, about = "A Redis server")]
struct Cli {
    // 【知识点：clap参数定义】
    // #[arg(long)]定义一个长选项参数(--port)
    // 用户可以这样调用：mini-redis-server --port 8080
    // Option<u16>表示这是一个可选参数，类型为16位无符号整数
    // 如果不提供，port字段就是None
    #[arg(long)]
    port: Option<u16>,
}

// 【知识点：条件编译函数】
// 当"otel"特性未启用时，使用这个简单的日志设置函数
// 这是一个标准的Rust函数，使用#[cfg(not(...))]进行条件编译
#[cfg(not(feature = "otel"))]
fn set_up_logging() -> mini_redis::Result<()> {
    // 【知识点：tracing_subscriber基础用法】
    // tracing_subscriber是tracing库的日志订阅者实现
    // fmt::try_init()初始化一个格式化的日志订阅者
    // 它会将日志输出到stdout，格式为人类可读的文本
    // try_init()返回Result，如果已经初始化过会返回错误
    tracing_subscriber::fmt::try_init()
}

// 【知识点：OpenTelemetry集成】
// 当启用"otel"特性时，使用这个更复杂的日志设置
// 它集成了OpenTelemetry和AWS X-Ray进行分布式追踪
#[cfg(feature = "otel")]
fn set_up_logging() -> Result<(), TryInitError> {
    // Set the global propagator to X-Ray propagator
    // Note: If you need to pass the x-amzn-trace-id across services in the same trace,
    // you will need this line. However, this requires additional code not pictured here.
    // For a full example using hyper, see:
    // https://github.com/open-telemetry/opentelemetry-rust/blob/v0.19.0/examples/aws-xray/src/server.rs#L14-L26
    global::set_text_map_propagator(XrayPropagator::default());

    // 【知识点：OpenTelemetry管道配置】
    // 创建一个OTLP(OpenTelemetry Protocol)导出管道
    // 它将追踪数据发送到OpenTelemetry Collector
    let tracer = opentelemetry_otlp::new_pipeline()
        .tracing()
        .with_exporter(opentelemetry_otlp::new_exporter().tonic())
        .with_trace_config(
            sdktrace::config()
                .with_sampler(sdktrace::Sampler::AlwaysOn)
                // Needed in order to convert the trace IDs into an Xray-compatible format
                .with_id_generator(sdktrace::XrayIdGenerator::default()),
        )
        .install_simple()
        .expect("Unable to initialize OtlpPipeline");

    // Create a tracing layer with the configured tracer
    let opentelemetry = tracing_opentelemetry::layer().with_tracer(tracer);

    // Parse an `EnvFilter` configuration from the `RUST_LOG`
    // environment variable.
    let filter = EnvFilter::from_default_env();

    // Use the tracing subscriber `Registry`, or any other subscriber
    // that impls `LookupSpan`
    tracing_subscriber::registry()
        .with(opentelemetry)
        .with(filter)
        .with(fmt::Layer::default())
        .try_init()
}
