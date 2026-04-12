use crate::{Connection, Frame};

use tracing::{debug, instrument};

// 【知识点：未知命令处理】
// Unknown结构体用于处理客户端发送了服务器不认识的命令的情况。
// 这不是一个真正的Redis命令，而是服务器内部的错误处理机制。
//
// 【为什么需要这个结构体？】
// 1. 容错性：当客户端发送了拼写错误的命令或未实现的命令时，
//    服务器应该优雅地返回错误信息而不是崩溃
// 2. 兼容性：Redis协议不断发展，服务器可能不支持某些新命令
// 3. 调试：返回具体的未知命令名有助于客户端开发者定位问题
//
// 【Redis错误响应格式】
// 当服务器遇到未知命令时，返回以下格式的错误：
// -ERR unknown command 'XXX'\r\n
// 其中XXX是客户端发送的命令名

/// Represents an "unknown" command. This is not a real `Redis` command.
#[derive(Debug)]
pub struct Unknown {
    // 【知识点：存储命令名】
    // 记录客户端发送的未知命令的名称
    // 用于在错误响应中告知客户端哪个命令不被支持
    command_name: String,
}

impl Unknown {
    /// Create a new `Unknown` command which responds to unknown commands
    /// issued by clients
    // 【知识点：impl ToString泛型】
    // 使用impl ToString作为参数类型，允许传入任何可转换为字符串的类型
    // 例如：&str、String、&String等
    pub(crate) fn new(key: impl ToString) -> Unknown {
        Unknown {
            // to_string()将参数转换为拥有的String
            command_name: key.to_string(),
        }
    }

    /// Returns the command name
    // 【知识点：getter方法】
    // 返回对命令名的引用，而不是克隆一份
    // 返回值类型&str允许调用者以字符串切片的形式读取命令名
    pub(crate) fn get_name(&self) -> &str {
        &self.command_name
    }

    /// Responds to the client, indicating the command is not recognized.
    ///
    /// This usually means the command is not yet implemented by `mini-redis`.
    #[instrument(skip(self, dst))]
    pub(crate) async fn apply(self, dst: &mut Connection) -> crate::Result<()> {
        // 【知识点：构造错误响应】
        // Frame::Error用于表示Redis错误响应，以-开头
        // 格式遵循Redis协议规范：-ERR unknown command '命令名'\r\n
        
        let response = Frame::Error(format!("ERR unknown command '{}'", self.command_name));

        // 【调试日志】
        // 使用tracing记录响应内容，帮助开发者调试
        // ?response使用Debug格式输出整个Frame结构
        debug!(?response);

        // 【知识点：发送错误响应】
        // 将错误帧写回客户端连接
        // 即使发生错误，也要确保网络操作完成
        dst.write_frame(&response).await?;
        Ok(())
    }
}
