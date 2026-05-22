```txt
关键点：成功解析后数据会从 buffer 中移除。
看 parse_frame 第 213 行：self.buffer.advance(len);
流程解析：
第一次循环：
├── parse_frame() 检查 buffer 中的数据
│   ├── 数据足够 → 解析成功 → advance(len) 移除已解析数据 → 返回 Some(frame)
│   └── 数据不够 → 返回 Ok(None)（这是 Incomplete 情况）
│
├── 如果返回 None，继续往下执行
├── read_buf() 从 socket 读取更多数据追加到 buffer
│   ├── 读到数据 → 继续 loop，再次尝试解析
│   └── 返回 0（连接关闭）→ 检查 buffer 是否为空
│
└── buffer.is_empty() 的含义：
    ├── true → 所有数据都已成功解析，buffer 已清空 → 正常关闭 → 返回 None
    └── false → 还有残留数据（半帧）→ 异常断开 → 返回 Error
举例：
假设客户端发送两个 Frame，然后正常关闭连接：
socket 数据流: [Frame1 完整数据][Frame2 完整数据][EOF]
第1次 loop:
  parse_frame() → 发现 Frame1 完整 → advance(len) 移除 Frame1 → 返回 Some(Frame1)
  buffer 原本: [Frame1][Frame2]  →  advance 后: [Frame2]
  return Ok(Some(Frame1))
第2次 loop (调用者再次调用 read_frame):
  parse_frame() → 发现 Frame2 完整 → advance(len) 移除 Frame2 → 返回 Some(Frame2)  
  buffer: [Frame2] → advance 后: []（空）
  return Ok(Some(Frame2))
第3次 loop:
  parse_frame() → buffer 为空 → 返回 Ok(None)
  read_buf() → 返回 0（EOF，客户端已关闭）
  buffer.is_empty() → true ✅
  return Ok(None)  ← 正常关闭
异常情况：
假设客户端发送了一半 Frame 就断开连接：
socket 数据流: [Frame1][半截 Frame2
第1次 loop: 成功解析 Frame1，buffer 变为 [半截 Frame2]
第2次 loop: 
  parse_frame() → 数据不完整 → Ok(None)
  read_buf() → 返回 0（连接断开）
  buffer.is_empty() → false ❌
  return Error("connection reset by peer")
所以之前读的数据已经被消费了，advance() 移除了已解析的字节，缓冲区只保留未处理的残留。
```