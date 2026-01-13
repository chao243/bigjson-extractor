# BigJSON Extractor

一个使用 Bun + TypeScript 的高效 JSON 文件提取工具，专门用于处理大型 JSON 文件（200MB+）。

## 特性

- ✅ **流式处理** - 不会将整个文件加载到内存中
- ✅ **并发写入** - 可配置的并发控制，优化 I/O 性能
- ✅ **自动分片** - 避免单目录文件过多导致性能问题
- ✅ **原子写入** - 使用临时文件 + 重命名确保数据完整性
- ✅ **键名安全处理** - 自动清理文件名中的不安全字符
- ✅ **进度追踪** - 实时显示提取进度和统计信息

## 快速开始

### 1. 安装依赖

```bash
bun install
```

### 2. 基本使用

```bash
# 提取 JSON 文件中的所有键值对
bun run extract.ts your-file.json
```

提取的文件将保存到 `output/` 目录中。

## 使用示例

### 基本提取

```bash
bun run extract.ts large-data.json
```

### 指定输出目录

```bash
bun run extract.ts large-data.json --output ./my-data
```

### 调整并发数

```bash
# 使用 16 个并发写入线程
bun run extract.ts large-data.json --concurrency 16

# 使用 32 个并发写入线程
bun run extract.ts large-data.json -c 32
```

### 调整分片深度

```bash
# 不分片（所有文件在单个目录）
bun run extract.ts large-data.json --shard-depth 0

# 分片为 16 个目录（2 字符哈希）
bun run extract.ts large-data.json -s 1

# 分片为 256 个目录（4 字符哈希，默认）
bun run extract.ts large-data.json -s 2
```

### 详细模式

```bash
# 显示每个文件的提取详情
bun run extract.ts large-data.json --verbose
```

### 组合使用

```bash
bun run extract.ts large-data.json --output ./data -c 32 -s 1 -v
```

## 命令行选项

| 选项 | 简写 | 默认值 | 说明 |
|------|------|--------|------|
| `--output <dir>` | `-o` | `output` | 输出目录 |
| `--concurrency <num>` | `-c` | `8` | 最大并发写入数 |
| `--shard-depth <num>` | `-s` | `2` | 分片深度（0=不分片, 1=2字符, 2=4字符） |
| `--no-sanitize` | - | `true` | 保留键名中的特殊字符 |
| `--verbose` | `-v` | `false` | 显示详细进度 |
| `--help` | `-h` | - | 显示帮助信息 |

## 输出结构

### 默认分片结构（shard-depth=2）

```
output/
├── 00/
│   ├── 02/
│   │   ├── file1.json
│   │   └── file2.json
│   └── ab/
│       └── file3.json
├── 01/
│   └── cd/
│       └── file4.json
└── ff/
    └── ef/
        └── file5.json
```

### 不分片结构（shard-depth=0）

```
output/
├── file1.json
├── file2.json
├── file3.json
└── file4.json
```

## 性能调优建议

### 并发数（Concurrency）

- **SSD**: 可以使用更高的并发数（16-32）
- **HDD**: 建议使用较低的并发数（4-8）
- **网络存储**: 建议使用低并发数（2-4）

### 分片深度（Shard Depth）

- **< 1000 个文件**: 使用 `shard-depth=0`（不分片）
- **1000-10000 个文件**: 使用 `shard-depth=1`（16 个目录）
- **> 10000 个文件**: 使用 `shard-depth=2`（256 个目录）

## 输入文件格式

工具期望的 JSON 文件格式：

```json
{
  "key1": {
    "field1": "value1",
    "field2": "value2"
  },
  "key2": {
    "field1": "value3",
    "field2": "value4"
  }
}
```

每个键的值将被提取到单独的 JSON 文件中。

## 示例数据

项目中包含两个示例文件：

1. **example.json** - 小型示例文件，包含 8 个键值对
2. **large-example.json** - 较大的示例文件，包含 1000 个键值对

测试示例文件：

```bash
# 测试小型示例
bun run extract.ts example.json --verbose

# 测试大型示例
bun run extract.ts large-example.json
```

## 测试结果示例

使用 `large-example.json`（1000 个键值对）的性能：

```
Starting extraction from: large-example.json
Output directory: output
Concurrency: 8
Shard depth: 2 (256 directories)

Extracted: 1000 keys (success: 1000, errors: 0)

Extraction completed!
Total keys: 1000
Successfully extracted: 1000
Errors: 0
Duration: 0.22s
Rate: 4545.45 keys/s
```

## 故障排除

### 内存不足

如果遇到内存问题：
- 降低并发数：`--concurrency 4`
- 确保使用流式处理（默认已启用）

### 文件系统错误

如果遇到文件系统错误：
- 检查输出目录的写权限
- 降低并发数以减少系统负载
- 检查磁盘空间是否充足

### 性能问题

如果性能不如预期：
- 增加 SSD 的并发数
- 对于 HDD，降低并发数
- 尝试不同的分片深度

## 技术细节

- **流式解析**: 使用 `stream-json` 库进行增量解析
- **并发控制**: 使用信号量模式限制并发写入
- **原子写入**: 临时文件 + `rename` 操作确保数据完整性
- **键名哈希**: 使用 SHA256 哈希进行文件分片

## 构建可执行文件

### 快速开始

将应用程序打包成独立的可执行文件，无需安装 Bun 即可运行。

```bash
# 构建默认平台（Windows x64）
bun run build

# 或者明确指定平台
bun run build:windows
```

### 跨平台构建

支持从任何平台编译到其他平台：

```bash
# Windows x64
bun run build:windows

# Linux x64
bun run build:linux

# macOS ARM64 (Apple Silicon)
bun run build:macos-arm

# macOS x64 (Intel)
bun run build:macos-x64
```

### 自定义目标平台

使用 `TARGET` 环境变量自定义编译目标：

```bash
# 现代版 Windows (支持 AVX2，2013 年后 CPU)
TARGET=bun-windows-x64-modern bun run build.ts

# 兼容版 Windows (支持旧 CPU)
TARGET=bun-windows-x64-baseline bun run build.ts
```

### 输出文件

编译后的可执行文件位于 `dist/` 目录：

- **Windows**: `dist/bigjson-extractor.exe`
- **Linux/macOS**: `dist/bigjson-extractor`

### 使用方式

编译后的可执行文件支持两种使用方式：

#### 方式 1: 拖拽文件（推荐）

直接将 JSON 文件拖拽到可执行文件图标上即可运行。

#### 方式 2: 命令行

```bash
# Windows
.\bigjson-extractor.exe large-file.json

# Linux/macOS
./bigjson-extractor large-file.json

# 带参数
.\bigjson-extractor.exe large-file.json --output ./data -c 32
```

### 文件大小

编译后的可执行文件约 40-90 MB（包含 Bun 运行时）。

使用 `--minify` 和 `--bytecode` 选项可以进一步优化大小和启动速度。

## License

MIT
