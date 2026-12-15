# KafkaTool

KafkaTool 是一个基于 `.NET 8 + WPF + Prism` 的 Kafka 桌面管理工具，面向本地单机 Kafka 和企业集群场景，支持连接管理、Topic 管理、消费者组管理、消息生产、实时消费、消息浏览与集群信息查看。

## 当前能力

- 支持 `PLAINTEXT`、`SSL`、`SASL_PLAINTEXT`、`SASL_SSL` 连接模式
- 支持保存多个连接配置，并在启动时自动加载
- 支持连接配置导入、导出和切换
- 支持 Topic 创建、删除、详情查看、配置编辑、分区扩容
- 支持消费者组列表、Lag 详情、成员分配查看、偏移量预览重置
- 支持消息发送、JSON 格式化与校验、Headers 输入
- 支持实时消费、按偏移量浏览、按时间浏览、继续读取下一页
- 支持从浏览结果复制消息为生产模板
- 支持基础文件日志，便于排查连接、管理和消息操作失败问题

## 运行环境

- Windows 10/11
- `.NET SDK 8.0` 或以上
- 可访问的 Kafka 环境
- 如果使用安全集群，需要准备对应的 SASL 账号或 SSL 证书文件

## 本地开发

```powershell
dotnet restore .\KafkaTool.sln
dotnet build .\KafkaTool.sln -nologo
dotnet run --project .\KafkaToolWpf\KafkaToolWpf\KafkaToolWpf.csproj
```

## 发布建议

项目主程序位于：

- [KafkaToolWpf.csproj](KafkaToolWpf/KafkaToolWpf/KafkaToolWpf.csproj)

当前项目已开启：

- 单文件发布
- 原生库自解压
- WPF 桌面图标资源打包

可以使用下面的命令生成发布包：

```powershell
dotnet publish .\KafkaToolWpf\KafkaToolWpf\KafkaToolWpf.csproj -c Release -r win-x64 --self-contained true
```

## 连接配置与日志目录

- 连接配置保存路径：`%LocalAppData%\KafkaTool\connections.json`
- 运行日志目录：`%LocalAppData%\KafkaTool\logs\`

日志按天滚动，文件名格式为 `kafkatool-yyyyMMdd.log`。

## 典型使用方式

### 1. 连接 Kafka

- 在顶部连接栏选择已有连接，或进入“连接管理”新增环境
- 支持输入 `BootstrapServers`
- 支持选择是否启用 `SSL`、`SASL`
- 支持配置 `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`、`GSSAPI`
- 支持填写 `CA`、客户端证书、私钥文件路径

### 2. 管理 Topic

- 在“Topic 管理”页刷新列表并筛选 Topic
- 选择 Topic 后可查看分区、Leader、ISR、消息数量和风险摘要
- 支持在线修改配置项
- 支持按目标分区数执行扩容

### 3. 管理消费者组

- 在“消费者组”页查看 group 列表与成员信息
- 支持查看分区 Lag、ClientId、Host、Owner
- 支持按 `earliest`、`latest`、`specific`、`timestamp` 预览并重置偏移量
- 时间相关操作可直接在界面输入日期和时间

### 4. 生产与浏览消息

- 生产页支持 Topic、分区、Key、Headers、消息体输入
- JSON 消息支持格式化和合法性校验
- 浏览页支持按偏移量或按时间读取消息
- 可指定临时浏览 Group，避免影响正式消费组
- 可从浏览结果一键复制为生产模板，便于补发或回放

## UI 设计约定

保留 WPF、Prism 和现有的开源 Material Design 控件库。交互布局、应用色板及控件样式在 XAML 层统一，不需要迁移 Kafka 服务。

- 单行连接栏下使用图标和下划线标识当前页；底部独立显示连接状态。生产和实时消费并排，拖动中间分隔条可调整宽度。消息编辑区和消费日志各自滚动，不会把操作按钮推出可视区域。
- Topic 和消费者组页的列表与详情可拖动调整；Topic 筛选随输入更新，无详情时有明确提示。删除和偏移量重置有独立的风险样式，原确认流程保留。
- 消息浏览按读取模式显示输入字段；结果选中一行后，可在下方分开查看和复制完整正文、Key、Headers。
- 集群页将 Controller、Broker、Topic 等摘要和 Broker 表格分开呈现。
- 主窗口与弹窗共用紧凑输入框、按钮及表格。输入框内的灰色示例仅作提示，不会作为消息内容或配置项提交。连接管理将新建、复制与删除收在列表侧，导入导出与保存分开。

### Windows 界面验收

用 Windows 10/11 启动，在窗口最小尺寸及常用 DPI 下核对键盘切换页签、拖动分隔条、按钮和提示不被截断。使用测试集群核对：生产后可同时看到消费结果；Topic 过滤与详情不串；偏移量和时间模式切换后，只校验当前模式的参数；消息结果支持长文本预览与复制。删除和重置只在测试集群确认行为。

## 已知限制

- 当前消息体和 Header 仍以字符串为主，尚未内置 Avro / Protobuf / JSON Schema 解码
- 暂未提供自动化测试项目
- 日志能力目前聚焦客户端操作和异常定位，还没有独立日志查看界面

## 后续建议

- 增加序列化协议解码器
- 增加更细粒度的消息过滤与批量导出
- 增加日志查看页或诊断页
- 补齐基础自动化测试
