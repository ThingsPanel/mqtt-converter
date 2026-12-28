# MySensors 2.x 网关数据转换模板候选（非独立插件）

通过已授权的现有 MQTT 接入方式配置网关，接收 `MY_MQTT_PUBLISH_TOPIC_PREFIX/NODE-ID/SENSOR-ID/CMD-TYPE/ACK-FLAG/SUB-TYPE`，仅接收 CMD 1、ACK 0。不要订阅或发送命令到网关下行前缀；不要扫描设备。节点及子节点预先按授权设备清单建档，按固定接入点和 node-child 绑定。只接受有限的已知读数；温标 C/F 不可从报文自行推定，须配置传感器单位。动态节点分配及 presentation 自动发现暂不支持，未来若确有需求可作为新插件功能。
[官方 MQTT 网关](https://www.mysensors.org/build/mqtt_gateway) · [消息协议](https://www.mysensors.org/download/serial_api_20)
提供独立纯函数和测试用于现有转换器集成；不是已验证 ThingsPanel 脚本入口或安装模板，待确认现行 converter JS contract 再接入。
