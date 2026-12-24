# PACS 课程设计

B 组 PACS 服务器。接收 DICOM C-STORE，使用 SQLite 索引归档影像，支持 Patient Root 和 Study Root 的 C-FIND、C-MOVE。回传前校验归档文件，并支持设备白名单和操作审计。

## 安装与本机测试

建议使用 Python 3.12。

~~~bash
python -m pip install -r requirements.txt
python -m unittest -v test_pacs
python test_mixed_load.py
~~~

并发脚本使用本机临时服务和合成影像，同时模拟多路上传、查询和回传。结果写入本地的 `联调日志` 目录。

## 跨机联调

在项目目录新建 `联调配置.json`，按下面的结构填写三组实际参数。C 的接收端口使用整数。C 请求调阅时，Move Destination 使用 C 自己的 AE Title。

~~~json
{
  "b": {
    "ae": "B_PACS",
    "ip": "<B_IPV4>",
    "port": 11112,
    "archive": "./联调归档"
  },
  "a": [
    {
      "ae": "<A_CALLING_AE>",
      "ip": "<A_SOURCE_IPV4>"
    }
  ],
  "c": [
    {
      "ae": "<C_CALLING_AND_RECEIVING_AE>",
      "ip": "<C_SOURCE_AND_RECEIVING_IPV4>",
      "receive_port": 11113
    }
  ]
}
~~~

~~~bash
python run_integration.py 联调配置.json --check
python run_integration.py 联调配置.json
~~~

用 `python -m pacs --help` 查看设备登记、归档核验和日志导出命令。使用合成样本联调时，可给启动脚本加上 `--dicom-log` 保存详细通信记录。
