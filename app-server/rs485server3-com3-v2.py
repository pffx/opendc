import socket
import json
import struct
import threading
import queue
from flask import Flask, request, jsonify
from datetime import datetime
from flask_cors import CORS

# -------------------------- Global Configuration --------------------------
# Thread-safe queue to share parsed Modbus data between UDP and HTTP server
MODBUS_DATA_QUEUE = queue.Queue(maxsize=247)  # Max 100 entries (adjust as needed)
# UDP Server Config
UDP_LISTEN_PORT = 8883
UDP_BUFFER_SIZE = 1024
# HTTP Server Config
HTTP_HOST = "0.0.0.0"
HTTP_PORT = 35088

from tinydb import TinyDB, Query

# 初始化数据库（数据存储在modbus_db.json）
db = TinyDB('modbus_db_com3_v2.json')
modbus_table = db.table('modbus_records')

# 配置参数（根据实际场景修改）
TARGET_IP = "172.28.60.101"  # 目标IP，本地测试用127.0.0.1，设备实际IP需替换（如192.168.1.100）
TARGET_PORT = 6663       # 目标端口，固定为6666
HEX_DATA = "010400010001600A"  # 待发送的16进制数据
#HEX_DATA = "010400010002200B"


# Modbus CRC16 Table (standard Modbus CRC16-IBM)
CRC16_TABLE = [
    0x0000, 0xC0C1, 0xC181, 0x0140, 0xC301, 0x03C0, 0x0280, 0xC241,
    0xC601, 0x06C0, 0x0780, 0xC741, 0x0500, 0xC5C1, 0xC481, 0x0440,
    0xCC01, 0x0CC0, 0x0D80, 0xCD41, 0x0F00, 0xCFC1, 0xCE81, 0x0E40,
    0x0A00, 0xCAC1, 0xCB81, 0x0B40, 0xC901, 0x09C0, 0x0880, 0xC841,
    0xD801, 0x18C0, 0x1980, 0xD941, 0x1B00, 0xDBC1, 0xDA81, 0x1A40,
    0x1E00, 0xDEC1, 0xDF81, 0x1F40, 0xDD01, 0x1DC0, 0x1C80, 0xDC41,
    0x1400, 0xD4C1, 0xD581, 0x1540, 0xD701, 0x17C0, 0x1680, 0xD641,
    0xD201, 0x12C0, 0x1380, 0xD341, 0x1100, 0xD1C1, 0xD081, 0x1040,
    0xF001, 0x30C0, 0x3180, 0xF141, 0x3300, 0xF3C1, 0xF281, 0x3240,
    0x3600, 0xF6C1, 0xF781, 0x3740, 0xF501, 0x35C0, 0x3480, 0xF441,
    0x3C00, 0xFCC1, 0xFD81, 0x3D40, 0xFF01, 0x3FC0, 0x3E80, 0xFE41,
    0xFA01, 0x3AC0, 0x3B80, 0xFB41, 0x3900, 0xF9C1, 0xF881, 0x3840,
    0x2800, 0xE8C1, 0xE981, 0x2940, 0xEB01, 0x2BC0, 0x2A80, 0xEA41,
    0x2E00, 0xEEC1, 0xEF81, 0x2F40, 0xED01, 0x2DC0, 0x2C80, 0xEC41,
    0xE401, 0x24C0, 0x2580, 0xE541, 0x2700, 0xE7C1, 0xE681, 0x2640,
    0x2200, 0xE2C1, 0xE381, 0x2340, 0xE101, 0x21C0, 0x2080, 0xE041,
    0xA001, 0x60C0, 0x6180, 0xA141, 0x6300, 0xA3C1, 0xA281, 0x6240,
    0x6600, 0xA6C1, 0xA781, 0x6740, 0xA501, 0x65C0, 0x6480, 0xA441,
    0x6C00, 0xACC1, 0xAD81, 0x6D40, 0xAF01, 0x6FC0, 0x6E80, 0xAE41,
    0xAA01, 0x6AC0, 0x6B80, 0xAB41, 0x6900, 0xA9C1, 0xA881, 0x6840,
    0x7800, 0xB8C1, 0xB981, 0x7940, 0xBB01, 0x7BC0, 0x7A80, 0xBA41,
    0x7E00, 0xBEC1, 0xBF81, 0x7F40, 0xBD01, 0x7DC0, 0x7C80, 0xBC41,
    0xB401, 0x74C0, 0x7580, 0xB541, 0x7700, 0xB7C1, 0xB681, 0x7640,
    0x7200, 0xB2C1, 0xB381, 0x7340, 0xB101, 0x71C0, 0x7080, 0xB041,
    0x5000, 0x90C1, 0x9181, 0x5140, 0x9301, 0x53C0, 0x5280, 0x9241,
    0x9601, 0x56C0, 0x5780, 0x9741, 0x5500, 0x95C1, 0x9481, 0x5440,
    0x5C00, 0x9CC1, 0x9D81, 0x5D40, 0x9F01, 0x5FC0, 0x5E80, 0x9E41,
    0x9A01, 0x5AC0, 0x5B80, 0x9B41, 0x5900, 0x99C1, 0x9881, 0x5840,
    0x8801, 0x48C0, 0x4980, 0x8941, 0x4B00, 0x8BC1, 0x8A81, 0x4A40,
    0x4E00, 0x8EC1, 0x8F81, 0x4F40, 0x8D01, 0x4DC0, 0x4C80, 0x8C41,
    0x4400, 0x84C1, 0x8581, 0x4540, 0x8701, 0x47C0, 0x4680, 0x8641,
    0x8201, 0x42C0, 0x4380, 0x8341, 0x4100, 0x81C1, 0x8081, 0x4040
]

def udp_send_hex_data(target_ip=TARGET_IP, target_port=TARGET_PORT, hex_str=HEX_DATA):
    """
    通过UDP发送16进制数据
    :param target_ip: 目标设备IP地址（如本地127.0.0.1，或设备实际IP）
    :param target_port: 目标端口（此处为6666）
    :param hex_str: 待发送的16进制字符串
    """
    # 1. 将16进制字符串转换为字节流（核心步骤）
    try:
        send_data = bytes.fromhex(hex_str)
    except ValueError as e:
        print(f"16HEX format error {e}")
        return

    # 2. 创建UDP套接字
    try:
        # AF_INET: IPv4, SOCK_DGRAM: UDP协议
        udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        print(f"UDP socket is created")

        # 3. 发送数据到目标IP和端口
        # 目标地址是元组：(IP地址, 端口号)
        udp_socket.sendto(send_data, (target_ip, target_port))
        print(f"sended HEX data: {hex_str}")
        print(f"sended bytes: {send_data}")
        print(f"target: {target_ip}:{target_port}")

    except socket.error as e:
        print(f"UDP communication error {e}")
    finally:
        # 4. 关闭套接字（可选，UDP无连接，关闭仅释放资源）
        udp_socket.close()
        print("UDP socket is closed")

# -------------------------- Modbus Parsing Logic --------------------------
def modbus_crc16(data: bytes) -> int:
    """Calculate Modbus RTU CRC16 checksum"""
    crc = 0xFFFF
    for byte in data:
        crc = (crc >> 8) ^ CRC16_TABLE[(crc ^ byte) & 0xFF]
    return crc & 0xFFFF

def json_to_modbus_hex(json_data: dict) -> dict:
    """
    将JSON数据转换为Modbus RTU功能码03的16进制字符串
    :param json_data: 包含Modbus字段的JSON字典
    :return: 转换结果（含16进制字符串、错误信息）
    """
    result = {
        "success": False,
        "modbus_hex": "",
        "error": "",
        "raw_json": json_data,
        "modbus_fields": {}
    }

    # 1. 提取并验证JSON中的Modbus关键字段
    try:
        # 必选字段：从站地址、功能码、起始寄存器地址、寄存器数量
        slave_id = int(json_data.get("slave_id", 1))
        function_code = int(json_data.get("function_code", 3))
        start_addr = int(json_data.get("start_addr", 0))
        reg_count = int(json_data.get("reg_count", 2))

        # 验证字段取值范围
        if not (1 <= slave_id <= 247):
            raise ValueError(f"Slave ID must be 1-247 (got {slave_id})")
        if function_code != 3:
            raise ValueError(f"Only function code 03 is supported now (got {function_code})")
        if not (0 <= start_addr <= 65535):
            raise ValueError(f"Start address must be 0-65535 (got {start_addr})")
        if not (1 <= reg_count <= 125):
            raise ValueError(f"Register count must be 1-125 (got {reg_count})")

        result["modbus_fields"] = {
            "slave_id": slave_id,
            "function_code": function_code,
            "start_addr": start_addr,
            "reg_count": reg_count
        }

        # 2. 按Modbus RTU格式打包字节流（前6字节：不含CRC）
        # 大端打包：起始地址(2字节) + 寄存器数量(2字节)
        modbus_bytes = struct.pack(
            '!BBHH',  # !=大端, B=1字节无符号字符, H=2字节无符号短整型
            slave_id,
            function_code,
            start_addr,
            reg_count
        )

        # 3. 计算CRC16校验码并打包（小端）
        crc_value = modbus_crc16(modbus_bytes)
        crc_bytes = struct.pack('<H', crc_value)  # < = 小端

        # 4. 拼接完整Modbus字节流并转换为16进制字符串（大写）
        full_modbus_bytes = modbus_bytes + crc_bytes
        modbus_hex = full_modbus_bytes.hex().upper()

        result["success"] = True
        result["modbus_hex"] = modbus_hex
        print(f"modbus_hex: {modbus_hex}")
        result["error"] = ""

    except ValueError as e:
        result["error"] = f"Field validation failed: {str(e)}"
    except Exception as e:
        result["error"] = f"Conversion failed: {str(e)}"

    return result

def parse_modbus_03(data: bytes, sender_addr: tuple) -> dict:
    """Parse Modbus Function Code 03 (Read Holding Registers) data"""
    parse_result = {
        "port_id": "2",
        "status": "success",
        "error": "",
        "sender_info": {
            "ip": sender_addr[0],
            "port": sender_addr[1]
        },
        "modbus": {
            "slave_address": 0,
            "function_code": 0,
            "message_type": "",
            "fields": {},
            "crc": {
                "received": 0,
                "calculated": 0,
                "check": False
            }
        },
        "raw_hex": data.hex().upper(),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    if len(data) < 5:
        parse_result["status"] = "failed"
        parse_result["error"] = "Invalid Modbus data: Insufficient length"
        return parse_result

    # Extract basic Modbus fields
    slave_address = data[0]
    function_code = data[1]
    parse_result["modbus"]["slave_address"] = slave_address
    parse_result["modbus"]["function_code"] = function_code

    # Validate CRC
    received_crc = struct.unpack('<H', data[-2:])[0]
    calculated_crc = modbus_crc16(data[:-2])
    parse_result["modbus"]["crc"]["received"] = hex(received_crc)
    parse_result["modbus"]["crc"]["calculated"] = hex(calculated_crc)
    parse_result["modbus"]["crc"]["check"] = (received_crc == calculated_crc)

    print(f"length: {len(data)}")
    # Parse Request (8 bytes)
    if function_code == 0x03 and len(data) == 8:
        parse_result["modbus"]["message_type"] = "request"
        start_addr = struct.unpack('!H', data[2:4])[0]
        reg_count = struct.unpack('!H', data[4:6])[0]
        parse_result["modbus"]["fields"] = {
            "start_register_address": start_addr,
            "register_count": reg_count
        }

    if function_code == 0x03 and len(data) == 7:
        parse_result["modbus"]["message_type"] = "response"
        byte_count = data[2]
        reg_count = byte_count // 2
        # print(f"reg_count: {reg_count}")
        reg_data = [struct.unpack('!H', data[3 + 2*i : 3 + 2*(i+1)])[0] for i in range(reg_count)]
        # print(f"reg_data: {reg_data}")
       
        parse_result["modbus"]["fields"] = {
            "byte_count": byte_count,
            "register_count": reg_count,
            "register_data_16bit": reg_data,
            "register_data_32bit_float": 0
        }


    # Parse Response (>8 bytes)
    elif function_code == 0x03 and len(data) > 8:
        parse_result["modbus"]["message_type"] = "response"
        byte_count = data[2]
        reg_count = byte_count // 2
        reg_data = [struct.unpack('!H', data[3 + 2*i : 3 + 2*(i+1)])[0] for i in range(reg_count)]
        # Parse 32-bit floats (2 registers per float)
        float_data = []
        for i in range(0, len(reg_data), 2):
            if i+1 < len(reg_data):
                float_bytes = struct.pack('!HH', reg_data[i], reg_data[i+1])
                float_val = struct.unpack('!f', float_bytes)[0]
                float_data.append(round(float_val, 6))
        parse_result["modbus"]["fields"] = {
            "byte_count": byte_count,
            "register_count": reg_count,
            "register_data_16bit": reg_data,
            "register_data_32bit_float": float_data
        }

    else:
        parse_result["status"] = "failed"
        parse_result["error"] = f"Unsupported function code {hex(function_code)} or invalid message format"

    modbus_table.insert(parse_result)
    return parse_result

# -------------------------- UDP Server Thread --------------------------
def udp_server_thread():
    """UDP Server: Listen for Modbus hex data, parse it, and store in thread-safe queue"""
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.bind(("0.0.0.0", UDP_LISTEN_PORT))
    print(f"UDP Server started on port {UDP_LISTEN_PORT} (listening for Modbus data)")

    try:
        while True:
            # Receive UDP data
            recv_data, sender_addr = udp_socket.recvfrom(UDP_BUFFER_SIZE)
            print(f"\nReceived UDP data from {sender_addr[0]}:{sender_addr[1]}")
            print(f"  Raw bytes: {recv_data} | Hex: {recv_data.hex().upper()}")

            # Parse Modbus data
            modbus_data = parse_modbus_03(recv_data, sender_addr)
            print(f"Parsed Modbus data: {json.dumps(modbus_data, indent=2)}")

            # Add to thread-safe queue (discard oldest if full)
            if MODBUS_DATA_QUEUE.full():
                MODBUS_DATA_QUEUE.get()  # Remove oldest entry
                print("Modbus data queue full: Discarded oldest entry")
            MODBUS_DATA_QUEUE.put(modbus_data)

    except KeyboardInterrupt:
        print(f"\nUDP Server stopping...")
    except Exception:
        print(f"\nUDP Server stopping... Exception")
    finally:
        udp_socket.close()
        print("UDP Server closed")

# -------------------------- HTTP Server (Flask) --------------------------
# Initialize Flask app
app = Flask(__name__)
# 允许所有源跨域（生产建议指定具体前端域名，如 'http://192.168.1.100:8080'）
CORS(app, resources={r"/api/*": {
  "origins": "*",
  "allow_headers": "Content-Type",
  "methods": ["POST", "OPTIONS"]
}})

# 处理 OPTIONS 预检请求
@app.before_request
def handle_options():
    if request.method == 'OPTIONS':
        response = jsonify({})
        response.headers['Access-Control-Allow-Origin'] = '*'
        response.headers['Access-Control-Allow-Methods'] = 'POST, OPTIONS'
        response.headers['Access-Control-Allow-Headers'] = 'Content-Type'
        return response, 200

@app.route('/api/modbus/data', methods=['GET'])
def get_modbus_data():
    """REST API: Get parsed Modbus data from UDP server (latest entry or all)"""
    args = request.args
    get_all = args.get('all', 'false').lower() == 'true'

    # Fetch data from queue
    data_list = []
    if get_all:
        # Get all entries (empty queue)
        while not MODBUS_DATA_QUEUE.empty():
            data_list.append(MODBUS_DATA_QUEUE.get())
    else:
        # Get latest entry (if available)
        if not MODBUS_DATA_QUEUE.empty():
            data_list.append(MODBUS_DATA_QUEUE.queue[-1])  # Peek (don't remove)

    return jsonify({
        "status": "success",
        "code": 200,
        "message": f"Fetched {len(data_list)} Modbus data entry(ies)",
        "data": data_list
    }), 200

@app.route('/api/data', methods=['POST', 'OPTIONS'])
def receive_post_data():
    """REST API: Receive external JSON data via POST"""
    try:
        request_data = request.get_json(force=True, silent=True)
        if not isinstance(request_data, dict):
            return jsonify({
                "status": "error",
                "code": 400,
                "message": "Invalid request data: Only JSON object ({}) is supported",
                "data": None
            }), 400
        print(f"\nReceived POST data: {json.dumps(request_data, indent=2)}")

        # 2. 核心：将JSON转换为Modbus 16进制字符串
        modbus_hex_conversion = json_to_modbus_hex(request_data)
        udp_send_hex_data(hex_str=modbus_hex_conversion["modbus_hex"])

        # Fetch data from queue
        modbus_data = MODBUS_DATA_QUEUE.get(timeout=10)
        

        print(f"\nReceived Modbus data: {json.dumps(modbus_data, indent=2)}")

        response = jsonify({
            "status": "success",
            "code": 200,
            "message": "POST data received successfully",
            "data": {"received_data": request_data,
                     "response_data": modbus_data
                    }
        })
        # 强制添加跨域头
        response.headers['Access-Control-Allow-Origin'] = '*'
        return response

    except Exception as e:
        return jsonify({
            "status": "error",
            "code": 500,
            "message": f"Server error: {str(e)}",
            "data": None
        }), 500

@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint for monitoring"""
    return jsonify({
        "status": "healthy",
        "udp_server_running": threading.active_count() > 1,
        "queue_size": MODBUS_DATA_QUEUE.qsize(),
        "http_server_port": HTTP_PORT
    }), 200

def http_server_thread():
    """HTTP Server: Run Flask app in a separate thread"""
    print(f"HTTP Server starting on {HTTP_HOST}:{HTTP_PORT}")
    # Disable Flask reloader (causes duplicate threads)
    app.run(host=HTTP_HOST, port=HTTP_PORT, debug=False, use_reloader=False)

# -------------------------- Main Program --------------------------
if __name__ == "__main__":
    # Create threads for UDP and HTTP servers
    udp_thread = threading.Thread(target=udp_server_thread, name="UDP-Server-Thread")
    http_thread = threading.Thread(target=http_server_thread, name="HTTP-Server-Thread")

    # 设置为守护线程：主线程退出时，子线程也退出（可选）
    udp_thread.daemon = True
    http_thread.daemon = True

    # Start threads
    udp_thread.start()
    http_thread.start()

    # Wait for user interrupt (Ctrl+C)
    try:
        udp_thread.join()
        http_thread.join()
    except KeyboardInterrupt:
        print(f"\nMain program: Stopping servers...")
        # Threads will exit on KeyboardInterrupt
        print("Program exited gracefully")
