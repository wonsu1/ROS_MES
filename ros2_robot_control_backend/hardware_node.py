#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V2 CAN 总线 ↔ ROS2 话题 唯一桥接节点（ROS2 / rclpy 版）

与 ROS1 版（robot_control_backend/scripts/hardware_node.py）逻辑一一对应：
- 遵循「msg消息格式设计」统一 ID：压力 31~35 / 陀螺 36~40，device_id 不装节点号
- 遵循「数据库设计V2.0（统一ID命名版）」：Sensor_logs + Can_event_log（含 Node/Module_id）
- 总线一个字节不改，度/mm ↔ 0.01 换算由本节点统一完成
"""

import os
import json
import struct
import threading
import sqlite3
import time
from collections import deque
from datetime import datetime

import rclpy
from rclpy.node import Node
from rclpy.qos import QoSProfile, ReliabilityPolicy
from rclpy.executors import ExternalShutdownException
import can
from std_msgs.msg import Header, String

from robot_control_backend.msg import (
    IntCmd,
    Feedback,
    SensorCmd,
    GyroFeedback,
    Heartbeat,
    AxisStatus,
    ArriveNotification,
    StopNotification,
    CmdAck,
    HomeStatus,
    AxisFault,
    LimitEvent,
    VacuumLoss,
    UidAnnounce,
    SegAssign,
    SegConfirm,
    ModuleStatus,
)


def load_env_config(logger):
    """从 .env 文件加载配置

    ROS2 安装布局：lib/robot_control_backend/hardware_node.py → 上一级 lib/ 下找 rob_arm.env
    （CMakeLists 已把 rob_arm.env 安装到 lib/，与 ROS1 工程同一份约定）
    """
    env_path = os.path.join(os.path.dirname(__file__), '../rob_arm.env')
    if os.path.exists(env_path):
        with open(env_path, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ[key] = value
        logger.info("✅ hardware_node 已从 rob_arm.env 加载配置")


class CANBusBridge(Node):
    """V2 CAN 总线 ↔ ROS2 话题 唯一桥接节点"""

    # ===== 29 位 ID 位域常量 =====
    PRI_SAFETY, PRI_MOTION, PRI_EVENT, PRI_SENSOR, PRI_CONFIG, PRI_DIAG = 0, 1, 2, 3, 4, 5
    GRP_SYSTEM, GRP_MOTION_CMD, GRP_MOTION_FB, GRP_EVENT, GRP_SENSOR, GRP_CONFIG, GRP_DIAG = 0, 1, 2, 3, 4, 5, 6
    DIR_DOWN, DIR_PERIODIC, DIR_EVENT = 0, 1, 2

    # 急停/解除子命令
    SUB_EMERGENCY_STOP = 0x01
    SUB_RELEASE_STOP = 0x04
    SUB_MODULE_STOP = 0x08
    SUB_AXIS_STOP = 0x0C

    # 命令应答 Result 码（0x0480xx54 的 data[1]）→ 中文含义
    ACK_RESULT_TEXT = {
        0: "接受",
        1: "轴忙（等当前电机停止）",
        2: "未绑定/无基准",
        3: "参数越界",
        4: "超位故障锁存",
        5: "急停锁存",
    }

    # ===== 会话式模块确认（领号段，独立协议，不走 V2 位域分派）=====
    UID_FRAME_BASE = 0x15BC0000        # 领号段基址（掩码匹配 0x15BC00xx）
    UID_FRAME_MASK = 0x1FFFFF00
    UID_ASSIGN_ID = 0x15BC0020         # 组号+臂位绑定（下行）：UID56 + (SEG<<3)|(ARM-1)
    UID_CONFIRM_ID = 0x15BC0050        # 组号确认（上行）：UID56 + (SEG<<4)|Result
    UID_ARM_CONFIRM_ID = 0x15BC0060    # 臂位确认（上行，只收不发）：UID56 + (ARM<<4)|AxisBase
    UID_ANNOUNCE_BASE = 0x15BC0080     # 未编号宣告基址（上行，16 槽步长 4）
    UID_ANNOUNCE_MAX = 0x15BC00BC

    # ===== 模块状态查询（绑定成功后复核用）=====
    STATUS_QUERY_ID = 0x00000020       # 广播状态查询（下行）：DLC=4 Token 大端
    STATUS_RESP_BASE = 0x00002060      # 状态应答基址：应答 ID = 0x00002060 + (SEG<<18)
    STATUS_RESP_MASK = 0x1FC3FFFF      # 匹配时剔除 SEG 位（bit21~18）

    # 事件类型编码（写入 Can_event_log.Event_type）
    EVT_ARRIVE, EVT_STOP, EVT_AXIS_FAULT, EVT_HOME, EVT_LIMIT = 1, 2, 3, 4, 5
    EVT_CMD_ACK, EVT_VACUUM_LOSS, EVT_WDG_WARN, EVT_NODE_FAULT, EVT_BOOT = 6, 7, 8, 9, 10

    # 单轴位置反馈发布上限（秒）：下位机原始上报实测可达 ~5.5kHz
    FB_PUB_MIN_INTERVAL_S = 0.02

    # ===== 统一 ID 映射（msg消息格式设计 §6 唯一出口，禁止各节点自己算）=====
    # 上位机 device_id 值域：0=系统级 / 1~15 轴 / 21~25 机械臂 / 31~35 压力 / 36~40 陀螺
    # 总线不变：AXIS 21~25 仍是臂级传感器通道，PRI/GRP/SEG/NODE/DIR/MSG 全部原样
    PRESSURE_ID_BASE = 31             # 压力 device_id = 总线 AXIS + 10（21~25 → 31~35）
    GYRO_ID_BASE = 36                 # 陀螺 device_id = 总线 AXIS + 15（21~25 → 36~40）

    def __init__(self):
        super().__init__("can_bridge")
        load_env_config(self.get_logger())

        # ---------- CAN 配置（全部只读 rob_arm.env，无硬编码默认值）----------
        self.channel = os.environ['CAN_CHANNEL']
        self.bitrate = int(os.environ['CAN_BITRATE'])
        self.node_count = int(os.environ['CAN_NODE_COUNT'])
        self.axis_count = int(os.environ['CAN_AXIS_COUNT'])
        # 运动帧 SEG 动态路由：握手成功后按 业务module_id → SEG 绑定；未绑定时回退默认 SEG
        self.default_seg = int(os.environ['CAN_DEFAULT_SEG'])
        self.seg_bind = {}                 # 业务 module_id -> SEG（0~14）
        self.seg_bind_lock = threading.Lock()
        self.axis_module = {}              # 轴号 -> 最近一次指令携带的业务 module_id
        # V2：ROS 层 device_id 即 AXIS（1~15 轴 / 21~25 臂级），下行帧 CAN NODE 段恒填主控节点号
        self.master_node = int(os.environ['CAN_MASTER_NODE_ID'])
        self.default_speed = int(os.environ['CAN_DEFAULT_SPEED_LIMIT'])
        self.heartbeat_timeout = float(os.environ['CAN_HEARTBEAT_TIMEOUT'])
        self.gyro_scale = float(os.environ['IMU_GYRO_SCALE'])
        self.acc_scale = float(os.environ['IMU_ACC_SCALE'])
        # V2：上行 ROS 消息的 module_id 不做静态配置，一律取 CAN 帧 ID 的 SEG 位域（帧自带模块号）
        self.sensor_arm_base = int(os.environ['CAN_SENSOR_ARM_BASE'])
        # V2：单帧相对增量上限（0.01°）与分帧下发周期（秒）
        self.max_delta_centideg = int(os.environ['CAN_MAX_DELTA_CENTIDEG'])
        self.chunk_period = float(os.environ['CAN_CHUNK_PERIOD'])
        # 固件当前不支持回零（下发即返回 Result=3），默认不下发 CAN 帧
        self.home_supported = os.environ['CAN_HOME_SUPPORTED'].lower() == 'true'
        # 压力上报换算：PressureRaw 原始值 → N（系数由 rob_arm.env 提供，待与嵌入式侧最终确认）
        self.pressure_g_to_n = float(os.environ.get('PRESSURE_G_TO_N', '9.81'))
        # 压力 SensorCmd.id 自增序号（防重复，保留字段）
        self.sensor_seq = 0
        # (module_id, device_id) -> Sensors.Sensor_id 缓存（数据库设计V2.0）
        self._sensor_id_cache = {}

        # ---------- 运行状态 ----------
        self.bus = None
        self.running = True
        self.bus_lock = threading.Lock()
        self.last_sent = None
        # 轴号 -> deque[delta_centideg]，相对增量分帧 FIFO（每周期取一帧）
        self.tx_queues = {}
        self.tx_lock = threading.Lock()
        # node -> {time, state, run_mask, base_mask}
        self.node_heartbeats = {}
        self.node_lost = set()
        # arm(1~5) -> {gyro, accel, ts}
        self.imu_cache = {}
        # 轴号 -> (最近归档的角度, 归档时刻)：位置反馈按 1Hz 且变化才落库，
        # 否则下位机周期帧（约 1kHz）会把 Sensor_logs 写爆并长期占用 SQLite 写锁
        self.fb_archive_cache = {}
        # 轴号 -> (最近发布的角度, 发布时刻)：位置反馈发布节流。
        # 下位机位置反馈实测可达 ~5.5kHz，逐帧 publish 会占满 ROS 侧带宽并
        # 拖慢接收线程，导致 CmdAck 被淹没；这里按轴限制到 50Hz。
        self.fb_pub_cache = {}
        # 节流日志缓存（rclpy 无 logwarn_throttle，这里用 dict 自实现）
        self._log_throttle_cache = {}

        # ---------- 丢帧/异常计数（10s 周期日志，现场判断链路瓶颈用）----------
        self.fb_throttle_drop = 0      # 被 50Hz 节流丢弃的原始反馈帧
        self.parse_error_count = 0     # 解析异常/短帧导致的跳帧
        self.send_fail_count = 0       # CAN 发送失败（含总线未连接）
        self._rx_dropped_reported = 0  # 上次统计时 ZLG 接收溢出的累计值

        # ---------- 话题（发布；rob_arm.env 未配置 ROS_TOPIC_* 时用与 ROS1 相同的默认话题名）----------
        self.pub_rot_raw = self.create_publisher(
            Feedback, self._topic('ROS_TOPIC_CAN_ROTATION_RAW', '/hardware/can/rotation_raw'), 50)
        self.pub_swing_raw = self.create_publisher(
            Feedback, self._topic('ROS_TOPIC_CAN_SWING_RAW', '/hardware/can/swing_raw'), 50)
        self.pub_tel_raw = self.create_publisher(
            Feedback, self._topic('ROS_TOPIC_CAN_TELESCOPIC_RAW', '/hardware/can/telescopic_raw'), 50)
        self.pub_pressure_raw = self.create_publisher(
            SensorCmd, self._topic('ROS_TOPIC_CAN_PRESSURE_RAW', '/hardware/can/pressure_raw'), 50)
        self.pub_gyro = self.create_publisher(
            GyroFeedback, self._topic('ROS_TOPIC_GYROSCOPE_FEEDBACK', '/hardware/gyroscope_feedback'), 50)
        self.pub_heartbeat = self.create_publisher(
            Heartbeat, self._topic('ROS_TOPIC_HEARTBEAT', '/hardware/heartbeat'), 30)
        self.pub_axis_status = self.create_publisher(
            AxisStatus, self._topic('ROS_TOPIC_AXIS_STATUS', '/hardware/axis_status'), 30)
        self.pub_arrive = self.create_publisher(
            ArriveNotification, self._topic('ROS_TOPIC_ARRIVE_NOTIFICATION', '/hardware/arrive_notification'), 30)
        self.pub_stop = self.create_publisher(
            StopNotification, self._topic('ROS_TOPIC_STOP_NOTIFICATION', '/hardware/stop_notification'), 30)
        # V2 新增话题
        self.pub_cmd_ack = self.create_publisher(
            CmdAck, self._topic('ROS_TOPIC_CMD_ACK', '/hardware/cmd_ack'), 30)
        self.pub_home_status = self.create_publisher(
            HomeStatus, self._topic('ROS_TOPIC_HOME_STATUS', '/hardware/home_status'), 30)
        self.pub_axis_fault = self.create_publisher(
            AxisFault, self._topic('ROS_TOPIC_AXIS_FAULT', '/hardware/axis_fault'), 30)
        self.pub_limit_event = self.create_publisher(
            LimitEvent, self._topic('ROS_TOPIC_LIMIT_EVENT', '/hardware/limit_event'), 30)
        self.pub_vacuum_loss = self.create_publisher(
            VacuumLoss, self._topic('ROS_TOPIC_VACUUM_LOSS', '/hardware/vacuum_loss'), 30)
        # 系统级 CAN 链路事件：不属于任何单根轴，独立话题，避免污染 axis_fault
        self.pub_can_fault = self.create_publisher(
            String, self._topic('ROS_TOPIC_CAN_FAULT', '/hardware/can_fault'), 10)
        # 链路状态：None=未知，'ok'=已连接，'failed'=连接失败/掉线
        self._can_fault_state = None
        self._can_fault_last_pub = 0.0
        # 会话式模块确认（领号段桥接）
        self.pub_uid_announce = self.create_publisher(
            UidAnnounce, self._topic('ROS_TOPIC_UID_ANNOUNCE', '/hardware/uid_announce'), 30)
        self.pub_seg_confirm = self.create_publisher(
            SegConfirm, self._topic('ROS_TOPIC_SEG_CONFIRM', '/hardware/seg_confirm'), 30)
        # 模块状态查询应答（0x00002060 + SEG偏移）
        self.pub_module_status = self.create_publisher(
            ModuleStatus, self._topic('ROS_TOPIC_MODULE_STATUS', '/hardware/module_status'), 30)

        # ---------- 订阅 ----------
        self.create_subscription(
            IntCmd, self._topic('ROS_TOPIC_ARM_CMD_VEL', '/arm/cmd_vel'),
            self.on_cmd_received, self._qos(30))
        self.create_subscription(
            IntCmd, self._topic('ROS_TOPIC_HOME_CMD', '/control/home_cmd'),
            self.on_home_cmd, self._qos(30))
        self.create_subscription(
            SegAssign, self._topic('ROS_TOPIC_SEG_ASSIGN', '/control/seg_assign'),
            self.on_seg_assign, self._qos(30))
        # 握手成功后的 SEG 绑定（module_confirme_node 发布）：用于运动帧动态寻址
        self.create_subscription(
            IntCmd, self._topic('ROS_TOPIC_SEG_BIND', '/control/seg_bind'),
            self.on_seg_bind, self._qos(30))
        # 模块状态查询（广播 0x00000020，Token 大端 4 字节）
        self.create_subscription(
            IntCmd, self._topic('ROS_TOPIC_MODULE_STATUS_QUERY', '/control/module_status_query'),
            self.on_status_query, self._qos(30))

        # ---------- 心跳看门狗 ----------
        # 下位机暂未做心跳机制，看门狗定时器先注释掉（恢复时取消注释即可）
        # self.create_timer(0.1, self._heartbeat_watchdog)

        # ---------- 相对增量分帧下发 ----------
        self.create_timer(self.chunk_period, self._flush_tx_queues)

        # ---------- 丢帧统计（10s 报一次，全零则静默）----------
        self.create_timer(10.0, self._report_drop_stats)

        # ---------- 数据库归档 ----------
        self._init_archive_db()

        # ---------- 启动 CAN ----------
        self.read_thread = threading.Thread(target=self._read_can_loop)
        self.read_thread.daemon = True
        self.read_thread.start()

        self.get_logger().info(
            "✅ V2 CAN 桥接节点启动（ROS2）：%s @ %dbps（节点=%d, 轴=%d）"
            % (self.channel, self.bitrate, self.node_count, self.axis_count))

    # ======================================================================
    # ROS2 基础设施适配（话题 / QoS / 节流日志 / 时钟）
    # ======================================================================
    @staticmethod
    def _topic(env_key, default):
        """rob_arm.env 配置了 ROS_TOPIC_* 就用配置值，否则退回与 ROS1 工程一致的默认话题"""
        return os.environ.get(env_key, default)

    @staticmethod
    def _qos(depth):
        """RELIABLE + 指定深度（对应 ROS1 Publisher 的 queue_size 语义）"""
        qos = QoSProfile(depth=depth)
        qos.reliability = ReliabilityPolicy.RELIABLE
        return qos

    def _now(self):
        """当前时刻（秒），对应 rospy.Time.now().to_sec()"""
        return self.get_clock().now().nanoseconds / 1e9

    def _header(self):
        h = Header()
        h.stamp = self.get_clock().now().to_msg()
        return h

    def _loginfo(self, fmt, *args):
        self.get_logger().info(fmt % args if args else fmt)

    def _logwarn(self, fmt, *args):
        self.get_logger().warning(fmt % args if args else fmt)

    def _logerr(self, fmt, *args):
        self.get_logger().error(fmt % args if args else fmt)

    def _logwarn_throttle(self, period, fmt, *args):
        if self._throttle_ok(period, fmt):
            self._logwarn(fmt, *args)

    def _logerr_throttle(self, period, fmt, *args):
        if self._throttle_ok(period, fmt):
            self._logerr(fmt, *args)

    def _throttle_ok(self, period, key):
        now = time.monotonic()
        last = self._log_throttle_cache.get(key, 0.0)
        if now - last < period:
            return False
        self._log_throttle_cache[key] = now
        return True

    # ======================================================================
    # V2 29 位 ID 位域
    # ======================================================================
    def _build_id(self, pri, grp, node=0, axis=0, direction=0, msg=0, seg=None):
        """构造 29 位 ID；seg 缺省时使用默认 SEG（多工位场景由调用方按模块动态传入）"""
        use_seg = self.default_seg if seg is None else int(seg)
        return ((pri & 0x7) << 26) | ((grp & 0xF) << 22) | ((use_seg & 0xF) << 18) | \
               ((node & 0x1F) << 13) | ((axis & 0x1F) << 8) | ((direction & 0x3) << 6) | ((msg & 0xF) << 2)

    def _seg_for(self, module_id):
        """业务 module_id → SEG；未绑定时回退默认 SEG。

        仅限安全类指令（急停/模块停/单轴停）使用——运动类增量指令走 V7 校验，
        未绑定一律拒绝下发（见 on_cmd_received / _try_send_next）"""
        with self.seg_bind_lock:
            return self.seg_bind.get(int(module_id), self.default_seg)

    @staticmethod
    def _parse_id(can_id):
        aid = can_id & 0x1FFFFFFF
        return {
            "pri":  (aid >> 26) & 0x7,
            "grp":  (aid >> 22) & 0xF,
            "seg":  (aid >> 18) & 0xF,
            "node": (aid >> 13) & 0x1F,
            "axis": (aid >> 8) & 0x1F,
            "dir":  (aid >> 6) & 0x3,
            "msg":  (aid >> 2) & 0xF,
        }

    # ======================================================================
    # 统一 ID 双向映射（msg消息格式设计 §6 唯一出口）
    # ======================================================================
    @staticmethod
    def bus_to_internal(bus_axis, kind):
        """总线 AXIS → 上位机 device_id（唯一出口）

        kind: 'pressure' | 'gyro' | 'arm' | 'axis'
        压力 21~25 → 31~35；陀螺 21~25 → 36~40；机械臂/轴恒等
        """
        return {"pressure": bus_axis + 10,
                "gyro":     bus_axis + 15,
                "arm":      bus_axis,
                "axis":     bus_axis}[kind]

    @staticmethod
    def internal_to_bus(device_id):
        """上位机 device_id → (总线 AXIS, msg_bits)；msg_bits: 0=压力 / 1=角速度 / 2=加速度"""
        if 31 <= device_id <= 35: return device_id - 10, 0
        if 36 <= device_id <= 40: return device_id - 15, 1
        if 1 <= device_id <= 25:  return device_id, 0
        raise ValueError("非法 device_id=%d（不在 1~25 / 31~40 值域内）" % device_id)

    # ======================================================================
    # CAN 连接 / 过滤器（V2 类级掩码 0x1FFFE000）
    # ======================================================================
    def _make_filters(self):
        rtr_mask = 0x20000000
        sys_mask = 0x1FC00000 | rtr_mask          # 安全/系统组：只看 PRI+GRP
        # 运动/事件/传感器：只看 PRI+GRP+NODE，**SEG 位不参与过滤**（0x1FC3E000 去掉了 SEG 位）
        # 多工位动态绑定后，任一组（SEG=0~14）的反馈/事件/传感器帧都要能收到，按帧内 SEG 区分模块
        cls_mask = 0x1FC3E000 | rtr_mask
        def f(base, mask):
            return {"can_id": base, "can_mask": mask, "extended": True}
        return [
            f(self._build_id(self.PRI_SAFETY, self.GRP_SYSTEM), sys_mask),
            f(self._build_id(self.PRI_MOTION, self.GRP_MOTION_FB, node=self.master_node), cls_mask),
            f(self._build_id(self.PRI_EVENT, self.GRP_EVENT, node=self.master_node), cls_mask),
            f(self._build_id(self.PRI_SENSOR, self.GRP_SENSOR, node=self.master_node), cls_mask),
            # 会话式模块确认：领号段 0x15BC00xx（未编号宣告 0x80~0xBC + 分配确认 0x50）
            f(self.UID_FRAME_BASE, self.UID_FRAME_MASK | rtr_mask),
        ]

    def _connect_bus(self):
        # CAN 后端：socketcan（SocketCAN 网卡）或 zlg（ZLG USBCAN-II libusbcan）
        iface = os.environ.get('CAN_INTERFACE', 'socketcan').lower()
        if iface == 'zlg':
            import sys as _sys, os as _os
            _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
            from zlg_bus import ZLGBus
            return ZLGBus(channel=self.channel, bitrate=self.bitrate)
        # SocketCAN：真实波特率由系统层 ip link set can0 type can bitrate 500000 设置
        return can.interface.Bus(
            channel=self.channel, interface="socketcan", bitrate=self.bitrate,
            can_filters=self._make_filters())

    def _bus_alive(self):
        """CAN 句柄是否仍对应在场的设备（socketcan 无 is_alive 方法时视为存活）"""
        bus = self.bus
        if bus is None:
            return False
        checker = getattr(bus, 'is_alive', None)
        return bool(checker()) if checker else True

    def _drop_bus(self):
        """关闭并丢弃当前 CAN 句柄，由读线程负责重建（USB 重新枚举后必须重新打开）"""
        with self.bus_lock:
            bus, self.bus = self.bus, None
        if bus is not None:
            try:
                bus.shutdown()
            except Exception:
                pass

    def _publish_can_fault(self, state, message, detail=''):
        """发布系统级 CAN 链路事件（JSON 字符串）

        只在状态跳变时立即发送；故障持续期间每 5s 重发一次，避免前端
        WebSocket 恰好断线时漏收。恢复时发一次 ok，由前端自行消除提示。
        """
        now = time.time()
        if state == self._can_fault_state and now - self._can_fault_last_pub < 5.0:
            return
        self._can_fault_state = state
        self._can_fault_last_pub = now
        payload = {
            'state': state,
            'message': message,
            'detail': detail,
            'channel': str(self.channel),
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
        try:
            self.pub_can_fault.publish(String(data=json.dumps(payload, ensure_ascii=False)))
        except Exception as e:
            self._logwarn("⚠️ CAN 链路事件发布失败：%s", e)

    def _read_can_loop(self):
        while self.running and rclpy.ok():
            if self.bus is None:
                try:
                    with self.bus_lock:
                        self.bus = self._connect_bus()
                    self._loginfo("✅ CAN 总线已连接：%s", self.channel)
                    self._publish_can_fault('ok', 'CAN 连接已恢复')
                except Exception as e:
                    self._logerr_throttle(5.0, "❌ CAN 连接失败（5s 后重试）：%s", e)
                    self._publish_can_fault(
                        'failed', 'CAN连接失败，请检查USB端口或更换一个端口进行重试', str(e))
                    time.sleep(1.0)
                    continue
            # 断线检测：USB 掉线/重新枚举后旧句柄不会抛异常，recv() 只会一直返回 None
            if not self._bus_alive():
                self._logwarn("⚠️ CAN 设备已掉线（USB 句柄失效），关闭句柄等待重新枚举")
                self._publish_can_fault(
                    'failed', 'CAN设备已掉线，请检查USB线缆或更换一个端口进行重试')
                self._drop_bus()
                time.sleep(1.0)
                continue
            try:
                msg = self.bus.recv(timeout=0.5)
                if msg is not None and msg.is_extended_id:
                    self._parse_can_frame(msg)
            except Exception as e:
                self.parse_error_count += 1
                self._logerr_throttle(2.0, "❌ CAN 接收异常，准备重连：%s", e)
                self._drop_bus()
                time.sleep(0.5)

    def _report_drop_stats(self):
        """周期上报丢帧/异常计数：所有计数为自上次报告以来的增量，全零时不打日志。"""
        bus = self.bus
        rx_total = int(getattr(bus, "rx_dropped", 0)) if bus is not None else 0
        # 总线重连后计数归零，按"new bus"处理，避免出现负数增量
        rx_delta = rx_total - self._rx_dropped_reported if rx_total >= self._rx_dropped_reported else rx_total
        self._rx_dropped_reported = rx_total

        fb_delta, self.fb_throttle_drop = self.fb_throttle_drop, 0
        parse_delta, self.parse_error_count = self.parse_error_count, 0
        send_delta, self.send_fail_count = self.send_fail_count, 0

        if not (rx_delta or fb_delta or parse_delta or send_delta):
            return
        self._logwarn(
            "📊 丢帧统计(10s)：ZLG接收溢出=%d帧 反馈节流丢弃=%d帧 解析异常=%d次 发送失败=%d次",
            rx_delta, fb_delta, parse_delta, send_delta)

    # ======================================================================
    # 发送
    # ======================================================================
    def _send_can_frame(self, can_id, data):
        bus = self.bus
        if bus is None:
            self.send_fail_count += 1
            self._logwarn("⚠️ CAN 未连接，丢弃帧 0x%08X", can_id)
            return False
        frame = can.Message(arbitration_id=can_id, data=data, is_extended_id=True)
        try:
            with self.bus_lock:
                bus.send(frame, timeout=0.2)
            return True
        except Exception as e:
            self.send_fail_count += 1
            self._logerr("❌ CAN 发送失败 0x%08X: %s", can_id, e)
            # 发送失败且设备已不在位（USB 掉线/重新枚举）→ 丢弃句柄交给读线程重连
            if not self._bus_alive():
                self._logwarn("⚠️ CAN 发送失败且设备已掉线，关闭句柄等待重连")
                self._drop_bus()
            return False

    def on_cmd_received(self, msg):
        """/arm/cmd_vel：ROS 指令 → CAN 帧

        V2 统一 ID 口径（msg消息格式设计 §3）：
        - device_id=0        系统级子命令（position=[子命令码, ...]）
        - device_id=1~15     轴（position=[增量]：旋转/摆动=度，伸缩=mm，正方向同 msg 设计）
        - device_id=21~25    机械臂级（预留：整臂停止/局部停）
        - device_id=31~35    压力传感器启停；36~40 陀螺仪启停（position=[cmd_type, cmd_value, rate_idx]）
        总线指令单位不变（0.01°/0.01mm），度/mm ↔ 0.01 换算由本节点统一完成
        """
        device_id = int(msg.device_id)
        if not msg.position:
            return

        # ---- 系统级指令（device_id=0）----
        if device_id == 0:
            sub = int(msg.position[0]) & 0xFF
            if sub == self.SUB_EMERGENCY_STOP:
                self._clear_all_queues()
                self._send_can_frame(0x00000000, bytes([0x01]))
                self._logwarn("🚨 已发送 CAN 广播急停 0x00000000")
            elif sub == self.SUB_RELEASE_STOP:
                self._send_can_frame(0x00000004, bytes([0x01]))
                self._logwarn("✅ 已发送 CAN 急停解除 0x00000004")
            elif sub == self.SUB_MODULE_STOP:
                mod = int(msg.position[1]) if len(msg.position) > 1 else 0
                # 模块停：position[1] 为业务 module_id，换算为已绑定的 SEG（安全类指令不拦）
                seg = self._seg_for(mod)
                can_id = 0x00000008 | ((seg & 0xF) << 18)
                self._send_can_frame(can_id, bytes([0x01]))
                self._logwarn("🚨 模块%d 安全停 0x%08X", mod, can_id)
            else:
                self._logwarn("⚠️ 未知系统子命令 0x%02X", sub)
            return

        # ---- 单轴停止：position=[0x0C, 1]（协议魔数，非角度，先于增量处理）----
        if len(msg.position) >= 2 and (int(msg.position[0]) & 0xFF) == self.SUB_AXIS_STOP \
                and int(msg.position[1]) == 1:
            if not (1 <= device_id <= self.axis_count):
                self._logwarn("⚠️ 单轴停止 device_id=%d 非法（允许轴号 1~%d）", device_id, self.axis_count)
                return
            # 先丢弃该轴尚未发完的增量分帧，再发停止帧
            self._clear_axis_queue(device_id)
            can_id = self._build_id(self.PRI_MOTION, self.GRP_MOTION_CMD,
                                    self.master_node, device_id, self.DIR_DOWN, 3,
                                    seg=self._seg_for(msg.module_id))
            self._send_can_frame(can_id, bytes([0x00]))
            self._logwarn("🚨 轴%d 单轴停止 0x%08X", device_id, can_id)
            return

        # ---- 臂级传感器启停：device_id 31~35 压力 / 36~40 IMU ----
        # position=[cmd_type, cmd_value, rate_idx]；cmd_type 与 device_id 段必须一致（§9 保留双表达 + 校验）
        if self.PRESSURE_ID_BASE <= device_id <= self.GYRO_ID_BASE + 4:
            if len(msg.position) < 3:
                self._logwarn("⚠️ 臂级传感器指令需要 position=[cmd_type, cmd_value, rate_idx]")
                return
            cmd_type = int(msg.position[0]) & 0xFF
            cmd_value = int(msg.position[1]) & 0xFF
            rate_idx = int(msg.position[2]) & 0xFF
            # §9 一致性断言：压力段(31~35)只允许 cmd_type=1，陀螺段(36~40)只允许 cmd_type=2，矛盾即丢弃
            if self.PRESSURE_ID_BASE <= device_id <= self.PRESSURE_ID_BASE + 4 and cmd_type != 1:
                self._logerr("⛔ 压力段 device_id=%d 携带 cmd_type=%d（应为1），指令已丢弃", device_id, cmd_type)
                return
            if self.GYRO_ID_BASE <= device_id <= self.GYRO_ID_BASE + 4 and cmd_type != 2:
                self._logerr("⛔ 陀螺段 device_id=%d 携带 cmd_type=%d（应为2），指令已丢弃", device_id, cmd_type)
                return
            try:
                bus_axis, _ = self.internal_to_bus(device_id)   # 31~35→21~25 / 36~40→21~25
            except ValueError as e:
                self._logerr("⛔ %s，指令已丢弃", e)
                return
            msg_num = 0 if cmd_type == 1 else 1                 # 压力 MSG=0，IMU MSG=1
            can_id = self._build_id(self.PRI_SENSOR, self.GRP_SENSOR,
                                    self.master_node, bus_axis, self.DIR_DOWN, msg_num)
            self._send_can_frame(can_id, bytes([cmd_value, rate_idx]))
            self._loginfo("📶 臂级传感器 device_id=%d type=%d cmd=0x%02X rate=%d → 总线AXIS=%d 0x%08X",
                          device_id, cmd_type, cmd_value, rate_idx, bus_axis, can_id)
            return

        # ---- 单轴相对增量命令：position=[delta]（旋转/摆动=度，伸缩=mm）----
        if 1 <= device_id <= self.axis_count:
            # 上位机消息单位为 度/mm，总线仍为 0.01°/0.01mm，统一 ×100 换算
            delta_user = float(msg.position[0])
            value = int(round(delta_user * 100.0))
            if value == 0:
                return
            # 去重签名含 header.stamp：仅抑制同一条指令的回声/重复投递（stamp 相同）。
            # stamp 缺失（=0）时不做去重。
            stamp_nsec = (msg.header.stamp.sec * 10**9 + msg.header.stamp.nanosec) if msg.header and (msg.header.stamp.sec > 0 or msg.header.stamp.nanosec > 0) else None
            sig = (device_id, value, stamp_nsec)
            if stamp_nsec is not None and sig == self.last_sent:
                self._loginfo("↪️ 轴%d 重复指令（stamp 相同，增量 %d）已抑制", device_id, value)
                return
            # V7：模块未绑定（status=0）禁止下发运动指令——避免静默回退 CAN_DEFAULT_SEG 打到 0 号组
            module_id = int(msg.module_id)
            with self.seg_bind_lock:
                bound = module_id in self.seg_bind
            if not bound:
                self._logerr("⛔ 模块%d 未完成 SEG 绑定，禁止下发轴%d 运动指令（增量 %.2f）",
                             module_id, device_id, delta_user)
                return
            frames = self._enqueue_axis_delta(device_id, value)
            # 记录该轴最近一次所属业务模块，发送分帧时据此动态选择 SEG
            self.axis_module[device_id] = module_id
            self.last_sent = sig
            unit = "mm" if (device_id - 1) % 3 == 2 else "度"
            self._loginfo("📤 轴%d 相对增量 %+.2f%s（总线 %+d×0.01）→ 排入 %d 帧",
                          device_id, delta_user, unit, value, frames)
            return

        self._logwarn("⚠️ device_id=%d 非法（允许 0 系统 / 1~%d 轴 / %d~%d 臂级传感器）",
                      device_id, self.axis_count, self.PRESSURE_ID_BASE, self.GYRO_ID_BASE + 4)

    # ======================================================================
    # 相对增量分帧队列
    # ======================================================================
    def _split_delta(self, delta_centideg):
        """把一次相对增量按单帧上限 CAN_MAX_DELTA_CENTIDEG 切分为同号帧序列"""
        step = self.max_delta_centideg
        chunks = []
        while abs(delta_centideg) > step:
            chunks.append(step if delta_centideg > 0 else -step)
            delta_centideg -= step if delta_centideg > 0 else -step
        if delta_centideg != 0:
            chunks.append(delta_centideg)
        return chunks

    def _enqueue_axis_delta(self, axis, delta_centideg):
        """将一次相对增量切帧后追加到该轴 FIFO 队尾，返回本次入队帧数"""
        chunks = self._split_delta(int(delta_centideg))
        if not chunks:
            return 0
        with self.tx_lock:
            self.tx_queues.setdefault(axis, deque()).extend(chunks)
            self._loginfo("📥 轴%d 增量 %+d 拆为 %d 帧，队列剩余 %d 帧",
                          axis, delta_centideg, len(chunks), len(self.tx_queues[axis]))
        return len(chunks)

    def _clear_axis_queue(self, axis):
        """清空指定轴待发的增量分帧"""
        with self.tx_lock:
            q = self.tx_queues.pop(axis, None)
        if q:
            self._logwarn("🗑️ 轴%d 待发增量分帧已清空（%d 帧）", axis, len(q))

    def _clear_all_queues(self):
        """清空全部轴待发的增量分帧（急停时调用）"""
        with self.tx_lock:
            total = sum(len(q) for q in self.tx_queues.values())
            self.tx_queues.clear()
        if total:
            self._logwarn("🗑️ 已清空全部待发增量分帧（%d 帧）", total)

    def _try_send_next(self, axis):
        """若该轴队列非空，取队首一帧增量下发（MSG=1）；节拍由 CAN_CHUNK_PERIOD 定时器控制"""
        with self.tx_lock:
            q = self.tx_queues.get(axis)
            if not q:
                return False
            delta = q.popleft()
            if not q:
                del self.tx_queues[axis]
        # 动态 SEG：按该轴最近一次指令所属业务模块的绑定关系寻址
        # V7：未绑定（status=0）禁止下发运动指令——旧逻辑会静默回退 CAN_DEFAULT_SEG 打到 0 号组
        module_id = self.axis_module.get(axis, -1)
        with self.seg_bind_lock:
            bound = module_id in self.seg_bind
        if not bound:
            self._logwarn_throttle(5.0, "⛔ 轴%d 所属模块%s 未绑定 SEG，待发增量分帧丢弃", axis, module_id)
            return True      # 帧已取出不再回队，直接丢弃
        seg = self._seg_for(module_id)
        can_id = self._build_id(self.PRI_MOTION, self.GRP_MOTION_CMD,
                                self.master_node, axis, self.DIR_DOWN, 1, seg=seg)
        payload = struct.pack('>hH', int(delta), self.default_speed)
        if self._send_can_frame(can_id, payload):
            unit = "0.01mm" if (axis - 1) % 3 == 2 else "0.01°"
            self._loginfo("📤 轴%d 相对增量 %+d(%s) → 0x%08X（SEG=%d）", axis, delta, unit, can_id, seg)
            return True
        # 发送失败：帧放回队首，下轮重试
        with self.tx_lock:
            self.tx_queues.setdefault(axis, deque()).appendleft(delta)
        return False

    def _flush_tx_queues(self):
        """周期扫描（CAN_CHUNK_PERIOD）：每个轴每周期下发一帧增量，不再等待位置反馈"""
        with self.tx_lock:
            axes = list(self.tx_queues.keys())
        for axis in axes:
            self._try_send_next(axis)

    def on_home_cmd(self, msg):
        """/control/home_cmd：回零命令，position=[home_mode]（0x01=回零, 0x02=清除基准）"""
        device_id = int(msg.device_id)
        if not msg.position:
            return
        axis = device_id
        if not (1 <= axis <= self.axis_count):
            self._logwarn("⚠️ 回零指令 device_id=%d 非法（允许轴号 1~%d）", device_id, self.axis_count)
            return
        if not self.home_supported:
            # 台架实测：下发回零帧固件固定返回 Result=3（参数越界），故不下发 CAN 帧，仅回执失败
            self._logerr("🏠 轴%d 回零不受固件支持（Result=3 参数越界），已拒绝且未下发 CAN 帧", axis)
            self.pub_cmd_ack.publish(CmdAck(
                header=self._header(), module_id=msg.module_id, device_id=axis,
                ack_msg=4, result=3, detail=0))
            return
        home_mode = int(msg.position[0]) & 0xFF
        can_id = self._build_id(self.PRI_MOTION, self.GRP_MOTION_CMD,
                                self.master_node, axis, self.DIR_DOWN, 4)
        self._send_can_frame(can_id, bytes([home_mode]))
        self._loginfo("🏠 轴%d 回零命令 mode=0x%02X → 0x%08X", axis, home_mode, can_id)

    # ======================================================================
    # 会话式模块确认：领号段 CAN 帧桥接（唯一 CAN 出入口）
    # ======================================================================
    def _handle_uid_frame(self, can_id, data):
        """解析领号段上行帧：未编号宣告 / 组号确认 / 臂位确认，转发给模块确认节点"""
        if can_id == self.UID_CONFIRM_ID and len(data) >= 8:
            # 组号确认：data[0..6]=Uid56，data[7]=(SEG<<4)|Result；arm=0 标记本帧为组号确认
            uid56 = int.from_bytes(data[0:7], 'big')
            seg, result = data[7] >> 4, data[7] & 0xF
            self.pub_seg_confirm.publish(SegConfirm(
                header=self._header(), uid56=uid56, seg=seg, result=result, arm=0, axis_base=0))
            self._loginfo("🤝 组号确认：UID56=%X SEG=%d Result=%d", uid56, seg, result)
            return
        if can_id == self.UID_ARM_CONFIRM_ID and len(data) >= 8:
            # 臂位确认：data[0..6]=Uid56，data[7]=(ARM<<4)|AxisBase；seg=15 仅为无效占位
            uid56 = int.from_bytes(data[0:7], 'big')
            arm, axis_base = data[7] >> 4, data[7] & 0xF
            self.pub_seg_confirm.publish(SegConfirm(
                header=self._header(), uid56=uid56, seg=15, result=0, arm=arm, axis_base=axis_base))
            self._loginfo("🤝 臂位确认：UID56=%X ARM=%d AxisBase=%d", uid56, arm, axis_base)
            return
        if self.UID_ANNOUNCE_BASE <= can_id <= self.UID_ANNOUNCE_MAX \
                and (can_id - self.UID_ANNOUNCE_BASE) % 4 == 0 and len(data) >= 8:
            # 未编号宣告：data[0]=DeviceType，data[1..7]=UID 低 56 位（大端）
            slot = (can_id - self.UID_ANNOUNCE_BASE) // 4
            uid56 = int.from_bytes(data[1:8], 'big')
            self.pub_uid_announce.publish(UidAnnounce(
                header=self._header(), device_type=data[0], uid56=uid56, slot=slot))
            self._loginfo("📢 未编号宣告：槽%d 类型=0x%02X UID56=%X", slot, data[0], uid56)

    def on_seg_assign(self, msg):
        """模块确认节点的绑定请求 → 发绑定帧 0x15BC0020（UID56 大端 7 字节 + (SEG<<3)|(ARM-1)）"""
        seg, arm = int(msg.seg), int(msg.arm)
        if not (0 <= seg <= 14):
            self._logwarn("⚠️ 绑定 SEG=%d 非法（0~14），已丢弃", seg)
            return
        if not (1 <= arm <= 5):
            self._logwarn("⚠️ 绑定 ARM=%d 非法（1~5），已丢弃", arm)
            return
        uid56 = int(msg.target_uid56) & 0x00FFFFFFFFFFFFFF
        data = uid56.to_bytes(7, 'big') + bytes([((seg & 0xF) << 3) | ((arm - 1) & 0x7)])
        if self._send_can_frame(self.UID_ASSIGN_ID, data):
            self._loginfo("📤 组号+臂位绑定 → UID56=%X SEG=%d ARM=%d（起始AXIS=%d）",
                          uid56, seg, arm, (arm - 1) * 3 + 1)

    def on_status_query(self, msg):
        """模块状态查询 → 广播帧 0x00000020（DLC=4，Token uint32 大端）；position=[token]"""
        if not msg.position:
            return
        token = int(msg.position[0]) & 0xFFFFFFFF
        if self._send_can_frame(self.STATUS_QUERY_ID, token.to_bytes(4, 'big')):
            self._loginfo("🔎 模块状态查询 → 0x%08X Token=0x%08X", self.STATUS_QUERY_ID, token)

    def _handle_status_resp(self, can_id, data):
        """状态应答 0x00002060+(SEG<<18)：解析电机掩码/模块状态并转发 ModuleStatus

        V2 统一 ID（msg消息格式设计 §5.4）：
        - device_id 恒 0（模块级消息）；module_id 与 seg 语义不同，两个字段都保留
        - seg：设备当前绑定组号，未绑定填 0（旧固件 0xFF 兼容映射为 0）
        - status ∈ {0,1}：0=未绑定 1=已绑定，唯一判据；module_state 降级为固件内部位不解析
        """
        if len(data) < 8:
            self._logwarn_throttle(10.0, "⚠️ 状态应答帧长度不足（DLC=%d），跳过", len(data))
            return
        frame_seg = (can_id >> 18) & 0xF
        raw_seg = data[1]
        if raw_seg in (0x00, 0xFF):          # 未绑定：seg 恒 0（0xFF 为旧固件兼容）
            seg, status = 0, 0
        else:
            seg, status = raw_seg, 1
        m = ModuleStatus(header=self._header(), module_id=frame_seg,
                         device_id=0, seg=seg, status=status,
                         arm_slot=data[2] >> 4, axis_base=data[2] & 0xF,
                         exist_mask=data[3], ready_mask=data[4], module_state=data[5],
                         token=struct.unpack_from('>H', data, 6)[0])
        self.pub_module_status.publish(m)
        self._loginfo("📋 状态应答 SEG=%d（设备SEG=%d %s ARM=%d AxisBase=%d）"
                      "存在=0x%02X 就绪=0x%02X 固件状态=0x%02X Token=0x%04X",
                      frame_seg, seg, "已绑定" if status else "未绑定",
                      m.arm_slot, m.axis_base, m.exist_mask, m.ready_mask, m.module_state, m.token)

    def on_seg_bind(self, msg):
        """握手成功后的 SEG 绑定：业务 module_id → SEG。
        position=[seg(0~14)] 绑定；position=[-1] 解绑（该组断电/会话失效）"""
        module_id = int(msg.module_id)
        if not msg.position:
            return
        seg = int(msg.position[0])
        with self.seg_bind_lock:
            if seg < 0:
                old = self.seg_bind.pop(module_id, None)
                self._logwarn("🔗 模块%d 解除 SEG 绑定（原 SEG=%s）", module_id, old)
                return
            if seg > 14:
                self._logwarn("⚠️ 模块%d 绑定 SEG=%d 非法（0~14），已丢弃", module_id, seg)
                return
            self.seg_bind[module_id] = seg
        self._loginfo("🔗 模块%d 已绑定 SEG=%d，运动帧按此 SEG 寻址", module_id, seg)

    def _parse_can_frame(self, msg):
        # 领号段（0x15BC00xx）：会话式模块确认协议，独立处理，不走 V2 位域分派
        if (msg.arbitration_id & self.UID_FRAME_MASK) == self.UID_FRAME_BASE:
            self._handle_uid_frame(msg.arbitration_id, bytes(msg.data))
            return
        # 模块状态应答（0x00002060 + SEG<<18）：先于 V2 位域分派拦截
        if (msg.arbitration_id & self.STATUS_RESP_MASK) == self.STATUS_RESP_BASE:
            self._handle_status_resp(msg.arbitration_id, bytes(msg.data))
            return
        f = self._parse_id(msg.arbitration_id)
        grp, seg, node, axis, direction, mnum, data = (
            f["grp"], f["seg"], f["node"], f["axis"], f["dir"], f["msg"], bytes(msg.data))
        # V1 校验：module_id 只允许 0~14（SEG=15 非法，两侧均硬拒）
        if seg == 0xF:
            self._logwarn_throttle(10.0, "⚠️ 收到 SEG=15 的非法帧 0x%08X，已丢弃", msg.arbitration_id)
            return
        # V2 统一 ID：device_id 即 AXIS（1~15 轴 / 21~25 臂级），节点级帧（axis=0）恒 0。
        # 节点号改由 Can_event_log.Node 字段记录，不再塞进 device_id（Heartbeat.device_id 恒 0 同理）
        device_id = axis
        # module_id 直接取 CAN 帧 SEG 位域（模块号由帧自带，不做静态配置）
        module_id = seg

        # ---------------- GRP=0 系统与安全 ----------------
        if grp == self.GRP_SYSTEM:
            if direction == self.DIR_PERIODIC:
                if mnum == 0:                                    # 心跳 DLC=8
                    # 下位机暂未做心跳机制，心跳登记/恢复/转发逻辑先注释（恢复时取消注释即可）
                    pass
                    # state = data[0]
                    # run_mask = struct.unpack_from('>I', b'\x00' + data[1:4])[0] if len(data) >= 4 else 0
                    # base_mask = struct.unpack_from('>I', b'\x00' + data[4:7])[0] if len(data) >= 7 else 0
                    # self.node_heartbeats[node] = {"time": self._now(),
                    #                               "state": state, "run": run_mask, "base": base_mask}
                    # self.node_lost.discard(node)
                    # V2 统一 ID：节点级报文 device_id 恒 0，节点号填新字段 node
                    # self.pub_heartbeat.publish(Heartbeat(
                    #     header=self._header(), module_id=module_id, device_id=0,
                    #     node=node, state=state,
                    #     run_axis_mask=run_mask, base_valid_mask=base_mask))
                elif mnum == 1:                                  # 看门狗告警
                    if len(data) >= 2:
                        self._logerr("🚨 节点%d 看门狗告警 Src=%d Action=%d", node, data[0], data[1])
                        self._archive_event(module_id, 0, self.EVT_WDG_WARN,
                                            {"node": node, "src": data[0], "action": data[1]},
                                            "下位机看门狗告警", node=node)
                elif mnum == 2:                                  # 节点故障
                    if len(data) >= 4:
                        self._logerr("❌ 节点%d 故障 Err=%d Sev=%d TEC=%d REC=%d",
                                     node, data[0], data[1], data[2], data[3])
                        self._archive_event(module_id, 0, self.EVT_NODE_FAULT,
                                            {"node": node, "err": data[0], "sev": data[1],
                                             "tec": data[2], "rec": data[3]},
                                            "节点故障", node=node)
                elif mnum == 3:                                  # 启动握手
                    if len(data) >= 4:
                        self._loginfo("🤝 节点%d 上线 v%d.%d.%d type=%d",
                                      node, data[0], data[1], data[3], data[2])
                        self._archive_event(module_id, 0, self.EVT_BOOT,
                                            {"node": node, "ver_major": data[0], "ver_minor": data[1],
                                             "ver_patch": data[3], "node_type": data[2]},
                                            "节点上线握手", node=node)
            elif direction == self.DIR_EVENT and mnum == 0:      # 吸盘失压（PRI=0 臂级）
                pressure_raw = struct.unpack_from('>i', data, 0)[0] if len(data) >= 4 else 0
                loss_th = struct.unpack_from('>H', data, 4)[0] if len(data) >= 6 else 0
                # V2 统一 ID：失压告警源是压力传感器，device_id 归入压力段（总线 21~25 → 31~35）
                dev = self.bus_to_internal(axis, "pressure")
                self.pub_vacuum_loss.publish(VacuumLoss(
                    header=self._header(), module_id=module_id, device_id=dev,
                    pressure_raw=pressure_raw, loss_threshold=loss_th))
                self._logerr("🌀 吸盘失压 臂=%d device_id=%d pressure=%d threshold=%d",
                             axis - self.sensor_arm_base + 1, dev, pressure_raw, loss_th)
                self._archive_event(module_id, dev, self.EVT_VACUUM_LOSS,
                                    {"pressure_raw": pressure_raw, "loss_threshold": loss_th},
                                    "吸盘失压", node=node)
            return

        # ---------------- GRP=2 运动反馈 ----------------
        if grp == self.GRP_MOTION_FB and direction == self.DIR_PERIODIC:
            if mnum == 0:                                        # 单轴角度 int32 (0.01°)
                if not (1 <= axis <= 15):
                    self._logwarn_throttle(10.0, "⚠️ 轴角度帧 device_id=%d 越界（V3：轴类须 1~15），丢弃", axis)
                    return
                angle = struct.unpack_from('>i', data, 0)[0]
                self._dispatch_axis_feedback(module_id, axis, axis, angle)
                self._archive_axis_angle_throttled(module_id, axis, angle)
            elif mnum == 3:                                      # 轴状态字 DLC=4
                status_bits = struct.unpack_from('>H', data, 0)[0] if len(data) >= 2 else 0
                axis_state = data[2] if len(data) >= 3 else 0
                base_valid = (status_bits >> 8) & 0x01
                self.pub_axis_status.publish(AxisStatus(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    status_bits=status_bits, axis_state=axis_state, base_valid=base_valid))
            elif mnum == 4:                                      # 位置打包上报 DLC=8
                if len(data) < 2:
                    self._logwarn_throttle(10.0, "⚠️ 位置打包帧长度不足（DLC=%d），跳过", len(data))
                    return
                start_axis = data[0]
                axis_count = data[1]
                for i in range(min(axis_count, 3)):
                    off = 2 + i * 2
                    if off + 2 > len(data):
                        break
                    a = struct.unpack_from('>h', data, off)[0]
                    ax = start_axis + i
                    did = ax
                    self._dispatch_axis_feedback(module_id, did, ax, a)
            elif mnum == 5:                                      # 命令应答 DLC=3
                ack_msg = data[0] if len(data) >= 1 else 0
                result = data[1] if len(data) >= 2 else 0
                detail = data[2] if len(data) >= 3 else 0
                self.pub_cmd_ack.publish(CmdAck(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    ack_msg=ack_msg, result=result, detail=detail))
                self._archive_event(module_id, device_id, self.EVT_CMD_ACK,
                                    {"ack_msg": ack_msg, "result": result, "detail": detail},
                                    "命令应答", node=node)
                if result != 0:
                    self._logwarn("📝 轴%d 命令应答 result=%d %s（ack_msg=%d detail=%d）",
                                  axis, result,
                                  self.ACK_RESULT_TEXT.get(result, "未知结果码"),
                                  ack_msg, detail)
            return

        # ---------------- GRP=3 事件通知 ----------------
        if grp == self.GRP_EVENT and direction == self.DIR_EVENT:
            if mnum == 0:                                        # 到位通知 DLC=8
                angle = struct.unpack_from('>i', data, 0)[0] if len(data) >= 4 else 0
                pos_err = struct.unpack_from('>h', data, 4)[0] if len(data) >= 6 else 0
                sb = data[6] if len(data) >= 7 else 0
                fl = data[7] if len(data) >= 8 else 0
                # 零点人工调零，下位机不回传基准（flags bit0 恒 0）：按“基准有效”上报，
                # 否则上层会因基准无效永远判不到到位
                fl_effective = fl | 0x01
                self.pub_arrive.publish(ArriveNotification(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    angle=angle, pos_error=pos_err, status_bits=sb, flags=fl_effective))
                self._loginfo("🎯 轴%d 到位 angle=%d(0.01) pos_err=%d status=0x%02X flags=0x%02X(原始0x%02X)",
                              axis, angle, pos_err, sb, fl_effective, fl)
                self._archive_event(module_id, device_id, self.EVT_ARRIVE,
                                    {"angle": angle, "pos_error": pos_err,
                                     "status_bits": sb, "flags": fl},
                                    "轴到位", node=node)
            elif mnum == 1:                                      # 停止通知 DLC=2
                if len(data) < 2:
                    self._logwarn_throttle(10.0, "⚠️ 停止通知帧长度不足（DLC=%d），跳过", len(data))
                    return
                self.pub_stop.publish(StopNotification(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    stop_reason=data[0], output_level=data[1]))
                self._logwarn("🛑 轴%d 停止 reason=%d(1=到位2=急停3=命令停止) output=%d",
                              axis, data[0], data[1])
                self._archive_event(module_id, device_id, self.EVT_STOP,
                                    {"stop_reason": data[0], "output_level": data[1]},
                                    "轴停止", node=node)
            elif mnum == 2:                                      # 轴故障事件 DLC=6
                fault_bits = struct.unpack_from('>H', data, 0)[0] if len(data) >= 2 else 0
                la = data[2] if len(data) >= 3 else 0
                det = data[3] if len(data) >= 4 else 0
                dur = struct.unpack_from('>H', data, 4)[0] if len(data) >= 6 else 0
                self.pub_axis_fault.publish(AxisFault(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    fault_bits=fault_bits, local_action=la, detail=det, duration_ms=dur))
                self._logerr("❌ 轴%d 故障 bits=0x%04X", axis, fault_bits)
                self._archive_event(module_id, device_id, self.EVT_AXIS_FAULT,
                                    {"fault_bits": fault_bits, "local_action": la,
                                     "detail": det, "duration_ms": dur},
                                    "轴故障", node=node)
            elif mnum == 3:                                      # 回零状态 DLC=6
                if len(data) < 2:
                    self._logwarn_throttle(10.0, "⚠️ 回零状态帧长度不足（DLC=%d），跳过", len(data))
                    return
                hr = data[0]
                bv = data[1]
                angle = struct.unpack_from('>i', data, 2)[0] if len(data) >= 6 else 0
                self.pub_home_status.publish(HomeStatus(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    home_result=hr, base_valid=bv, angle=angle))
                self._loginfo("🏠 轴%d 回零 result=%d base_valid=%d angle=%d", axis, hr, bv, angle)
                self._archive_event(module_id, device_id, self.EVT_HOME,
                                    {"home_result": hr, "base_valid": bv, "angle": angle},
                                    "回零状态", node=node)
            elif mnum == 4:                                      # 限位事件 DLC=2
                if len(data) < 2:
                    self._logwarn_throttle(10.0, "⚠️ 限位事件帧长度不足（DLC=%d），跳过", len(data))
                    return
                self.pub_limit_event.publish(LimitEvent(
                    header=self._header(), module_id=module_id, device_id=device_id,
                    limit_type=data[0], output_level=data[1]))
                self._logwarn("⚠️ 轴%d 限位 type=%d", axis, data[0])
                self._archive_event(module_id, device_id, self.EVT_LIMIT,
                                    {"limit_type": data[0], "output_level": data[1]},
                                    "限位触发", node=node)
            return

        # ---------------- GRP=4 传感器（总线臂级 AXIS 21~25）----------------
        if grp == self.GRP_SENSOR:
            if direction == self.DIR_PERIODIC:
                if mnum == 0:                                    # 压力上报 DLC=6
                    pressure_raw = struct.unpack_from('>i', data, 0)[0] if len(data) >= 4 else 0
                    # V2 统一 ID：device_id 归入压力段（总线 21~25 → 31~35），数据换算为 N
                    dev = self.bus_to_internal(axis, "pressure")
                    pressure_n = pressure_raw * self.pressure_g_to_n
                    self.sensor_seq = (self.sensor_seq + 1) & 0xFF   # id 自增防重复（保留字段）
                    self.pub_pressure_raw.publish(SensorCmd(
                        header=self._header(), id=self.sensor_seq, module_id=module_id,
                        device_id=dev, position=[float(pressure_n)]))
                    self._archive_sensor(module_id, dev, pressure_n, "压力传感器数据(N)")
                elif mnum == 1:                                  # 角速度 int16×3
                    if len(data) >= 6:
                        gx, gy, gz = struct.unpack_from('>hhh', data, 0)
                        self._cache_imu(axis, module_id, gyro=(gx, gy, gz))
                elif mnum == 2:                                  # 加速度 int16×3
                    if len(data) >= 6:
                        ax, ay, az = struct.unpack_from('>hhh', data, 0)
                        self._cache_imu(axis, module_id, accel=(ax, ay, az))
            elif direction == self.DIR_EVENT and mnum == 0:      # 通道停止通知
                self._loginfo("🔌 臂级传感器 axis=%d 停止 StopMask=0x%02X", axis, data[0])
            return

        # ---------------- GRP=6 诊断 ----------------
        if grp == self.GRP_DIAG and direction == self.DIR_PERIODIC and mnum == 1:
            self._logwarn_throttle(10.0, "🩺 CAN 链路 节点%d TEC=%d REC=%d", node, data[0], data[1])

    def _dispatch_axis_feedback(self, module_id, device_id, axis, angle):
        """按轴号分发到旋转/摆动/伸缩原始反馈话题（V2：position 单位=度/mm，由 0.01 换算）；
        module_id 为帧 SEG 位域，device_id 即 AXIS（V3：轴类须 1~15）。位置反馈只做上报，不参与下发节拍"""
        # 发布节流：每轴最多 50Hz（20ms 一帧），期间多余的原始帧直接丢弃。
        # 不能只在"角度与上次相同"时跳帧：运动中角度每帧都在变，那样等于不限速，
        # ~5.5kHz 会瞬间塞满 depth=50 的发布队列，把 CmdAck/到位事件挤到几万帧之后。
        now = self._now()
        prev = self.fb_pub_cache.get(device_id)
        if prev is not None and (now - prev[1]) < self.FB_PUB_MIN_INTERVAL_S:
            self.fb_throttle_drop += 1
            return
        self.fb_pub_cache[device_id] = (angle, now)
        fb = Feedback(header=self._header(), module_id=module_id,
                      device_id=device_id, position=[angle / 100.0])
        joint_idx = (axis - 1) % 3
        if joint_idx == 0:          # J1 旋转：轴 1,4,7,10,13
            self.pub_rot_raw.publish(fb)
        elif joint_idx == 1:        # J2 摆动：轴 2,5,8,11,14
            self.pub_swing_raw.publish(fb)
        else:                       # J3 伸缩：轴 3,6,9,12,15
            self.pub_tel_raw.publish(fb)

    # ---------- IMU 两帧合并（臂级）----------
    def _cache_imu(self, axis, module_id, gyro=None, accel=None):
        now = self._now()
        c = self.imu_cache.setdefault(axis, {"ts": now})
        c["ts"] = now
        c["module_id"] = module_id
        if gyro is not None:
            c["gyro"] = gyro
        if accel is not None:
            c["accel"] = accel
        if "gyro" in c and "accel" in c:
            gx, gy, gz = c.pop("gyro")
            ax, ay, az = c.pop("accel")
            # V2 统一 ID：臂级 IMU 总线 AXIS 21~25 → device_id 36~40（映射唯一出口）
            device_id = self.bus_to_internal(axis, "gyro")
            m = GyroFeedback(header=self._header(), module_id=c["module_id"], device_id=device_id)
            m.gyro_x, m.gyro_y, m.gyro_z = (v * self.gyro_scale for v in (gx, gy, gz))
            m.accel_x, m.accel_y, m.accel_z = (v * self.acc_scale for v in (ax, ay, az))
            self.pub_gyro.publish(m)
            self._archive_gyro(c["module_id"], device_id, m)

    # ======================================================================
    # 心跳看门狗
    # 下位机暂未做心跳机制，超时急停巡检逻辑整体注释（恢复时连同上方 create_timer 一起取消注释）
    # ======================================================================
    # def _heartbeat_watchdog(self):
    #     now = self._now()
    #     for node in range(1, self.node_count + 1):
    #         hb = self.node_heartbeats.get(node)
    #         if hb is None:
    #             continue
    #         if now - hb["time"] > self.heartbeat_timeout and node not in self.node_lost:
    #             self.node_lost.add(node)
    #             self._logerr("🚨 节点%d 心跳超时 %.0fms，广播急停！", node, self.heartbeat_timeout * 1000)
    #             self._clear_all_queues()
    #             self._send_can_frame(0x00000000, bytes([0x01]))

    # ======================================================================
    # 数据库归档
    # ======================================================================
    def _init_archive_db(self):
        self.db_lock = threading.Lock()
        self.db_dirty = False
        db_path = os.environ['DB_PATH']
        # 相对路径（如 ros_database.db）统一落到用户主目录，避免随 ros2 run 的工作目录漂移
        if not os.path.isabs(db_path):
            db_path = os.path.join(os.path.expanduser('~'), db_path)
        self.db_conn = sqlite3.connect(db_path, check_same_thread=False)
        self.db_conn.execute("PRAGMA journal_mode=WAL;")
        # 数据库设计V2.0（统一ID命名版）：统一归档到 Sensor_logs（传感器日志表，包括电机在内）
        self.db_conn.executescript("""
            CREATE TABLE IF NOT EXISTS Sensor_logs (
                Create_time DATETIME NOT NULL,
                Creator_id INTEGER NOT NULL,
                Work_id INTEGER NOT NULL,
                Sensor_id INTEGER NOT NULL,
                Is_read INTEGER NOT NULL,
                Data TEXT NOT NULL,
                Del_flag BOOL DEFAULT FALSE,
                Notes TEXT,
                PRIMARY KEY (Create_time, Sensor_id)
            );

            -- 事件日志表：到位/停止/故障/回零/限位/命令应答/失压/系统事件
            -- Device_id=AXIS（0 系统级 / 1~15 轴 / 21~25 臂级），Node 记录 CAN 节点号
            CREATE TABLE IF NOT EXISTS Can_event_log (
                Create_time DATETIME NOT NULL,
                Device_id INTEGER NOT NULL,
                Node INTEGER NOT NULL,
                Event_type INTEGER NOT NULL,
                Module_id INTEGER NOT NULL,
                Creator_id INTEGER NOT NULL DEFAULT 1,
                Work_id INTEGER NOT NULL DEFAULT 1,
                Is_read INTEGER NOT NULL DEFAULT 1,
                Data TEXT NOT NULL,
                Notes TEXT,
                Del_flag BOOL DEFAULT FALSE,
                PRIMARY KEY (Create_time, Device_id, Node, Event_type, Module_id)
            );
            CREATE INDEX IF NOT EXISTS idx_event_time ON Can_event_log(Create_time);
            CREATE INDEX IF NOT EXISTS idx_event_device ON Can_event_log(Device_id, Event_type);
        """)
        self.db_conn.commit()
        self.create_timer(1.0, self._sync_db)
        self._loginfo("🗄️ CAN 数据归档库已连接（Sensor_logs + Can_event_log，数据库设计V2.0）：%s", db_path)

    def _resolve_sensor_id(self, module_id, device_id):
        """(Module_id, Device_id) → Sensors.Sensor_id（数据库主键）

        Sensors 表由 MES 后端维护，UNIQUE(Module_id, Device_id)；查询结果缓存。
        无表 / 未登记时回退 device_id（不缓存，登记后自动生效），保证节点单机可用。
        """
        key = (module_id, device_id)
        if key in self._sensor_id_cache:
            return self._sensor_id_cache[key]
        sensor_id = device_id
        try:
            row = self.db_conn.execute(
                "SELECT Sensor_id FROM Sensors WHERE Module_id=? AND Device_id=?",
                (module_id, device_id)).fetchone()
            if row:
                sensor_id = int(row[0])
                self._sensor_id_cache[key] = sensor_id
            else:
                self._logwarn_throttle(30.0,
                    "⚠️ Sensors 表未登记 Module=%d Device=%d，Sensor_logs.Sensor_id 暂以 device_id=%d 落库",
                    module_id, device_id, device_id)
        except sqlite3.OperationalError:
            self._logwarn_throttle(30.0, "⚠️ Sensors 表不存在，Sensor_logs.Sensor_id 暂以 device_id 落库")
        except Exception as e:
            self._logwarn_throttle(30.0, "⚠️ Sensors 查询失败：%s", e)
        return sensor_id

    def _insert_sensor_log(self, module_id, device_id, payload, note):
        """写入 Sensor_logs：Is_read=1（上行），具体数据以 JSON 存入 Data 字段；
        Sensor_id 取 Sensors 表主键（未登记时回退 device_id）"""
        createtime = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
        data_json = json.dumps(payload, ensure_ascii=False)
        self.db_conn.execute(
            "INSERT INTO Sensor_logs (Create_time, Creator_id, Work_id, Sensor_id, Is_read, Data, Del_flag, Notes)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (createtime, 1, 1, self._resolve_sensor_id(module_id, device_id), 1, data_json, 0, note))
        self.db_dirty = True

    def _archive_sensor(self, module_id, device_id, value, note):
        """归档轴角度/压力等单值上行数据到 Sensor_logs；module_id 取 CAN 帧 SEG"""
        with self.db_lock:
            try:
                self._insert_sensor_log(module_id, device_id, {
                    "module_id": module_id,
                    "device_id": device_id,
                    "value": float(value)
                }, note)
            except Exception as e:
                self._logerr_throttle(10.0, "Sensor_logs 归档失败: %s", e)

    def _archive_axis_angle_throttled(self, module_id, device_id, angle):
        """轴角度归档节流：角度变化或距上次归档 ≥1s 才写库

        下位机按 DIR_PERIODIC 高频（实测 ~1kHz）上报位置，逐帧落库会让
        Sensor_logs 每分钟增加数万行并长期持有 SQLite 写锁，导致后端与各
        轴节点写库超时（database is locked）。
        V2：库内 value 以度/mm 存放（原始 0.01° 换算 ÷100），与 msg 上报口径一致。
        """
        prev = self.fb_archive_cache.get(device_id)
        now = time.time()
        if prev is not None and prev[0] == angle and (now - prev[1]) < 1.0:
            return
        self.fb_archive_cache[device_id] = (angle, now)
        self._archive_sensor(module_id, device_id, angle / 100.0, "轴角度反馈(度)")

    def _archive_gyro(self, module_id, device_id, m):
        """归档 IMU（加速度+角速度，已换算物理单位）上行数据到 Sensor_logs"""
        with self.db_lock:
            try:
                self._insert_sensor_log(module_id, device_id, {
                    "module_id": module_id,
                    "device_id": device_id,
                    "acc_x": m.accel_x, "acc_y": m.accel_y, "acc_z": m.accel_z,
                    "gyro_x": m.gyro_x, "gyro_y": m.gyro_y, "gyro_z": m.gyro_z
                }, "IMU惯性数据")
            except Exception as e:
                self._logerr_throttle(10.0, "Sensor_logs 归档失败: %s", e)

    def _insert_event_log(self, module_id, device_id, node, event_type, payload, note):
        """写入 Can_event_log：Is_read=1（上行），事件详情以 JSON 存入 Data 字段

        数据库设计V2.0：组合主键 (Create_time, Device_id, Node, Event_type, Module_id)。
        微秒级时间戳：同一秒内同轴可能连发多种事件（如故障+停止），秒级会触发主键冲突
        """
        createtime = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
        data_json = json.dumps(payload, ensure_ascii=False)
        self.db_conn.execute(
            "INSERT INTO Can_event_log"
            " (Create_time, Device_id, Node, Event_type, Module_id, Creator_id, Work_id, Is_read, Data, Notes, Del_flag)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (createtime, device_id, node, event_type, module_id, 1, 1, 1, data_json, note, 0))
        self.db_dirty = True

    def _archive_event(self, module_id, device_id, event_type, payload, note, node=0):
        """归档事件类上行数据到 Can_event_log；module_id 取 CAN 帧 SEG，node 取 CAN 帧 NODE
        （device_id 只装 AXIS：节点级事件恒 0，节点号由 Node 字段承载）"""
        with self.db_lock:
            try:
                self._insert_event_log(module_id, device_id, node, event_type, payload, note)
            except Exception as e:
                self._logerr_throttle(10.0, "Can_event_log 归档失败: %s", e)

    def _sync_db(self):
        if self.db_dirty:
            with self.db_lock:
                try:
                    self.db_conn.commit()
                    self.db_dirty = False
                except Exception:
                    self.db_conn.rollback()

    def close(self):
        self.running = False
        # 先让读线程退出 recv 循环，避免关闭设备时仍有未完成的 USB 读传输
        if self.read_thread.is_alive():
            self.read_thread.join(timeout=2.0)
        try:
            with self.db_lock:
                if self.db_dirty:
                    self.db_conn.commit()
                self.db_conn.close()
        except Exception:
            pass
        with self.bus_lock:
            if self.bus is not None:
                try:
                    self.bus.shutdown()
                except Exception:
                    pass
        self._loginfo("🛑 V2 CAN 桥接节点已关闭")


def main(args=None):
    rclpy.init(args=args)
    node = CANBusBridge()
    try:
        rclpy.spin(node)
    except (KeyboardInterrupt, ExternalShutdownException):
        pass
    finally:
        node.close()
        node.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()

