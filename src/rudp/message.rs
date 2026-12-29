use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io::{self, Cursor};

// 协议版本 (对应Java的RUDPConfig.protocal_ver)
pub const PROTOCOL_VERSION: i16 = 0;

// 消息类型常量（对应Java的MessageType）
pub const S_TYPE_ACK_LIST_MESSAGE: i16 = 60;
pub const S_TYPE_ACK_MESSAGE: i16 = 61;
pub const S_TYPE_RE_SEND_MESSAGE: i16 = 62;
pub const S_TYPE_CONNECT_MESSAGE_1: i16 = 71;
pub const S_TYPE_CONNECT_MESSAGE_2: i16 = 72;
pub const S_TYPE_CONNECT_MESSAGE_3: i16 = 73;
pub const S_TYPE_CLOSE_MESSAGE_STREAM: i16 = 75;
pub const S_TYPE_CLOSE_MESSAGE_CONN: i16 = 76;
pub const S_TYPE_DATA_MESSAGE: i16 = 80;
pub const S_TYPE_PING_MESSAGE: i16 = 301;
pub const S_TYPE_PING_MESSAGE_2: i16 = 302;

// RUDP配置常量（对应Java的RUDPConfig）
pub const PACKAGE_SIZE: usize = 1000;

/// DataMessage数据包
///
/// Java格式 (DataMessage.java line 42-58):
/// offset 0-1: ver (short)
/// offset 2-3: sType (short) = 80
/// offset 4-7: connectId (int)
/// offset 8-11: clientId (int)
/// offset 12-15: sequence (int)
/// offset 16-17: length (short)
/// offset 18-21: timeId (int)
/// offset 22+: data
#[derive(Debug, Clone)]
pub struct DataMessage {
    pub connect_id: i32,
    pub client_id: i32,
    pub sequence: i32,
    pub time_id: i32,
    pub data: Vec<u8>,
}

impl DataMessage {
    pub fn new(sequence: i32, data: &[u8], connect_id: i32, client_id: i32) -> Self {
        Self {
            connect_id,
            client_id,
            sequence,
            time_id: 0,
            data: data.to_vec(),
        }
    }

    /// 创建数据包（对应Java的DataMessage.create方法）
    pub fn create(&mut self, time_id: i32) -> Bytes {
        self.time_id = time_id;

        // dpData=new byte[this.length+16+8]; => 24字节头 + 数据
        // 实际是22字节头（ver:2 + sType:2 + connectId:4 + clientId:4 + sequence:4 + length:2 + timeId:4 = 22）
        let mut buf = BytesMut::with_capacity(22 + self.data.len());

        // ver (short) - offset 0
        buf.put_i16(PROTOCOL_VERSION);
        // sType (short) - offset 2
        buf.put_i16(S_TYPE_DATA_MESSAGE);
        // connectId (int) - offset 4
        buf.put_i32(self.connect_id);
        // clientId (int) - offset 8
        buf.put_i32(self.client_id);
        // sequence (int) - offset 12
        buf.put_i32(self.sequence);
        // length (short) - offset 16
        buf.put_i16(self.data.len() as i16);
        // timeId (int) - offset 18
        buf.put_i32(self.time_id);
        // data - offset 22
        buf.put_slice(&self.data);

        buf.freeze()
    }

    /// 从DatagramPacket解析（对应Java的DataMessage(DatagramPacket dp)构造函数）
    pub fn parse(data: &[u8]) -> io::Result<Self> {
        if data.len() < 22 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "DataMessage too short",
            ));
        }

        let mut cursor = Cursor::new(data);

        let _ver = cursor.get_i16();          // offset 0
        let _stype = cursor.get_i16();        // offset 2
        let connect_id = cursor.get_i32();    // offset 4
        let client_id = cursor.get_i32();     // offset 8
        let sequence = cursor.get_i32();      // offset 12
        let length = cursor.get_i16() as usize; // offset 16
        let time_id = cursor.get_i32();       // offset 18

        if data.len() < 22 + length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("DataMessage data length mismatch: expected {}, got {}", length, data.len() - 22),
            ));
        }

        let msg_data = data[22..22 + length].to_vec();

        Ok(Self {
            connect_id,
            client_id,
            sequence,
            time_id,
            data: msg_data,
        })
    }
}

/// AckListMessage确认列表消息
///
/// Java格式 (AckListMessage.java):
/// offset 0-1: ver (short)
/// offset 2-3: sType (short) = 60
/// offset 4-7: connectId (int)
/// offset 8-11: clientId (int)
/// offset 12-15: lastRead (int)
/// offset 16-17: ackList.size() (short) - 注意是short！
/// offset 18+: ackList items (int each)
/// 后面还有时间记录...
#[derive(Debug, Clone)]
pub struct AckListMessage {
    pub connect_id: i32,
    pub client_id: i32,
    pub last_read: i32,
    pub ack_list: Vec<i32>,
}

impl AckListMessage {
    pub fn new(connect_id: i32, client_id: i32, last_read: i32, ack_list: Vec<i32>) -> Self {
        Self {
            connect_id,
            client_id,
            last_read,
            ack_list,
        }
    }

    /// 创建数据包
    pub fn create(&self) -> Bytes {
        // Java: int len1=4+4+10+4*ackList.size(); dpData=new byte[len1+24+9];
        // 简化版：不包含时间记录
        let len = 12 + 4 + 2 + 4 * self.ack_list.len() + 24; // 头部 + lastRead + count + ackList + 时间记录
        let mut buf = BytesMut::with_capacity(len);

        // ver (short) - offset 0
        buf.put_i16(PROTOCOL_VERSION);
        // sType (short) - offset 2
        buf.put_i16(S_TYPE_ACK_LIST_MESSAGE);
        // connectId (int) - offset 4
        buf.put_i32(self.connect_id);
        // clientId (int) - offset 8
        buf.put_i32(self.client_id);
        // lastRead (int) - offset 12 (4+8)
        buf.put_i32(self.last_read);
        // ackList.size() (short) - offset 16 (8+8)
        buf.put_i16(self.ack_list.len() as i16);
        // ackList items - offset 18 (10+8)
        for seq in &self.ack_list {
            buf.put_i32(*seq);
        }

        // 时间记录（简化版，填充0）
        // u1, s1, u2, s2, u3, s3 各4字节 = 24字节
        for _ in 0..6 {
            buf.put_i32(0);
        }

        buf.freeze()
    }

    /// 从DatagramPacket解析
    pub fn parse(data: &[u8]) -> io::Result<Self> {
        if data.len() < 18 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "AckListMessage too short",
            ));
        }

        let mut cursor = Cursor::new(data);

        let _ver = cursor.get_i16();           // offset 0
        let _stype = cursor.get_i16();         // offset 2
        let connect_id = cursor.get_i32();     // offset 4
        let client_id = cursor.get_i32();      // offset 8
        let last_read = cursor.get_i32();      // offset 12 (4+8)
        let count = cursor.get_i16() as usize; // offset 16 (8+8) - 注意是short！

        let mut ack_list = Vec::with_capacity(count);
        for _ in 0..count {
            if cursor.position() as usize + 4 <= data.len() {
                ack_list.push(cursor.get_i32());
            }
        }

        Ok(Self {
            connect_id,
            client_id,
            last_read,
            ack_list,
        })
    }
}

/// PingMessage心跳消息
///
/// Java格式 (PingMessage.java):
/// offset 0-1: ver (short)
/// offset 2-3: sType (short) = 301
/// offset 4-7: connectId (int)
/// offset 8-11: clientId (int)
/// offset 12-15: pingId (int)
/// offset 16-17: downloadSpeed (short) KB/s
/// offset 18-19: uploadSpeed (short) KB/s
#[derive(Debug, Clone)]
pub struct PingMessage {
    pub connect_id: i32,
    pub client_id: i32,
    pub ping_id: i32,
    pub download_speed: i16,
    pub upload_speed: i16,
}

impl PingMessage {
    pub fn new(connect_id: i32, client_id: i32, ping_id: i32, download_speed: i32, upload_speed: i32) -> Self {
        Self {
            connect_id,
            client_id,
            ping_id,
            download_speed: (download_speed / 1024) as i16,
            upload_speed: (upload_speed / 1024) as i16,
        }
    }

    pub fn create(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(20);

        buf.put_i16(PROTOCOL_VERSION);
        buf.put_i16(S_TYPE_PING_MESSAGE);
        buf.put_i32(self.connect_id);
        buf.put_i32(self.client_id);
        buf.put_i32(self.ping_id);
        buf.put_i16(self.download_speed);
        buf.put_i16(self.upload_speed);

        buf.freeze()
    }

    pub fn parse(data: &[u8]) -> io::Result<Self> {
        if data.len() < 20 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PingMessage too short",
            ));
        }

        let mut cursor = Cursor::new(data);

        let _ver = cursor.get_i16();
        let _stype = cursor.get_i16();
        let connect_id = cursor.get_i32();
        let client_id = cursor.get_i32();
        let ping_id = cursor.get_i32();
        let download_speed = cursor.get_i16();
        let upload_speed = cursor.get_i16();

        Ok(Self {
            connect_id,
            client_id,
            ping_id,
            download_speed,
            upload_speed,
        })
    }
}

/// PingMessage2心跳响应
#[derive(Debug, Clone)]
pub struct PingMessage2 {
    pub connect_id: i32,
    pub client_id: i32,
    pub ping_id: i32,
}

impl PingMessage2 {
    pub fn new(connect_id: i32, client_id: i32, ping_id: i32) -> Self {
        Self {
            connect_id,
            client_id,
            ping_id,
        }
    }

    pub fn create(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(16);

        buf.put_i16(PROTOCOL_VERSION);
        buf.put_i16(S_TYPE_PING_MESSAGE_2);
        buf.put_i32(self.connect_id);
        buf.put_i32(self.client_id);
        buf.put_i32(self.ping_id);

        buf.freeze()
    }

    pub fn parse(data: &[u8]) -> io::Result<Self> {
        if data.len() < 16 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PingMessage2 too short",
            ));
        }

        let mut cursor = Cursor::new(data);

        let _ver = cursor.get_i16();
        let _stype = cursor.get_i16();
        let connect_id = cursor.get_i32();
        let client_id = cursor.get_i32();
        let ping_id = cursor.get_i32();

        Ok(Self {
            connect_id,
            client_id,
            ping_id,
        })
    }
}

/// CloseMessage_Stream流关闭消息
#[derive(Debug, Clone)]
pub struct CloseStreamMessage {
    pub connect_id: i32,
    pub client_id: i32,
    pub close_offset: i32,
}

impl CloseStreamMessage {
    pub fn new(connect_id: i32, client_id: i32, close_offset: i32) -> Self {
        Self {
            connect_id,
            client_id,
            close_offset,
        }
    }

    pub fn create(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(16);

        buf.put_i16(PROTOCOL_VERSION);
        buf.put_i16(S_TYPE_CLOSE_MESSAGE_STREAM);
        buf.put_i32(self.connect_id);
        buf.put_i32(self.client_id);
        buf.put_i32(self.close_offset);

        buf.freeze()
    }
}

/// CloseMessage_Conn连接关闭消息
#[derive(Debug, Clone)]
pub struct CloseConnMessage {
    pub connect_id: i32,
    pub client_id: i32,
}

impl CloseConnMessage {
    pub fn new(connect_id: i32, client_id: i32) -> Self {
        Self {
            connect_id,
            client_id,
        }
    }

    pub fn create(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(12);

        buf.put_i16(PROTOCOL_VERSION);
        buf.put_i16(S_TYPE_CLOSE_MESSAGE_CONN);
        buf.put_i32(self.connect_id);
        buf.put_i32(self.client_id);

        buf.freeze()
    }
}

/// 检查消息类型（对应Java的MessageCheck.checkSType）
pub fn check_message_type(data: &[u8]) -> Option<i16> {
    if data.len() < 4 {
        return None;
    }
    Some(i16::from_be_bytes([data[2], data[3]]))
}

/// 检查协议版本
pub fn check_version(data: &[u8]) -> Option<i16> {
    if data.len() < 2 {
        return None;
    }
    Some(i16::from_be_bytes([data[0], data[1]]))
}

/// 获取connectId
pub fn get_connect_id(data: &[u8]) -> Option<i32> {
    if data.len() < 8 {
        return None;
    }
    Some(i32::from_be_bytes([data[4], data[5], data[6], data[7]]))
}

/// 获取clientId
pub fn get_client_id(data: &[u8]) -> Option<i32> {
    if data.len() < 12 {
        return None;
    }
    Some(i32::from_be_bytes([data[8], data[9], data[10], data[11]]))
}