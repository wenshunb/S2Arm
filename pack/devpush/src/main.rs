// s2a-devpush：经 usbmuxd（USB 或 Wi-Fi）用 house_arrest VendContainer + AFC 读写已装 App 的容器（开发签名的 App 才允许）。
//   s2a-devpush <udid> <包名> put <本地文件> <容器内路径>   逐级建父目录后整文件写入
//   s2a-devpush <udid> <包名> get <容器内路径> <本地文件>
//   s2a-devpush <udid> <包名> ls <容器内目录>
//   s2a-devpush <udid> <包名> put-tar <清单> <本地根> <容器内路径>   清单里的文件（每行一个相对路径，UTF-8）边读边打成 pax tar 直接写进手机，不落临时 tar
//   s2a-devpush - - tar-local <清单> <本地根> <本地输出>          同一字节流写本地文件（单测 / 对照用，不连手机）
//   s2a-devpush <udid> <包名> tar-ok <容器内路径>                 推送包写完整了吗（同 pack_apply.c 契约 ③：大小是 512 的整倍、≥ 1024、末尾 1024 字节全零）：打印 ok / bad
//   s2a-devpush - - tar-ok-local <本地文件>                       同上，本地文件
//   s2a-devpush <udid> - install <ipa>               装已签名的 ipa（AFC 传到 PublicStaging + installation_proxy；测试台经转发的设备服务装机用，玩家装机走 Impactor）
//   s2a-devpush <udid> <包名> uninstall -               卸 App（连容器）：免费账号一台手机最多 3 个 App，测试台腾位用
//   s2a-devpush - - devices                              连着的设备（USB 在前）：每行一个 UDID
//   s2a-devpush <udid> - apps                          手机上装的用户 App：每行「包名<TAB>可执行文件名<TAB>团队号<TAB>版本<TAB>类别<TAB>有壳号<TAB>主屏名」（认别的工具装的 S2Arm）
//   s2a-devpush <udid> - pair [电脑名]                 和手机配对并把配对记录存进本机设备服务（#1973）：设备服务里已有这台的记录且能用 → 打「pair 已配对」；
//     没有 → 向手机发起配对（手机弹「要信任此电脑吗」，等玩家点，最多 PAIR_WAIT_SECONDS 秒）→ 用新记录试开一次会话 → SavePairRecord → 打「pair 已配对（新）」。
//     Windows 上只有 iTunes / Apple Devices 会发起配对；它们没开时手机点了「信任」也没有记录，签名工具报「device does not have pairing file」
//   S2A_DEVPUSH_DOCUMENTS=1：进不了整个容器（不是开发签名）时退到只进 Documents（要 App 开了文件共享），自签导出「推到手机」用
//   s2a-devpush <udid> <包名> launch [变量=值…]     起 App（先结束在跑的同包进程），带环境变量；打印 pid。Windows 测试台起局 / 只解包用（Mac 用 devicectl）：
//     经 lockdown 的 CoreDeviceProxy 建用户态隧道（不要管理员、不装驱动）→ RSD → CoreDevice app_service（同 Xcode / devicectl 的起 App 服务；iOS 17+，要开发者模式与已挂开发者镜像）
// 退出码：0 成功；1 连不上 / 读写失败（错误打到标准错误）
// S2A_DEVPUSH_PROGRESS=1：put / put-at / put-tar（及本地 tar 对照）约每秒输出 S2A_DEVPUSH_PROGRESS <已刷出有效载荷字节>，不含 tar 头与补齐（put / put-at 只算手机已回成功的字节）。
// put / put-at 单连接流水写（见 write_pipelined）：S2A_DEVPUSH_PACKET（每包字节）、S2A_DEVPUSH_INFLIGHT（在途包数）、S2A_DEVPUSH_SNDBUF（套接字发送缓冲，0 = 不改）可改
// 和手机读写文件的操作连续 STALL_SECONDS 秒没有任何进展（一块都没写进去）就报错退 1：连接中途断了（拔线、Wi-Fi 断开、推送中途 App 被重装），
//   AFC 会一直阻塞不返回，原先整个装机就停在那里没有任何输出（真机实测进度停在 86%、20 分钟不动）。S2A_DEVPUSH_STALL_SECONDS 可改（单测用）
use idevice::{IdeviceService, afc::{errors::AfcError, opcode::{AfcFopenMode, AfcOpcode}, packet::AfcPacket}, core_device::CoreDeviceServiceClient, core_device_proxy::CoreDeviceProxy, house_arrest::HouseArrestClient, rsd::RsdHandshake, usbmuxd::{UsbmuxdAddr, UsbmuxdConnection}};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use std::time::{Duration, Instant};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

/// 最近一次有进展的时刻（相对进程起点的毫秒）：每写进一块数据就更新；看门狗线程据此判「卡住」
static ALIVE: std::sync::LazyLock<Arc<AtomicU64>> = std::sync::LazyLock::new(|| Arc::new(AtomicU64::new(0)));
static START: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
const STALL_SECONDS: u64 = 90;   // 同手机游戏库判「传输中断」的 90 秒（S2ArmShellHostModel.transferStall）：电脑经 devicectl 写 ≤1 GB 一批落盘实测约 33 秒，留余量

fn now_ms() -> u64 { START.elapsed().as_millis() as u64 }

/// 卡住了吗：最近一次进展到现在超过 limit
fn stalled(alive_ms: u64, now_ms: u64, limit: Duration) -> bool { now_ms.saturating_sub(alive_ms) > limit.as_millis() as u64 }

/// 看门狗线程：AFC 在 idevice 里用 block_in_place 同步阻塞，异步超时打断不了，只能另起线程判、到点结束进程
fn arm_watchdog() {
    let limit = Duration::from_secs(std::env::var("S2A_DEVPUSH_STALL_SECONDS").ok().and_then(|v| v.parse().ok()).filter(|v: &u64| *v > 0).unwrap_or(STALL_SECONDS));
    ALIVE.store(now_ms(), Ordering::Relaxed);
    std::thread::spawn(move || loop {
        std::thread::sleep(Duration::from_millis(500));
        if stalled(ALIVE.load(Ordering::Relaxed), now_ms(), limit) {
            eprintln!("{} 秒没有任何进展：和手机的连接可能断了（拔线、Wi-Fi 断开或推送中途 App 被重装），这次中止；重新装机会接着传", limit.as_secs());
            std::process::exit(1);
        }
    });
}

// 仅显式请求时输出机器行；有效载荷不含 tar 头 / 补齐，只有 flush 成功才上报。
struct Progress<F> {
    enabled: bool,
    last: Instant,
    interval: Duration,
    emit: F,
    alive: Arc<AtomicU64>,   // 每写进一块就记一下（不管上不上报进度）：看门狗按它判卡住
}

impl<F: FnMut(u64)> Progress<F> {
    async fn report<W: AsyncWrite + Unpin>(&mut self, w: &mut W, payload: u64) -> Result<(), String> {
        self.alive.store(now_ms(), Ordering::Relaxed);
        if self.enabled && self.last.elapsed() >= self.interval {
            w.flush().await.map_err(|e| format!("写入刷新失败：{e}"))?;
            (self.emit)(payload);
            self.last = Instant::now();
        }
        Ok(())
    }
}

fn progress() -> Progress<impl FnMut(u64)> {
    Progress {
        enabled: std::env::var("S2A_DEVPUSH_PROGRESS").as_deref() == Ok("1"),
        last: Instant::now(), interval: Duration::from_secs(1),
        emit: |n| println!("S2A_DEVPUSH_PROGRESS {n}"),
        alive: ALIVE.clone(),
    }
}

#[cfg(test)]
mod progress_tests {
    use super::*;
    use std::{pin::Pin, task::{Context, Poll}};

    fn recorder<'a>(seen: &'a mut Vec<u64>) -> Progress<impl FnMut(u64) + 'a> {
        Progress { enabled: true, last: Instant::now(), interval: Duration::ZERO, emit: |n| seen.push(n), alive: Arc::new(AtomicU64::new(0)) }
    }

    #[test]
    fn stall_is_strictly_longer_than_the_limit() {   // 期望手写：90 秒上限，最近进展在 1000 ms
        let limit = Duration::from_secs(90);
        assert!(!stalled(1_000, 91_000, limit));   // 正好 90 秒：还不算
        assert!(stalled(1_000, 91_001, limit));
        assert!(!stalled(5_000, 1_000, limit));    // 进展时刻比「现在」还新（并发写入）：不算
    }

    struct FlushFails;
    impl AsyncWrite for FlushFails {
        fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, b: &[u8]) -> Poll<std::io::Result<usize>> { Poll::Ready(Ok(b.len())) }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> { Poll::Ready(Err(std::io::Error::other("flush failed"))) }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> { Poll::Ready(Ok(())) }
    }

    /// 替身 AFC 连接：发出的数据接在一起记下；回包按发出顺序给序号，第 fail_at 个回包是错误码；记下同时在途的最大包数与事件顺序
    struct Pipe { data: Vec<u8>, next: u64, acked: u64, flying: usize, max_flying: usize, fail_at: Option<u64>, bad_num: bool, log: std::rc::Rc<std::cell::RefCell<Vec<String>>> }

    fn pipe(log: &std::rc::Rc<std::cell::RefCell<Vec<String>>>) -> Pipe {
        Pipe { data: Vec::new(), next: 100, acked: 100, flying: 0, max_flying: 0, fail_at: None, bad_num: false, log: log.clone() }
    }

    impl WritePipe for Pipe {
        async fn send_write(&mut self, d: &[u8]) -> Result<u64, String> {
            self.data.extend_from_slice(d); self.flying += 1; self.max_flying = self.max_flying.max(self.flying);
            self.log.borrow_mut().push(format!("发 {}", self.next)); self.next += 1; Ok(self.next - 1)
        }
        async fn recv_ack(&mut self) -> Result<u64, String> {
            let n = self.acked; self.acked += 1; self.flying -= 1;
            self.log.borrow_mut().push(format!("回 {n}"));
            if self.fail_at == Some(n) { return Err("afc error: No space left".into()); }
            Ok(if self.bad_num { n + 1 } else { n })
        }
    }

    struct Mem<'a>(&'a [u8], usize);
    impl Chunks for Mem<'_> {
        async fn next(&mut self) -> Result<Option<Vec<u8>>, String> {
            if self.0.is_empty() { return Ok(None); }
            let k = self.1.min(self.0.len()); let (a, b) = self.0.split_at(k); self.0 = b; Ok(Some(a.to_vec()))
        }
    }

    #[tokio::test]
    async fn pipelined_reports_only_replied_bytes_in_order_and_preserves_bytes() {
        // 期望手写：2 MB + 3 字节、每包 1 MB、至多 4 个在途 → 三个包先全发出，进度只在各自回包之后、按序 1 MB / 2 MB / 全长
        let input: Vec<u8> = (0..(2u32 << 20) + 3).map(|i| (i * 7 % 251) as u8).collect();
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log); let mut seen = Vec::new();
        {
            let log2 = log.clone();
            let mut pr = Progress { enabled: true, last: Instant::now(), interval: Duration::ZERO, emit: |n| { seen.push(n); log2.borrow_mut().push(format!("进度 {n}")); }, alive: Arc::new(AtomicU64::new(0)) };
            let n = write_pipelined(&mut p, &mut Mem(&input, 1 << 20), 4, &mut pr).await.unwrap();
            assert_eq!(n, 2_097_155);
        }
        assert_eq!(seen, [1_048_576, 2_097_152, 2_097_155]);
        assert_eq!(p.data, input);
        assert_eq!(p.max_flying, 3);
        assert_eq!(*log.borrow(), ["发 100", "发 101", "发 102", "回 100", "进度 1048576", "回 101", "进度 2097152", "回 102", "进度 2097155"]);
    }

    #[tokio::test]
    async fn pipelined_never_exceeds_the_in_flight_limit() {
        let input = vec![1u8; 10 * 1000 + 1];
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log); let mut seen = Vec::new();
        write_pipelined(&mut p, &mut Mem(&input, 1000), 3, &mut recorder(&mut seen)).await.unwrap();
        assert_eq!(p.max_flying, 3);
        assert_eq!(seen.len(), 11);
        assert!(seen.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(*seen.last().unwrap(), 10_001);
        assert_eq!(p.data, input);
    }

    #[tokio::test]
    async fn pipelined_failed_reply_is_not_counted() {
        // 第二个包回错误码（手机写满）：只算第一个包，在途的第三个包即使发出去了也不算；报错带 AFC 原文（tools/push_pack.py 按「No space left」认写满）
        let input = vec![9u8; 3 << 20];
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log); p.fail_at = Some(101); let mut seen = Vec::new();
        let e = write_pipelined(&mut p, &mut Mem(&input, 1 << 20), 4, &mut recorder(&mut seen)).await.unwrap_err();
        assert!(e.contains("No space left"), "{e}");
        assert_eq!(seen, [1_048_576]);
    }

    #[tokio::test]
    async fn pipelined_rejects_out_of_order_reply() {
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log); p.bad_num = true; let mut seen = Vec::new();
        let e = write_pipelined(&mut p, &mut Mem(&[1u8; 10], 4), 2, &mut recorder(&mut seen)).await.unwrap_err();
        assert!(e.contains("回包序号 101，应为 100"), "{e}");
        assert!(seen.is_empty());
    }

    #[tokio::test]
    async fn pipelined_empty_file_sends_nothing() {
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log); let mut seen = Vec::new();
        assert_eq!(write_pipelined(&mut p, &mut Mem(&[], 4), 4, &mut recorder(&mut seen)).await.unwrap(), 0);
        assert!(log.borrow().is_empty() && seen.is_empty());
    }

    #[tokio::test]
    async fn every_replied_packet_marks_progress_even_when_not_reporting() {
        // 不开字节进度上报（S2A_DEVPUSH_PROGRESS 没设）也要每确认一个包就更新进展时刻，否则看门狗会把正常的长传输判成卡住
        let alive = Arc::new(AtomicU64::new(0));
        let mut pr = Progress { enabled: false, last: Instant::now(), interval: Duration::ZERO, emit: |_| {}, alive: alive.clone() };
        std::thread::sleep(Duration::from_millis(20));
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut p = pipe(&log);
        write_pipelined(&mut p, &mut Mem(&[7u8; 5], 2), 2, &mut pr).await.unwrap();
        assert!(alive.load(Ordering::Relaxed) >= 20, "写入后进展时刻没更新：{}", alive.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn failed_flush_does_not_report_buffered_bytes() {   // put-tar 仍经缓冲写：刷不出去的字节不上报
        let mut seen = Vec::new();
        assert!(recorder(&mut seen).report(&mut FlushFails, 3).await.is_err());
        assert!(seen.is_empty());
    }

    #[tokio::test]
    async fn read_ahead_cuts_file_into_packets_with_odd_tail() {
        let path = std::env::temp_dir().join(format!("s2a-readahead-{}", std::process::id()));
        let input: Vec<u8> = (0..10_007u32).map(|i| (i % 253) as u8).collect();
        std::fs::write(&path, &input).unwrap();
        let mut r = ReadAhead::spawn(std::fs::File::open(&path).unwrap(), 4096, 2);
        let mut sizes = Vec::new(); let mut got = Vec::new();
        while let Some(b) = r.next().await.unwrap() { sizes.push(b.len()); got.extend(b); }
        std::fs::remove_file(path).unwrap();
        assert_eq!(sizes, [4096, 4096, 1815]);
        assert_eq!(got, input);
    }

    /// 内存里的假 AFC 服务：按线上格式解包，记下（操作码、头部负载、数据），回 Status 0 或 FileOpenRes（句柄 7），回包带原序号
    async fn fake_afc(mut s: tokio::io::DuplexStream) -> Vec<(u64, Vec<u8>, Vec<u8>)> {
        let mut seen = Vec::new();
        loop {
            let mut h = [0u8; 40];
            if s.read_exact(&mut h).await.is_err() { return seen; }
            let f = |i: usize| u64::from_le_bytes(h[i * 8..i * 8 + 8].try_into().unwrap());
            assert_eq!(f(0), idevice::afc::MAGIC);
            let (entire, hl, num, op) = (f(1), f(2), f(3), f(4));
            let mut hp = vec![0u8; (hl - 40) as usize]; s.read_exact(&mut hp).await.unwrap();
            let mut data = vec![0u8; (entire - hl) as usize]; s.read_exact(&mut data).await.unwrap();
            seen.push((op, hp, data));
            let (rop, rp) = if op == AfcOpcode::FileOpen as u64 { (AfcOpcode::FileOpenRes as u64, 7u64) } else { (AfcOpcode::Status as u64, 0u64) };
            let mut r = Vec::new();
            for v in [idevice::afc::MAGIC, 48, 48, num, rop, rp] { r.extend_from_slice(&v.to_le_bytes()); }
            s.write_all(&r).await.unwrap();
        }
    }

    #[tokio::test]
    async fn raw_afc_wire_format_open_seek_pipelined_write_close() {
        let (a, b) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(fake_afc(b));
        let input: Vec<u8> = (0..300_001u32).map(|i| (i % 241) as u8).collect();
        {
            let mut dev = idevice::Idevice::new(Box::new(a), "test");
            let mut raw = RawAfc::new(&mut dev);
            raw.open("Library/x/game.img", AfcFopenMode::Rw).await.unwrap();
            raw.seek(4096).await.unwrap();
            let mut seen = Vec::new();
            assert_eq!(write_pipelined(&mut raw, &mut Mem(&input, 100_000), 3, &mut recorder(&mut seen)).await.unwrap(), 300_001);
            raw.close().await.unwrap();
        }
        let seen = server.await.unwrap();
        let ops: Vec<u64> = seen.iter().map(|s| s.0).collect();
        let (open, seek, write, close) = (AfcOpcode::FileOpen as u64, AfcOpcode::FileSeek as u64, AfcOpcode::Write as u64, AfcOpcode::FileClose as u64);
        assert_eq!(ops, [open, seek, write, write, write, write, close]);
        assert_eq!(seen[0].1, [&(AfcFopenMode::Rw as u64).to_le_bytes()[..], b"Library/x/game.img"].concat());
        assert_eq!(seen[1].1, [7u64.to_le_bytes(), 0u64.to_le_bytes(), 4096u64.to_le_bytes()].concat());
        assert!(seen[2..6].iter().all(|s| s.1 == 7u64.to_le_bytes()));
        assert_eq!(seen[2..6].iter().flat_map(|s| s.2.clone()).collect::<Vec<u8>>(), input);
        assert_eq!(seen[6].1, 7u64.to_le_bytes());
    }

    #[tokio::test]
    async fn raw_afc_error_status_keeps_afc_wording() {   // 打开被拒：报错原文仍是「afc error: Permission denied」（tools/push_pack.py DENIED 按它认）
        let (a, mut b) = tokio::io::duplex(1 << 16);
        let server = tokio::spawn(async move {
            let mut h = [0u8; 40]; b.read_exact(&mut h).await.unwrap();
            let hl = u64::from_le_bytes(h[16..24].try_into().unwrap()); let num = u64::from_le_bytes(h[24..32].try_into().unwrap());
            let mut hp = vec![0u8; (hl - 40) as usize]; b.read_exact(&mut hp).await.unwrap();
            let mut r = Vec::new();
            for v in [idevice::afc::MAGIC, 48, 48, num, AfcOpcode::Status as u64, 10] { r.extend_from_slice(&v.to_le_bytes()); }
            b.write_all(&r).await.unwrap();
        });
        let mut dev = idevice::Idevice::new(Box::new(a), "test");
        let e = RawAfc::new(&mut dev).open("x", AfcFopenMode::WrOnly).await.unwrap_err();
        server.await.unwrap();
        assert_eq!(e, "afc error: Permission denied");
    }

    #[tokio::test]
    async fn reporting_is_throttled_and_opt_in() {
        let mut seen = Vec::new(); let mut output = Vec::new();
        {
            let mut p = recorder(&mut seen); p.interval = Duration::from_secs(3600);
            p.report(&mut output, 10).await.unwrap();
            p.interval = Duration::ZERO; p.enabled = false;
            p.report(&mut output, 20).await.unwrap();
            p.enabled = true; p.report(&mut output, 30).await.unwrap();
        }
        assert_eq!(seen, [30]);
    }

    #[tokio::test]
    async fn tar_progress_counts_payload_not_headers_and_bytes_are_unchanged() {
        // 同一个编码器的报告开 / 关对照；夹具是原创的 1003 字节，不连接设备。
        let root = std::env::temp_dir().join(format!("s2a-progress-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("合成.bin"), vec![42u8; 1003]).unwrap();
        let mut seen = Vec::new(); let mut output = Vec::new(); let mut silent = Vec::new();
        let list = vec!["合成.bin".to_string()];
        let n = write_tar(&mut output, &list, root.to_str().unwrap(), &mut recorder(&mut seen)).await.unwrap();
        let mut ignored = Vec::new(); let mut p = recorder(&mut ignored); p.enabled = false;
        write_tar(&mut silent, &list, root.to_str().unwrap(), &mut p).await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert_eq!(seen, [1003]);
        assert_eq!(n, 3584);
        assert_eq!(output, silent);
        assert!(output[output.len() - 1024..].iter().all(|b| *b == 0));
    }
}


// ---- 单连接流水写（put / put-at）----
// idevice（钉的提交）的文件写每 1 MB 一个 Write 包、等回包再发下一个：同一时刻只有一个请求在途，吞吐受往返延迟限制。
//   这里直接在 house_arrest 给的 AFC 连接上收发 AFC 包（AfcClient.idevice、AfcPacket、afc::MAGIC 都是公开的，不改 idevice）：
//   包可以更大，也可以同时有几个 Write 在途。仍是同一个文件句柄上按顺序的 Write（0x10），AFC 服务按收到的顺序逐个处理，
//   文件按顺序增长、中间不会有洞；进度与看门狗只认收到成功回包的字节（回包按序号依次核对），
//   中途断了，机上长度不小于已确认的字节、且之前全是写好的数据，tools/push_pack.py 按机上长度续传的口径不变。
// 读数（12-02，Windows 11 + Apple Devices，iPad M2 USB-C 10 Gb/s，2 GiB 随机文件推进 App 容器，MiB/s，四种交替各 3 轮）：
//   原做法（idevice 文件写：1 MB 一包、一问一答、缺省套接字）51.1 / 53.2 / 53.6；只放大发送缓冲（1 MB×1）96.2 / 96.4 / 97.8；
//   只流水（128 KB×16、缺省套接字）97.4 / 99.5 / 102.6；两样都上（现缺省）110.6 / 111.1 / 111.1。
//   在途总字节大了反而掉速（同日单轮：1 MB×16 35、4 MB×4 42、16 MB×1 53；64 KB×16 108、128 KB×16 111），故取小包多在途、在途总量 2 MB
const PACKET: usize = 128 << 10;  // 每个 Write 包的数据字节；S2A_DEVPUSH_PACKET 可改
const IN_FLIGHT: usize = 16;      // 同时在途的 Write 包数；S2A_DEVPUSH_INFLIGHT 可改（1 = 原来的一问一答）
const SNDBUF: u32 = 8 << 20;      // 连设备服务的套接字发送缓冲；S2A_DEVPUSH_SNDBUF 可改，0 = 用 idevice 缺省的套接字

fn env_num<T: std::str::FromStr>(k: &str, d: T) -> T { std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d) }

/// 一条 AFC 连接上「发一个 Write 包（返回它的序号）/ 收下一个回包（返回序号，错误码 → Err）」：真机是 RawAfc，单测用替身
trait WritePipe {
    async fn send_write(&mut self, data: &[u8]) -> Result<u64, String>;
    async fn recv_ack(&mut self) -> Result<u64, String>;
}

/// 本地文件按包大小切好的块；读完 → None
trait Chunks { async fn next(&mut self) -> Result<Option<Vec<u8>>, String>; }

/// 另起线程预读本地文件：读本地与收发 AFC 包重叠，至多先读 ahead 块（2 GiB 实测读本地共约 0.6 秒，预读只省几个百分点）
struct ReadAhead(tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>);

impl ReadAhead {
    fn spawn(mut f: std::fs::File, packet: usize, ahead: usize) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(ahead.max(1));
        std::thread::spawn(move || loop {
            let mut buf = vec![0u8; packet]; let mut n = 0;
            while n < packet {
                match std::io::Read::read(&mut f, &mut buf[n..]) {
                    Ok(0) => break,
                    Ok(k) => n += k,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(e) => { let _ = tx.blocking_send(Err(e)); return; }
                }
            }
            if n == 0 { return; }
            buf.truncate(n);
            if tx.blocking_send(Ok(buf)).is_err() || n < packet { return; }
        });
        ReadAhead(rx)
    }
}

impl Chunks for ReadAhead {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, String> {
        match self.0.recv().await { None => Ok(None), Some(Ok(b)) => Ok(Some(b)), Some(Err(e)) => Err(format!("读文件失败：{e}")) }
    }
}


/// 流水写：至多 depth 个 Write 在途；回包按发出顺序逐个核对序号，只把已确认的字节记进度 → 写进去的字节数
async fn write_pipelined<P: WritePipe, C: Chunks, F: FnMut(u64)>(pipe: &mut P, src: &mut C, depth: usize, progress: &mut Progress<F>) -> Result<u64, String> {
    let mut flying = std::collections::VecDeque::new();
    let (mut acked, mut eof) = (0u64, false);
    let mut sink = tokio::io::sink();
    loop {
        while !eof && flying.len() < depth.max(1) {
            match src.next().await? {
                None => eof = true,
                Some(buf) => { let num = pipe.send_write(&buf).await?; flying.push_back((num, buf.len() as u64)); }
            }
        }
        let Some((want, len)) = flying.pop_front() else { return Ok(acked) };
        let got = pipe.recv_ack().await?;
        if got != want { return Err(format!("AFC 回包序号 {got}，应为 {want}")); }
        acked += len;
        progress.report(&mut sink, acked).await?;
    }
}

/// 直接收发 AFC 包（建目录 / 打开 / 定位 / 写 / 关）。序号自己记、回包按序号核对：手机原样回带请求的序号，
///   不要求和 idevice 自己的计数接续（12-02 iPad M2 实测起手序号 0 / 5 / 1000 / 2^32 都照常写入）
struct RawAfc<'a> { dev: &'a mut idevice::Idevice, num: u64, fd: u64 }

impl<'a> RawAfc<'a> {
    fn new(dev: &'a mut idevice::Idevice) -> Self { RawAfc { dev, num: 0, fd: 0 } }

    async fn mk_dir(&mut self, path: &str) -> Result<(), String> { self.call(AfcOpcode::MakeDir, path.as_bytes()).await.map(|_| ()) }

    fn header(&mut self, op: AfcOpcode, header_payload: usize, data: usize) -> ([u8; 40], u64) {
        let hl = 40 + header_payload as u64;
        let mut h = [0u8; 40];
        for (i, v) in [idevice::afc::MAGIC, hl + data as u64, hl, self.num, op as u64].into_iter().enumerate() { h[i * 8..i * 8 + 8].copy_from_slice(&v.to_le_bytes()); }
        self.num += 1;
        (h, self.num - 1)
    }

    async fn send(&mut self, op: AfcOpcode, header_payload: &[u8], data: &[u8]) -> Result<u64, String> {
        let (h, num) = self.header(op, header_payload.len(), data.len());
        // 空片要剔掉：idevice send_raw_vectored 遇到末尾的空片会发一次 0 字节写、报 WriteZero（不带数据的请求就是这样）
        let bufs: Vec<_> = [&h[..], header_payload, data].into_iter().filter(|b| !b.is_empty()).map(std::io::IoSlice::new).collect();
        self.dev.send_raw_vectored(&bufs).await.map_err(|e| e.to_string())?;
        Ok(num)
    }

    async fn recv(&mut self) -> Result<AfcPacket, String> {
        let p = AfcPacket::read(self.dev).await.map_err(|e| e.to_string())?;
        if p.header.operation == AfcOpcode::Status {
            let code = p.header_payload.get(..8).map(|b| u64::from_le_bytes(b.try_into().unwrap())).ok_or("AFC 回包太短")?;
            if code != 0 { return Err(idevice::IdeviceError::Afc(AfcError::from(code)).to_string()); }
        }
        Ok(p)
    }

    async fn call(&mut self, op: AfcOpcode, header_payload: &[u8]) -> Result<AfcPacket, String> {
        let num = self.send(op, header_payload, &[]).await?;
        let p = self.recv().await?;
        if p.header.packet_num != num { return Err(format!("AFC 回包序号 {}，应为 {num}", p.header.packet_num)); }
        Ok(p)
    }

    async fn open(&mut self, path: &str, mode: AfcFopenMode) -> Result<(), String> {
        let mut hp = (mode as u64).to_le_bytes().to_vec(); hp.extend(path.as_bytes());
        let p = self.call(AfcOpcode::FileOpen, &hp).await?;
        self.fd = p.header_payload.get(..8).map(|b| u64::from_le_bytes(b.try_into().unwrap())).ok_or("AFC 打开文件的回包里没有句柄")?;
        Ok(())
    }

    async fn seek(&mut self, off: u64) -> Result<(), String> {   // SEEK_SET
        let hp = [self.fd.to_le_bytes(), 0u64.to_le_bytes(), off.to_le_bytes()].concat();
        self.call(AfcOpcode::FileSeek, &hp).await.map(|_| ())
    }

    async fn close(&mut self) -> Result<(), String> { let fd = self.fd.to_le_bytes(); self.call(AfcOpcode::FileClose, &fd).await.map(|_| ()) }
}

impl WritePipe for RawAfc<'_> {
    async fn send_write(&mut self, data: &[u8]) -> Result<u64, String> { let fd = self.fd.to_le_bytes(); self.send(AfcOpcode::Write, &fd, data).await }
    async fn recv_ack(&mut self) -> Result<u64, String> { Ok(self.recv().await?.header.packet_num) }
}

/// put / put-at 共用：本地 local 从 off 起写进机上 remote 的 off 处（put：off = 0、WrOnly 截短、先逐级建父目录；put-at：Rw 不截短）→ 写进去的字节数
async fn push_file(afc: &mut idevice::afc::AfcClient, local: &str, remote: &str, off: u64, mode: AfcFopenMode, mkdirs: bool) -> Result<u64, String> {
    let (packet, depth) = (env_num("S2A_DEVPUSH_PACKET", PACKET).max(1), env_num("S2A_DEVPUSH_INFLIGHT", IN_FLIGHT).max(1));
    let mut f = std::fs::File::open(local).map_err(|e| format!("读不了 {local}：{e}"))?;   // 流式：镜像可达十几 GB，不整份读进内存
    if off > 0 { std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(off)).map_err(|e| format!("读 {local} 定位失败：{e}"))?; }
    let mut raw = RawAfc::new(&mut afc.idevice);
    if mkdirs {
        let mut parts: Vec<&str> = remote.split('/').filter(|p| !p.is_empty()).collect(); parts.pop();
        for k in 1..=parts.len() { let _ = raw.mk_dir(&parts[..k].join("/")).await; }
    }
    raw.open(remote, mode).await.map_err(|e| format!("打不开 {remote}：{e}"))?;
    if off > 0 { raw.seek(off).await.map_err(|e| format!("{remote} 定位失败：{e}"))?; }
    let n = write_pipelined(&mut raw, &mut ReadAhead::spawn(f, packet, 2), depth, &mut progress()).await.map_err(|e| format!("写文件失败：{e}"))?;
    raw.close().await.map_err(|e| format!("关文件失败：{e}"))?;
    Ok(n)
}

/// 连 Apple 设备服务的套接字：idevice 用缺省的 TcpStream、一个 AFC 包按 64 KB 分片非阻塞 send，
///   缺省发送缓冲（Windows 64 KB）下每片都要等对端读走；这里放大发送缓冲、关 Nagle，再交 usbmuxd Connect（读数见 PACKET 处）。
///   只在设备服务走 TCP（Windows）时生效；Unix 套接字（Mac / Linux）照旧用 idevice 自己的连接
#[derive(Debug, Clone)]
struct MuxProvider { inner: idevice::provider::UsbmuxdProvider, sndbuf: u32 }

impl idevice::provider::IdeviceProvider for MuxProvider {
    fn connect(&self, port: u16) -> std::pin::Pin<Box<dyn Future<Output = Result<idevice::Idevice, idevice::IdeviceError>> + Send>> {
        let (inner, sndbuf) = (self.inner.clone(), self.sndbuf);
        Box::pin(async move {
            #[allow(unreachable_patterns)]
            let addr = match inner.addr { UsbmuxdAddr::TcpSocket(a) if sndbuf > 0 => a, _ => return inner.connect(port).await };
            let s = if addr.is_ipv4() { tokio::net::TcpSocket::new_v4()? } else { tokio::net::TcpSocket::new_v6()? };
            s.set_send_buffer_size(sndbuf)?;
            let s = s.connect(addr).await?;
            s.set_nodelay(true)?;
            UsbmuxdConnection::new(Box::new(s), inner.tag).connect_to_device(inner.device_id, port, inner.label.clone()).await
        })
    }
    fn label(&self) -> &str { &self.inner.label }
    fn get_pairing_file(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<idevice::pairing_file::PairingFile, idevice::IdeviceError>> + Send>> { self.inner.get_pairing_file() }
}

// pax tar（11-06 Windows 端到端线：push_win 原先每批先在出包机盘上打 1 GB 临时 tar 再整文件写进手机，和同机出包抢盘，01007EF00011E000推包最慢 4.6 MB/s）：
//   手机端 runtime/src/pack_apply.c 只认普通文件 + pax 扩展头（path / size），结尾两块全零。每个文件都发一条 pax 头带完整路径（不受 ustar 100 字节名限制），
//   再发 ustar 头 + 内容 + 补齐到 512。手机端解完即删 .incoming 里的这个文件，所以中途断了留下的是截短包，push_win 下次会用空包盖掉（同 tools/push_pack.sh）
fn hdr(name: &[u8], size: u64, typ: u8) -> [u8; 512] {
    let mut h = [0u8; 512];
    let n = name.len().min(100); h[..n].copy_from_slice(&name[..n]);
    h[100..108].copy_from_slice(b"0000644\0"); h[108..116].copy_from_slice(b"0000000\0"); h[116..124].copy_from_slice(b"0000000\0");
    let sz = if size < 0o77777777777 { size } else { 0 };   // 超 8 GB 由 pax size 记
    h[124..136].copy_from_slice(format!("{:011o}\0", sz).as_bytes());
    h[136..148].copy_from_slice(b"00000000000\0");
    h[156] = typ; h[257..263].copy_from_slice(b"ustar\0"); h[263..265].copy_from_slice(b"00");
    for b in &mut h[148..156] { *b = b' '; }
    let sum: u32 = h.iter().map(|&b| b as u32).sum();
    h[148..156].copy_from_slice(format!("{:06o}\0 ", sum).as_bytes());
    h
}

fn pax_record(key: &str, val: &[u8]) -> Vec<u8> {   // 「长度 键=值\n」，长度含自身位数
    let body = 1 + key.len() + 1 + val.len() + 1;
    let mut n = body + 1; while (n.to_string().len() + body) != n { n = n.to_string().len() + body; }
    let mut r = format!("{n} {key}=").into_bytes(); r.extend_from_slice(val); r.push(b'\n'); r
}

async fn write_tar<W: AsyncWrite + Unpin, F: FnMut(u64)>(w: &mut W, list: &[String], root: &str, progress: &mut Progress<F>) -> Result<u64, String> {
    // 写缓冲 4 MB：AFC 每次 write 是一次往返，小文件每个要写头 / 内容 / 补齐三次（11-06 Windows 出包机原生 USB 推0100F2C0115B6000：第 1 批 15.4 万个文件平均 6 KB，
    //   本地打包 16.6 秒、经 USB 约 1100 秒，全包 30.5 万个文件 19.2 GB 用 2696 秒、平均 7.1 MB/s）。合并成大块再发；大于缓冲的写直接透传
    let mut w = tokio::io::BufWriter::with_capacity(4 << 20, w);
    let mut total = 0u64; let mut payload = 0u64; let mut buf = vec![0u8; 1 << 20];
    for rel in list {
        let path = std::path::Path::new(root).join(rel);
        let mut f = tokio::fs::File::open(&path).await.map_err(|e| format!("读不了 {}：{e}", path.display()))?;
        let size = f.metadata().await.map_err(|e| e.to_string())?.len();
        let mut pax = pax_record("path", rel.as_bytes());
        if size >= 0o77777777777 { pax.extend(pax_record("size", size.to_string().as_bytes())); }
        let mut out = Vec::with_capacity(2048);
        out.extend_from_slice(&hdr(b"PaxHeader", pax.len() as u64, b'x')); out.extend_from_slice(&pax); out.resize(out.len() + (512 - pax.len() % 512) % 512, 0);
        out.extend_from_slice(&hdr(rel.as_bytes(), size, b'0'));
        w.write_all(&out).await.map_err(|e| format!("写 tar 头失败（{rel}）：{e}"))?; total += out.len() as u64;
        let mut left = size;
        while left > 0 {
            let k = (left.min(buf.len() as u64)) as usize;
            f.read_exact(&mut buf[..k]).await.map_err(|e| format!("读 {rel} 失败：{e}"))?;
            w.write_all(&buf[..k]).await.map_err(|e| format!("写 {rel} 失败：{e}"))?;
            left -= k as u64; total += k as u64;
            payload += k as u64;
            progress.report(&mut w, payload).await?;
        }
        let pad = ((512 - size % 512) % 512) as usize;
        if pad > 0 { w.write_all(&vec![0u8; pad]).await.map_err(|e| e.to_string())?; total += pad as u64; }
    }
    w.write_all(&[0u8; 1024]).await.map_err(|e| format!("写归档尾失败：{e}"))?; total += 1024;
    w.flush().await.map_err(|e| e.to_string())?;
    Ok(total)
}

async fn tar_ok<R: AsyncRead + AsyncSeek + Unpin>(r: &mut R) -> Result<bool, String> {
    let size = r.seek(std::io::SeekFrom::End(0)).await.map_err(|e| e.to_string())?;
    if size < 1024 || size % 512 != 0 { return Ok(false); }
    r.seek(std::io::SeekFrom::Start(size - 1024)).await.map_err(|e| e.to_string())?;
    let mut tail = [0u8; 1024]; r.read_exact(&mut tail).await.map_err(|e| e.to_string())?;
    Ok(tail.iter().all(|&b| b == 0))
}

const PAIR_WAIT_SECONDS: u64 = 180;

// 配对（#1973）：同 idevice tools/src/pair.rs 的做法——lockdown Pair（手机弹信任框，未回应时设备回 PairingDialogResponsePending、库内每秒重发）
//   → 用新记录开一次会话核对 → 记录里补 UDID → 交设备服务 SavePairRecord（之后签名工具、iTunes 都读这一份）
async fn pair(mux: &mut UsbmuxdConnection, provider: &idevice::provider::UsbmuxdProvider, udid: &str, name: Option<&str>) -> Result<(), String> {
    if let Ok(existing) = mux.get_pair_record(udid).await {
        let mut lc = idevice::lockdown::LockdownClient::connect(provider).await.map_err(|e| format!("连不上手机的 lockdown：{e}"))?;
        if lc.start_session(&existing).await.is_ok() { println!("pair 已配对"); return Ok(()); }
        eprintln!("设备服务里这台的配对记录用不了（手机上可能点过「还原位置与隐私」或换过电脑），重新配对");
    }
    let buid = mux.get_buid().await.map_err(|e| format!("读不到设备服务的系统编号：{e}"))?;
    let mut lc = idevice::lockdown::LockdownClient::connect(provider).await.map_err(|e| format!("连不上手机的 lockdown：{e}"))?;
    println!("pair 等手机上点「信任」");
    let host_id = uuid::Uuid::new_v4().to_string().to_uppercase();
    let mut record = lc.pair(host_id, buid, name).await.map_err(|e| match e {
        idevice::IdeviceError::UserDeniedPairing => "手机上点了「不信任」：拔下数据线再插上，在弹出的框里点「信任」".to_string(),
        idevice::IdeviceError::PasswordProtected => "手机锁着：先解锁手机（停在主屏幕），再装一次".to_string(),
        e => format!("配对没成：{e}"),
    })?;
    lc.start_session(&record).await.map_err(|e| format!("配对后试开会话失败：{e}"))?;
    record.udid = Some(udid.to_string());
    let bytes = record.serialize().map_err(|e| format!("配对记录写不出：{e}"))?;
    mux.save_pair_record(udid, bytes).await.map_err(|e| format!("设备服务没收下配对记录：{e}"))?;
    println!("pair 已配对（新）");
    Ok(())
}

fn read_list(p: &str) -> Result<Vec<String>, String> {
    Ok(std::fs::read_to_string(p).map_err(|e| format!("读不了清单 {p}：{e}"))?.lines().filter(|l| !l.is_empty()).map(String::from).collect())
}

async fn run(a: &[String]) -> Result<(), String> {
    let (udid, bundle, op) = (&a[1], &a[2], a[3].as_str());
    if op == "tar-ok-local" {
        let mut f = tokio::fs::File::open(&a[4]).await.map_err(|e| format!("读不了 {}：{e}", a[4]))?;
        println!("{}", if tar_ok(&mut f).await? { "ok" } else { "bad" }); return Ok(());
    }
    if op == "tar-local" {
        let mut f = tokio::fs::File::create(&a[6]).await.map_err(|e| format!("建不了 {}：{e}", a[6]))?;
        let n = write_tar(&mut f, &read_list(&a[4])?, &a[5], &mut progress()).await?;
        println!("tar-local {n} 字节 → {}", a[6]); return Ok(());
    }
    // 找设备与连设备走同一个设备服务地址（USBMUXD_SOCKET_ADDRESS，缺省本机）：原先找设备固定连本机、连设备才看环境变量，
    //   设了地址时两边设备编号对不上（11-06 Windows 端到端线：手机插在别的机器上、经它的设备服务推包）
    // 和手机读写文件的操作：从连设备服务起，连不上 / 写不进去超过上限就报错退出（装 ipa、起 App 另有自己的等待，不在内）
    if !matches!(op, "launch" | "install" | "uninstall" | "pair") { arm_watchdog(); }
    let addr = UsbmuxdAddr::from_env_var().map_err(|e| e.to_string())?;
    let sock = addr.to_socket().await.map_err(|e| format!("连不上 Apple 设备服务：{e}"))?;
    let mut mux = UsbmuxdConnection::new(sock, 0);
    if op == "devices" {   // 连着的设备（USB 优先、同一台去重）：每行一个 UDID。自签导出「推到手机」只要手机信任了这台电脑，不要开发者模式 / Xcode 账号
        let mut seen: Vec<String> = Vec::new();
        let mut list = mux.get_devices().await.map_err(|e| format!("列设备失败：{e}"))?;
        list.sort_by_key(|d| !matches!(d.connection_type, idevice::usbmuxd::Connection::Usb));
        for d in list { if !seen.contains(&d.udid) { println!("{}", d.udid); seen.push(d.udid); } }
        return Ok(());
    }
    // 同一台手机 usbmuxd 常同时列 USB 与 Wi-Fi 两条（同一 UDID）：idevice 的 get_device 取第一条，排到 Wi-Fi 那条就走无线，
    //   推送从百来 MB/s 掉到个位数（11-17 Duo 实测：同时刻同一文件 devicectl 205 MiB/s、本工具 8.2 MiB/s）。同 devices 一样 USB 优先
    let mut found = mux.get_devices().await.map_err(|e| format!("找不到设备 {udid}：{e}"))?;
    found.retain(|d| d.udid == *udid);
    found.sort_by_key(|d| !matches!(d.connection_type, idevice::usbmuxd::Connection::Usb));
    let dev = found.into_iter().next().ok_or_else(|| format!("找不到设备 {udid}：{}", idevice::IdeviceError::DeviceNotFound))?;
    let provider = dev.to_provider(addr.clone(), "s2a-devpush");
    if op == "pair" {
        return tokio::time::timeout(Duration::from_secs(PAIR_WAIT_SECONDS), pair(&mut mux, &provider, &dev.udid, a.get(4).map(String::as_str))).await
            .map_err(|_| format!("等了 {PAIR_WAIT_SECONDS} 秒，手机上还没点「信任」：解锁手机、在弹出的「要信任此电脑吗」里点「信任」并输入锁屏密码，再装一次"))?;
    }
    if op == "launch" {
        // CoreDevice app_service：idevice（钉的提交）自带的 launch_application 请求缺新系统要的字段（iOS 27 实测依次报缺 standardIOIdentifiers、
        //   platformSpecificOptions 不能是空数据），这里按 Xcode 同款请求自己拼
        let mut env = plist::Dictionary::new();
        for kv in &a[4.min(a.len())..] { if let Some((k, v)) = kv.split_once('=') { env.insert(k.to_string(), plist::Value::String(v.to_string())); } }
        let proxy = CoreDeviceProxy::connect(&provider).await.map_err(|e| format!("CoreDeviceProxy 连不上（要 iOS 17+、开发者模式）：{e}"))?;
        let rsd_port = proxy.tunnel_info().server_rsd_port;
        let mut adapter = proxy.create_software_tunnel().map_err(|e| format!("建不了用户态隧道：{e}"))?.to_async_handle();
        let stream = adapter.connect(rsd_port).await.map_err(|e| format!("连不上 RSD：{e}"))?;
        let hs = RsdHandshake::new(stream).await.map_err(|e| format!("RSD 握手失败：{e}"))?;
        let port = hs.services.get("com.apple.coredevice.appservice").ok_or("RSD 里没有 app_service（开发者镜像没挂？）")?.port;
        let st = adapter.connect(port).await.map_err(|e| format!("连不上 app_service：{e}"))?;
        let mut cd = CoreDeviceServiceClient::new(st).await.map_err(|e| format!("app_service 握手失败：{e}"))?;
        let mut spec = plist::Dictionary::new(); let mut bi = plist::Dictionary::new(); bi.insert("_0".into(), bundle.clone().into()); spec.insert("bundleIdentifier".into(), bi.into());
        let mut user = plist::Dictionary::new(); user.insert("active".into(), true.into());
        let mut opt = plist::Dictionary::new();
        opt.insert("arguments".into(), plist::Value::Array(vec![])); opt.insert("environmentVariables".into(), env.into());
        opt.insert("standardIOUsesPseudoterminals".into(), true.into()); opt.insert("startStopped".into(), false.into()); opt.insert("terminateExisting".into(), true.into());
        opt.insert("user".into(), user.into()); let mut pso = Vec::new(); plist::to_writer_xml(&mut pso, &plist::Dictionary::new()).map_err(|e| e.to_string())?; opt.insert("platformSpecificOptions".into(), plist::Value::Data(pso));
        let mut req = plist::Dictionary::new(); req.insert("applicationSpecifier".into(), spec.into()); req.insert("options".into(), opt.into()); req.insert("standardIOIdentifiers".into(), plist::Dictionary::new().into());
        let r = cd.invoke_with_plist("com.apple.coredevice.feature.launchapplication", req).await.map_err(|e| format!("起 {bundle} 失败：{e}"))?;
        let pid = r.as_dictionary().and_then(|d| d.get("processToken")).and_then(|t| t.as_dictionary()).and_then(|t| t.get("processIdentifier")).and_then(|p| p.as_signed_integer());
        println!("launch {bundle} pid {}", pid.map(|p| p.to_string()).unwrap_or_else(|| "?".into()));
        return Ok(());
    }
    if op == "apps" {   // 手机上装的用户 App：每行「包名<TAB>可执行文件名<TAB>团队号<TAB>版本<TAB>类别<TAB>有壳号<TAB>主屏名」（团队号取签名权限 com.apple.developer.team-identifier，版本取 CFBundleShortVersionString，没有留空）。
        //   交签名身份前认手机上的 S2Arm 用：AltStore / SideStore / ESign 装的会改包名，不能只按启动器自己的包名找
        let mut ip = idevice::installation_proxy::InstallationProxyClient::connect(&provider).await.map_err(|e| format!("installation_proxy 连不上：{e}"))?;
        let apps = ip.get_apps(Some("User"), None).await.map_err(|e| format!("列不出手机上的 App：{e}"))?;
        let mut rows: Vec<String> = apps.iter().map(|(id, v)| {
            let d = v.as_dictionary();
            let exe = d.and_then(|d| d.get("CFBundleExecutable")).and_then(|x| x.as_string()).unwrap_or("");
            let team = d.and_then(|d| d.get("Entitlements")).and_then(|e| e.as_dictionary())
                .and_then(|e| e.get("com.apple.developer.team-identifier")).and_then(|t| t.as_string()).unwrap_or("");
            // 版本：推游戏前比别的工具 / 别的电脑装的 S2Arm 是不是旧版（install.push_game，#1842：旧 App 收新程序包、断音修复没到手）
            let ver = d.and_then(|d| d.get("CFBundleShortVersionString")).and_then(|x| x.as_string()).unwrap_or("");
            // 类别：Info.plist S2AKind（container 通用壳 / standalone 独立 App，pack/ship_ext.py 组装时写）；老包没有这个键留空，电脑按包名形状兜底（install.installed_s2arm_on）
            let kind = d.and_then(|d| d.get("S2AKind")).and_then(|x| x.as_string()).unwrap_or("");
            // 壳号在不在（S2AShellId，通用壳与独立 App 都有）+ 主屏名：老独立 App 没有 S2AKind，但带壳号、主屏名是游戏名而不是 S2Arm，推之前要说明
            let shell = if d.and_then(|d| d.get("S2AShellId")).is_some() { "1" } else { "" };
            let name: String = d.and_then(|d| d.get("CFBundleDisplayName").or_else(|| d.get("CFBundleName"))).and_then(|x| x.as_string()).unwrap_or("")
                .chars().map(|ch| if ch.is_control() { ' ' } else { ch }).collect();
            format!("{id}\t{exe}\t{team}\t{ver}\t{kind}\t{shell}\t{name}")
        }).collect();
        rows.sort();
        for r in rows { println!("{r}"); }
        return Ok(());
    }
    if op == "uninstall" {   // 卸 App（连容器一起删）：免费开发者账号一台手机最多 3 个 App，测试台腾位用
        let mut ip = idevice::installation_proxy::InstallationProxyClient::connect(&provider).await.map_err(|e| format!("installation_proxy 连不上：{e}"))?;
        ip.uninstall(bundle.clone(), None).await.map_err(|e| format!("卸 {bundle} 失败：{e}"))?;
        println!("uninstall {bundle} 完成");
        return Ok(());
    }
    if op == "install" {
        idevice::utils::installation::install_package(&provider, &a[4], None).await.map_err(|e| format!("装 {} 失败：{e}", a[4]))?;
        println!("install {} 完成", a[4]);
        return Ok(());
    }
    let mux = MuxProvider { inner: provider.clone(), sndbuf: env_num("S2A_DEVPUSH_SNDBUF", SNDBUF) };
    let ha = HouseArrestClient::connect(&mux).await.map_err(|e| format!("house_arrest 连不上：{e}"))?;
    let mut afc = match ha.vend_container(bundle.clone()).await {
        Ok(afc) => afc,
        // 不是开发签名的 App（自签玩家用发布证书签的）进不了整个容器，但打开了「文件共享」的 App 可以只进 Documents（VendDocuments）：
        //   路径照样是 Documents/…，只是 Documents 以外的读写会被拒。自签导出「推到手机」只写 Documents/放这里导入，够用
        Err(_) if std::env::var("S2A_DEVPUSH_DOCUMENTS").is_ok_and(|v| v == "1") => {
            HouseArrestClient::connect(&mux).await.map_err(|e| format!("house_arrest 连不上：{e}"))?
                .vend_documents(bundle.clone()).await.map_err(|e| format!("进不了 {bundle} 的 Documents（App 没打开文件共享或没装）：{e}"))?
        }
        Err(e) => {
            // 进不了容器：App 没装、不是开发签名、锁屏 / 断开都只回同一类原文（11-11 手机删了 S2Arm 后实测只有「device socket io failed」）。
            //   再用 installation_proxy 按包名查一次：确实没装就打结构化标记 S2A_APP_MISSING（作业层 WinPhone.app_missing 认它），查得到装着或查不了都照原文报
            let missing = match idevice::installation_proxy::InstallationProxyClient::connect(&provider).await {
                Ok(mut ip) => match ip.get_apps(Some("Any"), Some(vec![bundle.clone()])).await { Ok(apps) => Some(!apps.contains_key(bundle.as_str())), Err(_) => None },
                Err(_) => None,
            };
            return Err(match missing {
                Some(true) => format!("S2A_APP_MISSING：手机上没装 {bundle}（installation_proxy 查过；进容器原文：{e}）"),
                Some(false) => format!("取不到 {bundle} 的容器（App 装着，可能锁屏 / 不是开发签名）：{e}"),
                None => format!("取不到 {bundle} 的容器（App 没装或不是开发签名）：{e}"),
            });
        }
    };
    match op {
        "put" => {
            let (local, remote) = (&a[4], a[5].trim_start_matches('/').to_string());
            let total = push_file(&mut afc, local, &remote, 0, AfcFopenMode::WrOnly, true).await.map_err(|e| format!("推 {remote} 失败：{e}"))?;
            println!("put {total} 字节 → {remote}");
        }
        "put-at" => {   // 单文件 IMG 断点续传（v0.3.0）：机上已有前 offset 字节是同一份（调用方按 head 核过头），本地从 offset 起接着写进机上同一位置；
            //   不截短（r+ 打开），调用方只在机上长度 ≤ 本地长度时用，写完由调用方再核总长
            let (local, remote) = (&a[4], a[5].trim_start_matches('/').to_string());
            let off: u64 = a.get(6).and_then(|v| v.parse().ok()).ok_or("put-at 缺偏移")?;
            let total = push_file(&mut afc, local, &remote, off, AfcFopenMode::Rw, false).await.map_err(|e| format!("续推 {remote} 失败：{e}"))?;
            println!("put-at {off}+{total} 字节 → {remote}");
        }
        "head" => {   // 机上文件的长度与开头至多 n 字节写到本地（续传前核是不是同一份 IMG）：不在 → 打「head -1」、退 0
            let (remote, n, local) = (a[4].trim_start_matches('/').to_string(), a.get(5).and_then(|v| v.parse::<u64>().ok()).ok_or("head 缺字节数")?, &a[6]);
            let size = match afc.get_file_info(remote.clone()).await { Ok(i) => i.size as u64, Err(_) => { println!("head -1"); return Ok(()); } };
            let mut f = afc.open(remote.clone(), AfcFopenMode::RdOnly).await.map_err(|e| format!("打不开 {remote}：{e}"))?;
            let mut buf = vec![0u8; n.min(size) as usize]; let mut got = 0;
            while got < buf.len() { let k = f.read(&mut buf[got..]).await.map_err(|e| format!("读 {remote} 失败：{e}"))?; if k == 0 { break; } got += k; }
            tokio::fs::write(local, &buf[..got]).await.map_err(|e| e.to_string())?;
            println!("head {size}");
        }
        "put-tar" => {
            let (list, root, remote) = (read_list(&a[4])?, &a[5], a[6].trim_start_matches('/').to_string());
            let mut parts: Vec<&str> = remote.split('/').collect(); parts.pop();
            let mut cur = String::new();
            for p in parts { if p.is_empty() { continue; } cur = if cur.is_empty() { p.to_string() } else { format!("{cur}/{p}") }; let _ = afc.mk_dir(cur.clone()).await; }
            let mut f = afc.open(remote.clone(), AfcFopenMode::WrOnly).await.map_err(|e| format!("打不开 {remote}：{e}"))?;
            let n = write_tar(&mut f, &list, root, &mut progress()).await?;
            println!("put-tar {} 个文件 {n} 字节 → {remote}", list.len());
        }
        "tar-ok" => {
            let remote = a[4].trim_start_matches('/').to_string();
            let mut f = afc.open(remote.clone(), AfcFopenMode::RdOnly).await.map_err(|e| format!("打不开 {remote}：{e}"))?;
            println!("{}", if tar_ok(&mut f).await? { "ok" } else { "bad" });
        }
        "get" => {
            let (remote, local) = (a[4].trim_start_matches('/').to_string(), &a[5]);
            let mut f = afc.open(remote.clone(), AfcFopenMode::RdOnly).await.map_err(|e| format!("打不开 {remote}：{e}"))?;
            let data = f.read_entire().await.map_err(|e| format!("读 {remote} 失败：{e}"))?;
            tokio::fs::write(local, &data).await.map_err(|e| e.to_string())?;
            println!("get {} 字节 ← {remote}", data.len());
        }
        "get-tree" => {   // 整目录拉回本机（存档备份）：目录不在 = 0 个文件、退 0
            let (root, local) = (a[4].trim_start_matches('/').to_string(), a[5].clone());
            let (mut stack, mut n) = (vec![root.clone()], 0u64);
            while let Some(dir) = stack.pop() {
                let names = match afc.list_dir(dir.clone()).await {
                    Ok(v) => v,
                    Err(_) if dir == root && afc.get_file_info(root.clone()).await.is_err() => break,
                    Err(e) => return Err(format!("列 {dir} 失败：{e}")),
                };
                for name in names.into_iter().filter(|x| x != "." && x != "..") {
                    let path = format!("{dir}/{name}");
                    if afc.get_file_info(path.clone()).await.map_err(|e| format!("读 {path} 失败：{e}"))?.st_ifmt == "S_IFDIR" { stack.push(path); continue; }
                    let dest = std::path::Path::new(&local).join(&path[root.len() + 1..]);
                    tokio::fs::create_dir_all(dest.parent().unwrap()).await.map_err(|e| e.to_string())?;
                    let mut f = afc.open(path.clone(), AfcFopenMode::RdOnly).await.map_err(|e| format!("打不开 {path}：{e}"))?;
                    let data = f.read_entire().await.map_err(|e| format!("读 {path} 失败：{e}"))?;
                    drop(f);
                    tokio::fs::write(&dest, &data).await.map_err(|e| e.to_string())?;
                    n += 1; ALIVE.store(now_ms(), Ordering::Relaxed);   // 存档多：每拉完一个文件算一次进展
                }
            }
            println!("get-tree {n} 个文件 ← {root}");
        }
        "du" => {   // 量占用（0.6.0 总控台「手机上每款占多少」）：du <目录> [<目录> …] 每个目录一行「du <字节> <文件数> <目录>」，目录不在 → 字节 -1；只读文件信息、不读内容
            for root in a[4..].iter().map(|r| r.trim_start_matches('/').to_string()) {
                if afc.get_file_info(root.clone()).await.is_err() { println!("du -1 0 {root}"); continue; }
                let (mut stack, mut bytes, mut files) = (vec![root.clone()], 0u64, 0u64);
                while let Some(dir) = stack.pop() {
                    let names = afc.list_dir(dir.clone()).await.map_err(|e| format!("列 {dir} 失败：{e}"))?;
                    for name in names.into_iter().filter(|x| x != "." && x != "..") {
                        let path = format!("{dir}/{name}");
                        let info = afc.get_file_info(path.clone()).await.map_err(|e| format!("读 {path} 失败：{e}"))?;
                        if info.st_ifmt == "S_IFDIR" { stack.push(path); } else { bytes += info.size as u64; files += 1; }
                    }
                    ALIVE.store(now_ms(), Ordering::Relaxed);   // 文件多：每列完一个目录算一次进展
                }
                println!("du {bytes} {files} {root}");
            }
        }
        "mkdir" => {   // 以 App 身份逐级建目录并核实末级可写（a48655：devicectl 代建的父目录在 iOS 26.x 上归 root，App / AFC 都写不进）。
            //   建不了某一级、或末级建不出探针子目录 → 打「S2A_DIR_UNWRITABLE <写不进的那一级>」、退 1（调用方据此把那一级改名挪开再建）
            let remote = a[4].trim_start_matches('/').trim_end_matches('/').to_string();
            let mut cur = String::new();
            for p in remote.split('/') {
                if p.is_empty() { continue; }
                let parent = cur.clone();
                cur = if cur.is_empty() { p.to_string() } else { format!("{cur}/{p}") };
                if afc.get_file_info(cur.clone()).await.is_ok() { continue; }
                if let Err(e) = afc.mk_dir(cur.clone()).await { println!("S2A_DIR_UNWRITABLE {parent}"); return Err(format!("建不了 {cur}：{e}")); }
            }
            let probe = format!("{remote}/.s2a_wprobe");
            match afc.mk_dir(probe.clone()).await {
                Ok(_) => { let _ = afc.remove(probe).await; }
                Err(e) => { println!("S2A_DIR_UNWRITABLE {remote}"); return Err(format!("{remote} 写不进：{e}")); }
            }
            println!("mkdir {remote}");
        }
        "rm" => {   // 删一个文件或整目录（多款容器删一款）：已不在算成功
            let remote = a[4].trim_start_matches('/').to_string();
            if afc.get_file_info(remote.clone()).await.is_ok() { afc.remove_all(remote.clone()).await.map_err(|e| format!("删 {remote} 失败：{e}"))?; }
            println!("rm {remote}");
        }
        "mv" => {   // 容器内改名（通用壳程序包，11-16：catalogue.json 先写临时名、写完改名就位，手机上看不到写了一半的清单）；目标在就覆盖
            let (from, to) = (a[4].trim_start_matches('/').to_string(), a.get(5).map(|s| s.trim_start_matches('/').to_string()).ok_or("mv 要 <源> <目标> 两个远端路径")?);
            afc.rename(from.clone(), to.clone()).await.map_err(|e| format!("改名 {from} → {to} 失败：{e}"))?;
            println!("mv {from} → {to}");
        }
        "free" => {   // 手机可写字节（推包前核空间）；调用约定与其它操作同，第 5 个参数占位
            let i = afc.get_device_info().await.map_err(|e| e.to_string())?; println!("{}", i.free_bytes);
        }
        "ls" => {
            // 列不出时带 AFC 结构化错误码「S2A_AFC_ERR <码>」（8 = 目录不存在），调用方按码判「App 在、目录还没建」与「锁屏 / 断连」，
            //   不再匹配英文原文（玩家实机原文「afc error: Object not found」带空格，按 ObjectNotFound 匹配不上，首次装机被挡，v0.2.8 热修）
            match afc.list_dir(a[4].trim_start_matches('/').to_string()).await {
                Ok(names) => for n in names { println!("{n}"); },
                Err(idevice::IdeviceError::Afc(code)) => return Err(format!("S2A_AFC_ERR {} {code}", code.sub_code())),
                Err(e) => return Err(e.to_string()),
            }
        }
        _ => return Err(format!("不认识的操作 {op}")),
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]   // idevice AFC 内部用 block_in_place，单线程运行时会直接 panic
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    // launch 可以不带环境变量（多款容器推完拉起到游戏库，tools/push_pack.py Devpush.launch({})）：原先一律要 ≥ 5 个参数，这种调用只打用法、退 2，
    //   Windows 上「分开的文件」资源包推完永远拉不起 App（11-11 Windows 实机实测）
    if a.len() < 5 && !(a.len() == 4 && (a[3] == "launch" || a[3] == "devices" || a[3] == "apps" || a[3] == "pair")) { eprintln!("用法：s2a-devpush <udid> <包名> put <本地> <远端> | put-at <本地> <远端> <偏移> | head <远端> <字节数> <本地> | get <远端> <本地> | ls <目录> | du <目录>… | mv <远端> <远端> | mkdir <远端目录> ；s2a-devpush <udid> - apps | devices | launch | pair [电脑名]"); std::process::exit(2); }
    if let Err(e) = run(&a).await { eprintln!("{e}"); std::process::exit(1); }
}
