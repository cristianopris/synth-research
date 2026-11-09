// Stack-free probes for the iteration-2 proposal (std only).
//   probe server <port> [spin_us]             echo server: [u32 len][payload] -> same; burns spin_us of CPU per request
//   probe rtt <host:port> <n> <conns>         sequential round trips per connection, 64-byte payload
//   probe scatter <h1:p,h2:p,...> <n>         per round: send to all, wait for all; reports round latency
//   probe poisson <host:port> <rate/s> <secs> <conns>   open loop per connection; latency from scheduled time
//   probe fsync <path> <n> <bytes>            append + fdatasync latency
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

fn pct(v: &mut Vec<f64>) -> String {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = v.len();
    let q = |p: f64| v[((n as f64 * p) as usize).min(n - 1)];
    format!(
        "n={} p50={:.3} p90={:.3} p95={:.3} p99={:.3} p999={:.3} max={:.3} ms",
        n, q(0.5), q(0.9), q(0.95), q(0.99), q(0.999), v[n - 1]
    )
}

fn send(s: &mut TcpStream, payload: &[u8]) {
    let len = (payload.len() as u32).to_le_bytes();
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&len);
    buf.extend_from_slice(payload);
    s.write_all(&buf).unwrap();
}

fn recv(s: &mut TcpStream, buf: &mut Vec<u8>) -> bool {
    let mut l = [0u8; 4];
    if s.read_exact(&mut l).is_err() {
        return false;
    }
    let n = u32::from_le_bytes(l) as usize;
    buf.resize(n, 0);
    s.read_exact(buf).is_ok()
}

fn connect(addr: &str) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_nodelay(true).unwrap();
    s
}

fn server(port: &str, spin_us: u64) {
    let l = TcpListener::bind(format!("0.0.0.0:{port}")).unwrap();
    for c in l.incoming() {
        let mut c = c.unwrap();
        c.set_nodelay(true).unwrap();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            while recv(&mut c, &mut buf) {
                if spin_us > 0 {
                    let t = Instant::now();
                    while t.elapsed() < Duration::from_micros(spin_us) {
                        std::hint::spin_loop();
                    }
                }
                send(&mut c, &buf);
            }
        });
    }
}

fn rtt(addr: &str, n: usize, conns: usize) {
    let mut hs = Vec::new();
    for _ in 0..conns {
        let addr = addr.to_string();
        hs.push(std::thread::spawn(move || {
            let mut s = connect(&addr);
            let payload = vec![7u8; 64];
            let mut buf = Vec::new();
            let mut lat = Vec::with_capacity(n);
            for _ in 0..n {
                let t = Instant::now();
                send(&mut s, &payload);
                recv(&mut s, &mut buf);
                lat.push(t.elapsed().as_secs_f64() * 1e3);
            }
            lat
        }));
    }
    let mut all = Vec::new();
    for h in hs {
        all.extend(h.join().unwrap());
    }
    println!("rtt {addr} conns={conns}: {}", pct(&mut all));
}

fn scatter(addrs: &str, n: usize) {
    let mut ss: Vec<TcpStream> = addrs.split(',').map(connect).collect();
    let payload = vec![7u8; 64];
    let mut buf = Vec::new();
    let mut lat = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        for s in ss.iter_mut() {
            send(s, &payload);
        }
        for s in ss.iter_mut() {
            recv(s, &mut buf);
        }
        lat.push(t.elapsed().as_secs_f64() * 1e3);
    }
    println!("scatter k={}: {}", ss.len(), pct(&mut lat));
}

// xorshift for exponential inter-arrivals
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> f64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        (x >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn poisson(addr: &str, rate: f64, secs: f64, conns: usize) {
    let mut hs = Vec::new();
    for i in 0..conns {
        let addr = addr.to_string();
        hs.push(std::thread::spawn(move || {
            let mut s = connect(&addr);
            let payload = vec![7u8; 64];
            let mut buf = Vec::new();
            let mut lat = Vec::new();
            let mut rng = Rng(0x9e3779b97f4a7c15 ^ (i as u64 + 1) * 0x5851f42d4c957f2d);
            let per = rate / conns as f64;
            let start = Instant::now();
            let mut next = 0f64;
            let mut late = 0usize;
            while next < secs {
                next += -(1.0 - rng.next()).ln() / per;
                let due = start + Duration::from_secs_f64(next);
                let now = Instant::now();
                if due > now {
                    std::thread::sleep(due - now);
                } else {
                    late += 1;
                }
                send(&mut s, &payload);
                recv(&mut s, &mut buf);
                lat.push(due.elapsed().as_secs_f64() * 1e3);
            }
            (lat, late)
        }));
    }
    let mut all = Vec::new();
    let mut late = 0;
    for h in hs {
        let (l, lt) = h.join().unwrap();
        all.extend(l);
        late += lt;
    }
    println!("poisson {addr} rate={rate}/s conns={conns} late_sends={late}: {}", pct(&mut all));
}

fn fsync(path: &str, n: usize, bytes: usize) {
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
    let data = vec![1u8; bytes];
    let mut lat = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        f.write_all(&data).unwrap();
        f.sync_data().unwrap();
        lat.push(t.elapsed().as_secs_f64() * 1e3);
    }
    println!("fsync {path} bytes={bytes}: {}", pct(&mut lat));
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "server" => server(&a[2], a.get(3).map(|x| x.parse().unwrap()).unwrap_or(0)),
        "rtt" => rtt(&a[2], a[3].parse().unwrap(), a[4].parse().unwrap()),
        "scatter" => scatter(&a[2], a[3].parse().unwrap()),
        "poisson" => poisson(&a[2], a[3].parse().unwrap(), a[4].parse().unwrap(), a[5].parse().unwrap()),
        "fsync" => fsync(&a[2], a[3].parse().unwrap(), a[4].parse().unwrap()),
        _ => eprintln!("usage"),
    }
}
