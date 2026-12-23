use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Url;
use serde_json::{json, Value};
use tokio::sync::mpsc;

const DEFAULT_URL: &str = "http://138.124.253.39:9090/api/analyze";
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0";

// Приблизительный объём заголовков запроса/ответа для оценки скорости.
const REQUEST_HEADER_BYTES: usize = 330;
const RESPONSE_HEADER_BYTES: usize = 120;

struct Config {
    url: String,
    total: usize,
    concurrency: usize,
    timeout_secs: u64,
    progress_ms: u64,
}

fn parse_args() -> Config {
    let mut cfg = Config {
        url: DEFAULT_URL.to_string(),
        total: 10,
        concurrency: 4,
        timeout_secs: 30,
        progress_ms: 1000,
    };

    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let next_val = |i: &mut usize| -> String {
            *i += 1;
            args.get(*i).cloned().unwrap_or_else(|| {
                eprintln!("Не указано значение для {}", args[*i - 1]);
                std::process::exit(2);
            })
        };
        match args[i].as_str() {
            "-n" | "--total" => {
                cfg.total = next_val(&mut i).parse().expect("--total: нужно число");
            }
            "-c" | "--concurrency" => {
                cfg.concurrency = next_val(&mut i)
                    .parse()
                    .ok()
                    .filter(|&v: &usize| v > 0)
                    .expect("--concurrency: нужно число > 0");
            }
            "-t" | "--timeout" => {
                cfg.timeout_secs = next_val(&mut i).parse().expect("--timeout: нужно число секунд");
            }
            "-p" | "--progress" => {
                cfg.progress_ms = next_val(&mut i).parse().expect("--progress: нужно число мс (0 — отключить)");
            }
            "-u" | "--url" => {
                cfg.url = next_val(&mut i);
            }
            "-h" | "--help" => {
                println!(
                    "Использование: analyze-flood [ОПЦИИ]\n\
                     \n\
                     Опции:\n\
                       -n, --total <N>        всего запросов (по умолчанию 10)\n\
                       -c, --concurrency <N>  одновременно выполняемых запросов (по умолчанию 4)\n\
                       -t, --timeout <SEC>    таймаут одного запроса в секундах (по умолчанию 30)\n\
                       -p, --progress <MS>    период вывода прогресса в мс, 0 — выключить (по умолчанию 1000)\n\
                       -u, --url <URL>        адрес эндпоинта (по умолчанию {DEFAULT_URL})\n\
                       -h, --help             показать эту справку"
                );
                std::process::exit(0);
            }
            other => {
                eprintln!("Неизвестный аргумент: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    cfg.concurrency = cfg.concurrency.min(cfg.total.max(1));
    cfg
}

fn build_payload(name: &str, seed: &str) -> Value {
    json!({
        "name": name,
        "seed": seed,
        "total_time_sec": 86,
        "answers": [
            {"id": 1,  "cat": "matrices", "diff": 1, "answered": true, "correct": false, "time_sec": 41, "changes": 0},
            {"id": 2,  "cat": "spatial",  "diff": 1, "answered": true, "correct": true,  "time_sec": 4,  "changes": 0},
            {"id": 3,  "cat": "numbers",  "diff": 1, "answered": true, "correct": true,  "time_sec": 3,  "changes": 0},
            {"id": 4,  "cat": "logic",    "diff": 1, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 5,  "cat": "spatial",  "diff": 2, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 6,  "cat": "numbers",  "diff": 2, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 7,  "cat": "matrices", "diff": 2, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 8,  "cat": "logic",    "diff": 2, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 9,  "cat": "spatial",  "diff": 3, "answered": true, "correct": false, "time_sec": 1,  "changes": 0},
            {"id": 10, "cat": "logic",    "diff": 3, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 11, "cat": "matrices", "diff": 3, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 12, "cat": "numbers",  "diff": 3, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 13, "cat": "numbers",  "diff": 4, "answered": true, "correct": false, "time_sec": 3,  "changes": 1},
            {"id": 14, "cat": "logic",    "diff": 4, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 15, "cat": "spatial",  "diff": 4, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 16, "cat": "matrices", "diff": 4, "answered": true, "correct": true,  "time_sec": 2,  "changes": 0},
            {"id": 17, "cat": "logic",    "diff": 5, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 18, "cat": "matrices", "diff": 5, "answered": true, "correct": false, "time_sec": 2,  "changes": 0},
            {"id": 19, "cat": "numbers",  "diff": 5, "answered": true, "correct": false, "time_sec": 3,  "changes": 0},
            {"id": 20, "cat": "spatial",  "diff": 5, "answered": true, "correct": true,  "time_sec": 6,  "changes": 0}
        ],
        "save": true
    })
}

/// Быстрый UUID v4 на thread-local PRNG (fastrand/WyRand), без обращения к OS RNG на каждый запрос.
fn fast_uuid_v4() -> String {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&fastrand::u64(..).to_be_bytes());
    b[8..].copy_from_slice(&fastrand::u64(..).to_be_bytes());
    b[6] = (b[6] & 0x0f) | 0x40; // версия 4
    b[8] = (b[8] & 0x3f) | 0x80; // вариант RFC 4122

    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(36);
    for (i, byte) in b.iter().enumerate() {
        if i == 4 || i == 6 || i == 8 || i == 10 {
            s.push('-');
        }
        s.push(HEX[(byte >> 4) as usize] as char);
        s.push(HEX[(byte & 0x0f) as usize] as char);
    }
    s
}

/// Сериализует payload один раз и разрезает по маркерам имени и сида,
/// чтобы в горячем цикле не клонировать JSON-дерево и не сериализовать его заново.
fn build_template() -> (String, String, String) {
    const NAME_MARKER: &str = "__PLAYER_NAME__";
    const SEED_MARKER: &str = "__GAME_SEED__";
    let serialized = build_payload(NAME_MARKER, SEED_MARKER).to_string();
    let name_pos = serialized.find(NAME_MARKER).expect("маркер имени не найден");
    let seed_pos = serialized.find(SEED_MARKER).expect("маркер сида не найден");
    (
        serialized[..name_pos].to_string(),
        serialized[name_pos + NAME_MARKER.len()..seed_pos].to_string(),
        serialized[seed_pos + SEED_MARKER.len()..].to_string(),
    )
}

/// Случайный код варианта в том же формате, что генерирует фронтенд: "NX-1234".
fn fast_seed() -> u32 {
    fastrand::u32(1000..=9999)
}

struct Outcome {
    index: usize,
    name: String,
    seed: String,
    status: Option<u16>,
    elapsed_ms: u128,
    sent_bytes: usize,
    recv_bytes: usize,
    error: Option<String>,
}

async fn send_one(
    client: reqwest::Client,
    url: &str,
    req_header_bytes: usize,
    payload: String,
    index: usize,
    name: String,
    seed: String,
) -> Outcome {
    let sent_bytes = payload.len() + req_header_bytes;
    let started = Instant::now();
    let result = client
        .post(url)
        .header("Accept", "*/*")
        .header("Accept-Language", "ru,en;q=0.9,en-GB;q=0.8,en-US;q=0.7")
        .header("Cache-Control", "no-cache")
        .header("Pragma", "no-cache")
        .header("Origin", "http://138.124.253.39:9090")
        .header("Referer", "http://138.124.253.39:9090/")
        .header("Content-Type", "application/json")
        .header("User-Agent", USER_AGENT)
        .body(payload)
        .send()
        .await;

    let elapsed_ms = started.elapsed().as_millis();
    match result {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            Outcome {
                index,
                name,
                seed,
                status: Some(status),
                elapsed_ms,
                sent_bytes,
                recv_bytes: body.len() + RESPONSE_HEADER_BYTES,
                error: None,
            }
        }
        Err(e) => Outcome {
            index,
            name,
            seed,
            status: None,
            elapsed_ms,
            sent_bytes,
            recv_bytes: RESPONSE_HEADER_BYTES,
            error: Some(e.to_string()),
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn worker(
    client: reqwest::Client,
    url: Arc<Url>,
    url_len: usize,
    prefix: Arc<String>,
    mid: Arc<String>,
    suffix: Arc<String>,
    next: Arc<AtomicUsize>,
    total: usize,
    tx: mpsc::Sender<Outcome>,
) {
    let req_header_bytes = REQUEST_HEADER_BYTES + url_len;
    let url_str: &str = url.as_str();
    loop {
        let i = next.fetch_add(1, Ordering::Relaxed);
        if i >= total {
            break;
        }
        let name = fast_uuid_v4();
        let seed_num = fast_seed();
        let seed = format!("NX-{seed_num}");
        let mut payload =
            String::with_capacity(prefix.len() + name.len() + mid.len() + seed.len() + suffix.len());
        payload.push_str(&prefix);
        payload.push_str(&name);
        payload.push_str(&mid);
        payload.push_str(&seed);
        payload.push_str(&suffix);
        let out = send_one(client.clone(), url_str, req_header_bytes, payload, i + 1, name, seed).await;
        if tx.send(out).await.is_err() {
            break;
        }
    }
}

fn mbit(bytes: u64, secs: f64) -> f64 {
    if secs <= 0.0 {
        0.0
    } else {
        (bytes as f64 * 8.0) / (secs * 1_000_000.0)
    }
}

fn mbyte(bytes: u64, secs: f64) -> f64 {
    if secs <= 0.0 {
        0.0
    } else {
        bytes as f64 / (secs * 1_000_000.0)
    }
}

#[tokio::main]
async fn main() {
    let cfg = parse_args();
    let (prefix, mid, suffix) = build_template();
    let prefix = Arc::new(prefix);
    let mid = Arc::new(mid);
    let suffix = Arc::new(suffix);
    let url: Arc<Url> = Arc::new(cfg.url.parse().expect("--url: некорректный адрес"));
    let url_len = url.as_str().len();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(cfg.timeout_secs))
        .pool_max_idle_per_host(cfg.concurrency)
        .build()
        .expect("не удалось создать HTTP-клиент");

    println!(
        "Отправка {} запросов на {} (воркеров: {})",
        cfg.total, cfg.url, cfg.concurrency
    );

    let next = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = mpsc::channel::<Outcome>(cfg.concurrency.clamp(64, 4096));

    for _ in 0..cfg.concurrency {
        tokio::spawn(worker(
            client.clone(),
            url.clone(),
            url_len,
            prefix.clone(),
            mid.clone(),
            suffix.clone(),
            next.clone(),
            cfg.total,
            tx.clone(),
        ));
    }
    drop(tx);

    let started = Instant::now();
    let mut last_report = Instant::now();
    let mut last_done = 0usize;
    let mut last_bytes = 0u64;

    let mut ok = 0usize;
    let mut http_failed = 0usize;
    let mut net_failed = 0usize;
    let mut total_bytes = 0u64;
    let mut total_ms = 0u128;
    let mut errors: HashMap<String, (usize, String)> = HashMap::new();
    let mut printed_errors = 0usize;

    let mut ticker = tokio::time::interval(Duration::from_millis(cfg.progress_ms.max(1)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    loop {
        tokio::select! {
            maybe = rx.recv() => {
                let Some(out) = maybe else { break };
                total_ms += out.elapsed_ms;
                total_bytes += (out.sent_bytes + out.recv_bytes) as u64;

                if out.error.is_some() {
                    net_failed += 1;
                } else if matches!(out.status, Some(code) if (200..300).contains(&code)) {
                    ok += 1;
                } else {
                    http_failed += 1;
                }

                if !matches!(out.status, Some(code) if (200..300).contains(&code)) || out.error.is_some() {
                    let key = match (&out.error, out.status) {
                        (Some(err), _) => err.clone(),
                        (None, Some(code)) => format!("HTTP {code}"),
                        _ => "неизвестно".to_string(),
                    };
                    let detail = format!(
                        "#{} HTTP {} {} мс name={} seed={} {}",
                        out.index,
                        out.status.map(|c| c.to_string()).unwrap_or_else(|| "-".into()),
                        out.elapsed_ms,
                        out.name,
                        out.seed,
                        out.error.clone().unwrap_or_default()
                    );
                    let entry = errors.entry(key).or_insert((0, detail));
                    entry.0 += 1;
                    if entry.0 == 1 && printed_errors < 20 {
                        printed_errors += 1;
                        eprintln!("Ошибка: {}", entry.1);
                    }
                }
            }
            _ = ticker.tick(), if cfg.progress_ms > 0 => {
                let done = ok + http_failed + net_failed;
                let now = Instant::now();
                let dt = now.duration_since(last_report).as_secs_f64();
                let d_done = done - last_done;
                let d_bytes = total_bytes - last_bytes;
                println!(
                    "[{:>6.1}s] {}/{}  {:.0} req/s  {:.2} МБ/с ({:.1} Мбит/с)  ok={} http_err={} net_err={}",
                    started.elapsed().as_secs_f64(),
                    done,
                    cfg.total,
                    if dt > 0.0 { d_done as f64 / dt } else { 0.0 },
                    mbyte(d_bytes, dt),
                    mbit(d_bytes, dt),
                    ok,
                    http_failed,
                    net_failed
                );
                last_report = now;
                last_done = done;
                last_bytes = total_bytes;
            }
        }
    }

    let done = ok + http_failed + net_failed;
    let wall = started.elapsed().as_secs_f64();
    let avg_ms = if done > 0 { total_ms / done as u128 } else { 0 };
    println!(
        "\nГотово: 2xx {ok}, не-2xx {http_failed}, сетевых ошибок {net_failed}, всего {done} из {}",
        cfg.total
    );
    println!(
        "Общее время: {:.2} с, {:.0} req/s, {:.3} МБ/с ({:.2} Мбит/с), среднее на запрос: {} мс",
        wall,
        if wall > 0.0 { done as f64 / wall } else { 0.0 },
        mbyte(total_bytes, wall),
        mbit(total_bytes, wall),
        avg_ms
    );
    if !errors.is_empty() {
        println!("Ошибки:");
        let mut list: Vec<_> = errors.into_iter().collect();
        list.sort_by(|a, b| b.1 .0.cmp(&a.1 .0));
        for (key, (count, _)) in list {
            println!("  {count:>8} × {key}");
        }
    }
    if net_failed > 0 {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_builds_valid_payload_with_random_name_and_seed() {
        let (prefix, mid, suffix) = build_template();
        let name = fast_uuid_v4();
        let seed = format!("NX-{}", fast_seed());
        let payload = format!("{prefix}{name}{mid}{seed}{suffix}");
        let v: Value = serde_json::from_str(&payload).expect("payload должен быть валидным JSON");
        assert_eq!(v["name"], name);
        assert_eq!(v["seed"], seed);
        assert_eq!(v["answers"].as_array().unwrap().len(), 20);
        assert_eq!(v["save"], true);
    }

    #[test]
    fn seed_format_matches_frontend() {
        for _ in 0..1000 {
            let s = fast_seed();
            assert!((1000..=9999).contains(&s));
        }
    }
}
